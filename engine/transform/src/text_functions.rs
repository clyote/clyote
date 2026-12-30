//! The SQL functions that prepare text for search: `html_to_markdown` and `chunk_text`.
//!
//! The engine's memory pool does not count what a function makes: a function is given its
//! arguments and the engine's options, not the pool. So a query that calls one of these reads its
//! input in small pieces ([`PIECE_ROWS`]), and one call makes at most a quarter of the query's
//! memory, or stops with a sentence.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int64Array, ListBuilder, StringArray, StringBuilder};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

use crate::{chunk, html};

#[cfg(test)]
#[path = "../tests/unit/text_functions/tests.rs"]
mod tests;

/// The names SQL calls them by.
pub(crate) const NAMES: [&str; 2] = ["html_to_markdown", "chunk_text"];

/// The most rows of a batch in a query that calls one of them. A page costs milliseconds to read,
/// so batches this small cost no time that shows, and 64 large pages are tens of megabytes where
/// the usual 2,048 would be gigabytes.
pub(crate) const PIECE_ROWS: usize = 64;

/// The most bytes of chunks that one text gives, whatever the memory is. A small size with a large
/// overlap repeats a text thousands of times.
const MAX_TEXT_BYTES: usize = 64 << 20;

/// The most bytes of text that one piece of the input holds, when the query may use `memory`
/// bytes. A single text that is larger is a piece of its own.
pub(crate) fn piece_bytes(memory: u64) -> usize {
    usize::try_from(memory / 16).unwrap_or(usize::MAX)
}

/// The most bytes one call makes for one batch: a quarter of the memory, so that two calls, one
/// inside the other, and the piece they read stay inside it.
fn call_bytes(memory: u64) -> usize {
    usize::try_from(memory / 4).unwrap_or(usize::MAX)
}

/// A number of bytes as a sentence names it.
fn size_name(bytes: usize) -> String {
    if bytes >= 1 << 20 {
        format!("{} MiB", bytes >> 20)
    } else {
        format!("{bytes} bytes")
    }
}

/// Why a function stopped a query. The sentence holds no value of the input, so it is shown where
/// the engine's own message of a running query is not.
#[derive(Debug)]
pub(crate) struct FunctionRefusal(pub(crate) String);

impl std::fmt::Display for FunctionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for FunctionRefusal {}

fn refused(why: impl Into<String>) -> DataFusionError {
    DataFusionError::External(Box::new(FunctionRefusal(why.into())))
}

/// Both functions, as the engine registers them for a query that may use `memory` bytes.
pub(crate) fn all(memory: u64) -> [ScalarUDF; 2] {
    let max_call_bytes = call_bytes(memory);
    [
        ScalarUDF::new_from_impl(HtmlToMarkdown::new(max_call_bytes)),
        ScalarUDF::new_from_impl(ChunkText::new(max_call_bytes)),
    ]
}

/// The rows a call works on: one when every argument is a constant.
fn rows(args: &ScalarFunctionArgs) -> (bool, usize) {
    let constant = args
        .args
        .iter()
        .all(|argument| matches!(argument, ColumnarValue::Scalar(_)));
    (constant, if constant { 1 } else { args.number_rows })
}

fn column(argument: &ColumnarValue, kind: &DataType, rows: usize) -> Result<ArrayRef> {
    argument.cast_to(kind, None)?.into_array(rows)
}

fn strings(array: &ArrayRef) -> Result<&StringArray> {
    array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| DataFusionError::Internal("a text argument is not text".to_owned()))
}

fn integers(array: &ArrayRef) -> Result<&Int64Array> {
    array
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| DataFusionError::Internal("a number argument is no number".to_owned()))
}

/// The answer of a call: the one value of a constant call, else the column.
fn answer(array: ArrayRef, constant: bool) -> Result<ColumnarValue> {
    Ok(if constant {
        ColumnarValue::Scalar(ScalarValue::try_from_array(&array, 0)?)
    } else {
        ColumnarValue::Array(array)
    })
}

/// `html_to_markdown(text)`: see [`crate::html`].
#[derive(Debug, PartialEq, Eq, Hash)]
struct HtmlToMarkdown {
    signature: Signature,
    max_call_bytes: usize,
}

impl HtmlToMarkdown {
    fn new(max_call_bytes: usize) -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Immutable),
            max_call_bytes,
        }
    }
}

impl ScalarUDFImpl for HtmlToMarkdown {
    fn name(&self) -> &str {
        "html_to_markdown"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (constant, rows) = rows(&args);
        let input = column(&args.args[0], &DataType::Utf8, rows)?;
        let mut output = StringBuilder::new();
        let mut bytes = 0_usize;
        for page in strings(&input)? {
            let Some(page) = page else {
                output.append_null();
                continue;
            };
            // Stopped while the page is read, not after it: a page can give a few times its size.
            let Some(markdown) = html::to_markdown(page, self.max_call_bytes - bytes) else {
                return Err(refused(format!(
                    "html_to_markdown: the Markdown of one batch of pages passes {}, a quarter \
                     of the transform memory: run it with more memory",
                    size_name(self.max_call_bytes)
                )));
            };
            bytes += markdown.len();
            output.append_value(markdown);
        }
        answer(Arc::new(output.finish()), constant)
    }
}

/// The type of a list of chunks.
fn list_of_texts() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))
}

/// `chunk_text(text, size, overlap)`: the pieces of a text (see [`crate::chunk`]), each as the
/// JSON text `{"index": 0, "text": "..."}`, in a list for `unnest`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ChunkText {
    signature: Signature,
    max_call_bytes: usize,
}

impl ChunkText {
    fn new(max_call_bytes: usize) -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Utf8, DataType::Int64, DataType::Int64],
                Volatility::Immutable,
            ),
            max_call_bytes,
        }
    }
}

impl ScalarUDFImpl for ChunkText {
    fn name(&self) -> &str {
        "chunk_text"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(list_of_texts())
    }

    /// Asked while the SQL is planned, so a wrong number that is written in it is refused before
    /// a row is read.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let written = |at: usize| -> Option<i64> {
            let value = args.scalar_arguments.get(at).copied().flatten()?;
            match value.cast_to(&DataType::Int64) {
                Ok(ScalarValue::Int64(number)) => number,
                _ => None,
            }
        };
        if let Err(why) = chunk::check(written(1), written(2)) {
            return plan_err!("{why}");
        }
        Ok(Arc::new(Field::new(self.name(), list_of_texts(), true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let (constant, rows) = rows(&args);
        let texts = column(&args.args[0], &DataType::Utf8, rows)?;
        let sizes = column(&args.args[1], &DataType::Int64, rows)?;
        let overlaps = column(&args.args[2], &DataType::Int64, rows)?;
        let (texts, sizes, overlaps) = (strings(&texts)?, integers(&sizes)?, integers(&overlaps)?);
        let mut output = ListBuilder::new(StringBuilder::new());
        let mut batch_bytes = 0_usize;
        let max_text_bytes = MAX_TEXT_BYTES.min(self.max_call_bytes);
        for row in 0..rows {
            if texts.is_null(row) || sizes.is_null(row) || overlaps.is_null(row) {
                output.append_null();
                continue;
            }
            let (size, overlap) = (sizes.value(row), overlaps.value(row));
            chunk::check(Some(size), Some(overlap)).map_err(refused)?;
            let (mut index, mut bytes, mut over) = (0_u64, 0_usize, None::<String>);
            chunk::chunks(texts.value(row), size as usize, overlap as usize, |piece| {
                let text = serde_json::Value::from(piece);
                let item = format!("{{\"index\": {index}, \"text\": {text}}}");
                bytes = bytes.saturating_add(item.len());
                batch_bytes = batch_bytes.saturating_add(item.len());
                if bytes > max_text_bytes {
                    over = Some(format!(
                        "chunk_text: the chunks of one text pass {}: use a smaller overlap or \
                         run it with more memory",
                        size_name(max_text_bytes)
                    ));
                } else if batch_bytes > self.max_call_bytes {
                    over = Some(format!(
                        "chunk_text: the chunks of one batch of texts pass {}, a quarter of the \
                         transform memory: use a smaller overlap or run it with more memory",
                        size_name(self.max_call_bytes)
                    ));
                } else {
                    output.values().append_value(item);
                    index += 1;
                }
                over.is_none()
            });
            if let Some(why) = over {
                return Err(refused(why));
            }
            output.append(true);
        }
        answer(Arc::new(output.finish()), constant)
    }
}
