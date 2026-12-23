//! JSON and JSON Lines (JSONL/NDJSON) object decoder for the `files` source family.

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use serde_json::Value;

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{
    Columns, RowSink, TableReader, table_to_batches, table_to_declared_batches,
};
use crate::format::FormatOptions;

pub(crate) fn decode_json(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    options: &FormatOptions,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let table = JsonTable::new(&bytes, budget)?;
    table_to_batches(&table, stream, &options.text, bytes.len(), budget)
}

pub(crate) fn decode_json_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let table = JsonTable::new(&bytes, budget)?;
    table_to_declared_batches(&table, declared, bytes.len(), budget)
}

/// JSON's own white space, the only one allowed between the elements of an array.
const BLANK: [char; 4] = [' ', '\t', '\n', '\r'];

struct JsonTable<'a> {
    text: &'a str,
}

impl<'a> JsonTable<'a> {
    fn new(bytes: &'a [u8], budget: DecodeBudget) -> Result<Self, DecodeError> {
        if bytes.len() > budget.max_bytes {
            return Err(DecodeError::Budget);
        }
        let slice = bytes.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(bytes);
        let text = std::str::from_utf8(slice).map_err(|_| DecodeError::Unreadable)?;
        let text = text.trim();
        if text.is_empty() {
            return Err(DecodeError::Unreadable);
        }
        Ok(Self { text })
    }

    /// Gives `each` one object at a time: the elements of an array, or the objects of JSON Lines
    /// (a single object is one line).
    fn objects(
        &self,
        each: &mut dyn FnMut(Value) -> Result<(), DecodeError>,
    ) -> Result<(), DecodeError> {
        let Some(array) = self.text.strip_prefix('[') else {
            for line in self.text.lines() {
                let line = line.trim();
                if !line.is_empty() {
                    each(serde_json::from_str(line).map_err(|_| DecodeError::Unreadable)?)?;
                }
            }
            return Ok(());
        };
        // One element is parsed at a time: the whole array as one value would be many times the
        // file, before any of it is counted.
        let mut rest = array.trim_start_matches(BLANK);
        if rest == "]" {
            return Ok(());
        }
        loop {
            let mut values = serde_json::Deserializer::from_str(rest).into_iter::<Value>();
            let value = values
                .next()
                .ok_or(DecodeError::Unreadable)?
                .map_err(|_| DecodeError::Unreadable)?;
            let end = values.byte_offset();
            each(value)?;
            rest = rest
                .get(end..)
                .ok_or(DecodeError::Unreadable)?
                .trim_start_matches(BLANK);
            if rest == "]" {
                return Ok(());
            }
            rest = rest
                .strip_prefix(',')
                .ok_or(DecodeError::Unreadable)?
                .trim_start_matches(BLANK);
        }
    }
}

impl TableReader for JsonTable<'_> {
    fn read(&self, columns: &mut Columns<'_>, row: &mut RowSink<'_>) -> Result<(), DecodeError> {
        let mut cells = Vec::new();
        self.objects(&mut |value| {
            let Value::Object(object) = value else {
                return Err(DecodeError::Unreadable);
            };
            columns.object_cells(object, &mut cells)?;
            row(&cells)
        })
    }
}
