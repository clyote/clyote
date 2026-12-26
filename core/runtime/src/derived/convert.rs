//! Rows to Arrow for the stage's inputs, and Arrow to rows for its outputs.
//!
//! An input row is a row the `clyote-view` source decoded from the origin's committed object. It is
//! typed with the origin's own physical schema, which the source announced to the sink
//! ([`clyote_core::execution::RecordSink::origin_schema`]). An output batch becomes the rows a
//! source family hands to the destination sink, which maps them as it maps any source's rows.

use arrow::array::RecordBatch;
use arrow::json::ArrayWriter;
use clyote_core::commit::{MAX_OBJECT_BYTES, MAX_OBJECT_RECORDS};
use clyote_core::execution::{DestinationFormat, ExecutionError};
use clyote_core::mapping::OutputIdentity;
use serde_json::Value;

/// The typed batch of `rows`, decoded from an origin object written under `schema` and `identity`.
/// An empty page gives no batch: a relation with no batch has no schema, and the stage skips it.
pub fn rows_to_batch(
    schema: &Value,
    identity: &OutputIdentity,
    format: DestinationFormat,
    rows: &[Value],
) -> Result<Option<RecordBatch>, ExecutionError> {
    if rows.is_empty() {
        return Ok(None);
    }
    clyote_formats::committed_records_batch(format, schema, identity, rows).map(Some)
}

/// The empty batch of an origin stream that has no new row in this run: the typed columns of the
/// origin schema and no row, so that SQL naming the stream plans and reads nothing from it.
pub fn empty_batch(
    schema: &Value,
    identity: &OutputIdentity,
    format: DestinationFormat,
) -> Result<RecordBatch, ExecutionError> {
    clyote_formats::committed_records_batch(format, schema, identity, &[])
}

/// The rows of a database table as the same Arrow columns, under the JSON Schema of its columns.
pub fn rows_batch(columns: &Value, records: &[Value]) -> Result<RecordBatch, ExecutionError> {
    clyote_formats::physical_records_batch(columns, records)
}

/// The committed object `bytes`, written under `schema` and `identity`, as Arrow batches of at most
/// `batch_rows` rows, each handed to `on_batch` as it is decoded; returns the rows decoded. The
/// decode may retain `memory_bytes`, and the object what one committed object may hold.
pub fn committed_batches(
    schema: &Value,
    identity: &OutputIdentity,
    format: DestinationFormat,
    bytes: Vec<u8>,
    memory_bytes: usize,
    batch_rows: usize,
    on_batch: impl FnMut(&RecordBatch) -> Result<(), ExecutionError>,
) -> Result<u64, ExecutionError> {
    clyote_formats::decode_committed_batches(
        format,
        bytes,
        schema,
        identity,
        MAX_OBJECT_BYTES,
        MAX_OBJECT_RECORDS,
        memory_bytes,
        batch_rows,
        on_batch,
    )
}

/// The rows of `batches`, one JSON object per row. A null cell has no key, as the writer reads a
/// missing optional column.
pub fn batches_to_rows(batches: &[RecordBatch]) -> Result<Vec<Value>, ExecutionError> {
    let mut json = Vec::new();
    let mut rows = Vec::new();
    for batch in batches {
        rows.append(&mut batch_to_rows(batch, &mut json)?);
    }
    Ok(rows)
}

/// The rows of one batch, as [`batches_to_rows`] gives them. `json` is the buffer the batch is
/// written to on the way: it is cleared first and keeps its capacity, so a caller that converts
/// batch after batch passes the same one and allocates it once.
pub fn batch_to_rows(
    batch: &RecordBatch,
    json: &mut Vec<u8>,
) -> Result<Vec<Value>, ExecutionError> {
    json.clear();
    let mut writer = ArrayWriter::new(std::mem::take(json));
    let written = writer.write(batch).and_then(|()| writer.finish());
    *json = writer.into_inner();
    written.map_err(|_| ExecutionError::Sink)?;
    if json.is_empty() {
        return Ok(Vec::new());
    }
    match serde_json::from_slice::<Value>(json) {
        Ok(Value::Array(rows)) => Ok(rows),
        _ => Err(ExecutionError::Sink),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/derived/convert/tests.rs"]
mod tests;
