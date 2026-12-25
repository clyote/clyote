//! Reads ORC objects back as the records the Parquet reader gives for the same rows.
//!
//! The reader takes the Arrow columns the ORC library gives and converts each to the type the
//! Parquet writer stores: a decimal or time column is parsed from the text the ORC writer wrote,
//! and every other column is taken as it is. The rows then go through the same cell decoder as
//! Parquet, so a value reads back the same in both formats. A file of an earlier schema of the
//! stream is read as [`Earlier`] says, and one with other columns is refused, as Parquet's is.
use super::decimal;
use super::decode::parquet_cell;
use super::earlier_schema::{Earlier, Written};
use super::orc_format::orc_data_type;
use super::parquet_encoding::parquet_columns;
use super::scalar_encoding::parse_time;
use crate::retained::RetainedMeter;
use arrow_array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, StringArray, Time64MicrosecondArray,
    new_null_array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use clyote_core::execution::{DeduplicationProgress, ExecutionError, retained_value_bytes};
use orc_rust::arrow_reader::ArrowReaderBuilder;
use orc_rust::schema::TimestampPrecision;
use serde_json::Value;
use std::sync::Arc;

/// Decode one Clyote ORC output object into mapped output records of the stream's `schema`.
pub fn decode_orc_records(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
) -> Result<Vec<Value>, ExecutionError> {
    decode_orc_records_with_progress(
        bytes,
        schema,
        max_bytes,
        max_records,
        &mut super::NoopDeduplicationProgress,
        &mut RetainedMeter::unbounded(),
    )
}

pub(crate) fn decode_orc_records_with_progress(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
) -> Result<Vec<Value>, ExecutionError> {
    let mut records = Vec::new();
    visit_orc_records(
        bytes,
        schema,
        max_bytes,
        max_records,
        progress,
        meter,
        &mut |meter, record| {
            meter.charge(retained_value_bytes(&record))?;
            records.push(record);
            Ok(())
        },
    )?;
    Ok(records)
}

/// Decode one ORC object, handing each record to `visit` in object order instead of keeping it.
/// Each decoded Arrow batch is charged to `meter` while its rows are visited.
pub(crate) fn visit_orc_records(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
    visit: &mut dyn FnMut(&mut RetainedMeter, Value) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    let bytes = bytes::Bytes::copy_from_slice(bytes);
    visit_shared_orc_records(
        bytes,
        schema,
        max_bytes,
        max_records,
        progress,
        meter,
        visit,
    )
}

/// [`visit_orc_records`] of a buffer the reader shares with the caller instead of copying.
pub(crate) fn visit_shared_orc_records(
    bytes: bytes::Bytes,
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
    visit: &mut dyn FnMut(&mut RetainedMeter, Value) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    if bytes.len() > max_bytes || max_records == 0 {
        return Err(ExecutionError::Budget);
    }
    let columns = parquet_columns(schema)?;
    let builder = ArrowReaderBuilder::try_new(bytes)
        .map_err(|_| ExecutionError::Sink)?
        .with_timestamp_precision(TimestampPrecision::Microsecond);
    if builder.file_metadata().number_of_rows() > max_records as u64 {
        return Err(ExecutionError::Budget);
    }
    let found = builder.schema();
    let written = written_columns(&found, &columns.schema)?;
    let earlier = Earlier::of(&written, &columns.schema)?;
    // The columns the file holds of the view, each as the type the cell decoder reads it as: the
    // view's, or the written one of a widened column.
    let mut present = Vec::with_capacity(columns.schema.fields().len());
    let mut held = Vec::with_capacity(columns.schema.fields().len());
    let mut read = Vec::with_capacity(columns.schema.fields().len());
    for field in columns.schema.fields() {
        let column = written.iter().find(|column| column.name == field.name());
        present.push(column.is_some());
        let Some(column) = column else {
            read.push(Arc::clone(field));
            continue;
        };
        let field = match &column.data_type {
            Some(data_type) if data_type != field.data_type() => {
                Arc::new(Field::new(field.name(), data_type.clone(), true))
            }
            _ => Arc::clone(field),
        };
        held.push(Arc::clone(&field));
        read.push(field);
    }
    let held = Arc::new(Schema::new(held));
    let read = Arc::new(Schema::new(read));
    let reader = builder.with_batch_size(max_records.min(1_024)).build();
    let mut count = 0_usize;
    for batch in reader {
        let batch = batch.map_err(|_| ExecutionError::Sink)?;
        let batch = match &earlier {
            Some(earlier) => batch
                .project(&earlier.keep)
                .map_err(|_| ExecutionError::Sink)?,
            None => batch,
        };
        let batch = view_columns(parquet_typed(&batch, &held)?, &read, &present)?;
        let batch_bytes = batch.get_array_memory_size();
        meter.charge(batch_bytes)?;
        let fields = batch.schema();
        for row in 0..batch.num_rows() {
            if count.is_multiple_of(256) {
                progress.checkpoint()?;
            }
            if count == max_records {
                return Err(ExecutionError::Budget);
            }
            let mut record = serde_json::Map::new();
            for (column, field) in batch.columns().iter().zip(fields.fields()) {
                record.insert(
                    field.name().clone(),
                    parquet_cell(column.as_ref(), field.data_type(), row)?,
                );
            }
            let mut record = Value::Object(record);
            if let Some(earlier) = &earlier {
                earlier.apply(&mut record)?;
            }
            visit(meter, record)?;
            count += 1;
        }
        meter.release(batch_bytes);
    }
    Ok(())
}

/// The file's columns, each with the type of the view's column when the ORC writer gives that
/// column this type, and with its own otherwise. ORC records no nullability.
fn written_columns<'a>(
    found: &'a SchemaRef,
    view: &SchemaRef,
) -> Result<Vec<Written<'a>>, ExecutionError> {
    found
        .fields()
        .iter()
        .map(|field| {
            let data_type = match view.field_with_name(field.name()) {
                Ok(column)
                    if same_orc_type(field.data_type(), &orc_data_type(column.data_type())?) =>
                {
                    column.data_type().clone()
                }
                _ => field.data_type().clone(),
            };
            Ok(Written {
                name: field.name(),
                data_type: Some(data_type),
                nullable: false,
            })
        })
        .collect()
}

/// The batch widened to every column of `target`: a column the file did not hold is null in every
/// row.
fn view_columns(
    batch: RecordBatch,
    target: &SchemaRef,
    present: &[bool],
) -> Result<RecordBatch, ExecutionError> {
    if present.iter().all(|is_held| *is_held) {
        return Ok(batch);
    }
    let mut held = batch.columns().iter();
    let columns = target
        .fields()
        .iter()
        .zip(present)
        .map(|(field, is_held)| {
            if *is_held {
                held.next().cloned().ok_or(ExecutionError::Sink)
            } else {
                Ok(new_null_array(field.data_type(), batch.num_rows()))
            }
        })
        .collect::<Result<Vec<ArrayRef>, ExecutionError>>()?;
    RecordBatch::try_new(Arc::clone(target), columns).map_err(|_| ExecutionError::Sink)
}

/// The ORC reader gives instants in UTC at microsecond precision, the type the Parquet columns use.
fn same_orc_type(found: &DataType, wanted: &DataType) -> bool {
    match (found, wanted) {
        (
            DataType::Timestamp(TimeUnit::Microsecond, Some(found)),
            DataType::Timestamp(TimeUnit::Microsecond, Some(wanted)),
        ) => found.as_ref() == "UTC" && wanted.as_ref() == "UTC",
        _ => found == wanted,
    }
}

/// The batch with each column of the Parquet type of `target`: decimal and time text is parsed.
fn parquet_typed(batch: &RecordBatch, target: &SchemaRef) -> Result<RecordBatch, ExecutionError> {
    let columns = batch
        .columns()
        .iter()
        .zip(target.fields())
        .map(|(array, field)| parquet_column(array, field.data_type()))
        .collect::<Result<Vec<ArrayRef>, ExecutionError>>()?;
    RecordBatch::try_new(Arc::clone(target), columns).map_err(|_| ExecutionError::Sink)
}

fn parquet_column(array: &ArrayRef, data_type: &DataType) -> Result<ArrayRef, ExecutionError> {
    match data_type {
        DataType::Decimal128(precision, scale) => {
            let scale_digits = u8::try_from(*scale).map_err(|_| ExecutionError::Sink)?;
            let text = downcast::<StringArray>(array.as_ref())?;
            let mut values = Vec::with_capacity(text.len());
            for row in 0..text.len() {
                values.push(if text.is_null(row) {
                    None
                } else {
                    Some(
                        decimal::to_unscaled(text.value(row), *precision, scale_digits)
                            .map_err(|_| ExecutionError::Sink)?,
                    )
                });
            }
            let array = Decimal128Array::from(values)
                .with_precision_and_scale(*precision, *scale)
                .map_err(|_| ExecutionError::Sink)?;
            Ok(Arc::new(array))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let text = downcast::<StringArray>(array.as_ref())?;
            let mut values = Vec::with_capacity(text.len());
            for row in 0..text.len() {
                values.push(if text.is_null(row) {
                    None
                } else {
                    Some(parse_time(text.value(row)).ok_or(ExecutionError::Sink)?)
                });
            }
            Ok(Arc::new(Time64MicrosecondArray::from(values)))
        }
        _ => Ok(array.clone()),
    }
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T, ExecutionError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or(ExecutionError::Sink)
}
