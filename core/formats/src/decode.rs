//! Bounded readers for Clyote's staged Avro and Parquet objects.
use super::NoopDeduplicationProgress;
use super::csv_read::{decode_csv_records_with_progress, visit_csv_records};
use super::decimal;
use super::earlier_schema::Earlier;
use super::jsonl_read::{decode_jsonl_records_with_progress, visit_jsonl_records};
use super::retained::RetainedMeter;
use apache_avro::types::Value as AvroValue;
use arrow_array::{
    BooleanArray, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
    Time64MicrosecondArray, TimestampMicrosecondArray,
};
use arrow_schema::DataType;
use clyote_core::execution::retained_value_bytes;
use clyote_core::execution::{DeduplicationProgress, DestinationFormat, ExecutionError};
use clyote_core::mapping::OutputIdentity;
use clyote_core::mapping::value_forms::number_of_double;
use parquet::arrow::ProjectionMask;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// Decode a verified Clyote direct-layout committed object using its captured identity.
///
/// `max_bytes` and `max_records` bound the encoded object and its rows; `memory_limit`
/// bounds the estimated retained object, decoding workspace and schema workspace together.
/// The estimate is not an RSS limit. The caller must verify the object's storage reference,
/// compare its declared row count, and bound any data retained across calls.
///
/// An object written under an earlier schema of the view reads under this one: a column the view
/// no longer has is left out, an optional column the object lacks is null, and a column the drift
/// policy widened is given in the new type. Unsupported schema identities or physical layouts
/// return `ExecutionError::Unsupported`.
#[allow(clippy::too_many_arguments)]
pub fn decode_committed_records(
    format: DestinationFormat,
    bytes: &[u8],
    schema_document: &Value,
    identity: &OutputIdentity,
    max_bytes: usize,
    max_records: usize,
    memory_limit: usize,
) -> Result<Vec<Value>, ExecutionError> {
    if bytes.len() > max_bytes || max_records == 0 {
        return Err(ExecutionError::Budget);
    }
    // Account for the input document and mapper/schema copies while the object is decoded.
    let schema_workspace = retained_value_bytes(schema_document)
        .checked_mul(3)
        .ok_or(ExecutionError::Budget)?;
    let object_budget = memory_limit
        .checked_sub(schema_workspace)
        .ok_or(ExecutionError::Budget)?;
    let mapper = crate::repartition::reading_mapper(schema_document, identity, format)?;
    let (records, _) = decode_committed_object(
        bytes,
        mapper.format_schema(),
        format,
        max_bytes,
        max_records,
        object_budget,
        &mut NoopDeduplicationProgress,
    )?;
    Ok(records)
}

/// Stream-decode a verified Clyote direct-layout committed object one batch at a time without
/// accumulating all decoded JSON rows in memory across batches.
#[allow(clippy::too_many_arguments)]
pub fn decode_committed_records_batched<F>(
    format: DestinationFormat,
    bytes: &[u8],
    schema_document: &Value,
    identity: &OutputIdentity,
    max_bytes: usize,
    max_records: usize,
    memory_limit: usize,
    batch_size: usize,
    mut on_batch: F,
) -> Result<(), ExecutionError>
where
    F: FnMut(&[Value]) -> Result<(), ExecutionError>,
{
    if bytes.len() > max_bytes || max_records == 0 {
        return Err(ExecutionError::Budget);
    }
    let schema_workspace = retained_value_bytes(schema_document)
        .checked_mul(3)
        .ok_or(ExecutionError::Budget)?;
    let object_budget = memory_limit
        .checked_sub(schema_workspace)
        .ok_or(ExecutionError::Budget)?;
    let mapper = crate::repartition::reading_mapper(schema_document, identity, format)?;
    let schema = mapper.format_schema();
    let progress = &mut NoopDeduplicationProgress;

    let mut header_meter = RetainedMeter::new(object_budget);
    header_meter.charge(bytes.len())?;
    let batch_cap = batch_size.max(1);
    let mut batch: Vec<Value> = Vec::with_capacity(batch_cap.min(1024));
    let mut batch_bytes: usize = 0;

    match format {
        DestinationFormat::Avro => {
            let physical = super::avro_writer_schema(schema)?;
            let (block, writer) = super::repartition_bounds::avro(
                bytes,
                &physical,
                max_records,
                object_budget.saturating_sub(header_meter.used()),
                progress,
            )?;
            header_meter.charge(block)?;
            if let Some(writer) = writer {
                Earlier::of_avro(&writer, &super::parquet_columns(schema)?.schema)?;
            }
            let per_batch_limit = object_budget.saturating_sub(header_meter.used());
            visit_avro_records(
                bytes,
                Some(schema),
                max_bytes,
                max_records,
                progress,
                &mut |record| {
                    let row_bytes = retained_value_bytes(&record);
                    if batch_bytes.saturating_add(row_bytes) > per_batch_limit {
                        return Err(ExecutionError::Budget);
                    }
                    batch_bytes = batch_bytes.saturating_add(row_bytes);
                    batch.push(record);
                    if batch.len() >= batch_cap {
                        on_batch(&batch)?;
                        batch.clear();
                        batch_bytes = 0;
                    }
                    Ok(())
                },
            )?;
        }
        DestinationFormat::Orc => {
            header_meter.charge(bytes.len())?;
            let per_batch_limit = object_budget.saturating_sub(header_meter.used());
            let mut arrow_meter = RetainedMeter::new(per_batch_limit);
            super::orc_read::visit_orc_records(
                bytes,
                schema,
                max_bytes,
                max_records,
                progress,
                &mut arrow_meter,
                &mut |_, record| {
                    let row_bytes = retained_value_bytes(&record);
                    if batch_bytes.saturating_add(row_bytes) > per_batch_limit {
                        return Err(ExecutionError::Budget);
                    }
                    batch_bytes = batch_bytes.saturating_add(row_bytes);
                    batch.push(record);
                    if batch.len() >= batch_cap {
                        on_batch(&batch)?;
                        batch.clear();
                        batch_bytes = 0;
                    }
                    Ok(())
                },
            )?;
        }
        DestinationFormat::Csv => {
            let columns = super::parquet_columns(schema)?;
            let per_batch_limit = object_budget.saturating_sub(header_meter.used());
            visit_csv_records(
                bytes,
                &columns,
                max_bytes,
                max_records,
                progress,
                &mut |record| {
                    let row_bytes = retained_value_bytes(&record);
                    if batch_bytes.saturating_add(row_bytes) > per_batch_limit {
                        return Err(ExecutionError::Budget);
                    }
                    batch_bytes = batch_bytes.saturating_add(row_bytes);
                    batch.push(record);
                    if batch.len() >= batch_cap {
                        on_batch(&batch)?;
                        batch.clear();
                        batch_bytes = 0;
                    }
                    Ok(())
                },
            )?;
        }
        DestinationFormat::Jsonl => {
            let columns = super::parquet_columns(schema)?;
            let per_batch_limit = object_budget.saturating_sub(header_meter.used());
            visit_jsonl_records(
                bytes,
                &columns,
                max_bytes,
                max_records,
                progress,
                &mut |record| {
                    let row_bytes = retained_value_bytes(&record);
                    if batch_bytes.saturating_add(row_bytes) > per_batch_limit {
                        return Err(ExecutionError::Budget);
                    }
                    batch_bytes = batch_bytes.saturating_add(row_bytes);
                    batch.push(record);
                    if batch.len() >= batch_cap {
                        on_batch(&batch)?;
                        batch.clear();
                        batch_bytes = 0;
                    }
                    Ok(())
                },
            )?;
        }
        DestinationFormat::Parquet => {
            header_meter.charge(bytes.len())?;
            let footer = super::repartition_bounds::parquet_footer(
                bytes,
                object_budget.saturating_sub(header_meter.used()),
                progress,
            )?;
            header_meter.charge(footer)?;
            let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                bytes::Bytes::copy_from_slice(bytes),
            )
            .map_err(|_| ExecutionError::Sink)?;
            // Refused before any page is read, when no rule reads this object under the view.
            Earlier::of_parquet(builder.schema(), &super::parquet_columns(schema)?.schema)?;
            let pages = super::repartition_bounds::parquet(
                bytes,
                builder.metadata(),
                max_records,
                object_budget.saturating_sub(header_meter.used()),
                progress,
            )?;
            header_meter.charge(pages)?;
            drop(builder);
            let per_batch_limit = object_budget.saturating_sub(header_meter.used());
            let mut visit_meter = RetainedMeter::new(object_budget);
            visit_meter.charge(header_meter.used())?;
            visit_parquet_records(
                bytes,
                Some(schema),
                max_bytes,
                max_records,
                progress,
                &mut visit_meter,
                &mut |_, record| {
                    let row_bytes = retained_value_bytes(&record);
                    if batch_bytes.saturating_add(row_bytes) > per_batch_limit {
                        return Err(ExecutionError::Budget);
                    }
                    batch_bytes = batch_bytes.saturating_add(row_bytes);
                    batch.push(record);
                    if batch.len() >= batch_cap {
                        on_batch(&batch)?;
                        batch.clear();
                        batch_bytes = 0;
                    }
                    Ok(())
                },
            )?;
        }
    }

    if !batch.is_empty() {
        on_batch(&batch)?;
    }
    Ok(())
}

/// Decode a verified Clyote direct-layout committed object into Arrow batches of at most
/// `batch_rows` rows, handing each to `on_batch` as it is decoded, and return the rows decoded.
///
/// Every batch has the schema [`committed_records_batch`] gives for `schema_document` and
/// `identity`. A Parquet object is read column by column, with no JSON row in between; an Avro
/// object is decoded to rows one batch at a time and typed. The checks and the budgets are those
/// of [`decode_committed_records_batched`]. Memory is the object and one batch, whatever the
/// number of rows. The object is taken by value, so the Parquet reader reads it where it is.
#[allow(clippy::too_many_arguments)]
pub fn decode_committed_batches<F>(
    format: DestinationFormat,
    bytes: Vec<u8>,
    schema_document: &Value,
    identity: &OutputIdentity,
    max_bytes: usize,
    max_records: usize,
    memory_limit: usize,
    batch_rows: usize,
    mut on_batch: F,
) -> Result<u64, ExecutionError>
where
    F: FnMut(&arrow_array::RecordBatch) -> Result<(), ExecutionError>,
{
    if format != DestinationFormat::Parquet {
        return batches_of_rows(
            format,
            &bytes,
            schema_document,
            identity,
            max_bytes,
            max_records,
            memory_limit,
            batch_rows,
            on_batch,
        );
    }
    if bytes.len() > max_bytes || max_records == 0 {
        return Err(ExecutionError::Budget);
    }
    let schema_workspace = retained_value_bytes(schema_document)
        .checked_mul(3)
        .ok_or(ExecutionError::Budget)?;
    let object_budget = memory_limit
        .checked_sub(schema_workspace)
        .ok_or(ExecutionError::Budget)?;
    let mapper = crate::repartition::reading_mapper(schema_document, identity, format)?;
    let expected = super::parquet_columns(mapper.format_schema())?.schema;
    let progress = &mut NoopDeduplicationProgress;
    let mut meter = RetainedMeter::new(object_budget);
    // Charged twice, as the JSON decode charges the object and its copy: the same objects fit.
    meter.charge(bytes.len())?;
    meter.charge(bytes.len())?;
    let bytes = bytes::Bytes::from(bytes);
    let footer = super::repartition_bounds::parquet_footer(
        &bytes,
        object_budget.saturating_sub(meter.used()),
        progress,
    )?;
    meter.charge(footer)?;
    let builder =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .map_err(|_| ExecutionError::Sink)?;
    let earlier = Earlier::of_parquet(builder.schema(), &expected)?;
    // A widened column is converted row by row.
    if earlier.as_ref().is_some_and(Earlier::widens) {
        drop(builder);
        return batches_of_rows(
            format,
            &bytes,
            schema_document,
            identity,
            max_bytes,
            max_records,
            memory_limit,
            batch_rows,
            on_batch,
        );
    }
    let pages = super::repartition_bounds::parquet(
        &bytes,
        builder.metadata(),
        max_records,
        object_budget.saturating_sub(meter.used()),
        progress,
    )?;
    meter.charge(pages)?;
    // Only the columns the view has are read.
    let builder = match &earlier {
        Some(earlier) => {
            let columns = ProjectionMask::roots(builder.parquet_schema(), earlier.keep.clone());
            builder.with_projection(columns)
        }
        None => builder,
    };
    let reader = builder
        .with_batch_size(batch_rows.clamp(1, max_records))
        .build()
        .map_err(|_| ExecutionError::Sink)?;
    let mut rows = 0_u64;
    for batch in reader {
        let batch = batch.map_err(|_| ExecutionError::Sink)?;
        rows += batch.num_rows() as u64;
        if rows > max_records as u64 {
            return Err(ExecutionError::Budget);
        }
        let columns = match &earlier {
            Some(_) => view_columns(&batch, &expected)?,
            None => batch.columns().to_vec(),
        };
        // The file's own schema carries per-file metadata; the batch takes the view's schema.
        let batch = arrow_array::RecordBatch::try_new(expected.clone(), columns)
            .map_err(|_| ExecutionError::Unsupported)?;
        let batch_bytes = batch.get_array_memory_size();
        meter.charge(batch_bytes)?;
        on_batch(&batch)?;
        meter.release(batch_bytes);
    }
    Ok(rows)
}

/// [`decode_committed_batches`] through the rows: each batch of decoded rows is typed.
#[allow(clippy::too_many_arguments)]
fn batches_of_rows<F>(
    format: DestinationFormat,
    bytes: &[u8],
    schema_document: &Value,
    identity: &OutputIdentity,
    max_bytes: usize,
    max_records: usize,
    memory_limit: usize,
    batch_rows: usize,
    mut on_batch: F,
) -> Result<u64, ExecutionError>
where
    F: FnMut(&arrow_array::RecordBatch) -> Result<(), ExecutionError>,
{
    let mapper = crate::repartition::reading_mapper(schema_document, identity, format)?;
    let mut rows = 0_u64;
    decode_committed_records_batched(
        format,
        bytes,
        schema_document,
        identity,
        max_bytes,
        max_records,
        memory_limit,
        batch_rows,
        |records| {
            rows += records.len() as u64;
            on_batch(&crate::parquet_encoding::physical_records_batch(
                mapper.format_schema(),
                records,
            )?)
        },
    )?;
    Ok(rows)
}

/// The columns of `view` from a batch of the columns an earlier object holds of them: one the
/// object does not hold is null in every row.
fn view_columns(
    batch: &arrow_array::RecordBatch,
    view: &arrow_schema::SchemaRef,
) -> Result<Vec<arrow_array::ArrayRef>, ExecutionError> {
    view.fields()
        .iter()
        .map(|field| match batch.column_by_name(field.name()) {
            Some(column) => Ok(column.clone()),
            None if field.is_nullable() => Ok(arrow_array::new_null_array(
                field.data_type(),
                batch.num_rows(),
            )),
            None => Err(ExecutionError::Sink),
        })
        .collect()
}

/// Arrow columns for rows that [`decode_committed_records`] returned for `schema_document` and
/// `identity`: the typed batch a SQL stage reads, one column per physical column of the view.
/// The document is verified against the identity first, as the decode does.
pub fn committed_records_batch(
    format: DestinationFormat,
    schema_document: &Value,
    identity: &OutputIdentity,
    records: &[Value],
) -> Result<arrow_array::RecordBatch, ExecutionError> {
    let mapper = crate::repartition::reading_mapper(schema_document, identity, format)?;
    crate::parquet_encoding::physical_records_batch(mapper.format_schema(), records)
}

/// Verify and decode one committed physical object under the caller's retained-buffer
/// budget. The returned meter remains live while the caller processes the decoded rows.
pub(crate) fn decode_committed_object(
    bytes: &[u8],
    schema: &Value,
    format: DestinationFormat,
    max_bytes: usize,
    max_records: usize,
    memory_limit: usize,
    progress: &mut dyn DeduplicationProgress,
) -> Result<(Vec<Value>, RetainedMeter), ExecutionError> {
    progress.checkpoint()?;
    if bytes.len() > max_bytes {
        return Err(ExecutionError::Budget);
    }
    let mut meter = RetainedMeter::new(memory_limit);
    meter.charge(bytes.len())?;
    let records = match format {
        DestinationFormat::Orc => super::orc_read::decode_orc_records_with_progress(
            bytes,
            schema,
            max_bytes,
            max_records,
            progress,
            &mut meter,
        )?,
        DestinationFormat::Csv => decode_csv_records_with_progress(
            bytes,
            schema,
            max_bytes,
            max_records,
            progress,
            &mut meter,
        )?,
        DestinationFormat::Jsonl => decode_jsonl_records_with_progress(
            bytes,
            schema,
            max_bytes,
            max_records,
            progress,
            &mut meter,
        )?,
        DestinationFormat::Avro => {
            let physical = super::avro_writer_schema(schema)?;
            let (block, writer) = super::repartition_bounds::avro(
                bytes,
                &physical,
                max_records,
                memory_limit.saturating_sub(meter.used()),
                progress,
            )?;
            meter.charge(block)?;
            if let Some(writer) = writer {
                Earlier::of_avro(&writer, &super::parquet_columns(schema)?.schema)?;
            }
            decode_avro_records_with_progress(
                bytes,
                Some(schema),
                max_bytes,
                max_records,
                progress,
                &mut meter,
            )?
        }
        DestinationFormat::Parquet => {
            meter.charge(bytes.len())?;
            let footer = super::repartition_bounds::parquet_footer(
                bytes,
                memory_limit.saturating_sub(meter.used()),
                progress,
            )?;
            meter.charge(footer)?;
            let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                bytes::Bytes::copy_from_slice(bytes),
            )
            .map_err(|_| ExecutionError::Sink)?;
            Earlier::of_parquet(builder.schema(), &super::parquet_columns(schema)?.schema)?;
            let pages = super::repartition_bounds::parquet(
                bytes,
                builder.metadata(),
                max_records,
                memory_limit.saturating_sub(meter.used()),
                progress,
            )?;
            meter.charge(pages)?;
            drop(builder);
            decode_parquet_records_with_progress(
                bytes,
                Some(schema),
                max_bytes,
                max_records,
                progress,
                &mut meter,
            )?
        }
    };
    Ok((records, meter))
}

pub fn decode_avro_records(
    bytes: &[u8],
    max_bytes: usize,
    max_records: usize,
) -> Result<Vec<Value>, ExecutionError> {
    decode_avro_records_with_progress(
        bytes,
        None,
        max_bytes,
        max_records,
        &mut NoopDeduplicationProgress,
        &mut RetainedMeter::unbounded(),
    )
}

/// Each decoded record is charged to `meter` before it is kept, so a view too large for the
/// meter's limit fails at the record that crosses it, not after the whole object is decoded.
/// With `view`, the schema of a view, the rows of an earlier object are read as the view's.
pub(crate) fn decode_avro_records_with_progress(
    bytes: &[u8],
    view: Option<&Value>,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
) -> Result<Vec<Value>, ExecutionError> {
    let mut records = Vec::new();
    visit_avro_records(
        bytes,
        view,
        max_bytes,
        max_records,
        progress,
        &mut |record| {
            meter.charge(retained_value_bytes(&record))?;
            records.push(record);
            Ok(())
        },
    )?;
    Ok(records)
}

/// Decode one Avro object, handing each record to `visit` in object order instead of keeping it.
///
/// With `view`, the schema of a view, an object of an earlier schema of the view is read as
/// [`Earlier`] says. An object no rule reads under it is given as it was written, so a caller that
/// must refuse one asks `Earlier` first.
pub(crate) fn visit_avro_records(
    bytes: &[u8],
    view: Option<&Value>,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    visit: &mut dyn FnMut(Value) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    if bytes.len() > max_bytes || max_records == 0 {
        return Err(ExecutionError::Budget);
    }
    let reader = apache_avro::Reader::new(bytes).map_err(|_| ExecutionError::Sink)?;
    let scales = decimal_scales(reader.writer_schema());
    let earlier = match view {
        Some(schema) if reader.writer_schema() != &super::avro_writer_schema(schema)? => {
            let columns = super::parquet_columns(schema)?.schema;
            Earlier::of_avro(reader.writer_schema(), &columns)
                .ok()
                .flatten()
        }
        _ => None,
    };
    for (count, value) in reader.enumerate() {
        if count.is_multiple_of(256) {
            progress.checkpoint()?;
        }
        if count == max_records {
            return Err(ExecutionError::Budget);
        }
        let value = value.map_err(|_| ExecutionError::Sink)?;
        let mut record = avro_record_to_json(value, &scales)?;
        if let Some(earlier) = &earlier {
            earlier.apply(&mut record)?;
        }
        visit(record)?;
    }
    Ok(())
}

/// Decode one Clyote CSV output object into mapped output records. A CSV object carries no schema,
/// so `schema` is the stream's format schema (the mapper's), whose columns the header must name.
/// The record cap also bounds the number of rows.
pub fn decode_csv_records(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
) -> Result<Vec<Value>, ExecutionError> {
    decode_csv_records_with_progress(
        bytes,
        schema,
        max_bytes,
        max_records,
        &mut NoopDeduplicationProgress,
        &mut RetainedMeter::unbounded(),
    )
}

/// Decode one Clyote JSON Lines output object into mapped output records. A JSON Lines object
/// carries no types, so `schema` is the stream's format schema (the mapper's), whose columns the
/// keys of every line must name. The record cap also bounds the number of lines.
pub fn decode_jsonl_records(
    bytes: &[u8],
    schema: &Value,
    max_bytes: usize,
    max_records: usize,
) -> Result<Vec<Value>, ExecutionError> {
    decode_jsonl_records_with_progress(
        bytes,
        schema,
        max_bytes,
        max_records,
        &mut NoopDeduplicationProgress,
        &mut RetainedMeter::unbounded(),
    )
}

/// Decode one Clyote Parquet output object into mapped output records.
/// The record cap also bounds the total number of decoded Arrow rows.
pub fn decode_parquet_records(
    bytes: &[u8],
    max_bytes: usize,
    max_records: usize,
) -> Result<Vec<Value>, ExecutionError> {
    decode_parquet_records_with_progress(
        bytes,
        None,
        max_bytes,
        max_records,
        &mut NoopDeduplicationProgress,
        &mut RetainedMeter::unbounded(),
    )
}

pub(crate) fn decode_parquet_records_with_progress(
    bytes: &[u8],
    view: Option<&Value>,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
) -> Result<Vec<Value>, ExecutionError> {
    let mut records = Vec::new();
    visit_parquet_records(
        bytes,
        view,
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

/// Decode one Parquet object, handing each record to `visit` in object order instead of keeping
/// it. Each decoded Arrow batch is charged to `meter` while its rows are visited. `view` is as for
/// [`visit_avro_records`]; of an earlier object only the columns the view has are read.
pub(crate) fn visit_parquet_records(
    bytes: &[u8],
    view: Option<&Value>,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
    visit: &mut dyn FnMut(&mut RetainedMeter, Value) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    let bytes = bytes::Bytes::copy_from_slice(bytes);
    visit_shared_parquet_records(bytes, view, max_bytes, max_records, progress, meter, visit)
}

/// [`visit_parquet_records`] of a buffer the reader shares with the caller instead of copying.
pub(crate) fn visit_shared_parquet_records(
    bytes: bytes::Bytes,
    view: Option<&Value>,
    max_bytes: usize,
    max_records: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
    visit: &mut dyn FnMut(&mut RetainedMeter, Value) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    if bytes.len() > max_bytes || max_records == 0 {
        return Err(ExecutionError::Budget);
    }
    let mut builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)
        .map_err(|_| ExecutionError::Sink)?
        .with_batch_size(max_records.min(1_024));
    let earlier = match view {
        Some(schema) => {
            let columns = super::parquet_columns(schema)?.schema;
            Earlier::of_parquet(builder.schema(), &columns)
                .ok()
                .flatten()
        }
        None => None,
    };
    if let Some(earlier) = &earlier {
        let columns = ProjectionMask::roots(builder.parquet_schema(), earlier.keep.clone());
        builder = builder.with_projection(columns);
    }
    let reader = builder.build().map_err(|_| ExecutionError::Sink)?;
    let mut count = 0_usize;
    for batch in reader {
        let batch = batch.map_err(|_| ExecutionError::Sink)?;
        let batch_bytes = batch.get_array_memory_size();
        meter.charge(batch_bytes)?;
        let schema = batch.schema();
        for row in 0..batch.num_rows() {
            if count.is_multiple_of(256) {
                progress.checkpoint()?;
            }
            if count == max_records {
                return Err(ExecutionError::Budget);
            }
            let mut record = serde_json::Map::new();
            for (column, field) in batch.columns().iter().zip(schema.fields()) {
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

/// The scale of each decimal field of the writer's record, by field name. The Avro value does not
/// carry its scale, so the writer schema supplies it.
fn decimal_scales(schema: &apache_avro::Schema) -> BTreeMap<String, u8> {
    let apache_avro::Schema::Record(record) = schema else {
        return BTreeMap::new();
    };
    record
        .fields
        .iter()
        .filter_map(|field| decimal_scale(&field.schema).map(|scale| (field.name.clone(), scale)))
        .collect()
}

fn decimal_scale(schema: &apache_avro::Schema) -> Option<u8> {
    match schema {
        apache_avro::Schema::Decimal(decimal) => u8::try_from(decimal.scale).ok(),
        apache_avro::Schema::Union(union) => union.variants().iter().find_map(decimal_scale),
        _ => None,
    }
}

fn avro_record_to_json(
    value: AvroValue,
    scales: &BTreeMap<String, u8>,
) -> Result<Value, ExecutionError> {
    let AvroValue::Record(fields) = value else {
        return Err(ExecutionError::Sink);
    };
    fields
        .into_iter()
        .map(|(name, value)| {
            let value = match scales.get(&name) {
                Some(scale) => avro_decimal_to_json(value, *scale)?,
                None => avro_value_to_json(value)?,
            };
            Ok((name, value))
        })
        .collect::<Result<serde_json::Map<_, _>, _>>()
        .map(Value::Object)
}

/// A decimal field's value as the JSON number of its exact canonical text.
fn avro_decimal_to_json(value: AvroValue, scale: u8) -> Result<Value, ExecutionError> {
    match value {
        AvroValue::Null => Ok(Value::Null),
        AvroValue::Union(_, value) => avro_decimal_to_json(*value, scale),
        AvroValue::Decimal(decimal_value) => {
            let bytes = Vec::<u8>::try_from(decimal_value).map_err(|_| ExecutionError::Sink)?;
            let unscaled = decimal::from_twos_complement(&bytes).ok_or(ExecutionError::Sink)?;
            number_from_text(&decimal::to_text(unscaled, scale))
        }
        _ => Err(ExecutionError::Sink),
    }
}

/// A JSON number from its text; the arbitrary-precision number keeps every digit.
pub(crate) fn number_from_text(text: &str) -> Result<Value, ExecutionError> {
    serde_json::from_str::<Value>(text).map_err(|_| ExecutionError::Sink)
}

fn avro_value_to_json(value: AvroValue) -> Result<Value, ExecutionError> {
    use apache_avro::types::Value as Avro;
    match value {
        Avro::Null => Ok(Value::Null),
        Avro::Boolean(value) => Ok(Value::Bool(value)),
        Avro::Int(value) => Ok(json!(value)),
        Avro::Long(value) => Ok(json!(value)),
        Avro::Float(value) => number_of_double(f64::from(value))
            .map(Value::Number)
            .ok_or(ExecutionError::Sink),
        Avro::Double(value) => number_of_double(value)
            .map(Value::Number)
            .ok_or(ExecutionError::Sink),
        Avro::String(value) => Ok(Value::String(value)),
        Avro::Date(days) => date_from_days(days)
            .map(|date| Value::String(date.format("%Y-%m-%d").to_string()))
            .ok_or(ExecutionError::Sink),
        Avro::TimeMicros(micros) => time_from_micros(micros)
            .map(|time| Value::String(time.to_string()))
            .ok_or(ExecutionError::Sink),
        Avro::TimestampMicros(micros) => chrono::DateTime::from_timestamp_micros(micros)
            .map(|timestamp| {
                Value::String(timestamp.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
            })
            .ok_or(ExecutionError::Sink),
        Avro::Union(_, value) => avro_value_to_json(*value),
        Avro::Array(values) => values
            .into_iter()
            .map(avro_value_to_json)
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        Avro::Map(values) => values
            .into_iter()
            .map(|(key, value)| Ok((key, avro_value_to_json(value)?)))
            .collect::<Result<serde_json::Map<_, _>, _>>()
            .map(Value::Object),
        _ => Err(ExecutionError::Sink),
    }
}

/// Each row of `batch` as the record `export` reads from a Parquet part.
pub fn batch_records(batch: &RecordBatch) -> Result<Vec<Value>, ExecutionError> {
    let schema = batch.schema();
    (0..batch.num_rows())
        .map(|row| {
            let mut record = serde_json::Map::new();
            for (column, field) in batch.columns().iter().zip(schema.fields()) {
                record.insert(
                    field.name().clone(),
                    parquet_cell(column.as_ref(), field.data_type(), row)?,
                );
            }
            Ok(Value::Object(record))
        })
        .collect()
}

pub(super) fn parquet_cell(
    array: &dyn arrow_array::Array,
    data_type: &DataType,
    row: usize,
) -> Result<Value, ExecutionError> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    match data_type {
        DataType::Boolean => Ok(Value::Bool(
            array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or(ExecutionError::Sink)?
                .value(row),
        )),
        DataType::Int64 => Ok(json!(
            array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or(ExecutionError::Sink)?
                .value(row)
        )),
        DataType::Float64 => number_of_double(
            array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or(ExecutionError::Sink)?
                .value(row),
        )
        .map(Value::Number)
        .ok_or(ExecutionError::Sink),
        DataType::Decimal128(_, scale) => {
            let unscaled = array
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .ok_or(ExecutionError::Sink)?
                .value(row);
            let scale = u8::try_from(*scale).map_err(|_| ExecutionError::Sink)?;
            number_from_text(&decimal::to_text(unscaled, scale))
        }
        DataType::Utf8 => Ok(Value::String(
            array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or(ExecutionError::Sink)?
                .value(row)
                .to_owned(),
        )),
        DataType::Date32 => date_from_days(
            array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or(ExecutionError::Sink)?
                .value(row),
        )
        .map(|date| Value::String(date.format("%Y-%m-%d").to_string()))
        .ok_or(ExecutionError::Sink),
        DataType::Time64(arrow_schema::TimeUnit::Microsecond) => time_from_micros(
            array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .ok_or(ExecutionError::Sink)?
                .value(row),
        )
        .map(|time| Value::String(time.to_string()))
        .ok_or(ExecutionError::Sink),
        DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some(_)) => {
            let micros = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or(ExecutionError::Sink)?
                .value(row);
            chrono::DateTime::from_timestamp_micros(micros)
                .map(|timestamp| {
                    Value::String(timestamp.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
                })
                .ok_or(ExecutionError::Sink)
        }
        _ => Err(ExecutionError::Sink),
    }
}

pub(crate) fn date_from_days(days: i32) -> Option<chrono::NaiveDate> {
    chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?
        .checked_add_signed(chrono::Duration::days(i64::from(days)))
}

pub(crate) fn time_from_micros(micros: i64) -> Option<chrono::NaiveTime> {
    if !(0..86_400_000_000).contains(&micros) {
        return None;
    }
    let seconds = u32::try_from(micros / 1_000_000).ok()?;
    let nanoseconds = u32::try_from((micros % 1_000_000) * 1_000).ok()?;
    chrono::NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanoseconds)
}

#[cfg(test)]
#[path = "../tests/unit/decode/physical_column_tests.rs"]
mod physical_column_tests;

#[cfg(test)]
#[path = "../tests/unit/decode/earlier_schema_tests.rs"]
mod earlier_schema_tests;
