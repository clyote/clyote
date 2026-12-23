//! Apache Avro Object Container File (OCF) decoder for the `files` source family.

use std::collections::BTreeSet;
use std::io::Cursor;

use apache_avro::Reader;
use apache_avro::types::Value as AvroValue;
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use base64::Engine as _;
use clyote_core::execution::NullReason;
use serde_json::Value;

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{
    Cell, Columns, RowSink, TableReader, table_to_batches, table_to_declared_batches,
};

pub(crate) fn decode_avro(
    bytes: Vec<u8>,
    stream: Option<&SchemaRef>,
    budget: DecodeBudget,
) -> Result<(SchemaRef, Vec<RecordBatch>), DecodeError> {
    let table = AvroTable::new(&bytes, budget)?;
    table_to_batches(&table, stream, &BTreeSet::new(), bytes.len(), budget)
}

pub(crate) fn decode_avro_declared(
    bytes: Vec<u8>,
    declared: &Declared,
    budget: DecodeBudget,
) -> Result<Vec<RecordBatch>, DecodeError> {
    let table = AvroTable::new(&bytes, budget)?;
    table_to_declared_batches(&table, declared, bytes.len(), budget)
}

struct AvroTable<'a> {
    bytes: &'a [u8],
}

impl<'a> AvroTable<'a> {
    fn new(bytes: &'a [u8], budget: DecodeBudget) -> Result<Self, DecodeError> {
        if bytes.len() > budget.max_bytes {
            return Err(DecodeError::Budget);
        }
        Ok(Self { bytes })
    }
}

impl TableReader for AvroTable<'_> {
    fn read(&self, columns: &mut Columns<'_>, row: &mut RowSink<'_>) -> Result<(), DecodeError> {
        let reader = Reader::new(Cursor::new(self.bytes)).map_err(|_| DecodeError::Unreadable)?;
        // The writer's fields are columns even when the object holds no record.
        if let apache_avro::Schema::Record(record_schema) = reader.writer_schema() {
            for field in &record_schema.fields {
                columns.named(&field.name)?;
            }
        }
        let mut cells = Vec::new();
        for item in reader {
            let value = item.map_err(|_| DecodeError::Unreadable)?;
            let unheld = non_finite_fields(&value);
            let Value::Object(object) = avro_to_json(value) else {
                return Err(DecodeError::Unreadable);
            };
            columns.object_cells(object, &mut cells)?;
            for name in unheld {
                if let Some(position) = columns.named(&name)? {
                    cells.push((position, Cell::Replaced(NullReason::OutOfRange)));
                }
            }
            row(&cells)?;
        }
        Ok(())
    }
}

/// The fields of a record that hold `NaN` or an infinite number, which JSON cannot: they are read
/// as null.
fn non_finite_fields(record: &AvroValue) -> Vec<String> {
    fn non_finite(value: &AvroValue) -> bool {
        match value {
            AvroValue::Float(number) => !number.is_finite(),
            AvroValue::Double(number) => !number.is_finite(),
            AvroValue::Union(_, inner) => non_finite(inner),
            _ => false,
        }
    }
    match record {
        AvroValue::Record(fields) => fields
            .iter()
            .filter(|(_, value)| non_finite(value))
            .map(|(name, _)| name.clone())
            .collect(),
        _ => Vec::new(),
    }
}

fn avro_to_json(value: AvroValue) -> Value {
    match value {
        AvroValue::Null => Value::Null,
        AvroValue::Boolean(b) => Value::Bool(b),
        AvroValue::Int(i) => Value::Number(i64::from(i).into()),
        AvroValue::Long(l) => Value::Number(l.into()),
        AvroValue::Float(f) => {
            serde_json::Number::from_f64(f64::from(f)).map_or(Value::Null, Value::Number)
        }
        AvroValue::Double(d) => serde_json::Number::from_f64(d).map_or(Value::Null, Value::Number),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(b))
        }
        AvroValue::String(s) | AvroValue::Enum(_, s) => Value::String(s),
        AvroValue::Uuid(u) => Value::String(u.to_string()),
        AvroValue::Date(days) => {
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1);
            epoch
                .and_then(|e| e.checked_add_signed(chrono::Duration::days(i64::from(days))))
                .map_or(Value::Number(i64::from(days).into()), |d| {
                    Value::String(d.format("%Y-%m-%d").to_string())
                })
        }
        AvroValue::TimestampMillis(ms) | AvroValue::LocalTimestampMillis(ms) => {
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
                .map_or(Value::Number(ms.into()), |dt| {
                    Value::String(dt.to_rfc3339())
                })
        }
        AvroValue::TimestampMicros(us) | AvroValue::LocalTimestampMicros(us) => {
            chrono::DateTime::<chrono::Utc>::from_timestamp_micros(us)
                .map_or(Value::Number(us.into()), |dt| {
                    Value::String(dt.to_rfc3339())
                })
        }
        AvroValue::TimestampNanos(ns) | AvroValue::LocalTimestampNanos(ns) => {
            Value::String(chrono::DateTime::<chrono::Utc>::from_timestamp_nanos(ns).to_rfc3339())
        }
        AvroValue::Union(_, inner) => avro_to_json(*inner),
        AvroValue::Array(items) => Value::Array(items.into_iter().map(avro_to_json).collect()),
        AvroValue::Map(entries) => Value::Object(
            entries
                .into_iter()
                .map(|(k, v)| (k, avro_to_json(v)))
                .collect(),
        ),
        AvroValue::Record(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(k, v)| (k, avro_to_json(v)))
                .collect(),
        ),
        other => Value::String(format!("{other:?}")),
    }
}
