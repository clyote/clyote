//! Apache Avro Object Container File (OCF) decoder for the `files` source family.

use std::collections::BTreeSet;
use std::io::Cursor;

use apache_avro::schema::{
    ArraySchema, DecimalSchema, MapSchema, NamesRef, RecordSchema, ResolvedSchema,
};
use apache_avro::types::Value as AvroValue;
use apache_avro::{Reader, Schema as AvroSchema};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use base64::Engine as _;
use clyote_core::execution::NullReason;
use clyote_core::mapping::value_forms::number_of_double;
use serde_json::{Map, Value};

use crate::columns::Declared;
use crate::decode::{DecodeBudget, DecodeError};
use crate::decode_tabular::{
    Cell, Columns, RowSink, TableReader, table_to_batches, table_to_declared_batches,
};

/// What a value of a kind with no arm here is refused as.
const NOT_READ: &str = "an Avro type that is not read";
/// The most digits of a decimal, and the largest scale.
const DECIMAL_DIGITS: u8 = 38;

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
        if let AvroSchema::Record(record_schema) = reader.writer_schema() {
            for field in &record_schema.fields {
                columns.named(&field.name)?;
            }
        }
        // The schema is walked beside each value: a decimal does not hold its own scale.
        let writer = reader.writer_schema().clone();
        let resolved = ResolvedSchema::new(&writer).map_err(|_| DecodeError::Unreadable)?;
        let names = resolved.get_names();
        let mut cells = Vec::new();
        for item in reader {
            let value = item.map_err(|_| DecodeError::Unreadable)?;
            let unheld = non_finite_fields(&value);
            let (fields, record) =
                top_record(value, &writer, names).ok_or(DecodeError::Unreadable)?;
            let namespace = record.name.fully_qualified_name(None);
            let mut object = Map::new();
            for ((name, value), field) in fields.into_iter().zip(&record.fields) {
                // A column the stream does not declare is not converted, so it cannot stop it.
                if columns.named(&name)?.is_none() {
                    continue;
                }
                let value = avro_to_json(value, &field.schema, names, namespace.namespace())
                    .map_err(|what| DecodeError::Damaged(format!("column {name} holds {what}")))?;
                object.insert(name, value);
            }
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

/// The fields of one row and the record schema they were written under.
fn top_record<'s>(
    value: AvroValue,
    schema: &'s AvroSchema,
    names: &NamesRef<'s>,
) -> Option<(Vec<(String, AvroValue)>, &'s RecordSchema)> {
    match (value, schema) {
        (AvroValue::Union(index, value), AvroSchema::Union(union)) => {
            let variant = union.variants().get(usize::try_from(index).ok()?)?;
            top_record(*value, variant, names)
        }
        (value, AvroSchema::Ref { name }) => {
            let found = names.get(&*name.fully_qualified_name(None)).copied()?;
            top_record(value, found, names)
        }
        (AvroValue::Record(fields), AvroSchema::Record(record)) => Some((fields, record)),
        _ => None,
    }
}

/// `value` as JSON, `schema` being the writer's for it and `namespace` the one that encloses it.
/// The error says what the value holds that is not read.
fn avro_to_json(
    value: AvroValue,
    schema: &AvroSchema,
    names: &NamesRef<'_>,
    namespace: Option<&str>,
) -> Result<Value, &'static str> {
    if let AvroSchema::Ref { name } = schema {
        let name = name.fully_qualified_name(namespace);
        let found = names.get(&*name).ok_or(NOT_READ)?;
        return avro_to_json(value, found, names, name.namespace());
    }
    Ok(match (value, schema) {
        (AvroValue::Null, _) => Value::Null,
        (AvroValue::Boolean(b), _) => Value::Bool(b),
        (AvroValue::Int(i), _) => Value::Number(i64::from(i).into()),
        (AvroValue::Long(l), _) => Value::Number(l.into()),
        (AvroValue::Float(f), _) => {
            number_of_double(f64::from(f)).map_or(Value::Null, Value::Number)
        }
        (AvroValue::Double(d), _) => number_of_double(d).map_or(Value::Null, Value::Number),
        (AvroValue::Bytes(b) | AvroValue::Fixed(_, b), _) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(b))
        }
        (AvroValue::String(s) | AvroValue::Enum(_, s), _) => Value::String(s),
        (AvroValue::Uuid(u), _) => Value::String(u.to_string()),
        (AvroValue::Date(days), _) => {
            let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1);
            epoch
                .and_then(|e| e.checked_add_signed(chrono::Duration::days(i64::from(days))))
                .map_or(Value::Number(i64::from(days).into()), |d| {
                    Value::String(d.format("%Y-%m-%d").to_string())
                })
        }
        (AvroValue::TimestampMillis(ms) | AvroValue::LocalTimestampMillis(ms), _) => {
            chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
                .map_or(Value::Number(ms.into()), |dt| {
                    Value::String(dt.to_rfc3339())
                })
        }
        (AvroValue::TimestampMicros(us) | AvroValue::LocalTimestampMicros(us), _) => {
            chrono::DateTime::<chrono::Utc>::from_timestamp_micros(us)
                .map_or(Value::Number(us.into()), |dt| {
                    Value::String(dt.to_rfc3339())
                })
        }
        (AvroValue::TimestampNanos(ns) | AvroValue::LocalTimestampNanos(ns), _) => {
            Value::String(chrono::DateTime::<chrono::Utc>::from_timestamp_nanos(ns).to_rfc3339())
        }
        (AvroValue::TimeMillis(ms), _) => time_text(i64::from(ms).saturating_mul(1_000))?,
        (AvroValue::TimeMicros(us), _) => time_text(us)?,
        (AvroValue::Duration(duration), _) => Value::String(duration_text(duration)),
        (AvroValue::BigDecimal(decimal), _) => Value::String(decimal.to_string()),
        (AvroValue::Decimal(decimal), AvroSchema::Decimal(DecimalSchema { scale, .. })) => {
            let bytes = Vec::<u8>::try_from(decimal).map_err(|_| NOT_READ)?;
            Value::String(decimal_text(&bytes, *scale)?)
        }
        (AvroValue::Union(index, inner), AvroSchema::Union(union)) => {
            let variant = usize::try_from(index)
                .ok()
                .and_then(|index| union.variants().get(index))
                .ok_or(NOT_READ)?;
            avro_to_json(*inner, variant, names, namespace)?
        }
        (AvroValue::Array(items), AvroSchema::Array(ArraySchema { items: item, .. })) => {
            Value::Array(
                items
                    .into_iter()
                    .map(|value| avro_to_json(value, item, names, namespace))
                    .collect::<Result<_, _>>()?,
            )
        }
        (AvroValue::Map(entries), AvroSchema::Map(MapSchema { types, .. })) => Value::Object(
            entries
                .into_iter()
                .map(|(k, v)| avro_to_json(v, types, names, namespace).map(|v| (k, v)))
                .collect::<Result<_, &'static str>>()?,
        ),
        (AvroValue::Record(fields), AvroSchema::Record(record)) => {
            let name = record.name.fully_qualified_name(namespace);
            Value::Object(
                fields
                    .into_iter()
                    .zip(&record.fields)
                    .map(|((k, v), field)| {
                        avro_to_json(v, &field.schema, names, name.namespace()).map(|v| (k, v))
                    })
                    .collect::<Result<_, &'static str>>()?,
            )
        }
        _ => return Err(NOT_READ),
    })
}

/// A time of day in microseconds after midnight, as its text.
fn time_text(micros: i64) -> Result<Value, &'static str> {
    const OUTSIDE: &str = "a time outside the day";
    if !(0..86_400_000_000).contains(&micros) {
        return Err(OUTSIDE);
    }
    let seconds = u32::try_from(micros / 1_000_000).map_err(|_| OUTSIDE)?;
    let nanos = u32::try_from((micros % 1_000_000) * 1_000).map_err(|_| OUTSIDE)?;
    chrono::NaiveTime::from_num_seconds_from_midnight_opt(seconds, nanos)
        .map(|time| Value::String(time.to_string()))
        .ok_or(OUTSIDE)
}

/// An Avro duration as ISO 8601 writes one, its three parts kept apart: none converts to another.
fn duration_text(duration: apache_avro::Duration) -> String {
    let months = u32::from(duration.months());
    let days = u32::from(duration.days());
    let millis = u32::from(duration.millis());
    let mut text = "P".to_owned();
    if months > 0 {
        text += &format!("{months}M");
    }
    if days > 0 {
        text += &format!("{days}D");
    }
    if millis > 0 || (months == 0 && days == 0) {
        let (seconds, rest) = (millis / 1_000, millis % 1_000);
        if rest == 0 {
            text += &format!("T{seconds}S");
        } else {
            text += &format!("T{seconds}.{rest:03}S");
        }
    }
    text
}

/// The text of the decimal in `bytes`, big-endian two's complement, at `scale`: every digit, and
/// exactly `scale` of them after the point.
fn decimal_text(bytes: &[u8], scale: usize) -> Result<String, &'static str> {
    const TOO_LONG: &str = "a decimal of more than 38 digits";
    let negative = bytes.first().is_some_and(|byte| byte & 0x80 != 0);
    let fill = if negative { 0xFF } else { 0x00 };
    // A fixed decimal fills its size with bytes that only repeat the sign.
    let start = bytes
        .windows(2)
        .take_while(|pair| pair[0] == fill && (pair[1] & 0x80 != 0) == negative)
        .count();
    let kept = &bytes[start..];
    let mut buffer = [fill; 16];
    let at = buffer.len().checked_sub(kept.len()).ok_or(TOO_LONG)?;
    buffer[at..].copy_from_slice(kept);
    let unscaled = i128::from_be_bytes(buffer);
    let magnitude = unscaled.unsigned_abs();
    if magnitude >= 10_u128.pow(u32::from(DECIMAL_DIGITS)) || scale > usize::from(DECIMAL_DIGITS) {
        return Err(TOO_LONG);
    }
    let sign = if unscaled < 0 { "-" } else { "" };
    if scale == 0 {
        return Ok(format!("{sign}{magnitude}"));
    }
    let digits = format!("{magnitude:0>width$}", width = scale + 1);
    let (integer, fraction) = digits.split_at(digits.len() - scale);
    Ok(format!("{sign}{integer}.{fraction}"))
}
