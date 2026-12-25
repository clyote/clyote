//! Rows of an object written under an earlier schema of its view, read under the view's columns:
//! a column the view no longer has is left out, an optional column the object lacks reads null, and
//! a column the schema drift policy widened is given in the new type. Every other difference is
//! unsupported.

use crate::decimal;
use arrow_schema::{DataType, Schema, TimeUnit};
use clyote_core::execution::ExecutionError;
use serde_json::Value;

/// For each column of `view`, which of the columns `names` of an object holds it: `None` where the
/// object does not hold it, which reads as null. The object's columns that the view has stand in
/// the view's order; the ones it no longer has are passed over. A required column that is missing,
/// or a column out of order, is unsupported.
pub(crate) fn held_columns(
    names: &[&str],
    view: &Schema,
) -> Result<Vec<Option<usize>>, ExecutionError> {
    let declared = |name: &str| view.fields().iter().any(|field| field.name() == name);
    let mut at = 0;
    let mut held = Vec::with_capacity(view.fields().len());
    for column in view.fields() {
        while names.get(at).is_some_and(|name| !declared(name)) {
            at += 1;
        }
        if names.get(at).is_some_and(|name| *name == column.name()) {
            held.push(Some(at));
            at += 1;
        } else if column.is_nullable() {
            held.push(None);
        } else {
            return Err(ExecutionError::Unsupported);
        }
    }
    if names[at..].iter().any(|name| declared(name)) {
        Err(ExecutionError::Unsupported)
    } else {
        Ok(held)
    }
}

/// One column of an object, as its file states it.
pub(crate) struct Written<'a> {
    pub(crate) name: &'a str,
    /// `None` for a type that widens to no other.
    pub(crate) data_type: Option<DataType>,
    /// Whether the object may hold a null here; `false` for a format that records no nullability.
    pub(crate) nullable: bool,
}

/// How the rows of one object of an earlier schema become rows of the view.
pub(crate) struct Earlier {
    /// The object's columns the view has, by their index in the object, ascending.
    pub(crate) keep: Vec<usize>,
    dropped: Vec<String>,
    missing: Vec<String>,
    /// Name, the type written and the view's type.
    widened: Vec<(String, DataType, DataType)>,
}

impl Earlier {
    /// The plan that reads an object of the columns `written` under `view`, or `None` when the
    /// object's rows are the view's as they are.
    pub(crate) fn of(
        written: &[Written<'_>],
        view: &Schema,
    ) -> Result<Option<Self>, ExecutionError> {
        let names: Vec<&str> = written.iter().map(|column| column.name).collect();
        let held = held_columns(&names, view)?;
        let mut keep = Vec::with_capacity(written.len());
        let mut missing = Vec::new();
        let mut widened = Vec::new();
        for (column, at) in view.fields().iter().zip(held) {
            let Some(at) = at else {
                missing.push(column.name().clone());
                continue;
            };
            let found = &written[at];
            if found.nullable && !column.is_nullable() {
                return Err(ExecutionError::Unsupported);
            }
            match &found.data_type {
                Some(from) if from == column.data_type() => {}
                Some(from) if widens(from, column.data_type()) => {
                    widened.push((
                        column.name().clone(),
                        from.clone(),
                        column.data_type().clone(),
                    ));
                }
                _ => return Err(ExecutionError::Unsupported),
            }
            keep.push(at);
        }
        if keep.len() == written.len() && missing.is_empty() && widened.is_empty() {
            return Ok(None);
        }
        let dropped = names
            .iter()
            .enumerate()
            .filter(|(index, _)| !keep.contains(index))
            .map(|(_, name)| (*name).to_owned())
            .collect();
        Ok(Some(Self {
            keep,
            dropped,
            missing,
            widened,
        }))
    }

    /// [`Earlier::of`] for a Parquet file of the columns `object`. Field metadata such as Iceberg
    /// field IDs does not take part.
    pub(crate) fn of_parquet(
        object: &Schema,
        view: &Schema,
    ) -> Result<Option<Self>, ExecutionError> {
        let written: Vec<Written<'_>> = object
            .fields()
            .iter()
            .map(|field| Written {
                name: field.name(),
                data_type: Some(field.data_type().clone()),
                nullable: field.is_nullable(),
            })
            .collect();
        Self::of(&written, view)
    }

    /// [`Earlier::of`] for an Avro file whose writer schema is `writer`.
    pub(crate) fn of_avro(
        writer: &apache_avro::Schema,
        view: &Schema,
    ) -> Result<Option<Self>, ExecutionError> {
        let apache_avro::Schema::Record(record) = writer else {
            return Err(ExecutionError::Unsupported);
        };
        let written: Vec<Written<'_>> = record
            .fields
            .iter()
            .map(|field| {
                // An optional column is the union of null and its type.
                let (schema, nullable) = match &field.schema {
                    apache_avro::Schema::Union(union) => match union.variants() {
                        [apache_avro::Schema::Null, inner] => (inner, true),
                        _ => (&field.schema, false),
                    },
                    schema => (schema, false),
                };
                Written {
                    name: &field.name,
                    data_type: avro_data_type(schema),
                    nullable,
                }
            })
            .collect();
        Self::of(&written, view)
    }

    /// Whether a column's values change type, not only which columns there are.
    pub(crate) fn widens(&self) -> bool {
        !self.widened.is_empty()
    }

    /// Makes `record`, keyed by the object's column names, a row of the view.
    pub(crate) fn apply(&self, record: &mut Value) -> Result<(), ExecutionError> {
        let object = record.as_object_mut().ok_or(ExecutionError::Sink)?;
        for name in &self.dropped {
            object.remove(name);
        }
        for (name, from, to) in &self.widened {
            let value = object.get_mut(name).ok_or(ExecutionError::Sink)?;
            *value = widened_value(value.take(), from, to)?;
        }
        for name in &self.missing {
            object.insert(name.clone(), Value::Null);
        }
        Ok(())
    }
}

/// The type an Avro column of the writer's holds, as the view's columns name types.
fn avro_data_type(schema: &apache_avro::Schema) -> Option<DataType> {
    use apache_avro::Schema as Avro;
    match schema {
        Avro::Boolean => Some(DataType::Boolean),
        Avro::Long => Some(DataType::Int64),
        Avro::Double => Some(DataType::Float64),
        Avro::String => Some(DataType::Utf8),
        Avro::Date => Some(DataType::Date32),
        Avro::TimeMicros => Some(DataType::Time64(TimeUnit::Microsecond)),
        Avro::TimestampMicros => Some(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some("UTC".into()),
        )),
        Avro::Decimal(decimal) => Some(DataType::Decimal128(
            u8::try_from(decimal.precision.get()).ok()?,
            i8::try_from(decimal.scale).ok()?,
        )),
        _ => None,
    }
}

/// Whether a column of `from` may become one of `to` by a widening type change of the schema drift
/// policy (`docs/reference/schema-drift.md`).
fn widens(from: &DataType, to: &DataType) -> bool {
    match (from, to) {
        (
            DataType::Boolean
            | DataType::Int64
            | DataType::Float64
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Time64(_)
            | DataType::Timestamp(_, _),
            DataType::Utf8,
        ) => true,
        (DataType::Int64, DataType::Float64) => true,
        // The widest integer is 19 digits.
        (DataType::Int64, DataType::Decimal128(precision, scale)) => {
            i16::from(*precision) - i16::from(*scale) >= 19
        }
        (DataType::Decimal128(p1, s1), DataType::Decimal128(p2, s2)) => {
            s2 >= s1 && i16::from(*p2) - i16::from(*s2) >= i16::from(*p1) - i16::from(*s1)
        }
        (DataType::Date32, DataType::Timestamp(_, _)) => true,
        _ => false,
    }
}

/// The value of a column written as `from`, as a column of `to` holds it.
fn widened_value(value: Value, from: &DataType, to: &DataType) -> Result<Value, ExecutionError> {
    match (value, to) {
        (Value::Null, _) => Ok(Value::Null),
        // A date, a time, a timestamp and a text are their own text already.
        (Value::String(text), DataType::Utf8) => Ok(Value::String(text)),
        (Value::Bool(flag), DataType::Utf8) => Ok(Value::String(flag.to_string())),
        (Value::Number(number), DataType::Utf8) => Ok(Value::String(match from {
            // The shortest text of the binary64 value, as the CSV and JSON Lines writers print it.
            DataType::Float64 => number.as_f64().ok_or(ExecutionError::Sink)?.to_string(),
            _ => number.to_string(),
        })),
        (Value::Number(number), DataType::Float64) => {
            rounded_number(number.as_i64().ok_or(ExecutionError::Sink)?)
        }
        (Value::Number(number), DataType::Decimal128(precision, scale)) => {
            let scale = u8::try_from(*scale).map_err(|_| ExecutionError::Sink)?;
            let unscaled = decimal::to_unscaled(&number.to_string(), *precision, scale)
                .map_err(|_| ExecutionError::Sink)?;
            crate::decode::number_from_text(&decimal::to_text(unscaled, scale))
        }
        (Value::String(date), DataType::Timestamp(_, _)) => Ok(Value::String(midnight(&date))),
        _ => Err(ExecutionError::Sink),
    }
}

/// The instant a date widened to a date-time reads as: its midnight in UTC.
pub(crate) fn midnight(date: &str) -> String {
    format!("{date}T00:00:00Z")
}

/// An integer of a column widened to a number. A number is binary64, so an integer above 2^53 is
/// rounded; it is then written out in full, so that it is read as the value it was rounded to.
pub(crate) fn rounded_number(integer: i64) -> Result<Value, ExecutionError> {
    let rounded = integer as f64;
    if integer.unsigned_abs() <= 1 << 53 {
        Ok(Value::from(rounded))
    } else {
        crate::decode::number_from_text(&format!("{rounded:.0}"))
    }
}
