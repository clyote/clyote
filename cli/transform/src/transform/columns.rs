//! The columns of an output's SQL beside those of its table: what differs, by name, and the table
//! of an output that names no `schema`, which has the columns its SQL gives.

use arrow::datatypes::{DataType, Schema, TimeUnit};
use clyote_core::product::header;
use clyote_runtime::derived::target::reserved_name;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

/// A type as the engine hands results on: every string is one type, and so is every binary.
fn plain(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Utf8View | DataType::LargeUtf8 => DataType::Utf8,
        DataType::BinaryView | DataType::LargeBinary => DataType::Binary,
        other => other.clone(),
    }
}

/// A type in the words of SQL.
fn word(data_type: &DataType) -> String {
    match plain(data_type) {
        DataType::Boolean => "BOOLEAN".to_owned(),
        DataType::Int32 => "INTEGER".to_owned(),
        DataType::Int64 => "BIGINT".to_owned(),
        DataType::Float64 => "DOUBLE".to_owned(),
        DataType::Utf8 => "VARCHAR".to_owned(),
        DataType::Date32 => "DATE".to_owned(),
        DataType::Time64(_) => "TIME".to_owned(),
        DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) if &*zone == "UTC" => {
            "a UTC timestamp".to_owned()
        }
        DataType::Timestamp(..) => "a timestamp of another unit or zone".to_owned(),
        DataType::Decimal128(precision, scale) => format!("DECIMAL({precision}, {scale})"),
        other => format!("{other}"),
    }
}

/// The names as a sentence starts with them, and whether there is one.
fn named(names: &[&str]) -> (String, bool) {
    match names {
        [one] => (format!("`{one}`"), true),
        [one, two] => (format!("`{one}` and `{two}`"), false),
        [one, more @ ..] => (format!("`{one}` and {} more", more.len()), false),
        [] => (String::new(), false),
    }
}

/// What a result and its table do not share: columns only one of them has, and columns of
/// another type. `None` when they share every column.
pub(crate) fn differences(output: &Schema, table: &Schema) -> Option<String> {
    let mut clauses = Vec::new();
    let extra: Vec<&str> = output
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .filter(|name| table.field_with_name(name).is_err())
        .collect();
    if !extra.is_empty() {
        let (names, one) = named(&extra);
        let verb = if one { "is" } else { "are" };
        clauses.push(format!("{names} {verb} not in the schema"));
    }
    let missing: Vec<&str> = table
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .filter(|name| output.field_with_name(name).is_err())
        .collect();
    if !missing.is_empty() {
        let (names, one) = named(&missing);
        let verb = if one { "is" } else { "are" };
        clauses.push(format!("{names} {verb} missing"));
    }
    let typed: Vec<String> = output
        .fields()
        .iter()
        .filter_map(|field| {
            let declared = table.field_with_name(field.name()).ok()?.data_type();
            (&plain(field.data_type()) != declared).then(|| {
                format!(
                    "`{}` is {} and the schema declares {}",
                    field.name(),
                    word(field.data_type()),
                    word(declared)
                )
            })
        })
        .collect();
    match typed.as_slice() {
        [] => {}
        [first] => clauses.push(first.clone()),
        [first, more @ ..] => clauses.push(format!(
            "{first}; {} more columns have another type",
            more.len()
        )),
    }
    (!clauses.is_empty()).then(|| clauses.join("; "))
}

/// The JSON schema type and format of a column a table takes as it is.
fn declared_as(data_type: &DataType) -> Option<(&'static str, Option<&'static str>)> {
    Some(match plain(data_type) {
        DataType::Boolean => ("boolean", None),
        DataType::Int64 => ("integer", None),
        DataType::Float64 => ("number", None),
        DataType::Utf8 => ("string", None),
        DataType::Date32 => ("string", Some("date")),
        DataType::Time64(TimeUnit::Microsecond) => ("string", Some("time")),
        DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) if &*zone == "UTC" => {
            ("string", Some("date-time"))
        }
        DataType::Decimal128(_, scale) if scale >= 0 => ("number", Some("decimal")),
        _ => return None,
    })
}

/// The cast that makes a column of `data_type` one a table takes.
fn cast_of(data_type: &DataType) -> &'static str {
    if data_type.is_integer() {
        "CAST(... AS BIGINT)"
    } else if data_type.is_floating() {
        "CAST(... AS DOUBLE)"
    } else if matches!(data_type, DataType::Timestamp(..)) {
        "arrow_cast(..., 'Timestamp(Microsecond, Some(\"UTC\"))')"
    } else {
        "CAST(... AS VARCHAR)"
    }
}

/// The JSON schema of a table with the columns `result` has. A column of `keys` (the primary key
/// and `order_by`) holds a value in every row; the others may be null. `Err` says which column a
/// table cannot have, and what to write instead.
pub(crate) fn schema_of(result: &Schema, keys: &BTreeSet<&str>) -> Result<Value, String> {
    let mut properties = Map::new();
    let mut required = Vec::new();
    for field in result.fields() {
        let name = field.name().as_str();
        if reserved_name(name) || name == clyote_core::output_contract::PAYLOAD_COLUMN {
            return Err(format!(
                "the SQL gives `{name}`, a name the load writes itself: name the columns you want instead of `*`"
            ));
        }
        let Some((kind, format)) = declared_as(field.data_type()) else {
            return Err(format!(
                "column `{name}` is {}, which a table column does not take as it is: write {}",
                word(field.data_type()),
                cast_of(field.data_type())
            ));
        };
        let mut property = Map::new();
        if keys.contains(name) {
            property.insert("type".to_owned(), json!(kind));
            required.push(name.to_owned());
        } else {
            property.insert("type".to_owned(), json!([kind, "null"]));
        }
        if let Some(format) = format {
            property.insert("format".to_owned(), json!(format));
        }
        if let DataType::Decimal128(precision, scale) = field.data_type() {
            property.insert(header::DECIMAL_PRECISION.to_owned(), json!(precision));
            property.insert(header::DECIMAL_SCALE.to_owned(), json!(scale));
        }
        if properties
            .insert(name.to_owned(), property.into())
            .is_some()
        {
            return Err(format!(
                "the SQL gives two columns the name `{name}`: rename one with AS"
            ));
        }
    }
    Ok(json!({"type": "object", "properties": properties, "required": required}))
}

#[cfg(test)]
#[path = "../../tests/unit/transform/columns.rs"]
mod tests;
