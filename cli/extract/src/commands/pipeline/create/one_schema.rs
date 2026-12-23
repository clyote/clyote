//! The `output.schema` of a new Pipeline whose destination takes one schema for every stream (it
//! has no `stream_schemas`) while the manifest does not declare the same one for each chosen
//! stream: every column of every stream. A column a stream does not have stays null in its rows.
use super::super::Problem;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

/// The schema to write for `destination`, when the loader cannot take it from the manifest.
/// `declared` is what the manifest says of each chosen stream.
pub(super) fn for_destination(
    destination: &str,
    declared: &[Option<&Value>],
) -> Result<Option<Value>, Vec<Problem>> {
    let takes_one = clyote_core::destinations::registered(destination)
        .is_some_and(|found| !found.contract.allowed_fields().contains(&"stream_schemas"));
    if !takes_one {
        return Ok(None);
    }
    shared(declared).map_err(|column| {
        vec![Problem::new(
            "CLY-DESTINATION-SCHEMA-INCOMPATIBLE",
            "pipeline",
            "/extract/streams",
            format!(
                "The streams give column `{column}` types one column cannot hold, and this destination takes one schema: choose with --stream."
            ),
        )]
    })
}

/// One schema with the columns of all of `declared`; `None` when they are all the same one, which
/// the loader takes as it is. `Err` names a column the streams give types no one column holds. A
/// stream the manifest gives no schema adds no column and requires none.
fn shared(declared: &[Option<&Value>]) -> Result<Option<Value>, String> {
    if let Some(Some(first)) = declared.first()
        && declared.iter().all(|schema| *schema == Some(*first))
    {
        return Ok(None);
    }
    let mut columns: Map<String, Value> = Map::new();
    for schema in declared.iter().flatten() {
        let properties = schema.get("properties").and_then(Value::as_object);
        for (name, column) in properties.into_iter().flatten() {
            let merged = match columns.get(name) {
                Some(kept) => merge(kept, column).ok_or_else(|| name.clone())?,
                None => column.clone(),
            };
            columns.insert(name.clone(), merged);
        }
    }
    let required_by = |schema: &Option<&Value>, name: &str| {
        schema
            .and_then(|schema| schema.get("required")?.as_array())
            .is_some_and(|required| required.iter().any(|found| found == name))
    };
    let required: Vec<String> = columns
        .keys()
        .filter(|name| declared.iter().all(|schema| required_by(schema, name)))
        .cloned()
        .collect();
    let mut one = json!({"type": "object"});
    if !required.is_empty() {
        one["required"] = json!(required);
    }
    one["properties"] = Value::Object(columns);
    Ok(Some(one))
}

/// One column that takes the values of both: what the two say alike, with the types of both.
/// `None` when no one column holds them: two types besides `null` (an integer is a number), or
/// only one of the two says its type.
fn merge(left: &Value, right: &Value) -> Option<Value> {
    if left == right {
        return Some(left.clone());
    }
    let (mut column, right) = (left.as_object()?.clone(), right.as_object()?);
    // An extension, such as the precision of a decimal, says how to read `format`: where the two
    // differ in one, neither the format nor an extension is kept.
    let extension = |key: &String| key.starts_with("x-");
    if column
        .keys()
        .chain(right.keys())
        .filter(|key| extension(key))
        .any(|key| column.get(key) != right.get(key))
    {
        column.retain(|key, _| key != "format" && !extension(key));
    }
    let nullable = |side: &Map<String, Value>| side.get("nullable") == Some(&Value::Bool(true));
    let either_nullable = nullable(&column) || nullable(right);
    let (left_type, right_type) = (column.remove("type"), right.get("type"));
    column.retain(|key, value| key != "nullable" && right.get(key) == Some(&*value));
    let (left_type, right_type) = match (left_type, right_type) {
        (Some(left), Some(right)) => (left, right),
        (None, None) => return Some(Value::Object(column)),
        _ => return None,
    };
    let mut kinds = BTreeSet::new();
    for declared in [&left_type, right_type] {
        match declared {
            Value::String(kind) => {
                kinds.insert(kind.as_str());
            }
            Value::Array(found) => kinds.extend(found.iter().filter_map(Value::as_str)),
            _ => return None,
        }
    }
    let null = kinds.remove("null") || either_nullable;
    if kinds.contains("number") {
        kinds.remove("integer");
    }
    if kinds.len() > 1 {
        return None;
    }
    let kind = match (kinds.first(), null) {
        (Some(kind), true) => json!([kind, "null"]),
        (Some(kind), false) => json!(kind),
        (None, _) => json!("null"),
    };
    column.insert("type".to_owned(), kind);
    Some(Value::Object(column))
}

#[cfg(test)]
#[path = "../../../../tests/unit/commands/pipeline/create/one_schema/tests.rs"]
mod tests;
