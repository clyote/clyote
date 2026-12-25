//! The declared schema of a protected stream, by the names its records are written with.
use serde_json::{Map, Value, json};

use super::{Action, Field};

/// Rewrite `schema` for the protected `fields`: a hashed field is a string, a dropped one is not
/// a column.
pub(super) fn rewrite(schema: &mut Value, fields: &[Field]) {
    for field in fields {
        rewrite_path(schema, &field.output, field.action);
    }
}

fn rewrite_path(schema: &mut Value, path: &[String], action: Action) {
    let Some(object) = schema.as_object_mut() else {
        return;
    };
    for keyword in ["allOf", "anyOf", "oneOf"] {
        if let Some(branches) = object.get_mut(keyword).and_then(Value::as_array_mut) {
            for branch in branches {
                rewrite_path(branch, path, action);
            }
        }
    }
    if let Some(items) = object.get_mut("items") {
        rewrite_path(items, path, action);
    }
    let Some((head, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        set_property(object, head, action);
        return;
    }
    set_property(object, &path.join("."), action);
    if let Some(child) = object
        .get_mut("properties")
        .and_then(|properties| properties.get_mut(head))
    {
        rewrite_path(child, rest, action);
    }
}

fn set_property(object: &mut Map<String, Value>, name: &str, action: Action) {
    let Some(Value::Object(properties)) = object.get_mut("properties") else {
        return;
    };
    match action {
        Action::Hash => {
            if let Some(property) = properties.get_mut(name) {
                *property = hashed(property);
            }
        }
        Action::Drop => {
            if properties.remove(name).is_some()
                && let Some(Value::Array(required)) = object.get_mut("required")
            {
                required.retain(|entry| entry.as_str() != Some(name));
            }
        }
    }
}

/// The property of a hashed field: a string, nullable unless the source's was not.
pub(crate) fn hashed(property: &Value) -> Value {
    let nullable = match property.get("type") {
        Some(Value::String(kind)) => kind == "null",
        Some(Value::Array(kinds)) => kinds.iter().any(|kind| kind == "null"),
        _ => true,
    };
    let kind = if nullable {
        json!(["string", "null"])
    } else {
        json!("string")
    };
    let mut hashed = Map::new();
    hashed.insert("type".to_owned(), kind);
    if let Some(description) = property.get("description") {
        hashed.insert("description".to_owned(), description.clone());
    }
    Value::Object(hashed)
}

/// The property `schema` declares at `path`.
pub(crate) fn property<'a>(schema: &'a Value, path: &[String]) -> Option<&'a Value> {
    if let Some(items) = schema.get("items") {
        return property(items, path);
    }
    let properties = schema.get("properties")?;
    let (head, rest) = path.split_first()?;
    if rest.is_empty() {
        return properties.get(head);
    }
    properties
        .get(path.join("."))
        .or_else(|| property(properties.get(head)?, rest))
}

/// Whether `property` is declared as a text and nothing else, which is what a hash is written as.
pub(crate) fn is_text(property: &Value) -> bool {
    let text = |kind: &Value| kind == "string" || kind == "null";
    match property.get("type") {
        Some(Value::Array(kinds)) => kinds.iter().all(text),
        Some(kind) => text(kind),
        None => false,
    }
}

/// Whether `schema` declares `path`; `None` when a level on the way declares no properties.
pub(crate) fn declares(schema: &Value, path: &[String]) -> Option<bool> {
    if let Some(items) = schema.get("items") {
        return declares(items, path);
    }
    let properties = schema
        .get("properties")?
        .as_object()
        .filter(|properties| !properties.is_empty())?;
    let (head, rest) = path.split_first()?;
    if !rest.is_empty() && properties.contains_key(&path.join(".")) {
        return Some(true);
    }
    match properties.get(head) {
        None => Some(false),
        Some(_) if rest.is_empty() => Some(true),
        Some(child) => declares(child, rest),
    }
}
