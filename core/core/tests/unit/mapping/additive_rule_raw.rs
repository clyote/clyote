//! A raw JSON Schema document (the destination schema itself, as DuckDB
//! hashes it) follows the same rule as a Mapper document.
use super::*;
use serde_json::json;

fn raw(properties: Value, required: &[&str]) -> Value {
    json!({"type":"object","required":required,"properties":properties})
}

#[test]
fn raw_documents_accept_only_added_optional_properties() {
    let base = raw(json!({"id":{"type":"integer"}}), &["id"]);
    let added = raw(
        json!({"id":{"type":"integer"},"note":{"type":"string"}}),
        &["id"],
    );
    assert!(additive_schema_change(&base, &added));
    // Removing a property is not additive, in either direction.
    assert!(!additive_schema_change(&added, &base));
    // A retyped existing property.
    let retyped = raw(json!({"id":{"type":"string"}}), &["id"]);
    assert!(!additive_schema_change(&base, &retyped));
    // A new required property.
    let required = raw(
        json!({"id":{"type":"integer"},"note":{"type":"string"}}),
        &["id", "note"],
    );
    assert!(!additive_schema_change(&base, &required));
    // A nested change inside an existing property.
    let nested = raw(
        json!({"id":{"type":"integer"},"address":{"type":"object","properties":{"street":{"type":"string"}}}}),
        &["id"],
    );
    let nested_added = raw(
        json!({"id":{"type":"integer"},"address":{"type":"object","properties":{"street":{"type":"string"},"zip":{"type":"string"}}}}),
        &["id"],
    );
    assert!(!additive_schema_change(&nested, &nested_added));
    // A top-level keyword that constrains the record is a change of the schema.
    let closed = json!({"type":"object","additionalProperties":false,"required":["id"],"properties":{"id":{"type":"integer"}}});
    let closed_added = json!({"type":"object","additionalProperties":false,"required":["id"],"properties":{"id":{"type":"integer"},"note":{"type":"string"}}});
    assert!(additive_schema_change(&closed, &closed_added));
    assert!(!additive_schema_change(&base, &closed_added));
    // Annotations and the order of required names change no column.
    let ordered = raw(
        json!({"id":{"type":"integer"},"title":{"type":"string"}}),
        &["id", "title"],
    );
    let reordered = raw(
        json!({"id":{"type":"integer","description":"The key."},"title":{"type":"string"}}),
        &["title", "id"],
    );
    assert!(additive_schema_change(&ordered, &reordered));
}

#[test]
fn an_opened_column_is_the_column_a_field_of_its_name_and_type_was() {
    let field = raw(
        json!({"id":{"type":"integer"},"customer_name":{"type":"string"}}),
        &["id"],
    );
    let opened = raw(
        json!({"id":{"type":"integer"},"customer_name":{"type":["string","null"],"x-clyote-path":["customer","name"]}}),
        &["id"],
    );
    assert!(additive_schema_change(&field, &opened));
    assert!(additive_schema_change(&opened, &field));
    let retyped = raw(
        json!({"id":{"type":"integer"},"customer_name":{"type":["integer","null"],"x-clyote-path":["customer","name"]}}),
        &["id"],
    );
    assert!(!additive_schema_change(&field, &retyped));
    // Without a path, a column that starts to hold null is a change, as it was.
    let nullable = raw(
        json!({"id":{"type":"integer"},"customer_name":{"type":["string","null"]}}),
        &["id"],
    );
    assert!(!additive_schema_change(&field, &nullable));
}
