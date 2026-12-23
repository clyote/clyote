use super::*;
use serde_json::json;

fn object(properties: Value) -> Value {
    json!({"type": "object", "properties": properties})
}

#[test]
fn streams_that_declare_one_schema_leave_it_to_the_loader() {
    let one = object(json!({"id": {"type": "integer"}}));
    assert_eq!(shared(&[Some(&one)]), Ok(None));
    assert_eq!(shared(&[Some(&one), Some(&one.clone())]), Ok(None));
}

#[test]
fn different_streams_make_one_schema_with_every_column() {
    let orders = json!({"type": "object", "required": ["id", "total"], "properties": {
        "id": {"type": "integer"},
        "total": {"type": "integer"},
        "at": {"type": "string", "format": "date-time", "description": "when"},
        "owner": {"type": "object", "properties": {"id": {"type": "integer"}}}
    }});
    let items = json!({"type": "object", "required": ["id"], "properties": {
        "id": {"type": "integer"},
        "total": {"type": ["number", "null"]},
        "at": {"type": ["string", "null"], "format": "date-time"},
        "owner": {"type": "object", "properties": {"login": {"type": "string"}}},
        "name": {"type": "string"}
    }});
    assert_eq!(
        shared(&[Some(&orders), Some(&items)]),
        Ok(Some(
            json!({"type": "object", "required": ["id"], "properties": {
                "id": {"type": "integer"},
                "total": {"type": ["number", "null"]},
                "at": {"type": ["string", "null"], "format": "date-time"},
                "owner": {"type": "object"},
                "name": {"type": "string"}
            }})
        ))
    );
}

#[test]
fn a_stream_without_a_schema_requires_no_column() {
    let orders = json!({"type": "object", "required": ["id"], "properties": {
        "id": {"type": "integer"}
    }});
    assert_eq!(
        shared(&[Some(&orders), None]),
        Ok(Some(object(json!({"id": {"type": "integer"}}))))
    );
    assert_eq!(shared(&[None]), Ok(Some(object(json!({})))));
}

#[test]
fn a_column_of_two_types_is_named() {
    let number = object(json!({"id": {"type": "integer"}}));
    let text = object(json!({"id": {"type": "string"}}));
    let untyped = object(json!({"id": {"description": "any"}}));
    assert_eq!(shared(&[Some(&number), Some(&text)]), Err("id".to_owned()));
    assert_eq!(
        shared(&[Some(&number), Some(&untyped)]),
        Err("id".to_owned())
    );
}

#[test]
fn a_decimal_of_two_precisions_is_a_number() {
    let column = |precision: u8| {
        json!({"type": "number", "format": "decimal",
               "x-clyote-precision": precision, "x-clyote-scale": 2})
    };
    assert_eq!(
        merge(&column(10), &column(12)),
        Some(json!({"type": "number"}))
    );
}
