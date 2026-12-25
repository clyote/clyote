use serde_json::json;

use super::*;
use crate::mapping::Mapper;
use crate::output_contract::canonical_json;

/// The columns `flat` gives a stream of `customer`, opened in `record`.
fn opened_record(mut record: Value) -> Value {
    let written = json!({"schema": {"type": "object", "properties": {
        "id": {"type": "integer"},
        "customer_name": {"type": "string", "x-clyote-path": ["customer", "name"]},
        "customer_address_city":
            {"type": "string", "x-clyote-path": ["customer", "address", "city"]}
    }}});
    let columns =
        RecordColumns::new("flat", &[Some("orders".to_owned())], &written, &written);
    columns
        .of(0)
        .unwrap()
        .open_all(std::slice::from_mut(&mut record))
        .unwrap();
    record
}

#[test]
fn the_payload_of_an_opened_record_is_the_text_from_before() {
    let record = json!({"id": 7, "customer": {"name": "Ana", "address": {"city": "Recife"}}});
    let text = canonical_json(&record).unwrap();
    let opened = opened_record(record.clone());
    assert_eq!(opened["customer_name"], "Ana");
    assert_eq!(opened["customer_address_city"], "Recife");
    assert_eq!(opened["customer"], record["customer"]);
    assert_eq!(canonical_json(&opened).unwrap(), text);
}

#[test]
fn an_object_that_is_null_or_text_gives_null_columns() {
    for customer in [json!(null), json!("anonymous"), json!([1]), json!({})] {
        let opened = opened_record(json!({"id": 7, "customer": customer}));
        assert!(opened.get("customer_name").is_none(), "{customer}");
        assert!(opened.get("customer_address_city").is_none(), "{customer}");
    }
    let missing = opened_record(json!({"id": 7}));
    assert!(missing.get("customer_name").is_none());
}

#[test]
fn a_source_field_never_replaces_the_payload() {
    // A field with the name of a column, and one with a name like that of the hidden text.
    let record = json!({
        "id": 7,
        "customer": null,
        "customer_name": "the source's own",
        "record_text_0": "not the record"
    });
    let text = canonical_json(&record).unwrap();
    assert!(text.contains("\"record_text_0\":\"not the record\""));
    let opened = opened_record(record);
    assert!(opened.get("customer_name").is_none());
    assert_eq!(canonical_json(&opened).unwrap(), text);
}

#[test]
fn an_opened_field_counts_as_declared() {
    let schema = json!({"type": "object", "properties": {
        "customer_name": {"type": "string", "x-clyote-path": ["customer", "name"]}
    }});
    let mapper = Mapper::compile_with_metadata(&schema, "parquet").unwrap();
    let record = json!({"customer": {"name": "Ana", "age": 3}, "customer_name": "x", "extra": 1});
    let mut undeclared: Vec<&str> = mapper.undeclared_fields(&record).collect();
    undeclared.sort_unstable();
    assert_eq!(undeclared, ["customer_name", "extra"]);
}

#[test]
fn the_summary_counts_the_columns_and_the_objects_opened() {
    let written = json!({"schema": {"type": "object", "properties": {
        "id": {"type": "integer"},
        "customer_name": {"type": "string", "x-clyote-path": ["customer", "name"]},
        "customer_address_city":
            {"type": "string", "x-clyote-path": ["customer", "address", "city"]}
    }}});
    let columns = RecordColumns::new("flat", &[Some("orders".to_owned())], &written, &written);
    assert_eq!(columns.word(), "flat");
    assert_eq!(columns.of(0).unwrap().summary(), ("orders", 3, 2));
    assert_eq!(RecordColumns::default().word(), "fields");
}
