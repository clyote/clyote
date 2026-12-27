use serde_json::{Value, json};

use super::*;

fn parsed(destination: Value) -> Result<StreamSchemas, String> {
    StreamSchemas::parse(destination.as_object().unwrap(), |schema| {
        schema["properties"].get("refused").is_none()
    })
}

fn columns(kind: &str) -> Value {
    json!({"type": "object", "properties": {"id": {"type": kind}}})
}

#[test]
fn a_stream_is_found_by_its_key_and_by_its_name() {
    let schemas = parsed(json!({
        "schema": columns("string"),
        "stream_schemas": {"orders": columns("integer")},
    }))
    .unwrap();
    assert_eq!(schemas.of("[null,\"orders\"]"), Some(&columns("integer")));
    assert_eq!(
        schemas.of("[\"sales\",\"orders\"]"),
        Some(&columns("integer"))
    );
    assert_eq!(schemas.of("orders"), Some(&columns("integer")));
    assert_eq!(schemas.of("[null,\"customers\"]"), None);
}

#[test]
fn an_entry_equal_to_the_one_schema_leaves_the_identity_as_it_was() {
    let schemas = parsed(json!({
        "schema": columns("string"),
        "stream_schemas": {"orders": columns("string")},
    }))
    .unwrap();
    assert!(schemas.is_empty());
    let mut identity = json!({"schema": columns("string")});
    schemas.add_to(&mut identity);
    assert_eq!(identity, json!({"schema": columns("string")}));

    let own = parsed(json!({
        "schema": columns("string"),
        "stream_schemas": {"orders": columns("integer")},
    }))
    .unwrap();
    own.add_to(&mut identity);
    assert_eq!(identity["stream_schemas"]["orders"], columns("integer"));
}

#[test]
fn an_entry_no_table_can_be_made_of_is_named() {
    for entry in [
        json!({"type": "string"}),
        json!({"type": "object", "properties": {"refused": {}}}),
    ] {
        assert_eq!(
            parsed(json!({"stream_schemas": {"a/b": entry}})),
            Err("/stream_schemas/a~1b".to_owned())
        );
    }
    assert_eq!(
        parsed(json!({"stream_schemas": []})),
        Err("/stream_schemas".to_owned())
    );
}

#[test]
fn the_refusal_of_an_empty_overwrite_names_the_stream_and_the_option() {
    assert_eq!(
        empty_overwrite_line("[null,\"refunds\"]", "its table", true),
        "CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED: stream refunds gave no row and its table holds rows, so nothing was changed (reject_empty_overwrite is not false)."
    );
    assert!(
        empty_overwrite_line("refunds", "its table", false)
            .ends_with("(reject_empty_overwrite cannot be switched off here).")
    );
}

fn stream(namespace: Option<&str>, name: &str) -> Option<StreamDescriptor> {
    Some(StreamDescriptor {
        namespace: namespace.map(str::to_owned),
        name: name.to_owned(),
    })
}

#[test]
fn a_name_that_two_namespaces_hold_is_looked_up_by_the_key() {
    let streams = [
        stream(Some("sales"), "orders"),
        stream(Some("billing"), "orders"),
        stream(Some("sales"), "customers"),
    ];
    let sales = stream_key(Some("sales"), "orders");
    let keys = settings_keys(&streams);
    assert_eq!(keys[0], Some(sales.clone()));
    assert_eq!(keys[1], Some(stream_key(Some("billing"), "orders")));
    assert_eq!(keys[2].as_deref(), Some("customers"));

    // The key with the namespace wins; the name is what is left.
    let settings = json!({sales.clone(): 1, "orders": 2, "customers": 3});
    let settings = settings.as_object().unwrap();
    let of = |stream: &str| stream_entry(settings, stream).map(|(_, value)| value.clone());
    assert_eq!(of(&sales), Some(json!(1)));
    assert_eq!(of(&stream_key(Some("billing"), "orders")), Some(json!(2)));
    assert_eq!(of("customers"), Some(json!(3)));
    assert_eq!(of(&stream_key(Some("sales"), "customers")), Some(json!(3)));
}
