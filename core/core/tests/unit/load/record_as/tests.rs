use std::sync::Arc;

use serde_json::json;

use super::*;
use crate::execution::{ExecutionError, ExecutionOutcome};
use crate::sources::{RecordShape, SourceAdapter, SourceRunContext, register};

/// A source that stands for one that reads committed tables, or one whose nested values are text.
struct Stub {
    id: &'static str,
    committed_key: Option<&'static str>,
    text: bool,
}

impl SourceAdapter for Stub {
    fn source_type(&self) -> &'static str {
        self.id
    }

    fn record_shape(&self) -> RecordShape {
        RecordShape::Document
    }

    fn committed_record_key(&self) -> Option<&'static str> {
        self.committed_key
    }

    fn nested_values_are_text(&self) -> bool {
        self.text
    }

    fn execute(&self, _: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        Err(ExecutionError::Unsupported)
    }
}

fn stream(name: &str, declared: Option<Value>, keys: &[&str]) -> Stream {
    Stream {
        name: name.to_owned(),
        declared,
        keys: keys.iter().map(|key| (*key).to_owned()).collect(),
        protected: Vec::new(),
    }
}

fn selection(streams: Vec<Stream>) -> Selection<'static> {
    Selection {
        source_type: "api",
        stage: false,
        per_stream: false,
        split_if_needed: false,
        streams,
    }
}

/// `schema` as `json` writes it for one stream of a postgres destination.
fn json_of(declared: Option<Value>, keys: &[&str]) -> Value {
    let mut destination = json!({"type": "postgres"});
    let selection = selection(vec![stream("orders", declared, keys)]);
    apply(&mut destination, Some(json!("json")), &selection).unwrap();
    destination["schema"].take()
}

/// The code and message of the refusal of `word`.
fn refusal(
    mut destination: Value,
    word: Value,
    selection: &Selection<'_>,
) -> (&'static str, &'static str) {
    let failure = apply(&mut destination, Some(word), selection).unwrap_err();
    assert_eq!(failure.0.len(), 1, "{failure}");
    assert_eq!(failure.0[0].document, "destination");
    assert_eq!(failure.0[0].path, "/record_as");
    (failure.0[0].code, failure.0[0].message)
}

/// `schema` as `flat` writes it for one stream, and the messages of what it refuses.
fn flat_within(schema: Value, keys: &[&str], limit: usize) -> (Value, Vec<&'static str>) {
    let mut destination = json!({"type": "postgres", "schema": schema});
    let selection = selection(vec![stream("orders", None, keys)]);
    let errors = flatten(&mut destination, &selection, limit);
    (
        destination["schema"].take(),
        errors.iter().map(|error| error.message).collect(),
    )
}

/// The columns `flat` makes of `properties`.
fn columns(properties: Value) -> Value {
    let (mut schema, errors) = flat_within(
        json!({"type": "object", "properties": properties}),
        &[],
        usize::MAX,
    );
    assert!(errors.is_empty(), "{errors:?}");
    schema["properties"].take()
}

fn object(properties: Value) -> Value {
    json!({"type": "object", "properties": properties})
}

#[test]
fn without_a_word_and_with_fields_the_destination_stays_as_read() {
    let read = json!({"type": "postgres", "schema": object(json!({"id": {"type": "integer"}}))});
    for word in [None, Some(json!("fields"))] {
        let mut destination = read.clone();
        let written_again = word.is_some();
        assert_eq!(
            apply(&mut destination, word, &selection(Vec::new())).unwrap(),
            (RecordAs::Fields, written_again)
        );
        assert_eq!(destination, read);
    }
}

#[test]
fn the_default_written_out_is_not_merged() {
    let pipeline = |record_as: Option<&str>| {
        let mut block = json!({"manifest": "postgres", "config": {"host": "db.example.com"}});
        if let Some(word) = record_as {
            block["record_as"] = json!(word);
        }
        crate::documents::merge_pipeline_blocks(&json!({"destination": block}), "postgres")
            .destination
    };
    assert_eq!(pipeline(Some("fields")), pipeline(None));
    assert_eq!(pipeline(Some("json"))["record_as"], "json");
}

#[test]
fn another_word_is_refused() {
    for word in [json!("nested"), json!(true)] {
        assert_eq!(
            refusal(json!({"type": "postgres"}), word, &selection(Vec::new())).0,
            "CLY-RECORD-AS-INVALID"
        );
    }
}

#[test]
fn json_keeps_only_the_key_and_cursor_columns() {
    let mut destination = json!({"type": "postgres", "schema": {
        "type": "object",
        "additionalProperties": true,
        "required": ["id", "customer"],
        "properties": {
            "id": {"type": "integer"},
            "updated_at": {"type": "string"},
            "customer": {"type": "object"}
        }
    }});
    let selection = selection(vec![stream("orders", None, &["id", "updated_at"])]);
    assert_eq!(
        apply(&mut destination, Some(json!("json")), &selection).unwrap(),
        (RecordAs::Json, true)
    );
    assert_eq!(
        destination["schema"],
        json!({
            "type": "object",
            "additionalProperties": true,
            "required": ["id"],
            "properties": {"id": {"type": "integer"}, "updated_at": {"type": "string"}}
        })
    );
    assert!(destination.get("stream_schemas").is_none());
}

#[test]
fn json_takes_a_stream_that_declares_no_schema() {
    assert_eq!(json_of(None, &["id"]), object(json!({})));
}

#[test]
fn json_names_the_keys_and_cursors_that_get_no_column() {
    let declared = object(json!({"id": {"type": "integer"}, "note": {"type": "string"}}));
    let selection = selection(vec![stream(
        "orders",
        Some(declared),
        &["id", "updated_at"],
    )]);
    let mut destination = json!({"type": "postgres"});
    let (word, _) = apply(&mut destination, Some(json!("json")), &selection).unwrap();
    assert_eq!(
        keys_without_column(word, &destination, &selection),
        [("orders".to_owned(), vec!["updated_at".to_owned()])]
    );
    assert!(keys_without_column(RecordAs::Fields, &destination, &selection).is_empty());
}

#[test]
fn json_always_writes_properties() {
    assert_eq!(
        json_of(Some(json!({"type": "object"})), &[]),
        object(json!({}))
    );
}

#[test]
fn json_joins_the_keys_of_streams_for_a_destination_of_one_schema() {
    let mut destination = json!({"type": "postgres"});
    let orders = object(json!({"id": {"type": "integer"}, "total": {"type": "number"}}));
    let customers = object(json!({"email": {"type": "string"}, "name": {"type": "string"}}));
    let selection = selection(vec![
        stream("orders", Some(orders), &["id"]),
        stream("customers", Some(customers), &["email"]),
    ]);
    apply(&mut destination, Some(json!("json")), &selection).unwrap();
    assert_eq!(
        destination["schema"],
        object(json!({"email": {"type": "string"}, "id": {"type": "integer"}}))
    );
    assert!(destination.get("stream_schemas").is_none());
}

#[test]
fn json_gives_each_stream_its_own_columns_where_the_destination_takes_them() {
    let mut destination = json!({"type": "gcs"});
    let orders = object(json!({"id": {"type": "integer"}}));
    let customers = object(json!({"email": {"type": "string"}}));
    let mut selection = selection(vec![
        stream("orders", Some(orders.clone()), &["id"]),
        stream("customers", Some(customers.clone()), &["email"]),
    ]);
    selection.per_stream = true;
    apply(&mut destination, Some(json!("json")), &selection).unwrap();
    assert_eq!(destination["schema"], orders);
    assert_eq!(
        destination["stream_schemas"],
        json!({"orders": orders, "customers": customers})
    );
}

/// Two namespaces with a stream of one name: each is written with its own key columns, as a
/// repair of one of them writes it, and key types that differ are no reason to refuse.
#[test]
fn json_tells_two_streams_of_one_name_apart_by_their_namespace() {
    let numbered = object(json!({"id": {"type": "integer"}, "code": {"type": "string"}}));
    let coded = object(json!({"id": {"type": "string"}, "code": {"type": "string"}}));
    let ids = object(json!({"id": {"type": "integer"}}));
    let codes = object(json!({"code": {"type": "string"}}));
    let billing = r#"["billing","orders"]"#;
    let retail = r#"["retail","orders"]"#;

    let mut files = json!({"type": "gcs"});
    let mut apart = selection(vec![
        stream(billing, Some(numbered.clone()), &["id"]),
        stream(retail, Some(coded.clone()), &["code"]),
    ]);
    apart.per_stream = true;
    apply(&mut files, Some(json!("json")), &apart).unwrap();
    assert_eq!(files["stream_schemas"][billing], ids);
    assert_eq!(files["stream_schemas"][retail], codes);

    let mut tables = json!({"type": "postgres"});
    let mut unlike = selection(vec![
        stream(billing, Some(numbered), &["id"]),
        stream(retail, Some(coded), &["id"]),
    ]);
    unlike.split_if_needed = true;
    apply(&mut tables, Some(json!("json")), &unlike).unwrap();
    assert_eq!(tables["stream_schemas"][billing], ids);
    assert_eq!(
        tables["stream_schemas"][retail],
        object(json!({"id": {"type": "string"}}))
    );
}

#[test]
fn json_refuses_key_types_one_column_cannot_hold() {
    let selection = selection(vec![
        stream(
            "orders",
            Some(object(json!({"id": {"type": "integer"}}))),
            &["id"],
        ),
        stream(
            "customers",
            Some(object(json!({"id": {"type": "string"}}))),
            &["id"],
        ),
    ]);
    let mut destination = json!({"type": "postgres"});
    let failure = apply(&mut destination, Some(json!("json")), &selection).unwrap_err();
    assert_eq!(failure.0[0].code, "CLY-DESTINATION-SCHEMA-INCOMPATIBLE");
    assert_eq!(
        failure.0[0].message,
        "The streams give key column id types one column cannot hold. Select them in separate pipelines."
    );
}

/// A table destination gives `json` one schema of keys where one can hold them, so the tables of a
/// Pipeline of 0.1.x keep their columns; only key types no column holds give each stream its own.
#[test]
fn json_splits_a_table_destination_only_for_keys_one_column_cannot_hold() {
    let orders = object(json!({"id": {"type": "integer"}}));
    let customers = object(json!({"email": {"type": "string"}}));
    let mut one = json!({"type": "postgres"});
    let mut held = selection(vec![
        stream("orders", Some(orders.clone()), &["id"]),
        stream("customers", Some(customers), &["email"]),
    ]);
    held.split_if_needed = true;
    apply(&mut one, Some(json!("json")), &held).unwrap();
    assert!(one.get("stream_schemas").is_none());

    let slugs = object(json!({"id": {"type": "string"}}));
    let mut split = json!({"type": "postgres"});
    let mut unlike = selection(vec![
        stream("orders", Some(orders.clone()), &["id"]),
        stream("customers", Some(slugs.clone()), &["id"]),
    ]);
    unlike.split_if_needed = true;
    apply(&mut split, Some(json!("json")), &unlike).unwrap();
    assert_eq!(split["schema"], orders);
    assert_eq!(
        split["stream_schemas"],
        json!({"orders": orders, "customers": slugs})
    );
}

#[test]
fn flat_opens_objects_and_leaves_lists() {
    let list = json!({"type": "array", "items": object(json!({"sku": {"type": "string"}}))});
    assert_eq!(
        columns(json!({
            "id": {"type": "integer"},
            "customer": object(json!({
                "name": {"type": "string"},
                "address": object(json!({"city": {"type": "string"}}))
            })),
            "items": list.clone(),
            "labels": {"type": "object"}
        })),
        json!({
            "id": {"type": "integer"},
            "customer_name": {"type": ["string", "null"], "x-clyote-path": ["customer", "name"]},
            "customer_address_city":
                {"type": ["string", "null"], "x-clyote-path": ["customer", "address", "city"]},
            "items": list,
            "labels": {"type": "object"}
        })
    );
}

#[test]
fn flat_stops_at_five_levels() {
    let deep = ["e", "d", "c", "b"]
        .iter()
        .fold(object(json!({"f": {"type": "string"}})), |inner, name| {
            object(json!({ (*name): inner }))
        });
    assert_eq!(
        columns(json!({ "a": deep })),
        json!({"a_b_c_d_e": {
            "type": ["object", "null"],
            "properties": {"f": {"type": "string"}},
            "x-clyote-path": ["a", "b", "c", "d", "e"]
        }})
    );
}

#[test]
fn flat_keeps_a_key_object_closed() {
    let schema = object(json!({"customer": object(json!({"id": {"type": "integer"}}))}));
    let (written, errors) = flat_within(schema.clone(), &["customer"], usize::MAX);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(written, schema);
}

#[test]
fn flat_opens_an_object_or_null() {
    let name = json!({"name": {"type": "string"}});
    let plain = object(name.clone());
    for property in [
        json!({"type": ["object", "null"], "properties": name}),
        json!({"type": "object", "nullable": true, "properties": name}),
        json!({"anyOf": [plain, {"type": "null"}]}),
        json!({"oneOf": [{"type": "null"}, plain]}),
    ] {
        assert_eq!(
            columns(json!({"customer": property})),
            json!({"customer_name": {"type": ["string", "null"], "x-clyote-path": ["customer", "name"]}}),
            "{property}"
        );
    }
}

#[test]
fn flat_leaves_an_object_or_text_as_json() {
    let inner = json!({"name": {"type": "string"}});
    let plain = object(inner.clone());
    for property in [
        json!({"type": ["object", "string"], "properties": inner}),
        json!({"anyOf": [plain, {"type": "string"}]}),
        json!({"oneOf": [plain, {"type": "null"}, {"type": "string"}]}),
        json!({"allOf": [plain]}),
        json!({"properties": inner}),
        json!({"type": "object"}),
        json!({"type": "object", "properties": {}}),
    ] {
        let properties = json!({"customer": property});
        assert_eq!(columns(properties.clone()), properties, "{property}");
    }
}

#[test]
fn flat_keeps_an_object_closed_when_an_inner_field_has_no_one_type() {
    for inner in [
        json!({}),
        json!(true),
        json!({"description": "anything"}),
        json!({"type": "null"}),
        json!({"type": ["string", "integer"]}),
        json!({"anyOf": [{"type": "string"}, {"type": "integer"}]}),
        json!({"allOf": [{"type": "string"}]}),
    ] {
        let properties =
            json!({"customer": object(json!({"name": {"type": "string"}, "x": inner}))});
        assert_eq!(columns(properties.clone()), properties, "{inner}");
    }
    // Only the object that holds the field stays closed.
    let odd = object(json!({"x": {}}));
    assert_eq!(
        columns(json!({"customer": object(json!({"name": {"type": "string"}, "odd": odd}))})),
        json!({
            "customer_name": {"type": ["string", "null"], "x-clyote-path": ["customer", "name"]},
            "customer_odd": {
                "type": ["object", "null"],
                "properties": {"x": {}},
                "x-clyote-path": ["customer", "odd"]
            }
        })
    );
}

#[test]
fn an_opened_column_has_its_type_written_in_full() {
    let (schema, errors) = flat_within(
        json!({
            "type": "object",
            "$defs": {"day": {"type": "string", "format": "date"}},
            "properties": {"order": object(json!({
                "day": {"$ref": "#/$defs/day"},
                "note": {"anyOf": [{"type": "string"}, {"type": "null"}], "description": "free"}
            }))}
        }),
        &[],
        usize::MAX,
    );
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        schema["properties"],
        json!({
            "order_day":
                {"type": ["string", "null"], "format": "date", "x-clyote-path": ["order", "day"]},
            "order_note": {
                "type": ["string", "null"],
                "description": "free",
                "x-clyote-path": ["order", "note"]
            }
        })
    );
}

#[test]
fn an_opened_column_holds_null_beside_its_enum_and_const() {
    let columns = columns(json!({"order": object(json!({
        "state": {"type": "string", "enum": ["open", "closed"]},
        "kind": {"type": "string", "const": "order"},
        "note": {"type": ["string", "null"], "enum": ["a", null], "nullable": true}
    }))}));
    assert_eq!(
        columns,
        json!({
            "order_state": {
                "type": ["string", "null"],
                "enum": ["open", "closed", null],
                "x-clyote-path": ["order", "state"]
            },
            "order_kind": {
                "type": ["string", "null"],
                "enum": ["order", null],
                "x-clyote-path": ["order", "kind"]
            },
            "order_note": {
                "type": ["string", "null"],
                "enum": ["a", null],
                "x-clyote-path": ["order", "note"]
            }
        })
    );
}

#[test]
fn flat_refuses_the_name_of_a_key_the_schema_does_not_declare() {
    let schema = object(json!({"customer": object(json!({"id": {"type": "integer"}}))}));
    // A primary key, a cursor and a name that differs only in upper case.
    for key in ["customer_id", "Customer_ID"] {
        let (_, errors) = flat_within(schema.clone(), &[key], usize::MAX);
        assert_eq!(
            errors,
            [format!(
                "{key} and customer.id both give column customer_id. Leave one out of the stream's schema, or use record_as: fields."
            )]
        );
    }
    let (_, errors) = flat_within(schema, &["updated_at"], usize::MAX);
    assert!(errors.is_empty(), "{errors:?}");
}

#[test]
fn json_writes_in_full_a_reference_to_a_column_it_leaves_out() {
    let schema = object(json!({
        "customer": object(json!({"id": {"type": "integer"}})),
        "id": {"$ref": "#/properties/customer/properties/id"}
    }));
    let kept = keys_only(Some(&schema), &BTreeSet::from(["id".to_owned()]));
    assert_eq!(kept["properties"], json!({"id": {"type": "integer"}}));
}

#[test]
fn a_reference_into_an_opened_object_is_written_in_full() {
    let (schema, errors) = flat_within(
        json!({
            "type": "object",
            "properties": {
                "customer": object(json!({"name": {"type": "string"}})),
                "names": {"type": "array", "items": {"$ref": "#/properties/customer/properties/name"}},
                "payer": {"$ref": "#/properties/customer"}
            }
        }),
        &[],
        usize::MAX,
    );
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        schema["properties"]["names"],
        json!({"type": "array", "items": {"type": "string"}})
    );
    // A field that is a reference to an object is opened as the object is.
    assert_eq!(
        schema["properties"]["payer_name"],
        json!({"type": ["string", "null"], "x-clyote-path": ["payer", "name"]})
    );
    assert!(!schema.to_string().contains("#/properties/"), "{schema}");
}

#[test]
fn flat_follows_a_local_ref_and_stops_at_a_recursive_one() {
    let (schema, errors) = flat_within(
        json!({
            "type": "object",
            "$defs": {"node": object(json!({
                "name": {"type": "string"},
                "parent": {"$ref": "#/$defs/node"}
            }))},
            "properties": {"owner": {"$ref": "#/$defs/node"}}
        }),
        &[],
        usize::MAX,
    );
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        schema["properties"],
        json!({
            "owner_name": {"type": ["string", "null"], "x-clyote-path": ["owner", "name"]},
            "owner_parent": {
                "type": ["object", "null"],
                "properties": {"name": {"type": "string"}, "parent": {"$ref": "#/$defs/node"}},
                "x-clyote-path": ["owner", "parent"]
            }
        })
    );
}

#[test]
fn flat_refuses_two_fields_of_one_name_and_names_both() {
    let (_, errors) = flat_within(
        object(json!({
            "customer": object(json!({"id": {"type": "integer"}})),
            "customer_id": {"type": "integer"}
        })),
        &[],
        usize::MAX,
    );
    assert_eq!(
        errors,
        [
            "customer.id and customer_id both give column customer_id. Leave one out of the stream's schema, or use record_as: fields."
        ]
    );
    // Names that differ only in upper case are one column to most destinations.
    let (_, errors) = flat_within(
        object(json!({
            "a": object(json!({"B": {"type": "integer"}})),
            "A_b": {"type": "integer"}
        })),
        &[],
        usize::MAX,
    );
    assert_eq!(errors.len(), 1, "{errors:?}");
    // Two top-level fields are written as with `fields`.
    columns(json!({"Name": {"type": "string"}, "name": {"type": "string"}}));
}

#[test]
fn flat_refuses_an_opened_column_that_takes_a_name_clyote_writes() {
    let (_, errors) = flat_within(
        object(json!({
            "_clyote": object(json!({"record_json": {"type": "string"}}))
        })),
        &[],
        usize::MAX,
    );
    assert_eq!(
        errors,
        [
            "_clyote.record_json gives column _clyote_record_json, a reserved name. Leave the field out of the stream's schema, or use record_as: fields."
        ]
    );
    // The prefix an enrich stage's own columns take is refused as well.
    let (_, errors) = flat_within(
        object(json!({
            "_clyote": object(json!({"enrich_status": {"type": "string"}}))
        })),
        &[],
        usize::MAX,
    );
    assert_eq!(
        errors,
        [
            "_clyote.enrich_status gives column _clyote_enrich_status, a reserved name. Leave the field out of the stream's schema, or use record_as: fields."
        ]
    );
}

#[test]
fn flat_refuses_a_name_the_destination_cannot_hold() {
    let schema = object(json!({
        "a_top_level_field": {"type": "string"},
        "customer": object(json!({"address": {"type": "string"}}))
    }));
    let (_, errors) = flat_within(schema, &[], 10);
    assert_eq!(
        errors,
        [
            "Column of customer.address has 16 bytes; postgres takes 10. Leave the field out of the stream's schema, or use record_as: fields."
        ]
    );
}

#[test]
fn an_opened_column_is_never_required() {
    let (schema, errors) = flat_within(
        json!({
            "type": "object",
            "required": ["id", "customer"],
            "properties": {
                "id": {"type": "integer"},
                "customer": {
                    "type": "object",
                    "required": ["name"],
                    "properties": {"name": {"type": "string"}}
                }
            }
        }),
        &[],
        usize::MAX,
    );
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(schema["required"], json!(["id"]));
}

#[test]
fn a_path_annotation_of_the_input_is_removed() {
    let annotated = json!({"type": "string", "x-clyote-path": ["customer", "name"]});
    let mut destination = json!({
        "type": "postgres",
        "schema": object(json!({"customer_name": annotated})),
        "stream_schemas": {"orders": object(json!({"customer_name": annotated}))}
    });
    assert_eq!(
        apply(&mut destination, None, &selection(Vec::new())).unwrap(),
        (RecordAs::Fields, true)
    );
    let plain = object(json!({"customer_name": {"type": "string"}}));
    assert_eq!(destination["schema"], plain);
    assert_eq!(destination["stream_schemas"]["orders"], plain);
}

#[test]
fn a_destination_without_a_table_refuses_json_and_flat() {
    for destination_type in ["kafka", "pubsub", "devnull"] {
        for word in ["json", "flat"] {
            assert_eq!(
                refusal(
                    json!({"type": destination_type}),
                    json!(word),
                    &selection(Vec::new())
                ),
                (
                    "CLY-RECORD-AS-UNSUPPORTED",
                    "This destination writes no table: each message holds the whole record. Remove record_as."
                ),
                "{destination_type} {word}"
            );
        }
        let mut destination = json!({"type": destination_type});
        assert!(
            apply(
                &mut destination,
                Some(json!("fields")),
                &selection(Vec::new())
            )
            .is_ok()
        );
    }
}

#[test]
fn a_view_source_refuses_json_and_flat() {
    register(Arc::new(Stub {
        id: "recordasview",
        committed_key: Some("_clyote_raw_id"),
        text: false,
    }))
    .unwrap();
    let mut selection = selection(Vec::new());
    selection.source_type = "recordasview";
    for word in ["json", "flat"] {
        assert_eq!(
            refusal(json!({"type": "postgres"}), json!(word), &selection),
            (
                "CLY-RECORD-AS-UNSUPPORTED",
                "A view source reads a table whose columns are already chosen. Set record_as in the pipeline that writes it."
            ),
            "{word}"
        );
    }
}

#[test]
fn a_source_of_text_values_takes_json_and_refuses_flat() {
    register(Arc::new(Stub {
        id: "recordastext",
        committed_key: None,
        text: true,
    }))
    .unwrap();
    let mut selection = selection(Vec::new());
    selection.source_type = "recordastext";
    assert_eq!(
        refusal(json!({"type": "postgres"}), json!("flat"), &selection),
        (
            "CLY-RECORD-AS-UNSUPPORTED",
            "This source gives an object as text, so flat has nothing to open. Use record_as: fields or json."
        )
    );
    let mut destination = json!({"type": "postgres"});
    assert!(apply(&mut destination, Some(json!("json")), &selection).is_ok());
}

#[test]
fn a_stage_destination_refuses_record_as() {
    let (_, errors) = crate::documents::check_destination_block(
        &json!({"destination": {"manifest": "postgres", "record_as": "json"}}),
    );
    assert!(
        errors
            .iter()
            .any(|error| error.code == "CLY-DOCUMENT-UNKNOWN-FIELD"
                && error.path == "/destination/record_as"),
        "{errors:?}"
    );
    // The tables of a stage are its own: the extraction's word leaves them as they are.
    let read = json!({"type": "postgres", "schema": object(json!({"id": {"type": "integer"}}))});
    let mut destination = read.clone();
    let mut selection = selection(vec![stream("orders", None, &[])]);
    selection.stage = true;
    assert_eq!(
        apply(&mut destination, Some(json!("json")), &selection).unwrap(),
        (RecordAs::Fields, true)
    );
    assert_eq!(destination, read);
}

#[test]
fn protect_on_an_inner_field_gives_the_hashed_column() {
    crate::secrets::register_syntax(Arc::new(crate::secrets::EnvSyntax));
    let protected = crate::protect::Declared::parse(&json!({
        "protect_key": "env:PROTECT_KEY",
        "streams": [{
            "name": "orders",
            "protect": {"customer.email": "hash", "customer.phone": "drop"}
        }]
    }))
    .unwrap();
    let mut destination = json!({"type": "postgres", "schema": object(json!({
        "customer": object(json!({
            "email": {"type": "string"},
            "phone": {"type": "string"}
        }))
    }))});
    protected.rewrite_destination(&mut destination, false);
    let errors = flatten(
        &mut destination,
        &selection(vec![stream("orders", None, &[])]),
        usize::MAX,
    );
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        destination["schema"]["properties"],
        json!({"customer_email": {"type": ["string", "null"], "x-clyote-path": ["customer", "email"]}})
    );
}

#[test]
fn protect_reaches_the_columns_opened_through_a_reference() {
    crate::secrets::register_syntax(Arc::new(crate::secrets::EnvSyntax));
    let protected = crate::protect::Declared::parse(&json!({
        "protect_key": "env:PROTECT_KEY",
        "streams": [{
            "name": "orders",
            "protect": {
                "customer.email": "drop",
                "customer.ssn": "hash",
                "customer.address": "hash",
                "payer.document": "drop"
            }
        }]
    }))
    .unwrap();
    let read = json!({
        "type": "object",
        "$defs": {
            "Customer": object(json!({
                "email": {"type": "string"},
                "ssn": {"type": "integer"},
                "address": object(json!({"city": {"type": "string"}}))
            })),
            "Payer": object(json!({"document": {"type": "string"}}))
        },
        "properties": {
            "customer": {"$ref": "#/$defs/Customer"},
            "payer": {"$ref": "#/$defs/Payer"}
        }
    });
    let mut destination = json!({"type": "postgres", "schema": read});
    protected.rewrite_destination(&mut destination, false);
    let stream = Stream::new("orders", None, &[], None, &protected);
    let errors = flatten(&mut destination, &selection(vec![stream]), usize::MAX);
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(
        destination["schema"]["properties"],
        json!({
            "customer_address": {"type": ["string", "null"], "x-clyote-path": ["customer", "address"]},
            "customer_ssn": {"type": ["string", "null"], "x-clyote-path": ["customer", "ssn"]},
            // Every field of it is dropped, so it stays the one column it was.
            "payer": {"$ref": "#/$defs/Payer"}
        })
    );

    // A column another stream of the schema keeps stays.
    let mut destination = json!({"type": "postgres", "schema": read});
    let streams = vec![
        Stream::new("orders", None, &[], None, &protected),
        Stream::new("refunds", None, &[], None, &protected),
    ];
    let errors = flatten(&mut destination, &selection(streams), usize::MAX);
    assert!(errors.is_empty(), "{errors:?}");
    let columns: Vec<&String> = destination["schema"]["properties"]
        .as_object()
        .unwrap()
        .keys()
        .collect();
    assert!(
        columns.iter().any(|name| *name == "customer_email"),
        "{columns:?}"
    );
    assert!(
        columns.iter().any(|name| *name == "payer_document"),
        "{columns:?}"
    );
}

#[test]
fn two_streams_of_one_name_open_their_schema_once_with_the_keys_of_both() {
    let deep = object(
        json!({"b": object(json!({"c": object(json!({"d": object(json!({
            "e": object(json!({"f": {"type": "string"}}))
        }))}))}))}),
    );
    let schema = object(json!({
        "a": deep,
        "id": {"type": "integer"},
        "key": object(json!({"part": {"type": "string"}}))
    }));
    let read = json!({"type": "postgres", "stream_schemas": {"orders": schema}});
    let both = || {
        selection(vec![
            stream("orders", None, &["id"]),
            stream("orders", None, &["key"]),
        ])
    };

    let mut destination = read.clone();
    assert!(flatten(&mut destination, &both(), usize::MAX).is_empty());
    let columns: Vec<&String> = destination["stream_schemas"]["orders"]["properties"]
        .as_object()
        .unwrap()
        .keys()
        .collect();
    assert_eq!(columns, ["a_b_c_d_e", "id", "key"]);

    let mut destination = read;
    apply(&mut destination, Some(json!("json")), &both()).unwrap();
    let columns: Vec<&String> = destination["stream_schemas"]["orders"]["properties"]
        .as_object()
        .unwrap()
        .keys()
        .collect();
    assert_eq!(columns, ["id", "key"]);
}

#[test]
fn a_refusal_of_an_opened_column_points_at_the_field_it_comes_from() {
    let destination = json!({"schema": object(json!({
        "customer_first-name": {"type": "string", "x-clyote-path": ["customer", "first-name"]},
        "id": {"type": "integer"}
    }))});
    let mut diagnostics = [
        diagnostic(
            "CLY-DESTINATION-MAPPING-UNSUPPORTED",
            "destination",
            "/schema/properties/customer_first-name/type",
            "message",
        ),
        diagnostic(
            "CLY-DESTINATION-MAPPING-UNSUPPORTED",
            "destination",
            "/schema/properties/id",
            "message",
        ),
    ];
    nested_places(&mut diagnostics, &destination);
    assert_eq!(
        diagnostics[0].path,
        "/schema/properties/customer/properties/first-name/type"
    );
    assert_eq!(diagnostics[1].path, "/schema/properties/id");
}
