use std::sync::Arc;

use serde_json::json;

use super::*;
use crate::execution::RecordSink;
use crate::sources::RecordShape;

const KEY: &str = "0123456789abcdef0123456789abcdef";

fn protection(fields: &[(&str, Action)]) -> Protection {
    let rules = Rules {
        stream: "customers".to_owned(),
        namespace: None,
        fields: fields
            .iter()
            .map(|(path, action)| Field::new(path, *action))
            .collect(),
    };
    Protection::new(BTreeMap::from([(0, rules)]), Some("env:HASH_KEY"))
        .with_key(KEY.to_owned())
        .expect("the key is long enough")
}

fn cleared(fields: &[(&str, Action)], record: Value) -> Result<Value, ExecutionError> {
    let protection = protection(fields);
    let (cleared, _) = protection.guard(0).clear(record)?;
    Ok(cleared.into_value())
}

fn hash_of(value: Value) -> String {
    digest(KEY.as_bytes(), &value).expect("a value hashes")
}

fn number(text: &str) -> Value {
    serde_json::from_str(text).expect("a JSON number")
}

fn refusal(result: Result<Value, ExecutionError>) -> &'static str {
    match result {
        Err(ExecutionError::Protect(fault)) => fault.code,
        other => panic!("expected a protect refusal, got {other:?}"),
    }
}

#[test]
fn a_string_is_hashed_as_its_own_bytes() {
    // RFC 4231, test case 2.
    assert_eq!(
        digest(b"Jefe", &json!("what do ya want for nothing?")).unwrap(),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );
}

#[test]
fn one_value_has_one_hash_however_it_is_spelled() {
    for (spelled, text) in [
        ("10.50", "10.5"),
        ("1e2", "100"),
        ("-0.0", "0"),
        ("1E-3", "0.001"),
    ] {
        assert_eq!(hash_of(number(spelled)), hash_of(json!(text)), "{spelled}");
    }
    assert_eq!(hash_of(json!(true)), hash_of(json!("true")));
    assert_eq!(
        hash_of(number(r#"{"b":1.0,"a":[2e0]}"#)),
        hash_of(number(r#"{"a":[2],"b":1}"#))
    );
}

#[test]
fn hash_and_drop_reach_nested_fields_arrays_and_dotted_keys() {
    let record = json!({
        "id": 7,
        "email": "a@example.org",
        "phone": null,
        "address": {"street": "Main", "city": "Recife"},
        "contacts": [{"email": "b@example.org"}, {"name": "no email"}],
        "owner.name": "Ana"
    });
    let protected = cleared(
        &[
            ("email", Action::Hash),
            ("phone", Action::Hash),
            ("missing", Action::Drop),
            ("address.street", Action::Drop),
            ("contacts.email", Action::Hash),
            ("owner.name", Action::Drop),
        ],
        record,
    )
    .unwrap();
    assert_eq!(
        protected,
        json!({
            "id": 7,
            "email": hash_of(json!("a@example.org")),
            "phone": null,
            "address": {"city": "Recife"},
            "contacts": [{"email": hash_of(json!("b@example.org"))}, {"name": "no email"}]
        })
    );
}

#[test]
fn a_field_in_another_spelling_or_shape_is_refused() {
    for record in [
        json!({"Email": "a@example.org"}),
        json!({"e_mail": "a@example.org"}),
        json!({"e-mail": "a@example.org", "email": "a@example.org"}),
    ] {
        assert_eq!(
            refusal(cleared(&[("email", Action::Hash)], record)),
            CODE_FIELD_MISMATCH
        );
    }
    assert_eq!(
        refusal(cleared(
            &[("address.street", Action::Drop)],
            json!({"address": "Main 1, Recife"})
        )),
        CODE_FIELD_MISMATCH
    );
    // The names joined with dots, all of them or the first ones, are the same field.
    for (field, record) in [
        (
            "address.street",
            json!({"Address.Street": "Main 1, Recife"}),
        ),
        ("a.b.c", json!({"A.b": {"c": "x"}})),
        ("a.b.c", json!({"a.b": "x"})),
    ] {
        assert_eq!(
            refusal(cleared(&[(field, Action::Drop)], record)),
            CODE_FIELD_MISMATCH
        );
    }
    let joined = cleared(&[("a.b.c", Action::Drop)], json!({"a.b": {"c": "x"}})).unwrap();
    assert_eq!(joined, json!({"a.b": {}}));
    let both = cleared(
        &[
            ("address.street", Action::Drop),
            ("Address.Street", Action::Drop),
        ],
        json!({"address.street": "a", "Address.Street": "b", "id": 1}),
    )
    .unwrap();
    assert_eq!(both, json!({"id": 1}));
    // A sibling spelled alike is fine when it is protected too.
    let both = cleared(
        &[("email", Action::Drop), ("Email", Action::Drop)],
        json!({"email": "a", "Email": "b", "id": 1}),
    )
    .unwrap();
    assert_eq!(both, json!({"id": 1}));
}

#[test]
fn a_name_filled_by_a_rename_is_refused() {
    let protection = protection(&[("email", Action::Hash)]);
    let guard = protection.guard(0);
    let (_, absent) = guard.clear(json!({"mail": "a@example.org"})).unwrap();
    assert!(matches!(
        guard.check_renamed(&json!({"email": "a@example.org"}), absent),
        Err(ExecutionError::Protect(fault)) if fault.code == CODE_FIELD_MISMATCH
    ));
    let (record, present) = guard.clear(json!({"email": "a@example.org"})).unwrap();
    assert!(guard.check_renamed(record.value(), present).is_ok());
}

#[test]
fn a_key_under_32_bytes_is_refused() {
    let rules = Rules {
        stream: "customers".to_owned(),
        namespace: None,
        fields: vec![Field::new("email", Action::Hash)],
    };
    let protection = Protection::new(BTreeMap::from([(0, rules)]), Some("env:HASH_KEY"));
    assert_eq!(protection.unresolved_key(), Some("env:HASH_KEY"));
    assert!(matches!(
        protection.with_key("short".to_owned()),
        Err(ExecutionError::Protect(fault)) if fault.code == CODE_KEY_INVALID
    ));
}

#[derive(Default)]
struct Collect(Vec<(usize, Value)>);

impl RecordSink for Collect {
    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.0
            .extend(records.iter().map(|record| (stream_index, record.clone())));
        Ok(())
    }
}

#[test]
fn a_source_sink_protects_every_page_of_a_protected_stream() {
    let protection = protection(&[("email", Action::Drop)]);
    let record = json!({"id": 1, "email": "a@example.org"});
    let mut collected = Collect::default();
    {
        let mut sink = SourceSink::new(&mut collected, &protection);
        sink.set_shape(RecordShape::Document);
        sink.page(0, std::slice::from_ref(&record)).unwrap();
        sink.owned_page(0, vec![record.clone()]).unwrap();
        sink.page(1, std::slice::from_ref(&record)).unwrap();
        assert!(!sink.typed_page(0, &()).unwrap());
    }
    assert_eq!(
        collected.0,
        [(0, json!({"id": 1})), (0, json!({"id": 1})), (1, record)]
    );
}

#[test]
fn a_source_sink_names_the_columns_a_rule_names() {
    let protection = protection(&[("email", Action::Hash), ("address.city", Action::Drop)]);
    let mut collected = Collect::default();
    let sink = SourceSink::new(&mut collected, &protection);
    assert_eq!(
        sink.protected_columns(0),
        ["address", "address.city", "email"]
            .map(str::to_owned)
            .into()
    );
    assert!(sink.protected_columns(1).is_empty());
}

#[test]
fn a_table_names_its_columns_before_a_protected_row_and_rows_hold_no_other() {
    let protection = protection(&[("email", Action::Hash), ("address.street", Action::Drop)]);
    let mut collected = Collect::default();
    let mut sink = SourceSink::new(&mut collected, &protection);
    assert!(sink.needs_columns(0));
    assert!(!sink.needs_columns(1));
    let row = json!({"id": 1, "email": "a@example.org", "address": {"street": "Main"}});
    // No column was named.
    assert_eq!(
        refusal_of(sink.owned_page(0, vec![row.clone()])),
        CODE_FIELD_MISMATCH
    );
    // A protected field the table has no column for: mistyped, or renamed.
    for names in [vec!["id", "address"], vec!["id", "Email", "address"]] {
        assert_eq!(refusal_of(sink.columns(0, names)), CODE_FIELD_MISMATCH);
    }
    sink.columns(0, ["id", "email", "address"]).unwrap();
    // A column that appeared during the read.
    assert_eq!(
        refusal_of(sink.owned_page(0, vec![json!({"id": 2, "mail": "a@example.org"})])),
        CODE_FIELD_MISMATCH
    );
    sink.owned_page(0, vec![row]).unwrap();
    drop(sink);
    assert_eq!(
        collected.0,
        [(
            0,
            json!({"id": 1, "email": hash_of(json!("a@example.org")), "address": {}})
        )]
    );
}

#[test]
fn a_deleted_row_that_holds_only_the_key_hashes_to_the_key_of_the_inserted_row() {
    let protection = protection(&[("id", Action::Hash), ("email", Action::Hash)]);
    let mut collected = Collect::default();
    let mut sink = SourceSink::new(&mut collected, &protection);
    sink.columns(0, ["id", "email"]).unwrap();
    sink.owned_page(
        0,
        vec![
            json!({"id": 7, "email": "a@example.org", "_clyote_cdc_op": "c"}),
            // What change capture sends for a delete: the key, as text or a number.
            json!({"id": "7", "_clyote_cdc_op": "d"}),
        ],
    )
    .unwrap();
    drop(sink);
    let [(_, inserted), (_, deleted)] = &collected.0[..] else {
        panic!("two rows: {:?}", collected.0);
    };
    assert_eq!(inserted["id"], deleted["id"]);
    assert_eq!(inserted["id"], json!(hash_of(json!(7))));
    assert_eq!(deleted.get("email"), None);
}

fn refusal_of(result: Result<(), ExecutionError>) -> &'static str {
    refusal(result.map(|()| Value::Null))
}

fn codes(pipeline: Value) -> Vec<(&'static str, String)> {
    crate::secrets::register_syntax(Arc::new(crate::secrets::EnvSyntax));
    match Declared::parse(&pipeline) {
        Ok(_) => Vec::new(),
        Err(errors) => errors
            .into_iter()
            .map(|error| (error.code, error.path))
            .collect(),
    }
}

#[test]
fn a_protect_map_is_read_and_refused_by_its_place() {
    let pipeline = json!({
        "streams": [{"name": "customers", "protect": {"email": "hash", "address.street": "drop"}}],
        "output": {"protect_key": "env:HASH_KEY"}
    });
    assert!(codes(pipeline).is_empty());

    let hashed_without_key = json!({
        "streams": [{"name": "customers", "protect": {"email": "hash"}}]
    });
    assert_eq!(
        codes(hashed_without_key),
        [(CODE_KEY_REQUIRED, "/output/protect_key".to_owned())]
    );

    let malformed = json!({
        "streams": [{"name": "customers", "protect": {
            "a": "encrypt",
            "b..c": "drop",
            "d": "drop",
            "d.e": "drop"
        }}],
        "protect_key": 5
    });
    assert_eq!(
        codes(malformed),
        [
            (CODE_INVALID, "/streams/0/protect/a".to_owned()),
            (CODE_INVALID, "/streams/0/protect/b..c".to_owned()),
            (CODE_INVALID, "/streams/0/protect/d.e".to_owned()),
            (CODE_KEY_INVALID, "/output/protect_key".to_owned()),
        ]
    );
}

#[test]
fn a_schema_says_how_protected_fields_are_written() {
    let mut schema = json!({
        "type": "object",
        "required": ["id", "secret"],
        "properties": {
            "id": {"type": "integer"},
            "account": {"type": "integer"},
            "secret": {"type": "string"},
            "address": {"type": "object", "properties": {
                "street": {"type": ["string", "null"]},
                "city": {"type": "string"}
            }}
        }
    });
    let fields = [
        Field::new("account", Action::Hash),
        Field::new("secret", Action::Drop),
        Field::new("address.street", Action::Hash),
    ];
    assert_eq!(declares(&schema, &fields[0].output), Some(true));
    assert_eq!(declares(&schema, &["nope".to_owned()]), Some(false));
    assert_eq!(
        declares(&json!({"type": "object"}), &fields[0].output),
        None
    );
    schema::rewrite(&mut schema, &fields);
    assert_eq!(
        schema,
        json!({
            "type": "object",
            "required": ["id"],
            "properties": {
                "id": {"type": "integer"},
                "account": {"type": "string"},
                "address": {"type": "object", "properties": {
                    "street": {"type": ["string", "null"]},
                    "city": {"type": "string"}
                }}
            }
        })
    );
}

#[test]
fn one_shared_schema_is_split_when_streams_protect_different_fields() {
    let pipeline = json!({"streams": [
        {"name": "customers", "protect": {"email": "drop"}},
        {"name": "orders"}
    ]});
    let declared = Declared::parse(&pipeline).unwrap();
    let schema = json!({"type": "object", "properties": {"email": {"type": "string"}}});
    let mut destination = json!({ "schema": schema });
    assert!(declared.rewrite_destination(&mut destination, true));
    assert_eq!(destination["schema"], schema);
    assert_eq!(
        destination["stream_schemas"],
        json!({"customers": {"type": "object", "properties": {}}})
    );
}

#[test]
fn a_shared_schema_refuses_to_change_a_column_that_another_stream_keeps() {
    let column = json!({"type": "object", "properties": {"email": {"type": "string"}}});
    let number = json!({"type": "object", "properties": {"email": {"type": "integer"}}});
    let other = json!({"type": "object", "properties": {"total": {"type": "integer"}}});
    let found = |streams: Value, shared: &Value, orders: Option<&Value>, per_stream: bool| {
        Declared::parse(&json!({"streams": streams, "output": {"protect_key": "env:HASH_KEY"}}))
            .unwrap()
            .shared_drops(
                &json!({ "schema": shared }),
                per_stream,
                &[("customers", Some(shared)), ("orders", orders)],
            )
            .len()
    };
    let one = |action: &str| json!([{"name": "customers", "protect": {"email": action}}, {"name": "orders"}]);
    let both = |first: &str, second: &str| {
        json!([
            {"name": "customers", "protect": {"email": first}},
            {"name": "orders", "protect": {"email": second}}
        ])
    };
    assert_eq!(found(one("drop"), &column, Some(&column), false), 1);
    // A stream with no schema may hold the column; one whose schema lacks it does not.
    assert_eq!(found(one("drop"), &column, None, false), 1);
    assert_eq!(found(one("drop"), &column, Some(&other), false), 0);
    assert_eq!(found(one("drop"), &column, Some(&column), true), 0);
    assert_eq!(
        found(both("drop", "hash"), &column, Some(&column), false),
        1
    );
    assert_eq!(
        found(both("drop", "drop"), &column, Some(&column), false),
        0
    );
    // A hash changes a column only when it is not text already.
    assert_eq!(found(one("hash"), &column, Some(&column), false), 0);
    assert_eq!(found(one("hash"), &number, Some(&number), false), 1);
    assert_eq!(
        found(both("hash", "hash"), &number, Some(&number), false),
        0
    );
}

#[test]
fn a_protected_field_named_like_a_credential_is_not_an_inline_secret() {
    crate::secrets::register_syntax(Arc::new(crate::secrets::EnvSyntax));
    let found = |pipeline: Value| {
        let mut errors = Vec::new();
        crate::validation::inspect_inline_secrets(&pipeline, "pipeline", "", &mut errors);
        errors.len()
    };
    assert_eq!(
        found(json!({
            "streams": [{"name": "users", "protect": {"api_token": "hash", "password": "drop"}}],
            "output": {"protect_key": "env:HASH_KEY"}
        })),
        0
    );
    assert_eq!(
        found(json!({"streams": [{"name": "users", "protect": {"password": "hunter2"}}]})),
        1
    );
}

/// The digest a continuation is named by follows the fields, their actions and the key, and the
/// key check holds no value.
#[test]
fn a_continuation_is_named_by_the_fields_and_the_key() {
    let with = |fields: &[(&str, Action)], key: &str| {
        let rules = Rules {
            stream: "people".to_owned(),
            namespace: None,
            fields: fields
                .iter()
                .map(|(path, action)| Field::new(path, *action))
                .collect(),
        };
        Protection::new(BTreeMap::from([(0, rules)]), Some("env:HASH_KEY"))
            .with_key(key.to_owned())
            .unwrap()
    };
    let first = "a".repeat(MIN_KEY_BYTES);
    let second = "b".repeat(MIN_KEY_BYTES);
    let hashed = with(&[("email", Action::Hash)], &first);
    assert_eq!(hashed.sha256_of(1), None);
    assert_eq!(
        hashed.sha256_of(0),
        with(&[("email", Action::Hash)], &first).sha256_of(0)
    );
    for other in [
        with(&[("email", Action::Hash)], &second),
        with(&[("email", Action::Drop)], &first),
        with(&[("name", Action::Hash)], &first),
    ] {
        assert_ne!(hashed.sha256_of(0), other.sha256_of(0));
    }
    let mut definition = crate::schema_drift::StreamDefinition::default();
    with(&[("email", Action::Drop)], &first).describe(0, &mut definition);
    assert_eq!(definition.protect["email"], "drop");
    assert_eq!(definition.protect_key_check, None);
}

#[test]
fn streams_of_one_name_in_two_namespaces_are_described_apart() {
    let rules = |namespace: &str, field: &str| Rules {
        stream: "users".to_owned(),
        namespace: Some(namespace.to_owned()),
        fields: vec![Field::new(field, Action::Drop)],
    };
    let protection = Protection::new(
        BTreeMap::from([(0, rules("sales", "email")), (1, rules("staff", "phone"))]),
        None,
    );
    let lines: Vec<String> = protection
        .described()
        .iter()
        .map(ProtectedStream::line)
        .collect();
    assert_eq!(
        lines,
        [
            "Protected: sales.users: email (drop)",
            "Protected: staff.users: phone (drop)"
        ]
    );
}
