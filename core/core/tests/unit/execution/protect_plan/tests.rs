use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use super::super::compile::compile;
use super::super::tests::documents;
use super::super::{ExecutionPlan, SecretRefs, SyncMode};
use crate::commit::WriteMode;
use crate::protect::{
    Action, CODE_CURSOR, CODE_FIELD_IN_USE, CODE_FIELD_UNKNOWN, CODE_INVALID, CODE_PRIMARY_KEY,
    Declared, Field, Protection, Rules,
};
use crate::sources::{SelectedSourceStream, SourceDocumentPlan, SourceStreamDefinition};

/// The codes `protect` is refused with on the plan of these documents.
fn refusals(source: &Value, pipeline: &Value) -> Vec<&'static str> {
    let mut declared = Declared::parse(pipeline).expect("a well formed protect");
    declared.follow_renames(source);
    let mut plan = compile(source, pipeline).expect("a plan");
    match plan.bind_protection(declared, source, pipeline, None) {
        Ok(()) => Vec::new(),
        Err(errors) => errors.into_iter().map(|error| error.code).collect(),
    }
}

#[test]
fn a_field_used_outside_its_record_is_refused() {
    let (mut source, mut pipeline) = documents();
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    source["streams"][0]["cursor_sync"] =
        json!({"type":"CountCursor","cursor_field":"revision","start_value":0});

    pipeline["streams"][0]["protect"] = json!({"revision": "drop"});
    assert!(refusals(&source, &pipeline).contains(&CODE_CURSOR));

    source["streams"][0]["reader"]["record_select"]["record_filter"] =
        json!({"type":"RecordFilter","condition":"{{ record['keep'] == true }}"});
    pipeline["streams"][0]["protect"] = json!({"keep": "drop"});
    assert!(refusals(&source, &pipeline).contains(&CODE_FIELD_IN_USE));
}

#[test]
fn a_primary_key_field_is_hashed_and_never_dropped() {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["primary_key"] = json!("id");
    pipeline["streams"][0]["protect"] = json!({"id": "drop"});
    assert!(refusals(&source, &pipeline).contains(&CODE_PRIMARY_KEY));
}

#[test]
fn a_schema_that_no_longer_compiles_is_refused_and_never_dropped() {
    let (source, pipeline) = documents();
    let mut plan = compile(&source, &pipeline).expect("a plan");
    let schema = json!({"type": "object", "properties": {
        "email": {"type": "string"},
        "copy": {"$ref": "#/properties/email"}
    }});
    plan.streams.get_mut(0).expect("a stream").schema_document = Some(Arc::new(schema));
    let rules = Rules {
        stream: "items".to_owned(),
        fields: vec![Field::new("email", Action::Drop)],
    };
    plan.protection = Protection::new(BTreeMap::from([(0, rules)]), None);
    assert_eq!(plan.rewrite_protected_schemas(), Err(0));
}

/// A plan of a source family with one table, `public.orders`, keyed and read by `id`.
fn table_plan() -> ExecutionPlan {
    let source = SourceDocumentPlan {
        streams: vec![SourceStreamDefinition {
            name: "orders".into(),
            namespace: Some("public".into()),
            json_schema: Some(json!({"type": "object", "properties": {
                "id": {"type": "integer"},
                "seq": {"type": "integer"},
                "email": {"type": "string"}
            }})),
            supported_sync_modes: vec![SyncMode::FullRefresh, SyncMode::Incremental],
            primary_key: vec![vec!["id".into()]],
            cursor_field: Some("seq".into()),
            cursor_kind: Some(crate::sources::SourceCursorKind::Incrementing),
            partitioned_cursor_state: false,
        }],
        selected_streams: vec![SelectedSourceStream {
            source_index: 0,
            sync_mode: SyncMode::FullRefresh,
        }],
        adapter_plan: json!({}),
    };
    ExecutionPlan::from_source_document_plan(
        source,
        Map::new(),
        SecretRefs::from_map(BTreeMap::new()),
        None,
        None,
        None,
        vec![WriteMode::Append],
    )
    .expect("a family plan")
}

fn family_refusals(plan: &mut ExecutionPlan, stream: &str, protect: Value) -> Vec<&'static str> {
    let pipeline = json!({"streams": [{"name": stream, "protect": protect}]});
    let declared = Declared::parse(&pipeline).expect("a well formed protect");
    match plan.bind_family_protection(declared, None) {
        Ok(()) => Vec::new(),
        Err(errors) => errors.into_iter().map(|error| error.code).collect(),
    }
}

#[test]
fn a_family_stream_is_bound_by_either_name_and_never_skipped() {
    for name in ["orders", "public.orders"] {
        let mut plan = table_plan();
        assert!(family_refusals(&mut plan, name, json!({"email": "drop"})).is_empty());
        assert!(plan.protection().protects(0), "{name}");
        let schema = plan.discover_streams_by_index()[&0].json_schema.clone();
        assert_eq!(
            schema.expect("a schema")["properties"].get("email"),
            None,
            "{name}"
        );
    }
    let mut plan = table_plan();
    assert_eq!(
        family_refusals(&mut plan, "customers", json!({"email": "drop"})),
        [CODE_INVALID]
    );
    for (protect, code) in [
        (json!({"mail": "drop"}), CODE_FIELD_UNKNOWN),
        (json!({"id": "drop"}), CODE_PRIMARY_KEY),
        (json!({"seq": "drop"}), CODE_CURSOR),
    ] {
        assert_eq!(
            family_refusals(&mut table_plan(), "orders", protect),
            [code]
        );
    }
}
