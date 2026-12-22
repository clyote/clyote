use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Map, Value, json};

use super::super::compile::compile;
use super::super::tests::{documents, parent_config, stream};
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
        namespace: None,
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

/// The codes `protect` of `field` is refused with when a full refresh continues.
fn continued_refusals(cursor: &str, field: &str) -> Vec<&'static str> {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["schema_source"]["schema"]["properties"][field] =
        json!({"type": "string"});
    source["streams"][0]["reader"]["paging_rule"] = json!({
        "type": "Paginator",
        "paging_mode": {"type": "CursorPaging", "cursor_value": cursor},
        "paging_token": {
            "type": "RequestOption", "inject_into": "request_parameter", "field_name": "after"
        }
    });
    pipeline["streams"][0]["protect"] = json!({field: "drop"});
    let declared = Declared::parse(&pipeline).expect("a well formed protect");
    let mut plan = compile(&source, &pipeline).expect("a plan");
    let destination = json!({"resume_full_refresh": true});
    match plan.bind_protection(declared, &source, &pipeline, Some(&destination)) {
        Ok(()) => Vec::new(),
        Err(errors) => errors.into_iter().map(|error| error.code).collect(),
    }
}

#[test]
fn a_continued_read_refuses_a_token_that_may_hold_a_protected_value() {
    for cursor in ["{{ response['next'] }}", "{{ response['meta']['cursor'] }}"] {
        assert!(continued_refusals(cursor, "email").is_empty(), "{cursor}");
    }
    for cursor in [
        "{{ last_record['email'] }}",
        "{{ response['items'][-1]['email'] }}",
        "{{ response }}",
    ] {
        assert_eq!(
            continued_refusals(cursor, "email"),
            [CODE_FIELD_IN_USE],
            "{cursor}"
        );
    }
}

#[test]
fn a_stream_does_not_protect_what_partitions_it() {
    let (mut source, pipeline) = documents();
    for field in ["email", "customer_email", "note"] {
        source["streams"][0]["schema_source"]["schema"]["properties"][field] =
            json!({"type": "string"});
    }
    source["streams"][0]["reader"]["partition_by"] = json!({
        "type": "ParentPartitions",
        "parent_links": [parent_config("parent_a", "email", "customer_email")]
    });
    source["streams"]
        .as_array_mut()
        .expect("streams")
        .push(stream("parent_a"));
    for (field, refused) in [("email", true), ("customer_email", true), ("note", false)] {
        let mut pipeline = pipeline.clone();
        pipeline["streams"][0]["protect"] = json!({field: "drop"});
        let expected: &[&str] = if refused { &[CODE_FIELD_IN_USE] } else { &[] };
        assert_eq!(refusals(&source, &pipeline), expected, "{field}");
    }
}

#[test]
fn an_added_field_neither_reads_nor_writes_a_protected_one() {
    let (mut source, mut pipeline) = documents();
    for field in ["email", "note", "domain"] {
        source["streams"][0]["schema_source"]["schema"]["properties"][field] =
            json!({"type": "string"});
    }
    pipeline["streams"][0]["protect"] = json!({"email": "drop"});
    for (path, value, refused) in [
        ("domain", "{{ record['email'] }}", true),
        ("email", "{{ record['note'] }}", true),
        ("domain", "{{ record['note'] }}", false),
    ] {
        source["streams"][0]["transformations"] = json!([{
            "type": "FieldAdd",
            "fields": [{"type": "FieldSpec", "path": [path], "value": value}]
        }]);
        let expected: &[&str] = if refused { &[CODE_FIELD_IN_USE] } else { &[] };
        assert_eq!(refusals(&source, &pipeline), expected, "{path} {value}");
    }
}

#[test]
fn a_dotted_path_does_not_go_into_a_column_that_is_one_text() {
    let flat = |protect: Value| {
        let mut plan = table_plan();
        let streams = &mut plan
            .source_document_plan
            .as_mut()
            .expect("a family")
            .streams;
        streams[0].json_schema = Some(json!({"type": "object", "properties": {
            "id": {"type": "integer"},
            "seq": {"type": "integer"},
            "address": {"type": "string"},
            "geo.city": {"type": "string"}
        }}));
        let pipeline = json!({"streams": [{"name": "orders", "protect": protect}]});
        let mut declared = Declared::parse(&pipeline).expect("a well formed protect");
        declared.flat = true;
        match plan.bind_family_protection(declared, None) {
            Ok(()) => Vec::new(),
            Err(errors) => errors.into_iter().map(|error| error.code).collect(),
        }
    };
    assert_eq!(
        flat(json!({"address.street": "drop"})),
        [CODE_FIELD_UNKNOWN]
    );
    assert!(flat(json!({"address": "drop"})).is_empty());
    assert!(flat(json!({"geo.city": "drop"})).is_empty());
}

#[test]
fn a_position_inside_the_records_of_an_event_is_found_in_the_record() {
    let path = |parts: &[&str]| {
        parts
            .iter()
            .map(|part| (*part).to_owned())
            .collect::<Vec<_>>()
    };
    let records = path(&["data"]);
    for position in [&["data", "email"][..], &["data", "0", "email"], &["email"]] {
        assert_eq!(
            super::in_record(&path(position), &records),
            path(&["email"]),
            "{position:?}"
        );
    }
    assert_eq!(
        super::in_record(&path(&["resume", "seq"]), &records),
        path(&["resume", "seq"])
    );
}

#[test]
fn a_sync_token_read_from_a_protected_field_is_refused() {
    let (mut source, mut pipeline) = documents();
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    source["version"] = json!("7.45.0");
    for field in ["email", "sync"] {
        source["streams"][0]["schema_source"]["schema"]["properties"][field] =
            json!({"type": "string"});
    }
    source["streams"][0]["cursor_sync"] = json!({
        "type": "TokenCursor", "token_path": ["meta", "sync"], "initial_token": "*",
        "token_option": {"type": "RequestOption", "inject_into": "request_parameter",
            "field_name": "sync"}
    });
    pipeline["streams"][0]["protect"] = json!({"email": "drop"});
    assert!(refusals(&source, &pipeline).is_empty());
    pipeline["streams"][0]["protect"] = json!({"sync": "drop"});
    assert!(refusals(&source, &pipeline).contains(&CODE_CURSOR));
}
