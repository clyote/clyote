use serde_json::{Value, json};

use super::super::compile::compile;
use super::super::tests::documents;
use crate::protect::{CODE_CURSOR, CODE_FIELD_IN_USE, CODE_PRIMARY_KEY, Declared};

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
