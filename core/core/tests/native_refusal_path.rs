//! A native manifest the compiler refuses names the block, or the field, it refused.
mod common;

use clyote_core::load_source_execution;
use common::scripted::Documents;
use serde_json::{Value, json};

fn refused(incremental: Value) -> Vec<(String, String)> {
    let documents = Documents::new();
    let source = documents.write(
        "source",
        &json!({
            "api_version": "clyote/v1", "kind": "manifest", "id": "stamped", "version": "0.1.0",
            "base_url": "https://api.example.com/v1/",
            "streams": [{
                "name": "items", "path": "items", "records_path": ["data"],
                "incremental": incremental,
                "schema": {"type": "object", "properties": {"sent": {"type": "string"}}}
            }]
        }),
    );
    let pipeline = json!({
        "id": "stamped", "streams": [{"name": "items", "sync_mode": "incremental"}]
    });
    let failure = load_source_execution(&source, pipeline)
        .err()
        .expect("the manifest is refused");
    failure
        .0
        .iter()
        .map(|item| (item.code.to_owned(), item.path.clone()))
        .collect()
}

#[test]
fn a_bare_start_beside_a_millisecond_cursor_names_the_start() {
    let found = refused(json!({
        "cursor_field": "sent", "format": "%ms", "start": "2026-01-01T00:00:00Z",
        "start_param": "since"
    }));
    assert_eq!(
        found,
        [(
            "CLY-MANIFEST-INVALID".to_owned(),
            "/streams/0/incremental/start".to_owned()
        )]
    );
}

#[test]
fn a_datetime_format_the_compiler_refuses_names_the_block() {
    let found = refused(json!({
        "cursor_field": "sent", "format": "%A %B", "start": "2026-09-01",
        "start_param": "since"
    }));
    assert_eq!(
        found,
        [(
            "CLY-MANIFEST-COMPONENT-UNSUPPORTED".to_owned(),
            "/streams/0/incremental".to_owned()
        )]
    );
}

#[test]
fn a_step_needs_the_end_of_its_window() {
    let mut incremental = json!({
        "cursor_field": "sent", "format": "%Y-%m-%d", "start": "2026-09-01",
        "start_param": "since", "step": "P1D", "granularity": "P1D"
    });
    assert_eq!(
        refused(incremental.clone()),
        [(
            "CLY-MANIFEST-INVALID".to_owned(),
            "/streams/0/incremental/end_param".to_owned()
        )]
    );
    // The same window with both bounds loads.
    incremental["end_param"] = json!("until");
    let documents = Documents::new();
    let source = documents.write(
        "source",
        &json!({
            "api_version": "clyote/v1", "kind": "manifest", "id": "stamped", "version": "0.1.0",
            "base_url": "https://api.example.com/v1/",
            "streams": [{
                "name": "items", "path": "items", "records_path": ["data"],
                "incremental": incremental,
                "schema": {"type": "object", "properties": {"sent": {"type": "string"}}}
            }]
        }),
    );
    let pipeline = json!({
        "id": "stamped", "streams": [{"name": "items", "sync_mode": "incremental"}]
    });
    assert!(load_source_execution(&source, pipeline).is_ok());
}
