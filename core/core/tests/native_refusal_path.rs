//! A native manifest the compiler refuses names the block, or the field, it refused.
mod common;

use clyote_core::load_source_execution;
use common::scripted::Documents;
use serde_json::{Value, json};

fn refused(incremental: Value) -> Vec<(String, String)> {
    findings(incremental)
        .into_iter()
        .map(|(code, path, _)| (code, path))
        .collect()
}

/// The code, the path and the message of each refusal.
fn findings(incremental: Value) -> Vec<(String, String, String)> {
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
        .map(|item| {
            (
                item.code.to_owned(),
                item.path.clone(),
                item.message.to_owned(),
            )
        })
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
fn a_datetime_format_the_compiler_refuses_names_the_key_and_the_formats() {
    for (incremental, key) in [
        (
            json!({"cursor_field": "sent", "format": "%A %B", "start": "2026-09-01"}),
            "format",
        ),
        (
            json!({"cursor_field": "sent", "format": "%Y-%m-%dT%H:%M:%S%.3f", "start": "2026-09-01"}),
            "format",
        ),
        (
            json!({
                "cursor_field": "sent", "format": "%Y-%m-%d", "start": "2026-09-01",
                "read_formats": ["%Y-%m-%d", "%b %d"]
            }),
            "read_formats/1",
        ),
        (
            json!({
                "cursor_field": "sent", "format": "%Y-%m-%d",
                "start": {"datetime": "2026-09-01", "format": "%d.%m.%Y"}
            }),
            "start/format",
        ),
    ] {
        let found = findings(incremental);
        let [(code, path, message)] = found.as_slice() else {
            panic!("one refusal: {found:?}");
        };
        assert_eq!(code, "CLY-MANIFEST-COMPONENT-UNSUPPORTED");
        assert_eq!(path, &format!("/streams/0/incremental/{key}"));
        assert!(message.contains("%Y-%m-%dT%H:%M:%SZ"), "{message}");
    }
}

#[test]
fn a_selected_stream_refused_for_its_format_names_the_key_and_the_formats() {
    let stream = |name: &str, format: &str| {
        json!({
            "name": name, "path": name, "records_path": ["data"],
            "incremental": {"cursor_field": "sent", "format": format, "start": "2026-09-01"},
            "schema": {"type": "object", "properties": {"sent": {"type": "string"}}}
        })
    };
    let documents = Documents::new();
    let source = documents.write(
        "source",
        &json!({
            "api_version": "clyote/v1", "kind": "manifest", "id": "stamped", "version": "0.1.0",
            "base_url": "https://api.example.com/v1/",
            "streams": [stream("orders", "%Y-%m-%d"), stream("items", "%.3f")]
        }),
    );
    let pipeline = json!({
        "id": "stamped", "streams": [{"name": "items", "sync_mode": "incremental"}]
    });
    let failure = load_source_execution(&source, pipeline)
        .err()
        .expect("the stream is refused");
    let [refusal] = failure.0.as_slice() else {
        panic!("one refusal: {:?}", failure.0);
    };
    assert_eq!(refusal.code, "CLY-MANIFEST-STREAM-UNSUPPORTED");
    assert!(
        refusal.path.ends_with("at /streams/1/incremental/format"),
        "{}",
        refusal.path
    );
    assert!(
        refusal.message.contains("%Y-%m-%dT%H:%M:%SZ"),
        "{}",
        refusal.message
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
