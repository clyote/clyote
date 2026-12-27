//! A sample through the commit path: a plan told to sample commits the pages it asks for to a
//! store of its own, stores no cursor, and is one commit whatever the checks say.
use clyote_core::{
    commit::*,
    date_partitioning,
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
    run_progress,
};
use clyote_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[allow(dead_code)]
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;
#[allow(dead_code)]
#[path = "date_partitioning/execution.rs"]
mod execution;
use execution::*;

/// An incremental stream that keeps one row per key.
fn project(label: &str) -> Project {
    let mut project = Project::new(label, "parquet", "append_deduped", true, false);
    project
        .destination
        .as_object_mut()
        .unwrap()
        .remove("date_partitioning");
    project
}

fn row(id: u64, revision: u64, name: &str) -> Value {
    json!({"id": id, "revision": revision, "modified": "2026-11-01T00:00:00Z", "name": name})
}

fn two_pages() -> Http {
    Http::pages(vec![
        vec![row(1, 1, "a"), row(1, 2, "b"), row(2, 1, "c")],
        vec![row(3, 1, "d")],
    ])
}

fn rows_by_id(store: &mut Store) -> BTreeMap<u64, String> {
    let mut rows = BTreeMap::new();
    for value in visible_rows(store, DestinationFormat::Parquet) {
        let id = value["id"].as_u64().unwrap();
        let name = value["name"].as_str().unwrap().to_owned();
        assert!(rows.insert(id, name).is_none(), "two rows of key {id}");
    }
    rows
}

fn commit(
    loaded: &clyote_core::ValidatedConfiguration,
    store: &mut Store,
    http: &mut Http,
) -> Result<(RunManifest, bool), RunFailure> {
    // What an earlier test of this thread noted is not this run's.
    let _ = (run_progress::take_read(), run_progress::take_cut());
    run_parts(
        loaded,
        store,
        ("r1", "a1"),
        http,
        &mut Time::new("2026-11-01T01:00:00Z"),
        &NeverCancelled,
        100,
    )
}

#[test]
fn a_sample_commits_its_pages_and_stores_no_cursor() {
    let mut loaded = project("sample-pages").load().unwrap();
    loaded.plan.set_sample_pages(1);
    let mut store = Store::new("sample-pages");
    let mut http = two_pages();

    let (manifest, _) = commit(&loaded, &mut store, &mut http).unwrap();

    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert_eq!(http.calls, 1, "one page was asked for");
    assert_eq!(
        rows_by_id(&mut store),
        BTreeMap::from([(1, "b".to_owned()), (2, "c".to_owned())])
    );
    let pointer = store.pointer();
    assert!(pointer.cursor_states.is_empty());
    assert!(pointer.active_run.is_none());
    assert_eq!(run_progress::take_read().get(STREAM), Some(&3));
    assert!(run_progress::take_cut().contains(STREAM));
}

#[test]
fn the_same_plan_without_a_sample_reads_on_and_stores_its_cursor() {
    let loaded = project("sample-control").load().unwrap();
    let mut store = Store::new("sample-control");
    let mut http = two_pages();

    commit(&loaded, &mut store, &mut http).unwrap();

    assert_eq!(http.calls, 2);
    assert!(store.pointer().cursor_states.contains_key(STREAM));
    assert!(run_progress::take_cut().is_empty());
}

#[test]
fn a_check_that_fails_is_reported_and_the_sample_stands() {
    let mut project = project("sample-quality");
    project.pipeline["streams"][0]["quality"] = json!({"min_records": {"count": 1000}});
    let mut store = Store::new("sample-quality");
    let loaded = project.load().unwrap();
    assert!(commit(&loaded, &mut store, &mut two_pages()).is_err());

    let mut sampled = project.load().unwrap();
    sampled.plan.set_sample_pages(1);
    let mut store = Store::new("sample-quality-kept");

    let (manifest, _) = commit(&sampled, &mut store, &mut two_pages()).unwrap();

    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert!(sampled.plan.quality().last_report().unwrap().failed());
    assert_eq!(rows_by_id(&mut store).len(), 2);
}

#[test]
fn a_stream_with_no_rows_is_committed_and_was_read_whole() {
    let mut loaded = project("sample-empty").load().unwrap();
    loaded.plan.set_sample_pages(1);
    let mut store = Store::new("sample-empty");

    let (manifest, _) = commit(&loaded, &mut store, &mut Http::rows(Vec::new())).unwrap();

    assert_eq!(manifest.status, TerminalStatus::Succeeded);
    assert!(store.pointer().streams.contains_key(STREAM));
    assert!(run_progress::take_cut().is_empty());
}
