use super::*;
use crate::commit::tests::*;
use crate::commit::{CommitPointer, PreparedStream};
use std::time::Duration;

const RULE: &str = "rule";
const PATH: &str = "staging/conn/run-1/attempt/stream-00000/part-00000.parquet";

fn timeout() -> Duration {
    Duration::from_secs(1)
}

fn deduplicated(run: &str, path: &str, rule: Option<&str>) -> PreparedStream {
    let mut stream = prepared(run, "items", WriteMode::AppendDeduped, path);
    stream.deduplicated_by = rule.map(str::to_owned);
    stream
}

/// Commits `stream` and answers for the view it left.
fn proven(stream: PreparedStream, rule: &str) -> bool {
    let mut store = MemoryStore::default();
    commit_for_test(&mut store, stream, timeout()).unwrap();
    let pointer: CommitPointer =
        serde_json::from_slice(&store.objects["pipelines/conn/commit-pointer.json"].bytes).unwrap();
    let objects = pointer.streams["items"].objects.clone();
    view_deduplicated_by(&mut store, "conn", "items", &objects, rule, timeout()).unwrap()
}

#[test]
fn the_record_of_the_last_object_proves_the_view() {
    assert!(proven(deduplicated("run-1", PATH, Some(RULE)), RULE));
}

#[test]
fn a_record_without_the_rule_or_with_another_proves_nothing() {
    assert!(!proven(deduplicated("run-1", PATH, None), RULE));
    assert!(!proven(deduplicated("run-1", PATH, Some("other")), RULE));
}

#[test]
fn a_delta_commit_is_not_proven() {
    let mut stream = deduplicated("run-1", PATH, Some(RULE));
    stream.dedup_delta = true;
    assert!(!proven(stream, RULE));
}

#[test]
fn an_append_commit_is_not_proven() {
    let mut stream = deduplicated("run-1", PATH, Some(RULE));
    stream.mode = WriteMode::Append;
    assert!(!proven(stream, RULE));
}

#[test]
fn an_object_the_record_did_not_stage_is_not_proven() {
    let mut store = MemoryStore::default();
    commit_for_test(
        &mut store,
        deduplicated("run-1", PATH, Some(RULE)),
        timeout(),
    )
    .unwrap();
    // As a migration leaves it: the same directory, another name.
    let rewritten = object(
        "staging/conn/run-1/attempt/stream-00000/contract-2-part-00000.parquet",
        7,
    );
    assert!(
        !view_deduplicated_by(&mut store, "conn", "items", &[rewritten], RULE, timeout()).unwrap()
    );
    let unknown = object("staging/conn/run-2/attempt/part.parquet", 8);
    assert!(
        !view_deduplicated_by(&mut store, "conn", "items", &[unknown], RULE, timeout()).unwrap()
    );
}

#[test]
fn an_empty_view_has_no_key_to_repeat() {
    let mut store = MemoryStore::default();
    assert!(view_deduplicated_by(&mut store, "conn", "items", &[], RULE, timeout()).unwrap());
}

#[test]
fn the_rule_field_is_left_out_of_a_record_that_has_none() {
    let stream = deduplicated("run-1", PATH, None);
    let value = serde_json::to_value(&stream).unwrap();
    assert!(value.get("deduplicated_by").is_none());
    let read: PreparedStream = serde_json::from_value(value).unwrap();
    assert_eq!(read, stream);
}
