use std::time::Duration;

use serde_json::json;

use super::{CommitDue, CommitPace, DUE_AFTER_FILES, DUE_AFTER_TABLES, DUE_BYTES, json_bytes};

fn seconds(count: u64) -> Duration {
    Duration::from_secs(count)
}

#[test]
fn nothing_is_due_without_rows() {
    let due = CommitDue::starting(seconds(0));
    assert!(!due.holds_rows());
    assert!(!due.is_due(seconds(10_000), DUE_AFTER_TABLES));
}

#[test]
fn a_full_part_of_rows_is_due_at_once() {
    let mut due = CommitDue::starting(seconds(0));
    due.wrote(DUE_BYTES - 1);
    assert!(!due.is_due(seconds(1), DUE_AFTER_TABLES));
    due.wrote(1);
    assert!(due.is_due(seconds(1), DUE_AFTER_TABLES));
}

#[test]
fn a_few_rows_are_due_after_the_wait_of_their_destination() {
    let mut due = CommitDue::starting(seconds(100));
    due.wrote(10);
    assert!(!due.is_due(seconds(159), DUE_AFTER_TABLES));
    assert!(due.is_due(seconds(160), DUE_AFTER_TABLES));
    assert!(!due.is_due(seconds(399), DUE_AFTER_FILES));
    assert!(due.is_due(seconds(400), DUE_AFTER_FILES));
}

#[test]
fn commits_take_at_most_a_tenth_of_the_run() {
    let mut due = CommitDue::starting(seconds(0));
    due.wrote(DUE_BYTES);
    // A commit that took 8 seconds: the next one waits 80, rows or no rows.
    due.committed(seconds(1), seconds(9));
    due.wrote(DUE_BYTES);
    assert!(!due.is_due(seconds(88), DUE_AFTER_TABLES));
    assert!(due.is_due(seconds(89), DUE_AFTER_TABLES));
}

#[test]
fn a_commit_starts_the_count_again() {
    let mut due = CommitDue::starting(seconds(0));
    due.wrote(DUE_BYTES);
    due.committed(seconds(2), seconds(2));
    assert!(!due.holds_rows());
    assert!(!due.is_due(seconds(100), DUE_AFTER_TABLES));
}

#[test]
fn the_pace_follows_the_word_and_the_quality_checks() {
    let pace = |pipeline, checks| {
        let found = CommitPace::of(&pipeline, checks);
        (found.when_due, found.often)
    };
    assert_eq!(pace(json!({}), false), (true, false));
    assert_eq!(pace(json!({}), true), (false, false));
    assert_eq!(
        pace(json!({"commit_granularity": "often"}), true),
        (true, true)
    );
    assert_eq!(
        pace(json!({"commit_granularity": "window"}), false),
        (false, false)
    );
    assert!(!CommitPace::default().when_due);
}

#[test]
fn rows_are_measured_as_json() {
    let rows = [json!({"id": 1}), json!({"id": 2})];
    assert_eq!(json_bytes(&rows), r#"[{"id":1},{"id":2}]"#.len() as u64);
}
