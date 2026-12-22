use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::*;
use crate::protect::{Action, Field, Rules};

fn at(text: &str) -> DateTime<Utc> {
    parse_cursor_time(text).unwrap()
}

/// One run over `rows` of `(cursor value, row)`: what it delivers and what it commits.
fn run(
    committed: Option<DateTime<Utc>>,
    delivered: BTreeMap<String, u32>,
    rows: &[(&str, Value)],
) -> (Vec<Value>, ExecutionOutcome) {
    let mut cursor = DateCursor::resume(committed, delivered);
    let mut read = Vec::new();
    for (value, row) in rows {
        if cursor.admit(at(value), row).unwrap() {
            read.push(row.clone());
        }
    }
    let mut outcome = ExecutionOutcome::new();
    cursor.finish(0, &mut outcome).unwrap();
    (read, outcome)
}

#[test]
fn a_row_of_the_committed_instant_is_delivered_once_and_a_changed_one_again() {
    let first = [
        ("2026-01-01T09:00:00Z", json!({"id": 1, "status": "paid"})),
        ("2026-01-01T10:00:00Z", json!({"id": 7, "status": "new"})),
    ];
    let (read, outcome) = run(None, BTreeMap::new(), &first);
    assert_eq!(read.len(), 2);
    assert_eq!(
        outcome.next_cursor_states[&0],
        json!("2026-01-01T10:00:00.000000Z")
    );
    let held = outcome.cursor_boundary[&0].clone();
    assert_eq!(held.len(), 1);

    // Row 7 changed again within the same second, and row 8 carries the same value.
    let second = [
        ("2026-01-01T10:00:00Z", json!({"id": 7, "status": "paid"})),
        ("2026-01-01T10:00:00Z", json!({"id": 8, "status": "new"})),
    ];
    let committed = Some(at("2026-01-01T10:00:00Z"));
    let (read, outcome) = run(committed, held, &second);
    assert_eq!(read, [second[0].1.clone(), second[1].1.clone()]);
    let held = outcome.cursor_boundary[&0].clone();
    assert_eq!(held.len(), 2);

    // Nothing changed: nothing is delivered, and the same rows stay known.
    let (read, outcome) = run(committed, held.clone(), &second);
    assert!(read.is_empty());
    assert_eq!(outcome.cursor_boundary[&0], held);

    // Row 7 went back to what it held before: that is a change too.
    let back = [
        ("2026-01-01T10:00:00Z", json!({"id": 7, "status": "new"})),
        second[1].clone(),
    ];
    let (read, _) = run(committed, held, &back);
    assert_eq!(read, [back[0].1.clone()]);
}

#[test]
fn rows_that_differ_only_in_a_long_number_are_different_rows() {
    let rows = [(
        "2026-01-01T10:00:00Z",
        serde_json::from_str::<Value>(r#"{"id":9007199254740993}"#).unwrap(),
    )];
    let (_, outcome) = run(None, BTreeMap::new(), &rows);
    let held = outcome.cursor_boundary[&0].clone();
    let other = [(
        "2026-01-01T10:00:00Z",
        serde_json::from_str::<Value>(r#"{"id":9007199254740992}"#).unwrap(),
    )];
    let (read, _) = run(Some(at("2026-01-01T10:00:00Z")), held, &other);
    assert_eq!(read.len(), 1);
}

#[test]
fn a_run_without_rows_keeps_the_committed_value() {
    let (read, outcome) = run(Some(at("2026-01-02")), BTreeMap::new(), &[]);
    assert!(read.is_empty());
    assert_eq!(
        outcome.next_cursor_states[&0],
        json!("2026-01-02T00:00:00.000000Z")
    );
    assert!(outcome.cursor_boundary.is_empty());
    let (_, outcome) = run(None, BTreeMap::new(), &[]);
    assert!(outcome.next_cursor_states.is_empty());
}

#[test]
fn more_rows_at_one_instant_than_are_kept_are_delivered_again_and_not_lost() {
    let rows: Vec<(&str, Value)> = (0..=MAX_BOUNDARY_RECORD_DIGESTS)
        .map(|id| ("2026-01-01T10:00:00Z", json!({ "id": id })))
        .collect();
    let (_, outcome) = run(None, BTreeMap::new(), &rows);
    assert!(outcome.cursor_boundary.is_empty());
}

/// The state keeps the digests: none is of a row that holds a protected value, and the next run
/// still knows the row.
#[test]
fn a_protected_row_is_digested_as_protect_leaves_it() {
    let rules = Rules {
        stream: "people".to_owned(),
        namespace: None,
        fields: vec![
            Field::new("email", Action::Hash),
            Field::new("card", Action::Drop),
        ],
    };
    let protection = Protection::new(BTreeMap::from([(0, rules)]), Some("env:HASH_KEY"))
        .with_key("k".repeat(32))
        .expect("the key is long enough");
    let row = json!({"id": 7, "email": "canary@example.org", "card": "CANARY-4111"});
    let instant = at("2026-01-01T10:00:00Z");
    let read = |committed, delivered| {
        let mut cursor = DateCursor::resume(committed, delivered).protected_by(&protection, 0);
        let admitted = cursor.admit(instant, &row).unwrap();
        let mut outcome = ExecutionOutcome::new();
        cursor.finish(0, &mut outcome).unwrap();
        (admitted, outcome.cursor_boundary[&0].clone())
    };
    let digest = |row: &Value| sha256_hex(serde_json::to_vec(row).unwrap());
    let written = protection
        .guard(0)
        .clear(row.clone())
        .unwrap()
        .0
        .into_value();

    let (admitted, held) = read(None, BTreeMap::new());
    assert!(admitted);
    assert!(!held.contains_key(&digest(&row)), "a digest of the raw row");
    assert_eq!(held, BTreeMap::from([(digest(&written), 1)]));

    let (admitted, again) = read(Some(instant), held.clone());
    assert!(!admitted);
    assert_eq!(again, held);
}

#[test]
fn a_row_below_the_committed_value_is_a_bad_response() {
    let mut cursor = DateCursor::resume(Some(at("2026-01-02")), BTreeMap::new());
    assert_eq!(
        cursor.admit(at("2026-01-01"), &json!({})),
        Err(ExecutionError::Response)
    );
}

#[test]
fn a_cursor_column_that_does_not_fit_the_stream_is_refused_by_name() {
    assert!(check_cursor_column(false, CursorColumn::Integer, "t", "c").is_ok());
    assert!(check_cursor_column(true, CursorColumn::Time, "t", "c").is_ok());
    for (datetime, column, code) in [
        (false, CursorColumn::Time, CURSOR_NEEDS_DATETIME_CODE),
        (true, CursorColumn::Integer, CURSOR_NEEDS_INCREMENTING_CODE),
        (false, CursorColumn::Other, CURSOR_TYPE_CODE),
        (true, CursorColumn::Other, CURSOR_TYPE_CODE),
    ] {
        let error = check_cursor_column(datetime, column, "shop.orders", "updated_at").unwrap_err();
        assert_eq!(error.code(), code);
        let ExecutionError::SourceRefused(refusal) = &error else {
            panic!("{error:?}");
        };
        let line = refusal.line();
        assert!(line.starts_with(code), "{line}");
        assert!(
            line.contains("Table shop.orders, column updated_at."),
            "{line}"
        );
    }
    let needs = check_cursor_column(false, CursorColumn::Time, "t", "c").unwrap_err();
    let ExecutionError::SourceRefused(refusal) = needs else {
        panic!("refused");
    };
    assert!(refusal.line().contains("cursor_kind: datetime"));
}

#[test]
fn null_rows_are_counted_in_the_refusal() {
    assert!(check_cursor_nulls(0, "t", "c").is_ok());
    let one = check_cursor_nulls(1, "t", "c").unwrap_err().to_string();
    assert!(one.contains("1 row holds NULL"), "{one}");
    let many = check_cursor_nulls(42, "t", "c").unwrap_err();
    assert_eq!(many.code(), CURSOR_NULL_CODE);
    assert!(many.to_string().contains("42 rows hold NULL"), "{many}");
}

#[test]
fn a_stream_entry_names_the_kind_of_its_cursor() {
    let kind = |entry: Value| entry_cursor_is_datetime(&entry);
    assert_eq!(kind(json!({"name": "t"})), Some(false));
    assert_eq!(kind(json!({"cursor_field": "c"})), Some(false));
    assert_eq!(
        kind(json!({"cursor_field": "c", "cursor_kind": "incrementing"})),
        Some(false)
    );
    assert_eq!(
        kind(json!({"cursor_field": "c", "cursor_kind": "datetime"})),
        Some(true)
    );
    assert_eq!(kind(json!({"cursor_kind": "datetime"})), None);
    assert_eq!(
        kind(json!({"cursor_field": "c", "cursor_kind": "timestamp"})),
        None
    );
}

#[test]
fn a_date_and_a_time_without_a_zone_are_read_as_utc() {
    assert_eq!(at("2026-01-02").to_rfc3339(), "2026-01-02T00:00:00+00:00");
    assert_eq!(at("2026-01-02T03:04:05"), at("2026-01-02T03:04:05Z"));
    assert!(parse_cursor_time("yesterday").is_none());
}
