//! A datetime cursor never moves past its ceiling, the earlier of the window end and the run's
//! clock (`beyond`): a record dated after it is held to it, dropped, or fails the run.
use super::*;

/// The run clock of the test `Time` is 2026-09-27T00:00:00Z.
fn ceiling_documents(beyond: Option<&str>) -> (Value, Value) {
    let (mut source, mut pipeline) = documents();
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mut cursor = json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    });
    if let Some(beyond) = beyond {
        cursor["beyond"] = json!(beyond);
    }
    source["streams"][0]["cursor_sync"] = cursor;
    (source, pipeline)
}

fn page() -> Value {
    json!({"items":[{"id":1,"date":"2026-09-26"},{"id":2,"date":"2099-01-01"}]})
}

fn read(
    source: &Value,
    pipeline: &Value,
    page: Value,
    state: Option<Value>,
) -> (Result<ExecutionOutcome>, Sink) {
    let plan = compile(source, pipeline).unwrap();
    let mut sink = Sink::default();
    let outcome = plan.execute_with_cursor_state(
        &mut Http::new(vec![(200, page)]),
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        state.into_iter().map(|state| (0, state)).collect(),
        true,
        None,
        None,
    );
    (outcome, sink)
}

fn ids(sink: &Sink) -> Vec<i64> {
    sink.pages
        .iter()
        .flat_map(|(_, records)| records)
        .map(|record| record["id"].as_i64().unwrap())
        .collect()
}

fn seen(
    action: &'static str,
    ceiling: &str,
    observed_max: &str,
) -> (usize, crate::execution::CursorBeyondCeiling) {
    (
        0,
        crate::execution::CursorBeyondCeiling {
            action,
            records: 1,
            ceiling: parse_datetime(ceiling).unwrap(),
            observed_max: parse_datetime(observed_max).unwrap(),
        },
    )
}

#[test]
fn a_record_dated_after_the_run_clock_does_not_move_the_cursor_past_it() {
    // No `beyond`: the default holds the cursor to the clock and still delivers the record.
    let (source, pipeline) = ceiling_documents(None);
    let (outcome, sink) = read(&source, &pipeline, page(), None);
    let outcome = outcome.unwrap();
    assert_eq!(ids(&sink), [1, 2]);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-27"));
    assert_eq!(
        sink.beyond,
        [seen(
            "clamp",
            "2026-09-27T00:00:00Z",
            "2099-01-01T00:00:00Z"
        )]
    );
    // The same with `clamp` written out.
    let (source, pipeline) = ceiling_documents(Some("clamp"));
    let (outcome, _) = read(&source, &pipeline, page(), None);
    assert_eq!(outcome.unwrap().next_cursor_states[&0], json!("2026-09-27"));
}

#[test]
fn a_window_end_before_the_clock_is_the_ceiling() {
    let (mut source, pipeline) = ceiling_documents(None);
    source["streams"][0]["cursor_sync"]["end_datetime"] = json!("2026-09-20");
    let (outcome, sink) = read(
        &source,
        &pipeline,
        json!({"items":[{"id":1,"date":"2026-09-25"}]}),
        None,
    );
    assert_eq!(outcome.unwrap().next_cursor_states[&0], json!("2026-09-20"));
    assert_eq!(ids(&sink), [1]);
}

#[test]
fn a_dropped_record_is_discarded_and_counted() {
    let (source, pipeline) = ceiling_documents(Some("drop"));
    let (outcome, sink) = read(&source, &pipeline, page(), None);
    let outcome = outcome.unwrap();
    assert_eq!(ids(&sink), [1]);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-26"));
    assert_eq!(
        sink.beyond,
        [seen("drop", "2026-09-27T00:00:00Z", "2099-01-01T00:00:00Z")]
    );
}

#[test]
fn a_failing_stream_stops_on_a_record_past_its_ceiling() {
    let (source, pipeline) = ceiling_documents(Some("fail"));
    let (outcome, sink) = read(&source, &pipeline, page(), None);
    assert_eq!(outcome.err(), Some(ExecutionError::CursorBeyondCeiling));
    assert!(ids(&sink).is_empty(), "nothing is delivered");
    assert_eq!(
        sink.beyond,
        [seen("fail", "2026-09-27T00:00:00Z", "2099-01-01T00:00:00Z")]
    );
    assert_eq!(
        ExecutionError::CursorBeyondCeiling.code(),
        "CLY-EXECUTION-CURSOR-BEYOND-CEILING"
    );
    // A page inside the ceiling does not fail.
    let (outcome, _) = read(
        &source,
        &pipeline,
        json!({"items":[{"id":1,"date":"2026-09-26"}]}),
        None,
    );
    assert_eq!(outcome.unwrap().next_cursor_states[&0], json!("2026-09-26"));
}

#[test]
fn allow_keeps_the_cursor_following_the_record() {
    let (source, pipeline) = ceiling_documents(Some("allow"));
    let (outcome, sink) = read(&source, &pipeline, page(), None);
    assert_eq!(ids(&sink), [1, 2]);
    assert_eq!(outcome.unwrap().next_cursor_states[&0], json!("2099-01-01"));
    assert!(sink.beyond.is_empty());
    // Anything else is refused.
    let (source, pipeline) = ceiling_documents(Some("ignore"));
    assert!(compile(&source, &pipeline).is_err());
}

#[test]
fn an_incrementing_cursor_has_no_ceiling() {
    let (mut source, pipeline) = ceiling_documents(None);
    source["streams"][0]["cursor_sync"] = json!({"type":"CountCursor","cursor_field":"n"});
    let (outcome, sink) = read(
        &source,
        &pipeline,
        json!({"items":[{"id":1,"n":4_102_444_800_i64}]}),
        None,
    );
    assert_eq!(
        outcome.unwrap().next_cursor_states[&0],
        json!(4_102_444_800_i64)
    );
    assert!(sink.beyond.is_empty());
}

#[test]
fn a_lookback_keeps_the_ceiling() {
    let (mut source, pipeline) = ceiling_documents(None);
    source["streams"][0]["cursor_sync"]["lookback_window"] = json!("P2D");
    let (outcome, _) = read(&source, &pipeline, page(), Some(json!("2026-09-25")));
    assert_eq!(outcome.unwrap().next_cursor_states[&0], json!("2026-09-27"));
}

/// The run starts at 2026-09-27T00:00:00Z; every later reading of the clock is five minutes on,
/// as when pages take a while to read.
struct Later(Cell<bool>);
impl Clock for Later {
    fn now(&self) -> DateTime<Utc> {
        let at = if self.0.replace(true) {
            "2026-09-27T00:05:00Z"
        } else {
            "2026-09-27T00:00:00Z"
        };
        parse_datetime(at).unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

#[test]
fn a_record_dated_during_the_run_is_delivered_and_the_cursor_stays_at_the_start() {
    for (action, last) in [
        (None, "2026-09-27T00:02:00Z"),
        (Some("drop"), "2026-09-27T00:02:00Z"),
        (Some("fail"), "2026-09-27T00:05:00Z"),
    ] {
        let (mut source, pipeline) = ceiling_documents(action);
        source["streams"][0]["cursor_sync"]["datetime_format"] = json!("%Y-%m-%dT%H:%M:%SZ");
        source["streams"][0]["cursor_sync"]["start_datetime"] = json!("2026-09-01T00:00:00Z");
        let plan = compile(&source, &pipeline).unwrap();
        let mut sink = Sink::default();
        let outcome = plan
            .execute_with_cursor_state(
                &mut Http::new(vec![(
                    200,
                    json!({"items":[{"id":1,"date":"2026-09-26T00:00:00Z"},{"id":2,"date":last}]}),
                )]),
                &mut Secrets::default(),
                &mut Later(Cell::new(false)),
                &mut sink,
                &Limits::default(),
                Mode::Extract,
                &BTreeMap::new(),
                BTreeMap::new(),
                true,
                None,
                None,
            )
            .unwrap();
        assert_eq!(ids(&sink), [1, 2], "{action:?}");
        assert!(sink.beyond.is_empty(), "{action:?}: not in the future");
        assert_eq!(
            outcome.next_cursor_states[&0],
            json!("2026-09-27T00:00:00Z"),
            "{action:?}"
        );
    }
}
