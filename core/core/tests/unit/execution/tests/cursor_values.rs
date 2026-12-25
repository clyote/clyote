//! What a run says of cursor values it cannot read, or that are finer than the window's
//! granularity or than the format the cursor is sent in.
use super::*;
use crate::cursor_notes::{CursorNote, CursorNoteKind};

fn documents_with_cursor(cursor: Value) -> (Value, Value) {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["schema_source"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["cursor_sync"] = cursor;
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    (source, pipeline)
}

fn daily() -> Value {
    json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01",
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    })
}

fn read(
    source: &Value,
    pipeline: &Value,
    replies: Vec<(u16, Value)>,
) -> (Result<ExecutionOutcome>, Vec<CursorNote>) {
    let mut plan = compile(source, pipeline).unwrap();
    // An append destination: the one that writes a record again when it is read again.
    let identity = crate::mapping::Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}),
        "avro",
    )
    .unwrap()
    .identity();
    plan.set_destination_contract(identity, vec![crate::commit::WriteMode::Append])
        .unwrap();
    let _ = crate::cursor_notes::take();
    let outcome = plan.execute_with_cursor_state(
        &mut Http::new(replies),
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    (outcome, crate::cursor_notes::take())
}

fn kinds(notes: &[CursorNote]) -> Vec<CursorNoteKind> {
    notes.iter().map(|note| note.kind).collect()
}

#[test]
fn unreadable_values_are_counted_once_for_the_stream_and_never_shown() {
    let (source, pipeline) = documents_with_cursor(daily());
    let (outcome, notes) = read(
        &source,
        &pipeline,
        vec![(
            200,
            json!({"items":[
                {"id":1,"date":"2026-09-20"},
                {"id":2},
                {"id":3,"date":null},
                {"id":4,"date":"secret-canary"}
            ]}),
        )],
    );
    let outcome = outcome.unwrap();
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-20"));
    assert_eq!(outcome.report.cursor_values_by_stream[&0].unreadable, 3);
    assert_eq!(kinds(&notes), [CursorNoteKind::Unreadable { records: 3 }]);
    assert_eq!(
        (notes[0].stream.as_str(), notes[0].field.as_str()),
        ("items", "date")
    );
    assert!(notes[0].message().contains("read_formats"));
    assert!(!notes[0].message().contains("secret-canary"));
}

#[test]
fn a_page_with_no_readable_value_and_one_in_another_form_fails_the_run() {
    let (source, pipeline) = documents_with_cursor(daily());
    let (outcome, _) = read(
        &source,
        &pipeline,
        vec![(
            200,
            json!({"items":[{"id":1,"date":"2026-09-20T10:00:00+00:00"},{"id":2,"date":null}]}),
        )],
    );
    let error = outcome.err().unwrap();
    assert_eq!(error.code(), "CLY-EXECUTION-CURSOR-UNREADABLE");
    let message = error.to_string();
    assert!(
        message.contains("`items`") && message.contains("`date`"),
        "{message}"
    );
    assert!(!message.contains("2026-09-20"), "{message}");
    // A page whose values are all missing is a page of records like any other.
    let (outcome, notes) = read(
        &source,
        &pipeline,
        vec![(
            200,
            json!({"items":[{"id":1},{"id":2,"date":null},{"id":3,"date":""}]}),
        )],
    );
    assert!(outcome.is_ok());
    assert_eq!(kinds(&notes), [CursorNoteKind::Unreadable { records: 3 }]);
}

#[test]
fn one_bad_value_alone_on_a_page_is_counted_when_the_read_finds_others() {
    let windows = |dates: [&str; 2]| {
        let mut cursor = daily();
        cursor["start_datetime"] = json!("2026-09-26");
        cursor["step"] = json!("P1D");
        cursor["cursor_granularity"] = json!("P1D");
        cursor["end_time_option"] =
            json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
        let (source, pipeline) = documents_with_cursor(cursor);
        let page = |date: &str| (200, json!({"items":[{"id":1,"date":date}]}));
        read(&source, &pipeline, dates.map(page).to_vec())
    };
    let (outcome, notes) = windows(["not a date", "2026-09-27"]);
    assert!(outcome.is_ok(), "{:?}", outcome.err());
    assert_eq!(kinds(&notes), [CursorNoteKind::Unreadable { records: 1 }]);
    let (outcome, _) = windows(["not a date", "nor this"]);
    assert_eq!(
        outcome.err().unwrap().code(),
        "CLY-EXECUTION-CURSOR-UNREADABLE"
    );
}

#[test]
fn records_a_client_side_filter_removed_count_as_read() {
    let mut cursor = daily();
    cursor["is_client_side_incremental"] = json!(true);
    let (source, pipeline) = documents_with_cursor(cursor);
    let (outcome, _) = read(
        &source,
        &pipeline,
        vec![(
            200,
            json!({"items":[{"id":1,"date":"2026-08-01"},{"id":2,"date":"not a date"}]}),
        )],
    );
    assert!(outcome.is_ok(), "{:?}", outcome.err());
}

#[test]
fn a_time_finer_than_the_granularity_between_windows_is_said_once() {
    let windows = |granularity: &str| {
        let mut cursor = daily();
        cursor["datetime_format"] = json!("%Y-%m-%dT%H:%M:%SZ");
        cursor["start_datetime"] = json!("2026-09-26T00:00:00Z");
        cursor["step"] = json!("P1D");
        cursor["cursor_granularity"] = json!(granularity);
        cursor["end_time_option"] =
            json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
        let (source, pipeline) = documents_with_cursor(cursor);
        let page = |date: &str| (200, json!({"items":[{"id":1,"date":date}]}));
        read(
            &source,
            &pipeline,
            vec![page("2026-09-26T10:00:00Z"), page("2026-09-26T23:00:00Z")],
        )
    };
    let (outcome, notes) = windows("P1D");
    assert!(outcome.is_ok(), "{:?}", outcome.err());
    assert_eq!(kinds(&notes), [CursorNoteKind::FinerThanGranularity]);
    assert!(notes[0].message().contains("granularity: PT0S"));
    let (outcome, notes) = windows("PT0S");
    assert!(outcome.is_ok(), "{:?}", outcome.err());
    assert!(notes.is_empty(), "{notes:?}");
}

#[test]
fn an_append_that_sends_a_coarser_date_than_its_records_hold_says_it_repeats() {
    let mut cursor = daily();
    cursor["cursor_datetime_formats"] = json!(["%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d"]);
    let page = || {
        vec![(
            200,
            json!({"items":[{"id":1,"date":"2026-09-20T10:00:00Z"}]}),
        )]
    };
    let (source, pipeline) = documents_with_cursor(cursor.clone());
    let (outcome, notes) = read(&source, &pipeline, page());
    assert!(outcome.is_ok(), "{:?}", outcome.err());
    assert_eq!(
        kinds(&notes),
        [CursorNoteKind::CoarserFormat { unit: "day" }]
    );
    assert!(notes[0].message().contains("append_deduped"));
    // The filter on the client keeps the records after the committed one: nothing repeats.
    cursor["is_client_side_incremental"] = json!(true);
    let (source, pipeline) = documents_with_cursor(cursor);
    let (_, notes) = read(&source, &pipeline, page());
    assert!(notes.is_empty(), "{notes:?}");
}

#[test]
fn oldest_first_under_counted_pages_is_said_at_validation() {
    let warned = |paged: bool| {
        let mut cursor = daily();
        cursor["oldest_first"] = json!(true);
        let (mut source, pipeline) = documents_with_cursor(cursor);
        if paged {
            source["streams"][0]["reader"]["paging_rule"] = paginator("PageNumberPaging");
        }
        kinds(
            &compile(&source, &pipeline)
                .unwrap()
                .cursor_format_warnings(),
        )
    };
    assert!(warned(false).is_empty());
    assert_eq!(warned(true), [CursorNoteKind::CountedPages]);
}

#[test]
fn a_run_says_oldest_first_under_counted_pages_too() {
    let mut cursor = daily();
    cursor["oldest_first"] = json!(true);
    let (mut source, pipeline) = documents_with_cursor(cursor);
    source["streams"][0]["reader"]["paging_rule"] = paginator("PageNumberPaging");
    let replies = vec![(200, json!({"items":[{"id":1,"date":"2026-09-20"}]}))];
    let (outcome, notes) = read(&source, &pipeline, replies);
    outcome.unwrap();
    assert_eq!(kinds(&notes), [CursorNoteKind::CountedPages]);
}

#[test]
fn validation_warns_of_what_the_declared_formats_already_show() {
    let warned = |edit: &dyn Fn(&mut Value)| {
        let mut cursor = daily();
        edit(&mut cursor);
        let (source, pipeline) = documents_with_cursor(cursor);
        let mut plan = compile(&source, &pipeline).unwrap();
        let identity = crate::mapping::Mapper::compile(
            &json!({"type":"object","properties":{"id":{"type":"integer"}}}),
            "avro",
        )
        .unwrap()
        .identity();
        plan.set_destination_contract(identity, vec![crate::commit::WriteMode::Append])
            .unwrap();
        kinds(&plan.cursor_format_warnings())
    };
    assert!(warned(&|_| {}).is_empty());
    assert_eq!(
        warned(&|cursor| {
            cursor["cursor_datetime_formats"] = json!(["%Y-%m-%dT%H:%M:%SZ"]);
        }),
        [CursorNoteKind::CoarserFormat { unit: "day" }]
    );
    let windows = |read: &'static str| {
        move |cursor: &mut Value| {
            cursor["datetime_format"] = json!("%Y-%m-%dT%H:%M:%SZ");
            cursor["start_datetime"] = json!("2026-09-01T00:00:00Z");
            cursor["cursor_datetime_formats"] = json!([read]);
            cursor["step"] = json!("P1D");
            cursor["cursor_granularity"] = json!("PT1S");
            cursor["end_time_option"] = json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
        }
    };
    assert!(warned(&windows("%Y-%m-%dT%H:%M:%S%z")).is_empty());
    assert_eq!(
        warned(&windows("%Y-%m-%dT%H:%M:%S.%f%z")),
        [CursorNoteKind::FinerThanGranularity]
    );
}
