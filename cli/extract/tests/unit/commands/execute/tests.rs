#![allow(dead_code, unused_imports)]
#![cfg(all(feature = "http", any(feature = "gcs", feature = "bigquery")))]
use super::*;
use crate::tests::*;
use clyote_core::execution::DiscardSink;

#[test]
fn sample_and_check_share_the_loaded_engine_and_format_safe_success_reports() {
    let fixture = FixtureDir::new();
    let source = fixture.write(
        "manifest.json",
        r#"{"api_version":"clyote/v1","kind":"manifest","id":"execute-source","version":"0.1.0","base_url":"https://example.invalid/","check":{"stream_names":["items"]},"streams":[{"name":"items","path":"items","records_path":["items"],"pagination":{"type":"page_number","page_param":"page","page_size":1},"schema":{"type":"object","properties":{"id":{"type":"integer"}}}}]}"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        "id: synthetic\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
    );
    let destination_document = if cfg!(feature = "gcs") {
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n"
    } else {
        "type: bigquery\nproject: demo-project\ndataset: analytics\nlocation: US\ntable_prefix: clyote\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n"
    };
    let destination = fixture.write("destination.yaml", destination_document);
    let before = fixture.count();
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let mut http = Replies { calls: 0 };
    let sample = exercise_loaded_with_pins(
        &loaded,
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &Limits::default(),
        mode(false, 1),
        &Default::default(),
        &mut DiscardSink,
    )
    .unwrap();
    assert_eq!(
        (
            sample.requests,
            sample.pages,
            sample.records,
            sample.schemas_validated
        ),
        (1, 1, 1, 1)
    );
    assert!(sample.incomplete_sampling);
    assert_eq!(http.calls, 1);
    // The records of a sample reach the sink that shows them.
    let mut shown = ShowSink {
        limit: 5,
        per_stream: false,
        records: Vec::new(),
        streams: Default::default(),
    };
    exercise_loaded_with_pins(
        &loaded,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &Limits::default(),
        mode(false, 1),
        &Default::default(),
        &mut shown,
    )
    .unwrap();
    assert_eq!(shown.records.len(), 1, "{:?}", shown.records);
    assert_eq!(shown.records[0].0, 0);
    let mut outcome = Exercised {
        report: sample,
        shown: Vec::new(),
        streams: [(0, "items".to_owned())].into(),
        protected: Vec::new(),
        recorded: false,
    };
    assert_eq!(
        format_sample_report(&outcome, false, None),
        "Read 1 record from 1 page of stream `items`. It matches the schema.\nNothing was written. The destination was not checked."
    );
    let json = format_sample_report(&outcome, true, None);
    assert!(!json.contains("shown_records"), "{json}");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap()["incomplete_sampling"],
        true
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap()["streams_read"],
        serde_json::json!(["items"])
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&json).unwrap()["source_schema_observations"]["0"],
        serde_json::json!({"examined":1,"matching":1,"mismatching":0})
    );
    assert!(!json.contains("example.invalid"));
    assert!(!json.contains("\"id\""));
    // The estimate is labelled as one and holds counters only; the kernel's figure is elsewhere.
    let value = serde_json::from_str::<serde_json::Value>(&json).unwrap();
    let estimate = value["memory_estimate"].as_object().unwrap();
    assert!(estimate["limit_bytes"].as_u64().unwrap() > 0);
    assert_eq!(estimate["rejections"], 0);
    assert!(estimate.values().all(serde_json::Value::is_u64));
    assert!(value.get("memory").is_none() && value.get("process_peak_rss_kib").is_none());

    let mut http = Replies { calls: 0 };
    let checked = exercise_loaded_with_pins(
        &loaded,
        &mut http,
        &mut NoSecrets,
        &mut FixedClock,
        &Limits::default(),
        mode(true, 1),
        &Default::default(),
        &mut DiscardSink,
    )
    .unwrap();
    assert_eq!(
        (
            checked.requests,
            checked.pages,
            checked.records,
            checked.checked_streams
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(http.calls, 1);
    // `--show` prints the records it kept, before the answer.
    outcome.shown = vec![(0, serde_json::json!({"id": 7}))];
    assert!(
        format_sample_report(&outcome, false, Some(1))
            .starts_with("{\"record\":{\"id\":7},\"stream\":\"items\"}\nRead 1 record"),
    );
    outcome.shown.clear();
    outcome.report.records = 200;
    outcome.report.pages = 2;
    let observation = outcome
        .report
        .source_schema_observations
        .get_mut(&0)
        .unwrap();
    observation.examined = 200;
    observation.matching = 197;
    observation.mismatching = 3;
    assert!(
        format_sample_report(&outcome, false, None).starts_with(
            "Read 200 records from 2 pages of stream `items`. 3 of 200 compared did not match the schema: 3 in stream `items`."
        )
    );

    // At a terminal the rows are a table, and the sentence follows it. The control columns are
    // left out of it, so the source's own columns are the ones seen.
    outcome.shown = vec![(
        0,
        serde_json::json!({"_clyote_raw_id": "one", "_clyote_loaded_at": "now", "id": 7}),
    )];
    let table = table_sample_report(&outcome, 80);
    assert!(
        table.starts_with("+----+\n| id |\n+----+\n| 7  |\n+----+\nRead 200"),
        "{table}"
    );

    // A person reads a mismatch as a sentence and no counters.
    let mut mismatched = checked.clone();
    if let Some(seen) = mismatched.source_schema_observations.get_mut(&0) {
        seen.matching = 0;
        seen.mismatching = 1;
    }
    let person = format_check_report(
        &mismatched,
        false,
        view::Reader {
            people: true,
            details: false,
            verbose: false,
        },
        false,
    );
    assert!(
        person.contains("Warning: 1 of 1 records did not match"),
        "{person}"
    );
    assert!(!person.contains("by source index"), "{person}");

    let check_output = format_check_report(
        &checked,
        false,
        view::Reader {
            people: false,
            details: true,
            verbose: true,
        },
        false,
    );
    assert!(check_output.starts_with("Source check passed:"));
    assert!(check_output.contains("No data persisted."));
    assert!(check_output.contains("Source schema observations by source index:"));
    assert!(check_output.contains("\"mismatching\":0"));
    assert_eq!(fixture.count(), before);
}

#[derive(clap::Parser)]
struct ExecutionCli {
    #[command(flatten)]
    args: ExecutionArgs,
}

/// A recording keeps what the source returned, so the command that made one says so, and never
/// that nothing was persisted or written.
#[test]
fn a_command_that_records_says_what_the_folder_holds() {
    let parse = |line: &[&str]| {
        <ExecutionCli as clap::Parser>::try_parse_from(line)
            .unwrap()
            .args
    };
    assert_eq!(parse(&["clyote"]).recording_note(), None);
    assert_eq!(
        parse(&["clyote", "--record", "answers"])
            .recording_note()
            .as_deref(),
        Some("The folder answers holds the records the source returned.")
    );

    let reader = view::Reader {
        people: false,
        details: false,
        verbose: false,
    };
    let checked = format_check_report(&ExecutionReport::default(), false, reader, true);
    assert!(checked.starts_with("Source check passed:"), "{checked}");
    assert!(!checked.contains("persisted"), "{checked}");

    let outcome = Exercised {
        report: ExecutionReport::default(),
        shown: Vec::new(),
        streams: Default::default(),
        protected: Vec::new(),
        recorded: true,
    };
    let sampled = format_sample_report(&outcome, false, None);
    assert!(!sampled.contains("Nothing was written"), "{sampled}");
}

#[test]
fn execution_refuses_removed_limit_flags() {
    for (flag, _) in clyote_runtime::limits::REMOVED_LIMIT_FLAGS {
        assert!(
            <ExecutionCli as clap::Parser>::try_parse_from(["clyote", flag, "10"]).is_err(),
            "{flag} must be refused"
        );
    }
}

#[test]
fn a_sample_of_several_streams_names_each_as_a_person_types_it() {
    let mut report = ExecutionReport::default();
    report.records = 2;
    report.pages = 2;
    report.sampled_streams = [0, 1].into();
    report.source_schema_observations.insert(
        1,
        serde_json::from_value(serde_json::json!({"examined": 1, "matching": 0, "mismatching": 1}))
            .unwrap(),
    );
    let outcome = Exercised {
        report,
        shown: vec![
            (0, serde_json::json!({"id": 1})),
            (1, serde_json::json!({"id": 2})),
        ],
        streams: [
            (0, clyote_core::commit::stream_key(None, "listcharacters")),
            (
                1,
                clyote_core::commit::stream_key(Some("show"), "listepisodes"),
            ),
        ]
        .into(),
        protected: Vec::new(),
        recorded: false,
    };
    let text = table_sample_report(&outcome, 80);
    let headings: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with("Stream "))
        .collect();
    assert_eq!(
        headings,
        ["Stream listcharacters:", "Stream show/listepisodes:"],
        "{text}"
    );
    assert!(text.contains("1 in stream `show/listepisodes`."), "{text}");
    assert!(
        text.contains("pages of streams `listcharacters`, `show/listepisodes`."),
        "{text}"
    );
    // For a program the key stays as it is stored.
    let json = format_sample_report(&outcome, true, Some(1));
    let value: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(
        value["shown_records"][0]["stream"],
        "[null,\"listcharacters\"]"
    );
}

/// A database source builds its own report: the streams it names are the ones whose pages the
/// sink of the sample took.
#[cfg(feature = "duckdb")]
#[test]
fn a_sample_of_a_database_names_the_streams_it_read() {
    let fixture = FixtureDir::new();
    // `write` gives the path; the empty file is removed, for DuckDB to make the database there.
    let database = fixture.write("source.duckdb", "");
    std::fs::remove_file(&database).unwrap();
    clyote_duckdb::open(&database)
        .unwrap()
        .execute_batch(
            "CREATE TABLE alpha (id BIGINT); INSERT INTO alpha VALUES (1);
             CREATE TABLE beta (id BIGINT); INSERT INTO beta VALUES (2);",
        )
        .unwrap();
    let source = fixture.write(
        "manifest.json",
        r#"{"api_version":"clyote/v1","kind":"duckdb","streams":[{"name":"alpha"},{"name":"beta"}]}"#,
    );
    let pipeline = fixture.write(
        "pipeline.yaml",
        &serde_json::json!({
            "id": "synthetic",
            "config": {"path": database},
            "streams": [
                {"name": "alpha", "sync_mode": "full_refresh"},
                {"name": "beta", "sync_mode": "full_refresh"}
            ]
        })
        .to_string(),
    );
    let destination_document = if cfg!(feature = "gcs") {
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n"
    } else {
        "type: bigquery\nproject: demo-project\ndataset: analytics\nlocation: US\ntable_prefix: clyote\nwrite_mode: append\nschema:\n  type: object\n  properties:\n    id: {type: integer}\n"
    };
    let destination = fixture.write("destination.yaml", destination_document);
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let mut sink = ShowSink {
        limit: 0,
        per_stream: false,
        records: Vec::new(),
        streams: Default::default(),
    };
    let mut report = exercise_loaded_with_pins(
        &loaded,
        &mut Replies { calls: 0 },
        &mut NoSecrets,
        &mut FixedClock,
        &Limits::default(),
        mode(false, 2),
        &Default::default(),
        &mut sink,
    )
    .unwrap();
    sink.name_streams(&mut report);
    let mut outcome = Exercised {
        report,
        shown: Vec::new(),
        streams: loaded
            .plan
            .selected_stream_descriptors()
            .into_iter()
            .map(|stream| (stream.source_index, stream.stream_key))
            .collect(),
        protected: Vec::new(),
        recorded: false,
    };
    let text = format_sample_report(&outcome, false, None);
    assert!(
        text.starts_with("Read 2 records from 2 pages of streams `"),
        "{text}"
    );
    assert!(text.contains("alpha") && text.contains("beta"), "{text}");
    let json: serde_json::Value =
        serde_json::from_str(&format_sample_report(&outcome, true, None)).unwrap();
    assert_eq!(json["streams_read"].as_array().unwrap().len(), 2, "{json}");

    // With no stream known to have been read, the result says nothing of streams.
    outcome.report.sampled_streams.clear();
    let text = format_sample_report(&outcome, false, None);
    assert!(text.starts_with("Read 2 records from 2 pages."), "{text}");
    let json: serde_json::Value =
        serde_json::from_str(&format_sample_report(&outcome, true, None)).unwrap();
    assert!(json.get("streams_read").is_none(), "{json}");
}
