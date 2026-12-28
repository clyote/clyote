use super::*;
use crate::tests::*;
use chrono::DateTime;
use sha2::Digest;
use std::fs;
use std::path::Path;

/// A control store holding the committed BigQuery run fixture `run-1`.
fn committed_bigquery_run() -> Store {
    use clyote_core::commit::CommitControlPort;
    let timeout = Duration::from_secs(1);
    let bytes = fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../providers/gcp/bigquery/tests/fixtures/bigquery-control/bigquery-commit-record.json",
    ))
    .unwrap()
    .trim_ascii_end()
    .to_vec();
    let mut store = Store::default();
    let path = "bigquery-commits/conn/run-1/attempt-1.json";
    let generation = store
        .create_immutable(path, bytes.clone(), timeout)
        .unwrap();
    let pointer = clyote_core::commit::CommitPointer {
        terminal_outcomes: vec![clyote_core::commit::ObjectRef {
            path: path.into(),
            generation,
            sha256: hex::encode(sha2::Sha256::digest(&bytes)),
            bytes: bytes.len() as u64,
            records: 3,
        }],
        ..clyote_core::commit::CommitPointer::empty()
    };
    store
        .create_immutable(
            "pipelines/conn/commit-pointer.json",
            serde_json::to_vec(&pointer).unwrap(),
            timeout,
        )
        .unwrap();
    store
}

#[cfg(feature = "bigquery")]
#[test]
fn status_reports_a_committed_bigquery_run_through_its_registered_reader() {
    let timeout = Duration::from_secs(1);
    let mut store = committed_bigquery_run();
    let (exit_code, value) = status_with(
        &mut store,
        "conn",
        "run-1",
        &clyote_core::execution::NeverCancelled,
    );
    assert_eq!(exit_code, 0, "{value}");
    assert_eq!(value["state"], "succeeded");
    assert_eq!(value["attempt_id"], "attempt-1");
    assert_eq!(value["run_record"], serde_json::Value::Null);
    match clyote_core::commit::inspect_run_status(&mut store, "conn", "run-1", timeout) {
        Ok(Some(clyote_core::commit::RunInspection::Terminal(status))) => {
            assert_eq!(status.destination_type, "bigquery");
        }
        other => panic!("unexpected status {other:?}"),
    }
}

#[cfg(not(feature = "bigquery"))]
#[test]
fn status_of_a_bigquery_run_without_its_feature_names_the_feature() {
    let mut store = committed_bigquery_run();
    let (exit_code, value) = status_with(
        &mut store,
        "conn",
        "run-1",
        &clyote_core::execution::NeverCancelled,
    );
    assert_eq!(exit_code, 2);
    assert_eq!(
        value,
        serde_json::json!({
            "code": "CLY-TYPE-NOT-COMPILED",
            "message": "Destination type bigquery is not compiled into this build; rebuild with the Cargo feature `bigquery`.",
        })
    );
}

#[test]
fn status_projection_reports_pending_and_terminal_manifest_reference() {
    crate::register_destinations().unwrap();
    let run_id = Uuid::new_v4().to_string();
    let pending = status_value(
        "orders-prod",
        &run_id,
        clyote_core::commit::RunInspection::Pending {
            attempt_id: "attempt-1".into(),
            lease_deadline: DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
            runtime_execution_id: Some("job:clyote-job/execution:clyote-job-abc".into()),
        },
    );
    assert_eq!(pending["state"], "pending");
    assert_eq!(pending["run_record"], serde_json::Value::Null);

    let terminal = status_value(
        "orders-prod",
        &run_id,
        clyote_core::commit::RunInspection::Terminal(Box::new(
            clyote_core::commit::TerminalRunStatus {
                status: clyote_core::commit::TerminalStatus::Succeeded,
                attempt_id: "attempt-1".into(),
                created_at: DateTime::from_timestamp(1_799_999_900, 0).unwrap(),
                finished_at: DateTime::from_timestamp(1_799_999_999, 0).unwrap(),
                destination_bucket: "safe-bucket".into(),
                destination_type: "gcs".into(),
                runtime_execution_id: Some("job:clyote-job/execution:clyote-job-abc".into()),
                safe_error_code: None,
                http_error: None,
                memory_estimate: None,
                run_progress: None,
            },
        )),
    );
    assert_eq!(terminal["state"], "succeeded");
    assert!(
        terminal.get("memory_estimate").is_none(),
        "an older record has none"
    );
    // Only the GCS runtime names a manifest object; a build without it cannot, so the record's
    // `gcs` type has no URI there.
    #[cfg(feature = "gcs")]
    assert_eq!(
        terminal["run_record"],
        format!("gs://safe-bucket/_clyote/control/runs/orders-prod/{run_id}.json")
    );
    #[cfg(not(feature = "gcs"))]
    assert_eq!(terminal["run_record"], serde_json::Value::Null);
    assert_eq!(
        terminal["execution_reference"],
        "job:clyote-job/execution:clyote-job-abc"
    );

    let (missing_exit, missing) = project_status_result("orders-prod", &run_id, Ok(None));
    assert_eq!(missing_exit, 1);
    assert_eq!(
        missing,
        serde_json::json!({"code":"CLY-STATUS-RUN-NOT-FOUND"})
    );
    let (invalid_exit, invalid) = project_status_result(
        "orders-prod",
        &run_id,
        Err(clyote_core::commit::CommitError::InvalidPointer),
    );
    assert_eq!(invalid_exit, 2);
    assert_eq!(
        invalid,
        serde_json::json!({"code":"CLY-STATUS-UNAVAILABLE"})
    );
    for value in [&missing, &invalid] {
        let code = value["code"].as_str().expect("a code");
        assert!(
            clyote_core::diagnostic_registry::lookup(code).is_some(),
            "{code} is not registered"
        );
    }
}

#[test]
fn status_projection_reports_the_estimate_a_run_recorded() {
    let value = status_value(
        "pipeline",
        "run",
        clyote_core::commit::RunInspection::Terminal(Box::new(
            clyote_core::commit::TerminalRunStatus {
                status: clyote_core::commit::TerminalStatus::Succeeded,
                attempt_id: "attempt".into(),
                created_at: DateTime::UNIX_EPOCH,
                finished_at: DateTime::UNIX_EPOCH,
                destination_bucket: "bucket".into(),
                destination_type: "gcs".into(),
                runtime_execution_id: None,
                safe_error_code: None,
                http_error: None,
                memory_estimate: Some(clyote_core::execution::MemoryMetrics {
                    limit_bytes: 1 << 28,
                    peak_bytes: 4096,
                    ..Default::default()
                }),
                run_progress: None,
            },
        )),
    );
    assert_eq!(value["memory_estimate"]["peak_bytes"], 4096);
    assert_eq!(value["memory_estimate"]["limit_bytes"], 1 << 28);
}

#[test]
fn status_shows_what_the_record_of_a_run_says_it_moved_and_nothing_for_an_old_record() {
    let status = |run_progress| {
        status_value(
            "pipeline",
            "run",
            clyote_core::commit::RunInspection::Terminal(Box::new(
                clyote_core::commit::TerminalRunStatus {
                    status: clyote_core::commit::TerminalStatus::Succeeded,
                    attempt_id: "attempt".into(),
                    created_at: DateTime::UNIX_EPOCH,
                    finished_at: DateTime::UNIX_EPOCH,
                    destination_bucket: "bucket".into(),
                    destination_type: "gcs".into(),
                    runtime_execution_id: None,
                    safe_error_code: None,
                    http_error: None,
                    memory_estimate: None,
                    run_progress,
                },
            )),
        )
    };
    let stalled = clyote_core::run_progress::RunProgress {
        progress: false,
        streams: vec![clyote_core::run_progress::StreamProgress {
            stream: "events".into(),
            progress: false,
            cursor_advanced: false,
            reason: clyote_core::run_progress::Reason::SteppedWindow,
        }],
        empty: Vec::new(),
    };
    let value = status(Some(stalled));
    assert_eq!(value["progress"], serde_json::json!(false));
    assert_eq!(value["progress_streams"][0]["stream"], "events");
    assert_eq!(value["warning"]["code"], "CLY-RUN-NO-PROGRESS");
    // A record written before the field existed: its progress is unknown, not false.
    let value = status(None);
    assert!(value.get("progress").is_none(), "{value}");
    assert!(value.get("warning").is_none(), "{value}");
}

#[test]
fn status_projection_preserves_failed_http_evidence() {
    let value = status_value(
        "pipeline",
        "run",
        clyote_core::commit::RunInspection::Terminal(Box::new(
            clyote_core::commit::TerminalRunStatus {
                status: clyote_core::commit::TerminalStatus::Failed,
                attempt_id: "attempt".into(),
                created_at: DateTime::UNIX_EPOCH,
                finished_at: DateTime::UNIX_EPOCH,
                destination_bucket: "bucket".into(),
                destination_type: "gcs".into(),
                runtime_execution_id: None,
                safe_error_code: Some("execution_failed".into()),
                memory_estimate: None,
                run_progress: None,
                http_error: Some(clyote_core::execution::SourceHttpDiagnostic {
                    status: Some(403),
                    category: clyote_core::execution::SourceHttpFailureCategory::ConfigError,
                    action: clyote_core::execution::SourceHttpAction::Fail,
                    attempts: 1,
                    retry_exhausted: false,
                    stop_reason: None,
                    request_id: None,
                    source_message: None,
                }),
            },
        )),
    );
    assert_eq!(value["state"], "failed");
    assert_eq!(value["error_code"], "execution_failed");
    assert_eq!(value["http_error"]["status"], 403);
    assert_eq!(value["http_error"]["category"], "config_error");
    assert_eq!(value["http_error"]["action"], "FAIL");
    assert_eq!(value["http_error"]["attempts"], 1);
    assert_eq!(value["http_error"]["retry_exhausted"], false);
}

#[test]
fn status_preserves_safe_history_progress_and_failure_classification() {
    let diagnostic = clyote_core::commit::HistoryReadDiagnostic {
        failure: clyote_core::commit::HistoryReadFailure::DeadlineExceeded,
        segment_sequence: Some(7),
        segments_verified: 3,
        elapsed_ms: 10_001,
    };
    let (exit_code, value) = project_status_result(
        "conn",
        "run-1",
        Err(clyote_core::commit::CommitError::HistoryRead(diagnostic)),
    );
    assert_eq!(exit_code, 2);
    assert_eq!(value["code"], "history_deadline_exceeded");
    assert_eq!(value["history_error"], serde_json::json!(diagnostic));
}

/// Golden pin: `manifest` is the GCS manifest URI for a `gcs` run and `null` for
/// every other destination type.
#[test]
fn golden_status_manifest_is_the_gcs_uri_and_null_for_the_other_types() {
    crate::register_destinations().unwrap();
    let run_id = "3f5c2d1e-8a4b-4c6d-9e0f-1a2b3c4d5e6f";
    for (destination_type, expected) in [
        // The URI comes from the GCS runtime, so a build without it has none to give.
        #[cfg(feature = "gcs")]
        (
            "gcs",
            serde_json::json!(format!(
                "gs://safe-bucket/_clyote/control/runs/orders-prod/{run_id}.json"
            )),
        ),
        #[cfg(not(feature = "gcs"))]
        ("gcs", serde_json::Value::Null),
        ("bigquery", serde_json::Value::Null),
        ("duckdb", serde_json::Value::Null),
    ] {
        let value = status_value(
            "orders-prod",
            run_id,
            clyote_core::commit::RunInspection::Terminal(Box::new(
                clyote_core::commit::TerminalRunStatus {
                    status: clyote_core::commit::TerminalStatus::Succeeded,
                    attempt_id: "attempt-1".into(),
                    created_at: DateTime::from_timestamp(1_799_999_900, 0).unwrap(),
                    finished_at: DateTime::from_timestamp(1_799_999_999, 0).unwrap(),
                    destination_bucket: "safe-bucket".into(),
                    destination_type: destination_type.into(),
                    runtime_execution_id: None,
                    safe_error_code: None,
                    http_error: None,
                    memory_estimate: None,
                    run_progress: None,
                },
            )),
        );
        assert_eq!(
            value["run_record"], expected,
            "manifest of {destination_type}"
        );
    }
}

#[test]
fn status_refuses_a_pipeline_with_no_pointer_under_the_given_prefix() {
    let mut store = committed_bigquery_run();
    let (exit_code, value) = status_of_existing(
        &mut store,
        "gs://example-bucket/other-prefix/_clyote/",
        "missing-pipeline",
        "run-1",
        None,
        &clyote_core::execution::NeverCancelled,
    );
    assert_eq!(exit_code, 2, "{value}");
    assert_eq!(value["code"], "pipeline_not_found");
    assert!(
        value["message"]
            .as_str()
            .unwrap()
            .contains("gs://example-bucket/other-prefix/_clyote/")
    );
    // The pipeline that exists is read as before.
    let (exit_code, value) = status_of_existing(
        &mut store,
        "gs://example-bucket/_clyote/",
        "conn",
        "run-unknown",
        None,
        &clyote_core::execution::NeverCancelled,
    );
    assert_ne!(value["code"], "pipeline_not_found", "{exit_code} {value}");
}

fn listed_runs() -> serde_json::Value {
    let run = |state: &'static str, id: &str, rows: u64, error: Option<&str>| {
        serde_json::json!({
            "run_id": id,
            "attempt_id": "attempt-1",
            "state": state,
            "started_at": "2026-12-01T10:00:00Z",
            "finished_at": "2026-12-01T10:05:00Z",
            "rows": rows,
            "error_code": error,
        })
    };
    serde_json::json!({
        "pipeline_id": "orders",
        "pointer_generation": 4,
        "active_run": null,
        "more": true,
        "runs": [
            run("succeeded", "run-3", 120, None),
            run("failed", "run-2", 0, Some("execution_failed")),
            run("cancelled", "run-1", 0, None),
        ],
    })
}

#[test]
fn the_run_list_text_has_one_line_per_run_and_says_when_older_runs_exist() {
    let lines = run_list_lines(&listed_runs());
    assert_eq!(lines.len(), 4, "{lines:#?}");
    assert!(lines[0].contains("3 shown"), "{lines:#?}");
    let name = listed_runs()["pipeline_id"].as_str().unwrap().to_owned();
    assert!(
        lines[0].contains(&format!("`clyote list runs pipeline {name} --limit 6`")),
        "{lines:#?}"
    );
    assert!(
        lines[1].starts_with("run-3  2026-12-01T10:00:00Z"),
        "{lines:#?}"
    );
    assert!(
        lines[2].contains("failed") && lines[2].contains("execution_failed"),
        "{lines:#?}"
    );
}

#[test]
fn the_run_list_gives_each_run_the_exit_code_of_its_outcome() {
    let list = clyote_core::commit::RunList {
        pipeline_id: "orders".to_owned(),
        pointer_generation: 4,
        active_run: None,
        runs: vec![clyote_core::commit::RunSummary {
            run_id: "run-2".to_owned(),
            attempt_id: "attempt-1".to_owned(),
            state: "failed",
            started_at: DateTime::parse_from_rfc3339("2026-12-01T10:00:00Z")
                .unwrap()
                .into(),
            finished_at: DateTime::parse_from_rfc3339("2026-12-01T10:05:00Z")
                .unwrap()
                .into(),
            rows: 0,
            error_code: Some("execution_failed".to_owned()),
        }],
        more: false,
    };
    let value = runs_value(&list);
    assert_eq!(value["runs"][0]["exit_code"], 3);
    assert_eq!(value["runs"][0]["state"], "failed");
}

#[test]
fn the_run_list_text_shows_when_each_stream_last_made_progress() {
    let value = serde_json::json!({
        "pipeline_id": "orders",
        "more": false,
        "runs": [],
        "streams": [
            {
                "stream": "items",
                "last_progress_run_id": "run-2",
                "last_progress_at": "2026-12-01T10:05:00Z"
            },
            {
                "stream": "quiet",
                "last_progress_run_id": null,
                "last_progress_at": null
            }
        ]
    });
    let lines = run_list_lines(&value);
    assert!(
        lines.contains(&"Last progress: items  2026-12-01T10:05:00Z  run run-2".to_owned()),
        "{lines:#?}"
    );
    assert!(
        lines.contains(&"Last progress: quiet  not known".to_owned()),
        "{lines:#?}"
    );
    // A listing that carries no streams (their read failed) prints none.
    let bare = serde_json::json!({"pipeline_id": "orders", "more": false, "runs": []});
    assert!(
        run_list_lines(&bare)
            .iter()
            .all(|line| !line.starts_with("Last progress"))
    );
}

#[test]
fn a_stage_line_shows_its_last_run_or_that_it_has_none() {
    let ran = serde_json::json!({
        "stage": "species",
        "tool": "transform",
        "last_run": {"run_id": "r-1", "finished_at": "2026-12-01T00:00:00Z", "state": "succeeded", "rows": 2, "exit_code": 0},
    });
    assert_eq!(
        stage_line(&ran),
        "Stage species (transform): last run r-1  2026-12-01T00:00:00Z  succeeded  rows 2  exit 0"
    );
    let never = serde_json::json!({"stage": "notes", "tool": "enrich", "last_run": null});
    assert_eq!(stage_line(&never), "Stage notes (enrich): no run yet");
}

/// A stage's own run commits no row, so its rows are those of the table runs within it.
#[test]
fn the_rows_of_a_stage_are_those_of_the_table_runs_within_it() {
    let at = |second: u32| {
        format!("2026-12-01T00:00:{second:02}Z")
            .parse::<DateTime<Utc>>()
            .unwrap()
    };
    let run = |second: u32, state: &'static str, rows: u64| clyote_core::commit::RunSummary {
        run_id: format!("r{second}"),
        attempt_id: "a".to_owned(),
        state,
        started_at: at(second),
        finished_at: at(second + 1),
        rows,
        error_code: None,
    };
    let runs = [
        run(20, "succeeded", 4000),
        run(15, "failed", 9),
        run(12, "succeeded", 53),
        run(1, "succeeded", 7),
    ];

    assert_eq!(rows_between(&runs, at(10), at(30)), Some(4053));
    assert_eq!(rows_between(&runs, at(30), at(40)), None);
}

#[test]
fn at_a_terminal_a_run_is_its_start_its_length_its_state_and_its_rows() {
    let mut value = listed_runs();
    value["runs"][0]["started_at"] = serde_json::json!("2026-12-01T10:00:00.617882857Z");
    value["runs"][0]["finished_at"] = serde_json::json!("2026-12-01T10:00:00.992419866Z");
    value["streams"] = serde_json::json!([
        {"stream": "items", "last_progress_at": "2026-12-01T10:05:00.892419866Z", "last_progress_run_id": "run-3"}
    ]);
    value["stages"] = serde_json::json!([{
        "stage": "species",
        "tool": "transform",
        "last_run": {"run_id": "r-1", "started_at": "2026-12-01T10:00:00Z", "finished_at": "2026-12-01T10:02:05Z", "state": "succeeded", "rows": 2, "exit_code": 0},
    }]);
    let lines = person_run_lines(&value);
    let text = lines.join("\n");
    assert!(
        lines[2].starts_with("2026-12-01 10:00:00Z  0.3 s"),
        "{text}"
    );
    assert!(lines[2].ends_with("120   run-3"), "{text}");
    assert!(text.contains("5 min 0 s"), "{text}");
    assert!(
        text.contains(
            "Stage species (transform): succeeded at 2026-12-01 10:02:05Z, took 2 min 5 s, rows 2"
        ),
        "{text}"
    );
    assert!(
        text.contains("Stream items: last progress 2026-12-01 10:05:00Z"),
        "{text}"
    );
    assert!(!text.contains("exit"), "{text}");
    assert!(!text.contains(".617"), "{text}");
}
