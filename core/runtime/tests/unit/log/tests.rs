use super::*;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// Run-scoped events: each carries a non-empty `run_id`. Asserted by
/// `run::event_tests::every_run_scoped_event_carries_run_id`.
const RUN_SCOPED_EVENTS: [&str; 28] = [
    "clyote_run_lifecycle",
    "clyote_run_terminal",
    "clyote_insecure_transport",
    "clyote_run_progress",
    "clyote_partition_retries",
    "clyote_quality_checks",
    "clyote_schema_validation",
    "clyote_schema_undeclared",
    "clyote_schema_coerced",
    "clyote_stream_definition_changed",
    "clyote_run_budget_refused",
    "clyote_run_dedup_refused",
    "clyote_run_soft_stop",
    "clyote_run_no_progress",
    "clyote_run_merged_by_file",
    "clyote_child_window_partial",
    "clyote_run_resources",
    "clyote_iceberg_full_listing",
    "clyote_iceberg_publication_pending",
    "clyote_flat_parts_publication_pending",
    "clyote_events_publication",
    "clyote_raw_folder_refused",
    "clyote_file_retry",
    "clyote_secret_rotation_failed",
    "clyote_partition_states_evicted",
    "clyote_partition_state_budget_exceeded",
    "clyote_cursor_beyond_ceiling",
    "clyote_response_ignored",
];

/// Process-scoped events, with the reason they carry no `run_id`. Retry summaries carry a run ID
/// and belong to RUN_SCOPED_EVENTS; they need no process-scope exemption here.
const PROCESS_SCOPED_EVENTS: [(&str, &str); 45] = [
    (
        "clyote_dotenv_used",
        "describes the variables a command took from a `.env`, before or beside any run; it names them and the file, never a value",
    ),
    (
        "clyote_notify_not_delivered",
        "describes a `notify` notice sent after a command ended, or the test of `check --notify`; it names the pipeline and, when one run is meant, that run",
    ),
    (
        "clyote_source_pull_failed",
        "describes a `source pull` command that wrote no manifest, not a run; it names the manifest id, the version asked for and the diagnostic code only",
    ),
    (
        "clyote_source_downloaded",
        "describes a published manifest brought into the project before a pipeline loads, not a run; it names the manifest id and version only",
    ),
    (
        "clyote_domain_event",
        "announces something a product did, such as a proposed taxonomy, outside any run's own progress",
    ),
    ("clyote_serve_shutdown", "describes the process, not a run"),
    (
        "clyote_serve_interval_skipped",
        "describes a skipped interval start in serve, before any run starts",
    ),
    (
        "clyote_serve_backoff_skipped",
        "describes a serve interval start skipped due to failure-streak backoff, before any run starts",
    ),
    (
        "clyote_serve_pubsub_run_failed",
        "describes the service's answer to a redelivered message, not a run's own progress",
    ),
    (
        "clyote_serve_shutdown_incomplete",
        "describes the process, not a run",
    ),
    (
        "clyote_telemetry_unavailable",
        "describes the process's telemetry setup, before any run",
    ),
    (
        "clyote_telemetry_exporter_failed",
        "describes the process's telemetry setup, before any run",
    ),
    (
        "clyote_maintenance_pass",
        "describes a maintenance pass over a pipeline's control and raw areas, not a run",
    ),
    (
        "clyote_maintenance_ended",
        "describes the maintenance tick thread of a service ending in a panic, not a run",
    ),
    (
        "clyote_maintenance_skipped",
        "describes a maintenance tick skipped because a run is active, not a run",
    ),
    (
        "clyote_maintenance_unavailable",
        "describes a service that cannot run maintenance, before any run",
    ),
    (
        "clyote_serve_listening",
        "describes the serve listener accepting connections, before any run; it names the address and port only",
    ),
    (
        "clyote_serve_started",
        "describes a serve project's process starting, before any run",
    ),
    (
        "clyote_serve_summary",
        "describes the counts of every hosted pipeline when the process stops, not one run",
    ),
    (
        "clyote_serve_after_finished",
        "describes a chained follow-up run of a serve project, not the upstream run",
    ),
    (
        "clyote_serve_after_coalesced",
        "describes commits merged into one held follow-up run, not a run",
    ),
    (
        "clyote_serve_tick_held",
        "describes a tick of a serve project held until a slot frees, before its run exists",
    ),
    (
        "clyote_serve_transform_exited",
        "describes the exit of a `clyote transform` child of a serve project, not a Clyote run",
    ),
    (
        "clyote_serve_unauthorized",
        "describes a request refused for its token before any run exists; it names the method and a fixed route label only",
    ),
    (
        "clyote_webhook_listening",
        "describes the webhook listener starting, before any run",
    ),
    (
        "clyote_webhook_counters",
        "describes the counts of the webhook listener, not one run",
    ),
    (
        "clyote_serve_webhook_restart",
        "describes a serve project restarting its webhook listener, not a run",
    ),
    (
        "clyote_serve_webhook_stopped",
        "describes a serve project giving up on its webhook listener, not a run",
    ),
    (
        "clyote_serve_runtime_unavailable",
        "describes a request the service answered 500, before or apart from any run it may have started; it names a closed reason only",
    ),
    (
        "clyote_serve_busy",
        "describes a request the service answered 503 because a limit was reached, before any run starts",
    ),
    (
        "clyote_run_start_failed",
        "describes a command that could not start (exit code 2), before any run exists; it names a closed reason and a stable code only",
    ),
    (
        "clyote_panic",
        "describes the process's panic; it names a run only when the panic happened inside one",
    ),
    (
        "clyote_destination_retry",
        "describes a call a destination's client repeats, below the run that made it; it names the component, the step and a closed class only",
    ),
    (
        "clyote_destination_cleanup_failed",
        "describes an error a destination swallowed because the run goes on without the answer; it names the component, the step and a closed class only",
    ),
    (
        "clyote_step_failed",
        "describes the step a destination or the files source stopped at, in code that holds no run; the terminal event of the run carries the run",
    ),
    (
        "clyote_enrich_stopped",
        "describes a clyote enrich command that stopped or refused, which may be a command with no run (plan, cache prune); it names a run when it has one",
    ),
    (
        "clyote_enrich_warning",
        "describes work of a clyote enrich command that went on, which may be a command with no run; it names a run when it has one",
    ),
    (
        "clyote_enrich_ledger_entry",
        "describes the token ledger entry a clyote enrich process opened, before the run it belongs to has an identifier",
    ),
    (
        "clyote_transform_serve_unauthorized",
        "describes a request the transform service refused for its token before any run exists; it names the method, a fixed route label, a closed reason, the component and the step only",
    ),
    (
        "clyote_transform_serve_rejected",
        "describes a request the transform service answered 400 before any run starts; it names the method, a fixed route label, a closed reason, the component and the step only",
    ),
    (
        "clyote_transform_serve_receive_failed",
        "describes the transform service stopping because its listener failed to receive, not a run; it names a closed reason, the component and the step only",
    ),
    (
        "clyote_serve_stage_not_run",
        "describes a stage the service will not run, said once at its start, before any run; it names the pipeline id and the stage id only",
    ),
    (
        "clyote_parallel_adjusted",
        "describes what a command reads or writes one at a time under `parallel`, said once before its first run has an identifier; it names the pipeline id, a closed reason and the notice only",
    ),
    (
        "clyote_secret_expiring",
        "describes a secret of a Pipeline near or past its expires_on, said once a command and secret before any run identifier; it names the pipeline id, the secret's name and the date, never a value",
    ),
    (
        "clyote_telemetry_settings_secret_unavailable",
        "describes the headers secret of settings.yaml that could not be read when the process set up its telemetry, before any run exists; it names nothing",
    ),
];

/// Calls of the emitter in non-test CLI and runtime source. A new call site must be reviewed:
/// its event is run-scoped or listed in `PROCESS_SCOPED_EVENTS`, and this count changes with it.
/// Some of them name their event with a constant of `product::event`, which the scan of literals
/// below does not see: `MORE_PAGES`, `CURSOR_WARNING`, `STREAM_TURN`, `RUN_DEDUP_REFUSED`
/// and `RUN_MERGED_BY_FILE` are run-scoped, as
/// `every_run_scoped_event_carries_run_id` asserts, and `PARALLEL_ADJUSTED`,
/// `NOTIFY_NOT_DELIVERED`, `SECRET_EXPIRING`, `DOTENV_USED`, `SOURCE_DOWNLOADED` and
/// `TELEMETRY_SETTINGS_SECRET_UNAVAILABLE` are process-scoped.
const EMIT_SITES: usize = 73;

#[test]
fn resolve_level_prefers_the_flag_then_the_variable_then_info() {
    assert_eq!(resolve_level(None, None), Ok(LogLevel::Info));
    assert_eq!(
        resolve_level(Some("debug"), Some("error")),
        Ok(LogLevel::Debug)
    );
    assert_eq!(resolve_level(None, Some("WARN")), Ok(LogLevel::Warn));
    assert_eq!(resolve_level(Some("loud"), None), Err(()));
    assert_eq!(resolve_level(None, Some("")), Err(()));
}

#[test]
fn severities_map_to_levels_and_unknown_is_info() {
    assert_eq!(LogLevel::of_severity("ERROR"), LogLevel::Error);
    assert_eq!(LogLevel::of_severity("WARNING"), LogLevel::Warn);
    assert_eq!(LogLevel::of_severity("INFO"), LogLevel::Info);
    assert_eq!(LogLevel::of_severity("NOTICE"), LogLevel::Info);
    assert_eq!(LogLevel::of_severity("DEBUG"), LogLevel::Debug);
    assert_eq!(LogLevel::of_severity("CRITICAL"), LogLevel::Info);
    assert_eq!(LogLevel::of_severity(""), LogLevel::Info);
}

#[test]
fn enabled_table_follows_the_level() {
    assert!(enabled_at(LogLevel::Error, "ERROR"));
    assert!(!enabled_at(LogLevel::Error, "WARNING"));

    assert!(enabled_at(LogLevel::Warn, "ERROR"));
    assert!(enabled_at(LogLevel::Warn, "WARNING"));
    assert!(!enabled_at(LogLevel::Warn, "NOTICE"));
    assert!(!enabled_at(LogLevel::Warn, "INFO"));
    assert!(!enabled_at(LogLevel::Warn, "DEBUG"));

    assert!(enabled_at(LogLevel::Info, "INFO"));
    assert!(enabled_at(LogLevel::Info, "NOTICE"));
    assert!(!enabled_at(LogLevel::Info, "DEBUG"));

    for severity in ["ERROR", "WARNING", "NOTICE", "INFO", "DEBUG"] {
        assert!(enabled_at(LogLevel::Debug, severity), "{severity} at debug");
    }

    assert!(enabled_at(LogLevel::Info, "SOMETHING"));
    assert!(!enabled_at(LogLevel::Warn, "SOMETHING"));
}

/// The names of the structured events in a source text: the `clyote_` values set under the message
/// key, either in a `json!` object (`"message": "…"`) or by assignment
/// (`event["message"] = Value::String("…".into())`).
fn emitted_message_names(text: &str) -> Vec<&str> {
    ["\"message\": \"", "[\"message\"] = Value::String(\""]
        .into_iter()
        .flat_map(|marker| {
            text.match_indices(marker).filter_map(move |(at, _)| {
                let rest = &text[at + marker.len()..];
                let name = &rest[..rest.find('"')?];
                name.starts_with("clyote_").then_some(name)
            })
        })
        .collect()
}

/// Non-test Rust sources under `core/runtime`, `cli/extract`, `cli/transform` and `cli/enrich`, as
/// their text.
fn cli_source_texts() -> Vec<String> {
    fn collect(dir: &Path, texts: &mut Vec<String>) {
        for entry in fs::read_dir(dir).expect("the CLI source directory exists") {
            let path: PathBuf = entry.expect("directory entry").path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name != "tests") {
                    collect(&path, texts);
                }
                continue;
            }
            if path.extension().is_some_and(|extension| extension == "rs")
                && !path.ends_with("tests.rs")
            {
                texts.push(fs::read_to_string(&path).expect("readable source"));
            }
        }
    }
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("workspace root");
    let mut texts = Vec::new();
    for member in ["core/runtime", "cli/extract", "cli/transform", "cli/enrich"] {
        let src = workspace.join(member).join("src");
        if src.is_dir() {
            collect(&src, &mut texts);
        }
    }
    texts
}

#[test]
fn every_emitted_event_is_classified_as_run_or_process_scoped() {
    let texts = cli_source_texts();
    let sites: usize = texts
        .iter()
        .map(|text| text.matches(concat!("log::", "emit(")).count())
        .sum();
    assert_eq!(
        sites, EMIT_SITES,
        "a new emitter appeared or one went: classify its event, then update EMIT_SITES"
    );
    let names: BTreeSet<&str> = texts
        .iter()
        .flat_map(|text| emitted_message_names(text))
        .collect();
    for name in RUN_SCOPED_EVENTS {
        // The two partition-state events are built with `"message": name` from a table, so they
        // have no `"message": "…"` literal and are found as a quoted literal.
        let quoted = format!("\"{name}\"");
        // `product` defines the names of these, and the sources use the constants.
        let constant = [
            (
                clyote_core::product::event::RUN_DEDUP_REFUSED,
                "event::RUN_DEDUP_REFUSED",
            ),
            (
                clyote_core::product::event::RUN_MERGED_BY_FILE,
                "event::RUN_MERGED_BY_FILE",
            ),
        ]
        .iter()
        .any(|(event, path)| name == *event && texts.iter().any(|text| text.contains(path)));
        assert!(
            constant || names.contains(name) || texts.iter().any(|text| text.contains(&quoted)),
            "{name} is not in the source; the scan or the list is stale"
        );
    }
    for (name, _) in PROCESS_SCOPED_EVENTS {
        // An event named through a match table (`clyote_serve_busy`) has no `"message": "…"` literal,
        // so it is found as a quoted literal anywhere in the scanned sources.
        let quoted = format!("\"{name}\"");
        // An event whose name `product` defines is found by the constant that names it.
        let constant = [
            (
                clyote_core::product::telemetry::SERVE_STAGE_NOT_RUN_EVENT,
                "telemetry::SERVE_STAGE_NOT_RUN_EVENT",
            ),
            (
                clyote_core::product::telemetry::SERVE_TICK_HELD_EVENT,
                "telemetry::SERVE_TICK_HELD_EVENT",
            ),
            (
                clyote_core::product::event::PARALLEL_ADJUSTED,
                "event::PARALLEL_ADJUSTED",
            ),
            (
                clyote_core::product::event::NOTIFY_NOT_DELIVERED,
                "event::NOTIFY_NOT_DELIVERED",
            ),
            (
                clyote_core::product::event::SECRET_EXPIRING,
                "event::SECRET_EXPIRING",
            ),
            (
                clyote_core::product::event::DOTENV_USED,
                "event::DOTENV_USED",
            ),
            (
                clyote_core::product::event::SOURCE_DOWNLOADED,
                "event::SOURCE_DOWNLOADED",
            ),
            (
                clyote_core::product::event::TELEMETRY_SETTINGS_SECRET_UNAVAILABLE,
                "event::TELEMETRY_SETTINGS_SECRET_UNAVAILABLE",
            ),
        ]
        .iter()
        .any(|(event, path)| name == *event && texts.iter().any(|text| text.contains(path)));
        assert!(
            constant || names.contains(name) || texts.iter().any(|text| text.contains(&quoted)),
            "{name} is not in the source; the scan or the list is stale"
        );
    }
    for name in &names {
        assert!(
            RUN_SCOPED_EVENTS.contains(name)
                || PROCESS_SCOPED_EVENTS
                    .iter()
                    .any(|(process, _)| process == name),
            "{name} is emitted without a run-scope classification"
        );
    }
}

#[test]
fn format_event_adds_level_event_and_readable_summary_for_all_severities() {
    let progress = serde_json::json!({
        "severity": "INFO",
        "message": "clyote_run_progress",
        "run_id": "7a1b2c3d-1111-2222-3333-444455556666",
        "pipeline_id": "orders-sync",
        "stream": "orders",
        "records": 420,
        "pages": 5,
        "checkpoints": 2,
        "dt_min": "2026-10-18",
        "dt_max": "2026-10-18",
        "dt_partition_count": 1,
        "files_reused": 10,
        "files_stored": 2,
        "files_skipped": 1,
        "files_deferred": 0,
        "files_failed": 0,
        "files_expired": 0,
        "elapsed_seconds": 45
    });
    let formatted = format_event(&progress);
    assert_eq!(formatted["severity"], "INFO");
    assert_eq!(formatted["level"], "INFO");
    assert_eq!(formatted["event"], "clyote_run_progress");
    assert_eq!(
        formatted["message"],
        "[INFO] clyote_run_progress conn=orders-sync stream=orders records=420 pages=5 checkpoints=2 dt=2026-10-18(1) files=reused:10/stored:2/skipped:1/deferred:0/failed:0/expired:0 elapsed=45s"
    );
    // Idempotent when formatted twice.
    assert_eq!(format_event(&formatted), formatted);

    let failure = serde_json::json!({
        "severity": "ERROR",
        "message": "clyote_run_lifecycle",
        "run_id": "7a1b2c3d-1111-2222-3333-444455556666",
        "pipeline_id": "orders-sync",
        "phase": "run",
        "state": "failed",
        "error_code": "execution_failed",
        "component": "http",
        "step": "sink_page",
        "diagnostic": "CLY-SOURCE-HTTP",
        "http_error": { "status": 429, "category": "rate_limited" },
        "warning": "secret-canary",
        "url": "https://secret.example.invalid/token"
    });
    let formatted_err = format_event(&failure);
    assert_eq!(formatted_err["severity"], "ERROR");
    assert_eq!(formatted_err["level"], "ERROR");
    assert_eq!(formatted_err["event"], "clyote_run_lifecycle");
    let msg = formatted_err["message"].as_str().unwrap();
    assert!(msg.starts_with("[ERROR] clyote_run_lifecycle conn=orders-sync phase=run state=failed error=execution_failed component=http step=sink_page diag=CLY-SOURCE-HTTP http=429/rate_limited run=7a1b2c3d"), "{msg}");
    assert!(!msg.contains("secret-canary"));

    let warn = format_event(&serde_json::json!({
        "severity": "WARNING",
        "message": "clyote_telemetry_unavailable",
        "reason": "feature_not_compiled"
    }));
    assert_eq!(warn["level"], "WARN");
    assert_eq!(warn["event"], "clyote_telemetry_unavailable");
    assert!(
        warn["message"]
            .as_str()
            .unwrap()
            .starts_with("[WARN] clyote_telemetry_unavailable")
    );

    let debug = format_event(&serde_json::json!({
        "severity": "DEBUG",
        "message": "clyote_run_resources",
        "run_id": "7a1b2c3d-1111",
        "instance": { "memory_limit_bytes": 536870912u64 }
    }));
    assert_eq!(debug["level"], "DEBUG");
    assert_eq!(debug["event"], "clyote_run_resources");
    assert_eq!(
        debug["message"],
        "[DEBUG] clyote_run_resources mem_limit=512MiB run=7a1b2c3d"
    );

    let terminal = format_event(&serde_json::json!({
        "severity": "ERROR",
        "message": "clyote_run_terminal",
        "run_id": "7a1b2c3d-1111",
        "pipeline_id": "orders-sync",
        "state": "failed",
        "error_code": "execution_failed",
        "component": "http",
        "step": "fetch",
        "diagnostic": "CLY-SOURCE-HTTP",
        "transport_kind": "rate_limited",
        "streams_selected": 2,
        "records": 0,
        "output_objects": 0,
        "duration_ms": 420
    }));
    assert_eq!(terminal["event"], "clyote_run_terminal");
    assert_eq!(terminal["level"], "ERROR");
    let term_msg = terminal["message"].as_str().unwrap();
    assert!(
        term_msg.contains("transport=rate_limited")
            && term_msg.contains("streams=2")
            && term_msg.contains("duration_ms=420"),
        "{term_msg}"
    );

    let backoff = format_event(&serde_json::json!({
        "severity": "WARNING",
        "message": "clyote_serve_backoff_skipped",
        "pipeline_id": "orders-sync",
        "start_index": 3,
        "failure_streak": 2,
        "backoff_seconds": 60
    }));
    assert_eq!(backoff["event"], "clyote_serve_backoff_skipped");
    assert_eq!(backoff["level"], "WARN");
    assert_eq!(
        backoff["message"],
        "[WARN] clyote_serve_backoff_skipped conn=orders-sync start=3 streak=2 backoff=60"
    );
}

#[cfg(feature = "otel")]
#[test]
fn formatted_events_include_active_trace_and_span_ids() {
    use opentelemetry::Context;
    use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId};

    let trace_id = "0123456789abcdef0123456789abcdef";
    let span_id = "0123456789abcdef";
    let context = Context::new().with_remote_span_context(SpanContext::new(
        TraceId::from_hex(trace_id).unwrap(),
        SpanId::from_hex(span_id).unwrap(),
        TraceFlags::default(),
        true,
        Default::default(),
    ));
    let event = serde_json::json!({"message": "plain message"});
    {
        let _guard = context.attach();
        let formatted = format_event(&event);
        assert_eq!(formatted["trace_id"], trace_id);
        assert_eq!(formatted["span_id"], span_id);
        assert_eq!(formatted["message"], "plain message");
    }
    let formatted = format_event(&event);
    assert!(formatted.get("trace_id").is_none());
    assert!(formatted.get("span_id").is_none());
}

#[cfg(feature = "otel")]
#[test]
fn formatted_events_omit_ids_for_invalid_span_context() {
    use opentelemetry::Context;
    use opentelemetry::trace::{SpanContext, TraceContextExt};

    let _guard = Context::new()
        .with_remote_span_context(SpanContext::empty_context())
        .attach();
    let formatted = format_event(&serde_json::json!({"event": "clyote_example"}));
    assert!(formatted.get("trace_id").is_none());
    assert!(formatted.get("span_id").is_none());
}

#[test]
fn a_failed_landing_prints_its_reason_in_the_text_line_and_not_its_file_key() {
    let terminal = format_event(&serde_json::json!({
        "severity": "ERROR",
        "message": "clyote_run_terminal",
        "run_id": "7a1b2c3d-1111",
        "pipeline_id": "orders-sync",
        "state": "failed",
        "error_code": "execution_failed",
        "component": "sink",
        "step": "file_land",
        "diagnostic": "CLY-FILES-WRITE-FAILED",
        "reason": "sink_deadline",
        "file_key": "c1/a file name.opus",
        "transport_kind": "sink",
        "streams_selected": 1,
        "records": 0,
        "output_objects": 0,
        "duration_ms": 31000
    }));
    let message = terminal["message"].as_str().unwrap();
    assert!(
        message.contains("diag=CLY-FILES-WRITE-FAILED reason=sink_deadline transport=sink"),
        "{message}"
    );
    // A key may hold a space, so the one-line text leaves it to the JSON field.
    assert!(!message.contains("file name"), "{message}");
}

/// The telemetry export names these fields as OTLP log attributes; the stderr line carries the same
/// names at the top level, so `jq` on the log filters on them with no collector.
#[test]
fn a_failed_lifecycle_line_carries_every_closed_field_as_a_top_level_key() {
    let failure = clyote_core::sources::failure::StepFailure {
        component: "sink",
        step: "file_land",
        code: "CLY-FILES-WRITE-FAILED".to_owned(),
        reason: Some("sink_deadline"),
        file_key: Some("c1/part-0001.csv".to_owned()),
        storage_class: None,
        worker_errors: 0,
        record: None,
    };
    let mut event = crate::result::run_lifecycle_event(
        "orders-sync",
        "source-digest",
        "stream-digest",
        "run-7a1b",
        "invocation-1",
        None,
        "run",
        "failed",
        Some("execution_failed"),
        None,
        None,
        None,
        Some(&failure),
    );
    event["stream"] = serde_json::json!("orders");
    // `emit` prints exactly this value as one line.
    let line: serde_json::Value =
        serde_json::from_str(&format_event(&event).to_string()).expect("the line is JSON");
    for (key, expected) in [
        ("event", "clyote_run_lifecycle"),
        ("reason", "sink_deadline"),
        ("error_code", "execution_failed"),
        ("pipeline_id", "orders-sync"),
        ("run_id", "run-7a1b"),
        ("stream", "orders"),
        ("file_key", "c1/part-0001.csv"),
        ("step", "file_land"),
        ("component", "sink"),
    ] {
        assert_eq!(line[key], expected, "{key}");
    }
}

#[test]
fn a_table_merged_by_file_names_its_stream_once_and_the_files_it_kept() {
    let fields = serde_json::json!({
        "stream": "orders",
        "rows_read": 10,
        "files_read": 3,
        "files_replaced": 1,
        "files_kept": 2,
        "files_written": 1,
    });
    let line = summarize_event(
        "INFO",
        clyote_core::product::event::RUN_MERGED_BY_FILE,
        fields.as_object().unwrap(),
    );
    assert_eq!(line.matches("stream=orders").count(), 1, "{line}");
    assert!(line.contains("files_kept=2"), "{line}");
}

#[test]
fn the_events_of_a_sample_say_so() {
    let event = serde_json::json!({"severity": "INFO", "message": "clyote_run_terminal"});
    assert_eq!(super::marked(&event, true)["sample"], true);
    assert!(super::marked(&event, false).get("sample").is_none());
}
