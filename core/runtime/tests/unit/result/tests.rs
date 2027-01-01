use super::*;
use clap::Parser;

#[derive(Parser)]
struct Probe {
    #[command(flatten)]
    resources: resources::ResourceArgs,
}

#[test]
fn resources_invalid_names_the_setting_to_change_in_text_and_json() {
    let options = Probe::try_parse_from(["probe", "--memory-limit-bytes", "33554432"])
        .unwrap()
        .resources;

    let mut text = Collect::default();
    assert_eq!(resources_invalid(&mut text, false, &options), 2);
    assert!(text.stderr.starts_with("resources_invalid\n"));
    assert!(
        text.stderr
            .contains("raise --memory-limit-bytes to at least 75497472"),
        "{}",
        text.stderr
    );

    let mut json = Collect::default();
    assert_eq!(resources_invalid(&mut json, true, &options), 2);
    // The one JSON object is on standard output; standard error keeps the text diagnostic.
    assert!(json.stderr.starts_with("resources_invalid\n"));
    assert!(
        json.stderr
            .contains("raise --memory-limit-bytes to at least 75497472"),
        "{}",
        json.stderr
    );
    let parsed: Value = serde_json::from_str(json.stdout.trim()).unwrap();
    assert_eq!(parsed["code"], "resources_invalid");
    assert!(
        parsed["message"]
            .as_str()
            .unwrap()
            .contains("raise --memory-limit-bytes to at least 75497472"),
        "{parsed}"
    );
}

fn terminal_manifest(status: TerminalStatus) -> RunManifest {
    RunManifest {
        destination_buffer_peak_bytes: None,
        memory_estimate: None,
        continuation: Default::default(),
        source_schema_observations: Default::default(),
        schema_version: clyote_core::commit::POINTER_SCHEMA_VERSION,
        pipeline_id: "pipeline-a".into(),
        run_id: "run-1".into(),
        attempt_id: "attempt-1".into(),
        status,
        created_at: chrono::DateTime::UNIX_EPOCH,
        finished_at: chrono::DateTime::UNIX_EPOCH,
        configuration: Default::default(),
        counts: Default::default(),
        outputs: Vec::new(),
        external_outputs: Vec::new(),
        cursor_boundaries: Default::default(),
        safe_error_code: None,
        http_error: None,
        execution_failure: None,
        ended_by_expiry: false,
        windows_remaining: false,
        partition_states_evicted: 0,
        checkpoint_outputs: Vec::new(),
        dedup_deltas: false,
        ended_streams: Vec::new(),
        run_progress: None,
        idle: None,
        publication_warnings: Vec::new(),
        table_folders: Default::default(),
        partition_retries: Default::default(),
        repair_stop: None,
        step_failure: None,
        transport_kind: None,
    }
}

fn printed(manifest: &RunManifest, reused: bool) -> Collect {
    let mut console = Collect::default();
    print_run_result_with(
        &mut console,
        manifest,
        false,
        reused,
        Some("same-key"),
        false,
        &Default::default(),
        &Default::default(),
        |_| None,
        |_| Vec::new(),
        |_| {},
    );
    console
}

/// A key that ended in a failure answers with that failure again and does not run. The answer
/// says so and says what to change, instead of repeating the old outcome as if it were new.
#[test]
fn a_reused_failed_key_says_that_a_retry_with_it_does_not_run_again() {
    let console = printed(&terminal_manifest(TerminalStatus::Failed), true);
    assert!(
        console
            .stdout
            .contains("Returned the existing terminal outcome for this idempotency key."),
        "{}",
        console.stdout
    );
    assert!(
        console.stdout.contains(
            "returns that failure without running again. Fix the cause the failure names, then start the run with a new idempotency key."
        ),
        "{}",
        console.stdout
    );
}

#[test]
fn a_fresh_failure_and_a_reused_success_carry_no_retry_hint() {
    for (status, reused) in [
        (TerminalStatus::Failed, false),
        (TerminalStatus::Succeeded, true),
    ] {
        let console = printed(&terminal_manifest(status), reused);
        assert!(
            !console.stdout.contains("without running again"),
            "{status:?} reused={reused}: {}",
            console.stdout
        );
    }
}

#[test]
fn the_commit_failure_codes_classify_as_storage_or_other() {
    // The pointer moved under the write: a storage conflict. The old `concurrent_modification`
    // code was never reported, so the arm that named it never matched.
    assert_eq!(
        classify_transport_kind(Some("commit_concurrent_modification"), None, None),
        "storage"
    );
    assert_eq!(
        classify_transport_kind(Some("storage_failed"), None, None),
        "storage"
    );
    for code in [
        "commit_cursor_state_too_large",
        "commit_pointer_too_large",
        "commit_failed",
        "concurrent_modification",
    ] {
        assert_eq!(
            classify_transport_kind(Some(code), None, None),
            "other",
            "{code}"
        );
    }
}

#[test]
fn a_failed_terminal_event_names_the_commit_failure_code() {
    for code in [
        "commit_concurrent_modification",
        "commit_cursor_state_too_large",
        "commit_pointer_too_large",
    ] {
        let event = run_terminal_event(
            "orders",
            "sha",
            &RunTerminalEvent {
                run_id: "run-1",
                invocation_id: "invocation-1",
                committed_attempt_id: None,
                state: "failed",
                reused: false,
                idle: false,
                streams_selected: 1,
                records: 0,
                output_objects: 0,
                duration_ms: 1,
                error_code: Some(code),
                http_error: None,
                execution_failure: None,
                step_failure: None,
                history_error: None,
                execution_reference: None,
                published: None,
            },
        );
        assert_eq!(event["error_code"], code);
        assert_eq!(event["severity"], "ERROR");
    }
}

fn terminal_for(state: &'static str, error_code: Option<&'static str>) -> Value {
    run_terminal_event(
        "orders",
        "sha",
        &RunTerminalEvent {
            run_id: "run-1",
            invocation_id: "invocation-1",
            committed_attempt_id: None,
            state,
            reused: false,
            idle: false,
            streams_selected: 1,
            records: 0,
            output_objects: 0,
            duration_ms: 1,
            error_code,
            http_error: None,
            execution_failure: None,
            step_failure: None,
            history_error: None,
            execution_reference: None,
            published: None,
        },
    )
}

#[test]
fn an_unknown_terminal_outcome_is_an_error_with_its_component_and_step() {
    let event = terminal_for("unknown", Some("commit_outcome_unknown"));
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["state"], "unknown");
    assert_eq!(event["error_code"], "commit_outcome_unknown");
    assert_eq!(event["component"], "run");
    assert_eq!(event["step"], "unrecorded");
    assert_eq!(event["diagnostic"], "commit_outcome_unknown");
    assert_eq!(event["error"]["kind"], "other");
    assert!(event["transport_kind"].is_string(), "{event}");
}

#[test]
fn an_unknown_lifecycle_event_is_an_error_with_its_component_and_step() {
    let event = run_lifecycle_event(
        "orders",
        "sha",
        "stream-sha",
        "run-1",
        "invocation-1",
        None,
        "run",
        "unknown",
        Some("commit_outcome_unknown"),
        None,
        None,
        None,
        None,
    );
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["component"], "run");
    assert_eq!(event["step"], "unrecorded");
    assert_eq!(event["diagnostic"], "commit_outcome_unknown");
}

#[test]
fn the_states_that_are_not_failures_log_at_info_and_carry_no_failure_fields() {
    for state in ["succeeded", "reused", "idle"] {
        let event = terminal_for(state, None);
        assert_eq!(event["severity"], "INFO", "{state}");
        for key in ["component", "step", "diagnostic", "error", "transport_kind"] {
            assert!(event.get(key).is_none(), "{state} carries {key}");
        }
    }
    // A cancellation is an ERROR, as before, but not an error object.
    let cancelled = terminal_for("cancelled", Some("cancelled"));
    assert_eq!(cancelled["severity"], "ERROR");
    assert!(cancelled.get("component").is_none(), "{cancelled}");
}

#[test]
fn a_failed_state_and_an_unknown_state_are_the_failure_states() {
    assert!(is_failure_state("failed"));
    assert!(is_failure_state("unknown"));
    for state in ["succeeded", "reused", "idle", "cancelled"] {
        assert!(!is_failure_state(state), "{state}");
    }
}

#[test]
fn a_start_failure_has_a_closed_class_by_its_code() {
    for (code, details, class) in [
        ("configuration_invalid", true, "validation"),
        ("configuration_invalid", false, "configuration"),
        ("CLY-RUN-PIPELINE-CONFIG-MISMATCH", false, "configuration"),
        ("manifest_config_mismatch", false, "configuration"),
        ("CLY-RUN-IDEMPOTENCY-KEY-INVALID", false, "arguments"),
        ("deadline_invalid", false, "arguments"),
        ("CLY-RUN-MAX-RUNS-INVALID", false, "arguments"),
        ("CLY-SECRET-BACKEND-UNAVAILABLE", false, "secrets"),
        ("CLY-SECRET-BACKEND-UNAVAILABLE", true, "secrets"),
        ("CLY-RUN-WEBHOOK-SECRET-UNAVAILABLE", false, "secrets"),
        ("CLY-RUN-WEBHOOK-NOT-CONFIGURED", false, "webhook"),
        ("CLY-RUN-WEBHOOK-LISTENER-FAILED", false, "webhook"),
        ("resources_invalid", false, "resources"),
        ("signal_handler_unavailable", false, "environment"),
        ("a code no table lists", false, "other"),
    ] {
        let found = start_failure_class(code, details);
        assert_eq!(found, class, "{code}");
        assert!(START_FAILURE_CLASSES.contains(&found), "{found}");
    }
}

#[test]
fn a_start_failure_event_names_its_class_code_and_exit_code_and_nothing_else() {
    let event = start_failed_event(Some("run-1"), "deadline_invalid", "arguments");
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["message"], "clyote_run_start_failed");
    assert_eq!(event["component"], "run");
    assert_eq!(event["step"], "start");
    assert_eq!(event["reason"], "arguments");
    assert_eq!(event["error_code"], "deadline_invalid");
    assert_eq!(event["exit_code"], 2);
    assert_eq!(event["run_id"], "run-1");
    // A code that is not a safe token (free text, a path) is left out; so is a missing run.
    let text = start_failed_event(None, "cannot read /etc/secret file", "other");
    assert!(text.get("error_code").is_none(), "{text}");
    assert!(text.get("run_id").is_none(), "{text}");
    assert!(!text.to_string().contains("/etc/secret"), "{text}");
}

#[test]
fn a_start_failure_still_prints_its_code_and_exits_with_two() {
    let mut console = Collect::default();
    assert_eq!(
        start_failed(&mut console, false, None, None, "deadline_invalid", None),
        2
    );
    assert!(
        console.stderr.starts_with("deadline_invalid\n"),
        "{}",
        console.stderr
    );
}

/// The two lines a registered code adds under it on standard error.
fn hint_text(code: &str) -> String {
    let action =
        clyote_core::diagnostic_registry::hint(code).expect("a registered code with an action");
    format!("Action: {action}\nRun `clyote explain {code}` for what this code means.\n")
}

#[test]
fn a_start_failure_shows_the_registry_action_and_the_explain_command_under_its_code() {
    let code = "CLY-RUN-MAX-RUNS-INVALID";
    let mut console = Collect::default();
    assert_eq!(start_failed(&mut console, false, None, None, code, None), 2);
    assert_eq!(console.stderr, format!("{code}\n{}", hint_text(code)));
    assert!(console.stdout.is_empty(), "{}", console.stdout);

    // With the key and the run named, the lines stay under the code, before the key.
    let mut console = Collect::default();
    start_failed(
        &mut console,
        false,
        Some("run-1"),
        Some("key-1"),
        code,
        None,
    );
    assert_eq!(
        console.stderr,
        format!(
            "Run run-1: {code}\n{}Idempotency key: key-1\n",
            hint_text(code)
        )
    );
}

#[test]
fn the_json_object_of_a_failure_does_not_carry_the_text_lines() {
    let code = "CLY-RUN-MAX-RUNS-INVALID";
    let mut console = Collect::default();
    start_failed(&mut console, true, None, None, code, None);
    // Standard output holds the one object, as before: the registry action is its `hint`.
    assert_eq!(
        console.stdout,
        format!("{}\n", run_error_value(None, None, code, None, None))
    );
    assert!(!console.stdout.contains("explain"), "{}", console.stdout);
    assert!(!console.stdout.contains("Action:"), "{}", console.stdout);
    // Standard error holds the same text lines as without `--json`.
    assert_eq!(console.stderr, format!("{code}\n{}", hint_text(code)));
}

#[test]
fn a_code_that_is_not_registered_adds_no_line() {
    let mut console = Collect::default();
    start_failed(&mut console, false, None, None, "made_up_invalid", None);
    assert_eq!(console.stderr, "made_up_invalid\n");
}

#[test]
fn a_commit_failure_keeps_its_own_sentence_and_adds_only_the_explain_command() {
    let code = "CLY-COMMIT-OUTCOME-UNKNOWN";
    let mut console = Collect::default();
    print_run_error(&mut console, false, None, None, code, None);
    assert_eq!(
        console.stderr,
        format!(
            "{code}\nThe commit outcome is unknown. Run again with the same idempotency key to converge.\nRun `clyote explain {code}` for what this code means.\n"
        )
    );
}

#[test]
fn the_diagnostics_of_a_failure_carry_the_action_of_each_code() {
    let failure = ValidationFailure(vec![clyote_core::diagnostic(
        "CLY-FILE-READ",
        "pipeline",
        "",
        "Document file could not be read.",
    )]);
    let mut console = Collect::default();
    print_run_error(
        &mut console,
        false,
        None,
        None,
        "configuration_invalid",
        Some(failure),
    );
    let action = clyote_core::diagnostic_registry::hint("CLY-FILE-READ").unwrap();
    let hint = clyote_core::diagnostic_registry::hint("configuration_invalid").unwrap();
    assert_eq!(
        console.stderr,
        format!(
            "configuration_invalid\nAction: {hint}\nRun `clyote explain configuration_invalid` for what this code means.\nCLY-FILE-READ [pipeline] Document file could not be read.\n  Action: {action}\nRun `clyote explain CLY-FILE-READ` for what this code means.\n"
        )
    );
}

#[test]
fn a_command_given_no_pipeline_says_so_once() {
    let printed = |json: bool| {
        let failure = ValidationFailure(vec![clyote_core::diagnostic(
            "CLY-CLI-PIPELINE-REQUIRED",
            "pipeline",
            "",
            "Name the pipeline.",
        )]);
        let mut console = Collect::default();
        print_run_error(
            &mut console,
            json,
            None,
            None,
            "configuration_invalid",
            Some(failure),
        );
        console.stderr
    };
    let action = clyote_core::diagnostic_registry::hint("CLY-CLI-PIPELINE-REQUIRED").unwrap();
    let block = format!(
        "CLY-CLI-PIPELINE-REQUIRED [pipeline] Name the pipeline.\n  Action: {action}\nRun `clyote explain CLY-CLI-PIPELINE-REQUIRED` for what this code means.\n"
    );
    assert_eq!(printed(false), block);
    // With `--json` the code of the object on standard output is on standard error too.
    assert_eq!(printed(true), format!("configuration_invalid\n{block}"));
}

/// A person reads the result and the rows. The key, the run record, the object paths and the
/// schema counters wait for `--verbose`; a mismatch with the schema is always said.
#[test]
fn a_person_reads_a_short_result_and_a_program_reads_every_line() {
    let mut manifest = terminal_manifest(TerminalStatus::Succeeded);
    manifest.run_id = "dcd70cc5-86e4-5669-8693-0aa25023ab48".into();
    manifest.source_schema_observations.insert(
        "items".into(),
        clyote_core::execution::SourceSchemaObservation {
            examined: 200,
            matching: 197,
            mismatching: 3,
        },
    );
    let read_by = |reader: crate::view::Reader| {
        let mut console = Collect::default();
        print_run_result_to(
            reader,
            &mut console,
            &manifest,
            false,
            false,
            Some("same-key"),
            false,
            &Default::default(),
            &Default::default(),
            |_| None,
            |_| {
                vec![
                    "Run record: gs://data/runs/pipeline-a/run.json".to_owned(),
                    "Committed output: gs://data/part-00000.jsonl".to_owned(),
                    "Committed DuckDB table: main.items".to_owned(),
                ]
            },
            |_| {},
        );
        console.stdout
    };
    let person = read_by(crate::view::Reader {
        people: true,
        details: false,
        verbose: false,
    });
    assert!(person.starts_with("Run dcd70cc5: succeeded\n"), "{person}");
    assert!(
        person.contains("Committed DuckDB table: main.items"),
        "{person}"
    );
    assert!(
        person.contains("Warning: items: 3 of 200 records did not match the stream's schema."),
        "{person}"
    );
    for technical in [
        "Idempotency key",
        "Run record",
        "Committed output",
        "Source schema observations",
    ] {
        assert!(!person.contains(technical), "{technical}: {person}");
    }

    let program = read_by(crate::view::Reader {
        people: false,
        details: true,
        verbose: false,
    });
    for line in [
        "Run dcd70cc5-86e4-5669-8693-0aa25023ab48: succeeded",
        "Idempotency key: same-key",
        "Run record: gs://data/runs/pipeline-a/run.json",
        "Committed output: gs://data/part-00000.jsonl",
    ] {
        assert!(program.contains(line), "{line}: {program}");
    }
    assert!(!program.contains("Warning:"), "{program}");
    // A pipe and a cron mail get the counters only when asked.
    let observed = "Source schema observations: {\"items\":{\"examined\":200,\"matching\":197,\"mismatching\":3}}";
    assert!(!program.contains("Source schema observations"), "{program}");
    let asked = read_by(crate::view::Reader {
        people: false,
        details: true,
        verbose: true,
    });
    assert!(asked.contains(observed), "{asked}");
}

/// A pipe gets the rows of each stream, and no `file://` path that names no file.
#[test]
fn a_piped_run_says_the_rows_of_each_stream_and_only_paths_that_exist() {
    let mut manifest = terminal_manifest(TerminalStatus::Succeeded);
    manifest.outputs = [2, 1]
        .into_iter()
        .map(|records| clyote_core::commit::ManifestOutput {
            stream: "items".to_owned(),
            uri: "file:///nowhere/part-00000.parquet".to_owned(),
            generation: 1,
            sha256: "3".repeat(64),
            bytes: 10,
            records,
            cursor: None,
        })
        .collect();
    let there = std::env::temp_dir();
    let mut console = Collect::default();
    print_run_result_to(
        crate::view::Reader {
            people: false,
            details: true,
            verbose: false,
        },
        &mut console,
        &manifest,
        false,
        false,
        None,
        false,
        &Default::default(),
        &Default::default(),
        |_| None,
        |_| {
            vec![
                format!("Run record: file://{}", there.display()),
                "Committed output: file:///nowhere/part-00000.parquet".to_owned(),
            ]
        },
        |_| {},
    );
    let said = console.stdout;
    assert!(said.contains("Stream items: 3 records"), "{said}");
    assert!(said.contains("Run record: file://"), "{said}");
    assert!(!said.contains("Committed output"), "{said}");
    assert!(said.contains("Stored in: "), "{said}");
}

/// A second incremental run reads 1 record into a table that holds 755: the line says both.
#[test]
fn a_stream_line_tells_what_was_read_from_what_is_held() {
    use clyote_core::commit::WriteMode;
    let table = |mode: WriteMode, records: u64| {
        let mut manifest = terminal_manifest(TerminalStatus::Succeeded);
        manifest.outputs = Vec::new();
        manifest.external_outputs = vec![clyote_core::commit::ExternalCommittedOutput {
            stream: "issues".to_owned(),
            identity: clyote_core::mapping::OutputIdentity {
                schema: "1".repeat(64),
                format: "2".repeat(64),
            },
            target: clyote_core::commit::ExternalTableRef {
                project: "local".to_owned(),
                dataset: "clyote".to_owned(),
                table: "clyote_issues".to_owned(),
            },
            mode,
            source_mode: clyote_core::commit::SourceSyncMode::Incremental,
            records,
            evolution: None,
        }];
        manifest
    };
    let read = |rows: u64| std::collections::BTreeMap::from([("issues".to_owned(), rows)]);
    let said = |manifest: &RunManifest, rows: u64| {
        stream_counts(manifest, &read(rows))["issues"].said("record")
    };
    assert_eq!(
        said(&table(WriteMode::AppendDeduped, 755), 1),
        "1 record read, 755 in the table"
    );
    assert_eq!(
        said(&table(WriteMode::AppendDeduped, 755), 755),
        "755 records"
    );
    assert_eq!(said(&table(WriteMode::Append, 1), 1), "1 record");
    // Without what was read, the number stands alone, as before.
    let unknown = stream_counts(&table(WriteMode::AppendDeduped, 755), &Default::default());
    assert_eq!(unknown["issues"].said("record"), "755 records");

    // Two runs of one command: the table's number is the later one, the reads add up.
    let mut both = stream_counts(&table(WriteMode::AppendDeduped, 100), &read(100))["issues"];
    both.then(stream_counts(&table(WriteMode::AppendDeduped, 150), &read(60))["issues"]);
    assert_eq!(both.said("row"), "160 rows read, 150 in the table");

    let mut files = terminal_manifest(TerminalStatus::Succeeded);
    files.external_outputs = Vec::new();
    files.outputs = vec![clyote_core::commit::ManifestOutput {
        stream: "issues".to_owned(),
        uri: "file:///nowhere/part-00000.parquet".to_owned(),
        generation: 1,
        sha256: "3".repeat(64),
        bytes: 10,
        records: 755,
        cursor: None,
    }];
    assert_eq!(said(&files, 1), "1 record read, 755 in the files written");
}

/// A refusal whose diagnostic carries the failure's own code is printed once.
#[test]
fn a_failure_said_by_its_own_diagnostic_is_not_said_twice() {
    let code = "CLY-QUERY-SQL-INVALID";
    let failure = ValidationFailure(vec![clyote_core::diagnostic(
        code,
        "query",
        "",
        "There is no column `nme`.",
    )]);
    let mut console = Collect::default();
    print_run_error(&mut console, false, None, None, code, Some(failure));
    let said = console.stderr;
    assert!(
        said.starts_with(&format!("{code} [query] There is no column `nme`.\n")),
        "{said}"
    );
    assert_eq!(said.matches("Action: ").count(), 1, "{said}");
}

#[test]
fn a_table_name_the_query_cannot_take_is_not_retryable() {
    for code in [
        "CLY-QUERY-SQL-INVALID",
        "CLY-QUERY-TABLE-AMBIGUOUS",
        "CLY-QUERY-TABLE-UNKNOWN",
    ] {
        let value = run_error_value(None, None, code, None, None);
        assert_eq!(value["retry_class"], "input", "{value}");
        assert_eq!(value["retryable"], false, "{value}");
    }
}

/// `| head` closes standard output: the line is dropped without a failure. A full disk is one.
#[test]
fn a_reader_that_closed_the_pipe_is_not_a_failure() {
    struct Refuses(std::io::ErrorKind);
    impl std::io::Write for Refuses {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(self.0.into())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    assert!(write_line(&mut Refuses(std::io::ErrorKind::BrokenPipe), "row").is_ok());
    assert!(write_line(&mut Refuses(std::io::ErrorKind::StorageFull), "row").is_err());
    let mut written = Vec::new();
    write_line(&mut written, "row").unwrap();
    assert_eq!(written, b"row\n");
}

/// What a person at a terminal reads of a failed run: the cause, the code of what failed, and the
/// outcome code as a detail. A test's process is a program's, so the lines come unworded.
#[test]
fn a_failed_run_names_its_cause_code_and_outcome() {
    let mut manifest = terminal_manifest(TerminalStatus::Failed);
    manifest.safe_error_code = Some("empty_overwrite_rejected".into());
    note_failed_at(None, Vec::new());
    let empty = failed_run_text(&manifest);
    assert!(
        empty.starts_with(
            "CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED: A selected stream gave no row, so the overwrite was refused and the destination was left as it was.\n"
        ),
        "{empty}"
    );
    assert!(
        empty.contains("Outcome code: empty_overwrite_rejected"),
        "{empty}"
    );
    assert!(empty.contains("reject_empty_overwrite: false"), "{empty}");

    manifest.safe_error_code = Some("execution_failed".into());
    note_failed_at(
        Some(clyote_core::sources::failure::StepFailure {
            component: "database",
            step: "read",
            code: "CLY-SOURCE-HTTP".into(),
            reason: None,
            file_key: None,
            storage_class: None,
            worker_errors: 0,
            record: None,
        }),
        vec!["CLY-SOURCE-HTTP: the table orders is missing.".into()],
    );
    let said = failed_run_text(&manifest);
    assert!(
        said.starts_with("CLY-SOURCE-HTTP: the table orders is missing.\n"),
        "{said}"
    );
    assert!(said.contains("Stopped in: database step=read"), "{said}");
    assert!(said.contains("Outcome code: execution_failed"), "{said}");
}

#[test]
fn a_local_run_names_the_data_folder_it_published_and_not_its_store() {
    let root = std::env::temp_dir().join(format!("clyote-stored-in-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(root.join("data/orders/items")).unwrap();
    let store = root.join("control/orders").display().to_string();
    let tables = root.join("data/orders").display().to_string();
    assert_eq!(stored_in(&store, "orders"), format!("Stored in: {tables}"));
    // A store made by this release lies in the hidden area of the project.
    let hidden = root.join("_clyote/control/orders").display().to_string();
    assert_eq!(stored_in(&hidden, "orders"), format!("Stored in: {tables}"));
    // The tables of a stage are under an id of their own.
    let stage = root
        .join("control/orders-transform--clean")
        .display()
        .to_string();
    assert_eq!(
        stored_in(&stage, "orders-transform--clean"),
        format!("Stored in: {}", root.join("data").display())
    );
    // Tables in the folder of their source: `data/` as a whole.
    assert_eq!(
        stored_in(&store, "other"),
        format!("Stored in: {}", root.join("data").display())
    );
    // Nothing published under `data/`, or a destination that is no such store: the store.
    std::fs::remove_dir_all(root.join("data")).unwrap();
    for (place, pipeline) in [(store.as_str(), "orders"), ("example-bucket", "orders")] {
        let line = stored_in(place, pipeline);
        assert!(line.starts_with(&format!("Stored in: {place} (")), "{line}");
    }
    let _ = std::fs::remove_dir_all(&root);
}
