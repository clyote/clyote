#![allow(dead_code, unused_imports)]
use super::*;

#[test]
fn state_reset_handler_rejects_a_reset_nobody_confirmed_before_operation() {
    let args = ResetStateArgs {
        pipeline: Some("approved.yaml".into()),
        given: None,
        stream: "items".into(),
        plan: false,
        yes: false,
        start_over: false,
    };
    let called = std::cell::Cell::new(false);
    assert_eq!(
        reset_state_with(&args, false, || {
            called.set(true);
            Err("unexpected_reset".into())
        }),
        Err("CLY-STATE-RESET-CONFIRMATION-REQUIRED".into())
    );
    assert!(!called.get());
}

#[test]
fn reset_failure_names_the_missing_feature_of_a_compiled_out_destination() {
    let message = "Destination type absent is not compiled into this build; rebuild with the Cargo feature `absent`.";
    assert_eq!(
        state_commit_error(&clyote_core::commit::CommitError::AdapterNotCompiled(
            message
        )),
        format!("CLY-TYPE-NOT-COMPILED: {message}")
    );
    assert_eq!(
        state_commit_error(&clyote_core::commit::CommitError::StoreFailure),
        "storage_failed"
    );
}

fn receipt_with(
    cleared: Option<clyote_core::commit::StateResetCleared>,
) -> clyote_core::commit::StateResetReceipt {
    clyote_core::commit::StateResetReceipt {
        pointer_generation: 7,
        audit: clyote_core::commit::StateResetAudit {
            schema_version: 1,
            pipeline_id: "orders-prod".into(),
            stream_key: r#"[null,"items"]"#.into(),
            reset_id: "reset-1".into(),
            reset_at: chrono::Utc::now(),
        },
        cleared,
    }
}

#[test]
fn reset_report_names_the_cursor_and_the_released_identity() {
    let identity = clyote_core::mapping::OutputIdentity {
        schema: "a".repeat(64),
        format: "b".repeat(64),
    };
    let lines = reset_report(&receipt_with(Some(
        clyote_core::commit::StateResetCleared {
            cursor: true,
            external_table: false,
            identity: Some(identity),
        },
    )));
    assert_eq!(
        lines,
        vec![
            "Cursor reset committed at pointer generation 7 (audit ID: reset-1).".to_owned(),
            "Cleared cursor checkpoint: yes.".to_owned(),
            "Cleared external table reference: no.".to_owned(),
            format!(
                "Released stream identity: schema {}, format {}. The next commit adopts a successor identity only when its columns are unchanged.",
                "a".repeat(64),
                "b".repeat(64)
            ),
        ]
    );
}

#[test]
fn reset_report_says_when_no_identity_or_nothing_was_cleared() {
    let without_view = reset_report(&receipt_with(Some(
        clyote_core::commit::StateResetCleared {
            cursor: false,
            external_table: true,
            identity: None,
        },
    )));
    assert_eq!(without_view[2], "Cleared external table reference: yes.");
    assert_eq!(
        without_view[3],
        "Released stream identity: none (the stream has no committed view)."
    );
    let replayed = reset_report(&receipt_with(None));
    assert_eq!(replayed.len(), 2);
    assert!(replayed[1].starts_with("Reset was already applied"));
}

#[test]
fn a_stream_neither_selected_nor_in_the_pointer_is_refused_with_the_known_ones() {
    let mut pointer = CommitPointer::default();
    pointer.continuations.insert(
        clyote_core::commit::stream_key_of_label("dropped"),
        clyote_core::commit::ContinuationRef {
            key: "a".repeat(64),
            generation_id: "generation-1".into(),
            attempts: Vec::new(),
        },
    );
    let selected = [clyote_core::commit::stream_key_of_label("items")];
    for known in ["items", "dropped"] {
        assert_eq!(
            resolve_stream(known, selected.clone(), &pointer),
            Ok(clyote_core::commit::stream_key_of_label(known)),
            "{known}"
        );
    }
    let refusal =
        resolve_stream("itms", selected, &pointer).expect_err("an unknown stream is refused");
    assert!(
        refusal.starts_with("CLY-STATE-RESET-STREAM-UNKNOWN: "),
        "{refusal}"
    );
    assert!(
        refusal.ends_with("Known streams: dropped, items."),
        "{refusal}"
    );
}

#[test]
fn a_bare_name_resets_the_only_namespaced_stream_that_has_it() {
    let pointer = CommitPointer::default();
    let selected =
        ["crm/orders", "shop/orders", "shop/users"].map(clyote_core::commit::stream_key_of_label);
    assert_eq!(
        resolve_stream("users", selected.clone(), &pointer),
        Ok(clyote_core::commit::stream_key_of_label("shop/users"))
    );
    let refusal = resolve_stream("orders", selected, &pointer).expect_err("two streams have it");
    assert!(
        refusal.starts_with("CLY-STATE-RESET-STREAM-UNKNOWN: "),
        "{refusal}"
    );
    assert!(
        refusal.ends_with("Name one of: crm/orders, shop/orders."),
        "{refusal}"
    );
}

#[test]
fn reset_json_says_what_was_cleared_and_splits_a_refusal_into_code_and_message() {
    let receipt = receipt_with(Some(clyote_core::commit::StateResetCleared {
        cursor: true,
        external_table: false,
        identity: None,
    }));
    let said = reset_json(&receipt);
    assert_eq!(said["pipeline_id"], "orders-prod");
    assert_eq!(said["stream"], "items");
    assert_eq!(said["reset"], true);
    assert_eq!(said["pointer_generation"], 7);
    assert_eq!(said["reset_id"], "reset-1");
    assert_eq!(said["cleared"]["cursor"], true);
    assert_eq!(said["cleared"]["identity"], serde_json::Value::Null);
    assert_eq!(
        reset_json(&receipt_with(None))["cleared"],
        serde_json::Value::Null
    );
    assert_eq!(
        code_and_message("pipeline_not_found: nothing ran yet."),
        ("pipeline_not_found", "nothing ran yet.")
    );
    assert_eq!(code_and_message("storage_failed"), ("storage_failed", ""));
}

#[test]
fn a_reset_of_a_stream_and_a_start_over_are_two_consents() {
    assert_eq!(asked_for(None, false, "orders"), Ok(()));
    assert_eq!(asked_for(Some("gcs:records/"), true, "orders"), Ok(()));
    let one_stream = asked_for(Some("gcs:records/"), false, "orders").unwrap_err();
    assert!(
        one_stream.starts_with("CLY-STATE-RESET-START-OVER-REQUIRED:"),
        "{one_stream}"
    );
    assert!(one_stream.contains("gcs:records/"), "{one_stream}");
    // The command to write names the Pipeline and no stream of it.
    assert!(
        one_stream.contains("reset state orders --start-over`"),
        "{one_stream}"
    );
    let not_needed = asked_for(None, true, "orders").unwrap_err();
    assert!(
        not_needed.starts_with("CLY-STATE-RESET-START-OVER-NOT-NEEDED:"),
        "{not_needed}"
    );
}

#[test]
fn a_start_over_takes_no_stream_and_a_reset_takes_one() {
    let args = |stream: &str, start_over: bool| ResetStateArgs {
        pipeline: Some("orders.yaml".into()),
        given: None,
        stream: stream.into(),
        plan: false,
        yes: true,
        start_over,
    };
    assert_eq!(scope(&args("items", false)), Ok(()));
    assert_eq!(scope(&args("", true)), Ok(()));
    for refused in [args("", false), args("items", true)] {
        assert_eq!(scope(&refused), Err("CLY-STATE-RESET-SCOPE-INVALID".into()));
    }
}

#[test]
fn a_stage_with_a_destination_of_its_own_keeps_its_records_there() {
    let document = serde_json::json!({
        "id": "orders",
        "transform": {
            "totals": {
                "output": {"prefix": "marts"},
                "outputs": {"by_day": {"sql": "SELECT 1"}},
            },
            "shared": {"destination": {"manifest": "gcs"}},
        },
    });
    let found = staged(&document);
    let stage = |id: &str| found.iter().find(|stage| stage.stage == id).unwrap();
    assert!(!stage("totals").own_destination);
    assert_eq!(stage("totals").ids, ["totals", "totals--by_day"]);
    assert_eq!(stage("totals").output_prefix.as_deref(), Some("marts"));
    assert!(stage("shared").own_destination);
    assert_eq!(stage("shared").ids, ["shared"]);
    assert_eq!(
        record_prefixes("raw", Some("marts")),
        [
            None,
            Some("raw".to_owned()),
            Some(String::new()),
            Some("marts".to_owned()),
        ]
    );
}

#[test]
fn a_start_over_says_what_restarts_and_what_to_move() {
    let mut moved = Moved {
        place: "gcs:records/".to_owned(),
        only_stages: Vec::new(),
        flat_parts: false,
        lost: false,
        enrich_left: false,
    };
    assert!(
        started_over_line(&moved).starts_with("The next run of this Pipeline starts from"),
        "{}",
        started_over_line(&moved)
    );
    let said = started_over_json("orders", &moved);
    assert_eq!(said["starts_over"], true);
    assert!(said.get("stream").is_none() && said.get("stages").is_none());
    assert!(!said["warning"].as_str().unwrap().contains("flat_parts"));
    assert!(!said["warning"].as_str().unwrap().contains("enrich"));

    moved.enrich_left = true;
    let warning = start_over_warning(&moved);
    assert!(warning.contains("_clyote/control/enrich/"), "{warning}");
    moved.enrich_left = false;

    moved.only_stages = vec!["totals".to_owned(), "labels".to_owned()];
    moved.flat_parts = true;
    let line = started_over_line(&moved);
    assert!(line.contains("stages `totals`, `labels`"), "{line}");
    assert!(line.contains("keep their state"), "{line}");
    let said = started_over_json("orders", &moved);
    assert_eq!(said["stages"], serde_json::json!(["totals", "labels"]));
    let warning = said["warning"].as_str().unwrap();
    assert!(warning.contains("move the published folder"), "{warning}");

    // Records that are gone are not said to be still there.
    moved.lost = true;
    let warning = start_over_warning(&moved);
    assert!(warning.contains("the lost records"), "{warning}");
    assert!(!warning.contains("still there"), "{warning}");
    assert!(warning.contains("move the published folder"), "{warning}");
    let line = started_over_line(&moved);
    assert!(line.contains("were in gcs:records/ and are gone"), "{line}");
}
