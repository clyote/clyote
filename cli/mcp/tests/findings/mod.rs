//! What an agent reads of a failure, of a result that lost data and of what comes next.
//!
//! This module is part of `stdio.rs`: it uses the `Session` of the stdio tests.

use serde_json::json;

use super::source::{BEARER_TOKEN, MockSource};
use super::{Session, install, scenario_dir};

#[test]
fn a_failed_run_says_why_and_explain_answers_its_code() {
    let dir = scenario_dir("failed-run");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(
        &dir,
        &["--allow-effects", "--secret-env", "FASE1_SECRET"],
        &[("FASE1_SECRET", "madeup-wrong-token-55de")],
    );
    let run = session.call("run", json!({"pipeline": "pipelines/pipeline.yaml"}));
    let cause = &run["structuredContent"]["cause"];
    let message = cause["message"].as_str().unwrap_or_default();
    assert!(message.contains("status=401"), "{run}");
    assert!(message.contains("FASE1_SECRET"), "{run}");
    assert!(cause["fix"].as_str().is_some(), "{run}");
    assert!(
        !run.to_string().contains("madeup-wrong-token-55de"),
        "{run}"
    );
    assert!(!run.to_string().contains(BEARER_TOKEN), "{run}");

    for code in ["execution_failed", "empty_overwrite_rejected"] {
        let explained = session.call("explain", json!({"code": code}));
        assert_eq!(explained["isError"], false, "{explained}");
        let prompt = session.request(
            "prompts/get",
            json!({"name": "diagnose_run", "arguments": {"code": code}}),
        );
        assert!(prompt["result"]["messages"].is_array(), "{prompt}");
    }
}

#[test]
fn a_missing_key_is_named_by_list_streams() {
    let dir = scenario_dir("streams-secret");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(&dir, &[], &[]);
    let listed = session.call(
        "list_streams",
        json!({"pipeline": "pipelines/pipeline.yaml"}),
    );
    assert_eq!(listed["isError"], true, "{listed}");
    let cause = &listed["structuredContent"]["cause"];
    assert_eq!(cause["code"], "CLY-EXECUTION-SECRET", "{listed}");
    let message = cause["message"].as_str().unwrap_or_default();
    assert!(message.contains("env:FASE1_SECRET"), "{listed}");
    assert!(message.contains("--secret-env FASE1_SECRET"), "{listed}");
    assert_eq!(source.request_count(), 0);
}
