//! What an agent reads of a failure, of a result that lost data and of what comes next.
//!
//! This module is part of `stdio.rs`: it uses the `Session` of the stdio tests.

use std::path::Path;

use serde_json::json;

use super::result_shapes::enrich::example_in;
use super::source::{BEARER_TOKEN, MockSource};
use super::{Session, codes, companion_binary, install, scenario_dir};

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

/// A variable the server only passes on is no secret a document may read: it would go unmasked to
/// the address the document names.
#[test]
fn an_env_reference_reads_only_a_listed_name() {
    let dir = scenario_dir("unlisted-name");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(
        &dir,
        &["--pass-env", "FASE1_SECRET"],
        &[("FASE1_SECRET", BEARER_TOKEN)],
    );
    let sampled = session.call("sample", json!({"pipeline": "pipelines/pipeline.yaml"}));
    assert_eq!(codes(&sampled), ["CLY-EXECUTION-SECRET"], "{sampled}");
    let said = sampled.to_string();
    assert!(said.contains("--secret-env FASE1_SECRET"), "{sampled}");
    assert!(!said.contains(BEARER_TOKEN), "{sampled}");
    assert_eq!(source.request_count(), 0);
}

/// The first line of the audit log about a value of `.env` is masked, a refused call's too.
#[test]
fn a_value_of_the_env_file_is_masked_in_the_audit_log_from_the_first_call() {
    let dir = scenario_dir("audit-dotenv");
    let value = "madeup-env-value-91ac";
    std::fs::write(dir.join("work/.env"), format!("ORDERS_TOKEN={value}\n")).unwrap();
    let log = dir.join("audit.jsonl");
    let mut session = Session::start(
        &dir,
        &[
            "--allow-effects",
            "--audit-log",
            log.to_str().unwrap(),
            "--secret-env",
            "ORDERS_TOKEN",
        ],
        &[],
    );
    let refused = session.call("run", json!({"pipeline": value}));
    assert_eq!(refused["isError"], true, "{refused}");
    session.finish();
    let written = std::fs::read_to_string(&log).unwrap();
    assert!(!written.contains(value), "{written}");
    assert!(written.contains("[REDACTED]"), "{written}");
}

#[test]
fn a_missing_key_is_named_by_detect_pagination_and_infer_schema() {
    let dir = scenario_dir("probe-secret");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(&dir, &[], &[]);
    for tool in ["detect_pagination", "detect_schema"] {
        let probed = session.call(
            tool,
            json!({"pipeline": "pipelines/pipeline.yaml", "force": true}),
        );
        let said = probed["structuredContent"].to_string();
        assert!(said.contains("env:FASE1_SECRET"), "{probed}");
        assert!(said.contains("--secret-env FASE1_SECRET"), "{probed}");
    }
    assert_eq!(source.request_count(), 0);
}

/// The example with its Pipeline in a folder of its own, `pipelines/NAME/pipeline.yaml`, which is
/// where a name is looked up, and beside it the files it names.
fn named_example_in(work: &Path) {
    example_in(work);
    let pipelines = work.join("pipelines");
    let own = pipelines.join("herbarium-memos-enriched");
    std::fs::create_dir_all(&own).unwrap();
    std::fs::rename(
        pipelines.join("herbarium-memos-enriched.yaml"),
        own.join("pipeline.yaml"),
    )
    .unwrap();
    for folder in ["prompts", "taxonomies"] {
        std::fs::rename(pipelines.join(folder), own.join(folder)).unwrap();
    }
}

/// A Pipeline given by its name keeps the guidance of its enrich stage, and `validate` of that
/// stage does not send the agent to `sample`, which refuses it.
#[test]
fn a_pipeline_given_by_name_keeps_the_enrich_guidance() {
    let dir = scenario_dir("enrich-name");
    named_example_in(&dir.join("work"));
    let enrich = companion_binary("clyote-enrich");
    let mut session = Session::start(
        &dir,
        &[],
        &[("CLYOTE_ENRICH_BIN", enrich.to_str().unwrap())],
    );
    let named = "herbarium-memos-enriched";
    let by_file = session.call(
        "validate",
        json!({"pipeline": format!("pipelines/{named}/pipeline.yaml"), "stage": named}),
    );
    let by_name = session.call("validate", json!({"pipeline": named, "stage": named}));
    assert_eq!(by_name["isError"], false, "{by_name}");
    let next = &by_name["structuredContent"]["next"];
    assert_eq!(next, &by_file["structuredContent"]["next"], "{by_name}");
    let next = next.as_str().unwrap_or_default();
    assert!(!next.contains("Call sample"), "{by_name}");
}

/// `pipeline` takes NAME.PART as `clyote` does, and the call is the one that gives the part by its
/// argument. A part the tool does not take is refused with the words that say why.
#[test]
fn the_pipeline_argument_takes_a_part_as_the_command_line_does() {
    let dir = scenario_dir("name-part");
    named_example_in(&dir.join("work"));
    let enrich = companion_binary("clyote-enrich");
    let mut session = Session::start(
        &dir,
        &[],
        &[("CLYOTE_ENRICH_BIN", enrich.to_str().unwrap())],
    );
    let named = "herbarium-memos-enriched";
    let by_argument = session.call("validate", json!({"pipeline": named, "stage": named}));
    for part in [named, "enrich"] {
        let dotted = format!("{named}.{part}");
        let by_part = session.call("validate", json!({"pipeline": dotted}));
        assert_eq!(by_part["isError"], false, "{by_part}");
        assert_eq!(
            by_part["structuredContent"], by_argument["structuredContent"],
            "{dotted}"
        );
    }
    for (tool, arguments, words) in [
        (
            "check",
            json!({"pipeline": format!("{named}.enrich")}),
            "whole Pipeline",
        ),
        (
            "validate",
            json!({"pipeline": format!("{named}.enrich"), "stage": named}),
            "Name the part once",
        ),
        (
            "run",
            json!({"pipeline": format!("{named}.no_such_part"), "plan": true}),
            "cannot run one stream alone",
        ),
    ] {
        let result = session.call(tool, arguments);
        assert_eq!(result["isError"], true, "{result}");
        assert_eq!(codes(&result), ["CLY-MCP-ARGUMENT-INVALID"], "{result}");
        assert!(result.to_string().contains(words), "{result}");
    }
    // A call that may spend still says so: a part is not an allowance.
    let dotted = session.call(
        "run",
        json!({"pipeline": format!("{named}.enrich"), "plan": true}),
    );
    let by_step = session.call(
        "run",
        json!({"pipeline": named, "step": "enrich", "plan": true}),
    );
    assert_eq!(codes(&dotted), codes(&by_step), "{dotted} {by_step}");
}

/// A second Pipeline of a project needs no `force`, and a `plan` never does: only a Pipeline or a
/// manifest that exists is replaced with it.
#[test]
fn only_replacing_a_pipeline_needs_force() {
    let dir = scenario_dir("second-pipeline");
    let data = dir.join("work").join("data");
    let asked = |name: &str, plan: bool| {
        json!({
            "name": name, "source": "pokeapi", "destination": "local", "plan": plan,
            "destination_value": [format!("path={}", data.display()), "format=parquet"],
        })
    };
    let mut session = Session::start(&dir, &["--allow-effects"], &[]);
    for name in ["first", "second"] {
        let created = session.call("create_pipeline", asked(name, false));
        assert_eq!(created["isError"], false, "{created}");
    }
    let third = session.call("create_pipeline", asked("third", true));
    assert_eq!(third["isError"], false, "{third}");
    let planned = session.call("create_pipeline", asked("first", true));
    assert_eq!(planned["isError"], false, "{planned}");
    let next = planned["structuredContent"]["next"]
        .as_str()
        .unwrap_or_default();
    assert!(next.contains("`force`"), "{planned}");
    let refused = session.call("create_pipeline", asked("first", false));
    assert_eq!(codes(&refused), ["CLY-PIPELINE-WRITE-REFUSED"]);
    assert!(
        !dir.join("work/pipelines/third").exists(),
        "a plan writes nothing"
    );
}
