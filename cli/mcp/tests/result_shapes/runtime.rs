//! The tools that validate, read and run a Pipeline, and the state tools: their real results
//! against the output schemas the server lists, from the loopback source of the stdio tests and a
//! `local` destination in the working directory.
//!
//! `list_runs`, `show_run` and `show_state` are not here: the server refuses a `local`
//! destination for them, and the cloud and DuckDB stores they read are not on this machine.
//! `ops_expire_snapshots` needs a build feature. Their recorded results are validated by the unit test of
//! `src/tools/output.rs` (`cli/mcp/tests/fixtures/results/`).

use serde_json::json;

use super::super::{BEARER_TOKEN, MockSource, Session, install, scenario_dir};
use super::Shapes;

/// The tools whose result a test of this file takes from the real command.
pub(super) const CHECKED: &[&str] = &[
    "validate",
    "explain",
    "list_streams",
    "sample",
    "query",
    "check",
    "reset_state",
    "run",
    "show_pipeline",
];

#[test]
fn the_results_of_the_read_tools_match_their_output_schemas() {
    let dir = scenario_dir("shapes-read");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(
        &dir,
        &["--secret-env", "FASE1_SECRET"],
        &[("FASE1_SECRET", BEARER_TOKEN)],
    );
    let shapes = Shapes::of(&mut session);
    let pipeline = json!({"pipeline": "pipelines/pipeline.yaml"});

    let validated = session.call("validate", pipeline.clone());
    shapes.assert_success(CHECKED, "validate", &validated);
    assert_eq!(
        validated["structuredContent"]["output"]["selected_streams"],
        1
    );

    let discovered = session.call("list_streams", pipeline.clone());
    shapes.assert_success(CHECKED, "list_streams", &discovered);
    assert_eq!(
        discovered["structuredContent"]["output"]["streams"][0]["name"],
        "items"
    );

    let sampled = session.call("sample", pipeline.clone());
    shapes.assert_success(CHECKED, "sample", &sampled);
    assert_eq!(sampled["structuredContent"]["rows"], 10);
    assert_eq!(sampled["structuredContent"]["output"]["records"], 10);

    let read = session.call(
        "sample",
        json!({"pipeline": "pipelines/pipeline.yaml", "all": true, "max_returned_records": 3}),
    );
    shapes.assert_success(CHECKED, "sample", &read);
    assert_eq!(read["structuredContent"]["records_read"], 25);

    let explained = session.call("explain", json!({"code": "CLY-SYNC-MODE-INVALID"}));
    shapes.assert_success(CHECKED, "explain", &explained);

    let summary = session.call("show_pipeline", pipeline);
    shapes.assert_success(CHECKED, "show_pipeline", &summary);
    assert_eq!(summary["structuredContent"]["output"]["kind"], "pipeline");
    session.finish();
}

#[test]
fn the_result_of_check_matches_its_output_schema() {
    let dir = scenario_dir("shapes-check");
    let source = MockSource::start();
    install(&dir.join("work"), "native", &source);
    let mut session = Session::start(&dir, &[], &[]);
    let shapes = Shapes::of(&mut session);
    let pipeline = json!({"pipeline": "pipelines/pipeline.yaml"});
    let checked = session.call("check", pipeline.clone());
    shapes.assert_success(CHECKED, "check", &checked);
    assert_eq!(checked["structuredContent"]["output"]["checked_streams"], 1);
    // A read-only server asks the destination nothing: the check of write access needs effects.
    assert!(
        checked["structuredContent"]["output"]
            .get("destination")
            .is_none(),
        "{checked}"
    );
    session.finish();

    let mut session = Session::start(&dir, &["--allow-effects"], &[]);
    let checked = session.call("check", pipeline);
    assert_eq!(
        checked["structuredContent"]["output"]["destination"]["status"], "succeeded",
        "{checked}"
    );
    session.finish();
}

#[test]
fn the_results_of_run_and_reset_state_match_their_output_schemas() {
    let dir = scenario_dir("shapes-run");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(
        &dir,
        &[
            "--allow-effects",
            "--max-destructive-calls",
            "1",
            "--secret-env",
            "FASE1_SECRET",
        ],
        &[("FASE1_SECRET", BEARER_TOKEN)],
    );
    let shapes = Shapes::of(&mut session);

    let ran = session.call("run", json!({"pipeline": "pipelines/pipeline.yaml"}));
    shapes.assert_success(CHECKED, "run", &ran);
    let outcome = &ran["structuredContent"]["output"];
    assert_eq!(outcome["status"], "succeeded", "{outcome}");
    assert_eq!(outcome["outputs"][0]["records"], 25, "{outcome}");

    let planned = session.call(
        "run",
        json!({"pipeline": "pipelines/pipeline.yaml", "plan": true}),
    );
    shapes.assert_success(CHECKED, "run", &planned);

    // The run left a commit pointer in the `local` destination, so the stream can be reset.
    let reset = session.call(
        "reset_state",
        json!({
            "pipeline": "pipelines/pipeline.yaml",
            "stream": "items",
            "confirm": "fase1-bearer:state_reset:items"
        }),
    );
    shapes.assert_success(CHECKED, "reset_state", &reset);
    assert!(
        reset["structuredContent"]["output"]
            .as_str()
            .is_some_and(|text| text.starts_with("Cursor reset committed")),
        "{reset}"
    );
    session.finish();
}
