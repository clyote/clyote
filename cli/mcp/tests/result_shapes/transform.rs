//! `validate`, `show_pipeline` and `run` of a transform stage, and `query`, which runs as the
//! transform program: their real results against the output schemas the server lists, from a
//! transform project over the local directory the bearer Pipeline of the stdio tests commits.
//! The tools are claimed by `runtime`.
//!
//! `sample` with `stage` is not here: it prints a text table, not a document.

use serde_json::json;

use super::super::{
    BEARER_TOKEN, LOCAL_DESTINATION, MockSource, Session, companion_binary, install, scenario_dir,
    write_transform_project,
};
use super::{Shapes, runtime};

/// The tools whose result a test of this file takes from the real command.
pub(super) const CHECKED: &[&str] = &[];

#[test]
fn the_results_of_a_transform_stage_match_their_output_schemas() {
    let dir = scenario_dir("shapes-transform");
    let work = dir.join("work");
    let source = MockSource::start();
    install(&work, "bearer", &source);
    let transform = companion_binary("clyote-transform");
    let envs = [
        ("FASE1_SECRET", BEARER_TOKEN),
        ("CLYOTE_TRANSFORM_BIN", transform.to_str().unwrap()),
    ];
    let mut session = Session::start(
        &dir,
        &["--allow-effects", "--secret-env", "FASE1_SECRET"],
        &envs,
    );
    // The bearer Pipeline commits its stream to the local directory `data` of the working
    // directory, the table the transform project reads.
    let committed = session.call("run", json!({"pipeline": "pipelines/pipeline.yaml"}));
    assert_eq!(committed["isError"], false, "{committed}");
    let counted = session.call(
        "query",
        json!({"pipeline": "pipelines/pipeline.yaml", "sql": "SELECT count(*) AS n FROM items"}),
    );
    let shapes = Shapes::of(&mut session);
    shapes.assert_success(runtime::CHECKED, "query", &counted);
    assert_eq!(
        counted["structuredContent"]["records"],
        json!([{"n": 25}]),
        "{counted}"
    );
    // With no `sql` the same tool lists the tables, by the names SQL reads them by.
    let listed = session.call("query", json!({"pipeline": "pipelines/pipeline.yaml"}));
    shapes.assert_success(runtime::CHECKED, "query", &listed);
    assert_eq!(
        listed["structuredContent"]["tables"][0]["name"], "raw.items",
        "{listed}"
    );
    write_transform_project(
        &work,
        &work.join("pipelines/data"),
        "transform/item_count.sql",
        "view",
        LOCAL_DESTINATION,
    );
    let stage = json!({"pipeline": "pipelines/transform-pipeline.yaml", "stage": "derived-items"});

    for tool in ["validate", "show_pipeline"] {
        let result = session.call(tool, stage.clone());
        shapes.assert_success(runtime::CHECKED, tool, &result);
    }
    let ran = session.call("run", stage);
    shapes.assert_success(runtime::CHECKED, "run", &ran);
    assert_eq!(
        ran["structuredContent"]["output"]["status"], "succeeded",
        "{ran}"
    );
    session.finish();
}
