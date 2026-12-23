//! The result of the `ops` tools against their output schemas. After a real `run` into a local
//! destination, the tools that read or change it without a cloud store run for real here:
//! `export`, `ops_clean`, `ops_history_audit`, `ops_history_index` and `ops_migrate` with
//! `plan`. The others need a Cloud Storage destination (`ops_flat_parts`,
//! `ops_repartition`, `ops_attachments_inventory`) or a build with the
//! `http` feature as well (`ops_attachments_sync`); they are checked from recorded results
//! (`tests/fixtures/results/ops_*.json`), which the unit test of `src/tools/output.rs` validates.

use serde_json::json;

use super::super::{BEARER_TOKEN, MockSource, Session, install, scenario_dir};
use super::Shapes;

pub(super) const CHECKED: &[&str] = &[
    "export",
    "ops_clean",
    "ops_history_audit",
    "ops_history_index",
    "ops_migrate",
];

#[test]
fn the_ops_tools_return_the_documents_of_their_commands_for_a_committed_local_destination() {
    let dir = scenario_dir("shapes-ops");
    let source = MockSource::start();
    install(&dir.join("work"), "bearer", &source);
    let mut session = Session::start(
        &dir,
        &["--allow-effects", "--secret-env", "FASE1_SECRET"],
        &[("FASE1_SECRET", BEARER_TOKEN)],
    );
    let shapes = Shapes::of(&mut session);
    let ran = session.call("run", json!({"pipeline": "pipelines/pipeline.yaml"}));
    assert_eq!(ran["isError"], false, "{ran}");
    let pipeline = json!({"pipeline": "pipelines/pipeline.yaml"});

    // Three rows of the committed stream as an array, and how many there are in all.
    let exported = session.call(
        "export",
        json!({"pipeline": "pipelines/pipeline.yaml", "stream": "items", "max_records": 3}),
    );
    shapes.assert_success(CHECKED, "export", &exported);
    let result = &exported["structuredContent"];
    let rows = result["records"].as_array().expect("the rows are an array");
    assert_eq!(rows.len(), 3, "{exported}");
    assert_eq!(result["rows"], 3, "{exported}");
    assert_eq!(result["rows_total"], 25, "{exported}");
    assert!(
        rows.iter().all(|row| row
            .as_object()
            .unwrap()
            .keys()
            .all(|name| !name.starts_with('_'))),
        "{exported}"
    );

    let collected = session.call("ops_clean", pipeline.clone());
    shapes.assert_success(CHECKED, "ops_clean", &collected);

    let audited = session.call("ops_history_audit", pipeline.clone());
    shapes.assert_success(CHECKED, "ops_history_audit", &audited);

    let indexed = session.call("ops_history_index", pipeline);
    shapes.assert_success(CHECKED, "ops_history_index", &indexed);

    // The destination was written by this build: a plan finds it current.
    let planned = session.call(
        "ops_migrate",
        json!({"pipeline": "pipelines/pipeline.yaml", "plan": true}),
    );
    shapes.assert_success(CHECKED, "ops_migrate", &planned);
    assert_eq!(
        planned["structuredContent"]["output"]["status"], "current",
        "{planned}"
    );
    session.finish();
}
