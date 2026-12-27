//! The result shapes of the manifest, destination and Pipeline tools, against the real
//! command. The tools of the group that are not here need a service or a result this machine
//! cannot make with certainty, so a recorded result stands for them in
//! `cli/mcp/tests/fixtures/results/`: `infer_schema` and `detect_pagination` (the loopback source
//! answers them with a refusal or a manifest depending on its pages:
//! `the_manifest_tools_return_what_the_commands_print` accepts both). A published manifest is
//! downloaded from the registry of this machine (`support/registry.rs`).

use serde_json::json;

use super::super::{ORDERS_OPENAPI, PROBE_MANIFEST, Session, scenario_dir, write};
use super::Shapes;

/// The tools whose result is taken from the real command below.
pub(super) const CHECKED: &[&str] = &[
    "list_manifests",
    "update",
    "show_manifest",
    "list_destinations",
    "show_destination",
    "list_pipelines",
    "create_manifest",
    "create_pipeline",
    "create_stage",
];

#[test]
fn the_read_tools_of_the_bundle_and_the_catalogs_match_their_result_shapes() {
    let dir = scenario_dir("shapes-authoring-read");
    let work = dir.join("work");
    write(
        &work,
        "pipelines/pokemon/pipeline.yaml",
        "api_version: clyote/v1\nkind: pipeline\nid: pokemon\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: local\nstreams:\n  - name: pokemon\n",
    );
    write(&work, "orders-openapi.json", ORDERS_OPENAPI);
    write(&work, "manifests/probe/manifest.yaml", PROBE_MANIFEST);
    // `update` asks the server of this machine for the newest release.
    let release = super::super::registry::release_url();
    let mut session = Session::start(
        &dir,
        &["--pass-env", "CLYOTE_TEST_RELEASE_URL"],
        &[("CLYOTE_TEST_RELEASE_URL", &release)],
    );
    let shapes = Shapes::of(&mut session);
    let calls = [
        ("list_manifests", json!({"dir": "."})),
        ("update", json!({"dir": "."})),
        ("show_manifest", json!({"name": "pokeapi"})),
        // A manifest given by its file is printed as it is.
        (
            "show_manifest",
            json!({"name": "manifests/probe/manifest.yaml"}),
        ),
        ("list_destinations", json!({})),
        ("show_destination", json!({"name": "local"})),
        ("list_pipelines", json!({"dir": "."})),
        (
            "create_manifest",
            json!({
                "name": "orders-api",
                "url": "https://api.example.test/v1/",
                "stream": ["orders=orders"],
                "records_path": ["orders=data.items"],
                "primary_key": ["orders=order_id"],
                "auth": "bearer",
                "documentation": ["https://docs.example.test/orders-api"],
            }),
        ),
        (
            "create_manifest",
            json!({"name": "orders-api", "from_openapi": "orders-openapi.json"}),
        ),
    ];
    for (tool, arguments) in calls {
        let result = session.call(tool, arguments);
        shapes.assert_success(CHECKED, tool, &result);
    }
    session.finish();
}

#[test]
fn the_tools_that_create_a_pipeline_and_a_stage_match_their_result_shapes() {
    let dir = scenario_dir("shapes-authoring-write");
    let work = dir.join("work");
    let mut session = Session::start(&dir, &["--allow-effects"], &[]);
    let shapes = Shapes::of(&mut session);
    let created = session.call(
        "create_pipeline",
        json!({
            "name": "pokemon",
            "source": "pokeapi",
            "destination": "local",
            "destination_value": [format!("path={}", work.join("data").display()), "format=parquet"],
        }),
    );
    shapes.assert_success(CHECKED, "create_pipeline", &created);
    // The source was not in the project: the published manifest came with the Pipeline.
    assert_eq!(
        created["structuredContent"]["output"]["published_manifest"]["version"],
        "0.1.0"
    );
    let added = session.call(
        "create_stage",
        json!({"pipeline": "pipelines/pokemon/pipeline.yaml", "kind": "transform"}),
    );
    shapes.assert_success(CHECKED, "create_stage", &added);
    // What a call written for 0.1.x sends, though the tool lists no such argument.
    let downloaded = session.call(
        "create_manifest",
        json!({"name": "github", "from_registry": true}),
    );
    shapes.assert_success(CHECKED, "create_manifest", &downloaded);
    assert!(work.join("manifests/github/manifest.yaml").is_file());
    assert!(work.join("manifests/github/registry.json").is_file());
    // The same copy, said with `from` and under another name.
    let copied = session.call(
        "create_manifest",
        json!({"name": "mine", "from": "official:github"}),
    );
    shapes.assert_success(CHECKED, "create_manifest", &copied);
    assert!(work.join("manifests/mine/manifest.yaml").is_file());
    session.finish();
}
