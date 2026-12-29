//! What a call reads besides its Pipeline, held to the lists and the working directory.
use std::sync::Arc;

use clyote_runtime::config_location::Location;
use serde_json::json;

use super::*;
use crate::companion::{Executables, beside as located};
use crate::guard::Policy;
use crate::redact::Mask;

/// A server over a fresh working directory, which lists the Pipeline files `allowed`.
fn server(name: &str, files: &[(&str, &str)], allowed: &[&str]) -> Server {
    let root = std::env::temp_dir().join(format!("clyote-mcp-reads-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    for (file, text) in files {
        let path = root.join(file);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    let workdir = Workdir::open(&root).unwrap();
    let allowed = allowed
        .iter()
        .map(|file| workdir.root().join(file))
        .collect();
    Server {
        workdir,
        allow_effects: true,
        clyote: located("/nonexistent/clyote"),
        companions: Executables::default(),
        feature_commands: Default::default(),
        environment: Vec::new(),
        mask: Mask::new(&[]),
        running: Arc::default(),
        policy: Policy::new(allowed, Vec::new(), 1),
        audit: None,
    }
}

const ORDERS: &str = "pipelines/orders/pipeline.yaml";
const OTHER: &str = "pipelines/other/pipeline.yaml";

const OTHER_PIPELINE: &str =
    "api_version: clyote/v1\nkind: pipeline\nid: other\nstreams:\n  - name: orders\n";

/// The Pipeline `orders` with `rest` after its id.
fn orders(rest: &str) -> String {
    format!("api_version: clyote/v1\nkind: pipeline\nid: orders\n{rest}")
}

fn checked(server: &Server, file: &str) -> Result<(), Refusal> {
    check(
        server,
        &server.workdir.root().join(file),
        "/arguments/pipeline",
    )
}

#[test]
fn a_stage_input_from_another_pipeline_needs_it_on_the_list() {
    for (name, stage) in [
        (
            "transform",
            "transform:\n  clean:\n    inputs: [{pipeline: other, stream: orders}]\n",
        ),
        (
            "enrich",
            "enrich:\n  clean:\n    input: {pipeline: other, stream: orders}\n",
        ),
    ] {
        let document = orders(stage);
        let files = [(ORDERS, document.as_str()), (OTHER, OTHER_PIPELINE)];
        let alone = server(name, &files, &[ORDERS]);
        let refusal = checked(&alone, ORDERS).unwrap_err();
        assert_eq!(refusal.code, NOT_ALLOWED);
        assert_eq!(refusal.path, "/arguments/pipeline");
        assert!(refusal.message.contains("`other`"), "{}", refusal.message);
        assert!(refusal.message.contains("`clean`"), "{}", refusal.message);
        // Both on the list, and no list at all, let it through.
        assert!(checked(&server(name, &files, &[ORDERS, OTHER]), ORDERS).is_ok());
        assert!(checked(&server(name, &files, &[]), ORDERS).is_ok());
    }
}

#[test]
fn an_id_that_no_file_holds_is_refused_and_the_own_ones_are_not() {
    let elsewhere = orders(
        "transform:\n  clean:\n    inputs: [{pipeline: gone, stream: orders}]\n    outputs: {kept: {}}\n",
    );
    let refusal = checked(&server("gone", &[(ORDERS, &elsewhere)], &[ORDERS]), ORDERS).unwrap_err();
    assert!(refusal.message.contains("`gone`"), "{}", refusal.message);
    let own = orders(
        "transform:\n  clean:\n    inputs: [{stream: orders}]\n    outputs: {kept: {}}\n  total:\n    inputs: [{pipeline: clean--kept, stream: kept}, {stage: clean, table: kept}, {pipeline: orders, stream: orders}]\n",
    );
    assert!(checked(&server("own", &[(ORDERS, &own)], &[ORDERS]), ORDERS).is_ok());
    // A table of a stage of another file belongs to that file.
    let table =
        orders("transform:\n  total:\n    inputs: [{pipeline: daily--sums, stream: sums}]\n");
    let writer = "api_version: clyote/v1\nkind: pipeline\nid: other\ntransform:\n  daily:\n    outputs: {sums: {}}\n";
    let files = [(ORDERS, table.as_str()), (OTHER, writer)];
    assert!(checked(&server("table", &files, &[ORDERS]), ORDERS).is_err());
    assert!(checked(&server("table", &files, &[ORDERS, OTHER]), ORDERS).is_ok());
}

#[test]
fn the_origin_of_a_view_needs_its_pipeline_on_the_list() {
    let pipeline = orders("source:\n  manifest: committed\nstreams:\n  - name: orders\n");
    for (name, origins) in [
        (
            "whole",
            "origin: {pipeline_id: other, path: /data, format: parquet}\nstreams:\n  - name: orders\n",
        ),
        (
            "stream",
            "origin: {pipeline_id: orders, path: /data, format: parquet}\nstreams:\n  - name: orders\n    origin: {pipeline_id: other}\n",
        ),
    ] {
        let manifest = format!("api_version: clyote/v1\nkind: clyote-view\n{origins}");
        let files = [
            (ORDERS, pipeline.as_str()),
            (OTHER, OTHER_PIPELINE),
            ("manifests/committed/manifest.yaml", manifest.as_str()),
        ];
        let refusal = checked(&server(name, &files, &[ORDERS]), ORDERS).unwrap_err();
        assert!(refusal.message.contains("`other`"), "{}", refusal.message);
        assert!(checked(&server(name, &files, &[ORDERS, OTHER]), ORDERS).is_ok());
    }
}

#[test]
fn a_new_stage_reads_another_pipeline_only_when_it_is_listed() {
    let document = orders("streams:\n  - name: orders\n");
    let files = [(ORDERS, document.as_str()), (OTHER, OTHER_PIPELINE)];
    let inputs = json!(["orders", "other:orders=theirs"]);
    let added = |server: &Server| {
        check_added(
            server,
            Some(&inputs),
            &server.workdir.root().join(ORDERS),
            "/arguments/pipeline",
        )
    };
    let refusal = added(&server("added", &files, &[ORDERS])).unwrap_err();
    assert_eq!(refusal.path, "/arguments/transform_input/1");
    assert!(refusal.message.contains("`other`"), "{}", refusal.message);
    assert!(added(&server("added", &files, &[ORDERS, OTHER])).is_ok());
    assert!(added(&server("added", &files, &[])).is_ok());
}

#[cfg(unix)]
#[test]
fn a_file_beside_that_leads_out_of_the_working_directory_is_not_read() {
    let staged = orders("transform:\n  clean:\n    inputs: [{stream: orders}]\n");
    let server = server("linked", &[(ORDERS, &staged)], &[]);
    let outside = std::env::temp_dir().join(format!(
        "clyote-mcp-reads-outside-{}.yaml",
        std::process::id()
    ));
    std::fs::write(&outside, OTHER_PIPELINE).unwrap();
    std::os::unix::fs::symlink(&outside, server.workdir.root().join("pipelines/away.yaml"))
        .unwrap();
    let refusal = checked(&server, ORDERS).unwrap_err();
    assert_eq!(refusal.code, PATH_OUTSIDE);
    assert!(
        refusal.message.contains("pipelines/away.yaml"),
        "{}",
        refusal.message
    );
    let _ = std::fs::remove_file(outside);
}

#[test]
fn the_explore_prompt_is_held_to_the_list() {
    let document = orders("streams:\n  - name: orders\n");
    let server = server(
        "prompt",
        &[(ORDERS, &document), (OTHER, OTHER_PIPELINE)],
        &[ORDERS],
    );
    let asked = |name, file| prompt(&server, name, Some(&json!({"pipeline": file})));
    assert_eq!(asked("explore_data", OTHER).unwrap_err().code, NOT_ALLOWED);
    assert!(asked("explore_data", ORDERS).is_ok());
    // No other prompt reads a file.
    assert!(asked("draft_transform", OTHER).is_ok());
}

#[test]
fn a_list_of_pipelines_holds_only_the_listed_ones() {
    let document = orders("streams:\n  - name: orders\n");
    let files = [(ORDERS, document.as_str()), (OTHER, OTHER_PIPELINE)];
    let given =
        json!({"pipelines": [{"id": "orders", "path": ORDERS}, {"id": "other", "path": OTHER}]});
    let shown = |server: &Server| {
        let mut output = given.clone();
        only_listed(server, server.workdir.root(), &mut output);
        output
    };
    assert_eq!(
        shown(&server("listed", &files, &[ORDERS]))["pipelines"],
        json!([{"id": "orders", "path": ORDERS}])
    );
    assert_eq!(shown(&server("listed", &files, &[])), given);
}

/// `list_updates` names Pipelines and files that do not parse: with a list, only those on it.
#[test]
fn the_newer_versions_of_a_listed_server_name_only_the_listed_pipelines() {
    let document = orders("streams:\n  - name: orders\n");
    let files = [(ORDERS, document.as_str()), (OTHER, OTHER_PIPELINE)];
    let given = json!({
        "sources": [
            {"pipeline": "orders", "path": ORDERS},
            {"pipeline": "other", "path": OTHER},
        ],
        "unreadable": [OTHER, ORDERS],
    });
    let server = server("list_updates", &files, &[ORDERS]);
    let mut output = given.clone();
    only_listed(&server, server.workdir.root(), &mut output);
    assert_eq!(
        output,
        json!({"sources": [{"pipeline": "orders", "path": ORDERS}], "unreadable": [ORDERS]})
    );
}

#[test]
fn at_a_config_location_the_list_still_names_files_of_the_project() {
    let project = orders("streams:\n  - name: orders\n");
    let reading = orders("transform:\n  clean:\n    inputs: [{pipeline: other, stream: orders}]\n");
    let named = [(ORDERS, project.as_str()), (OTHER, OTHER_PIPELINE)];
    // What the location holds is what is read.
    let location = server(
        "location",
        &[(ORDERS, &reading), (OTHER, OTHER_PIPELINE)],
        &[],
    )
    .workdir
    .root()
    .to_path_buf();
    let text = location.display().to_string();

    for (allowed, admitted) in [(&[ORDERS, OTHER][..], true), (&[ORDERS][..], false)] {
        let mut server = server("at-location", &named, allowed);
        server.policy.location = Some(crate::guard::Address {
            location: Location::parse(&text).unwrap(),
            text: text.clone(),
        });
        let _scope = crate::location::enter(&server.policy, "run").unwrap();
        let path = crate::location::root().unwrap().join(ORDERS);
        let checked = crate::guard::allowed(&server, &path, "/arguments/pipeline");
        match checked {
            Ok(()) => assert!(admitted),
            Err(refusal) => {
                assert!(!admitted, "{}", refusal.message);
                assert_eq!(refusal.code, NOT_ALLOWED);
                assert!(refusal.message.contains("`other`"), "{}", refusal.message);
            }
        }
    }
}
