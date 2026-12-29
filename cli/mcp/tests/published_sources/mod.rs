//! Published sources over MCP: what a server that only reads may bring into a project, and that
//! every command it starts reads the registry the server was given. The id here is published
//! nowhere else, so a command that asked another registry would not find it.
//!
//! This module is part of `stdio.rs`: it uses the `Session` of the stdio tests.

use serde_json::json;

use super::registry::{self, Registry, digest};
use super::{Session, codes, scenario_dir, write};

const ID: &str = "only-here";

fn mirror() -> Registry {
    let manifest = registry::POKEAPI.replacen("id: pokeapi\n", &format!("id: {ID}\n"), 1);
    assert_ne!(manifest, registry::POKEAPI);
    let mirror = Registry::empty();
    let file = format!("{ID}/0.1.0/manifest.yaml");
    let index = json!({"schema_version": 1, "sources": {ID: {"versions": [{
        "version": "0.1.0",
        "min_clyote": "0.1.0",
        "date": registry::DATE,
        "files": [{"path": file, "sha256": digest(manifest.as_bytes())}],
    }]}}});
    mirror.put("/sources/index.json", 200, &index.to_string());
    mirror.put(&format!("/sources/{file}"), 200, &manifest);
    mirror
}

#[test]
fn a_server_that_only_reads_downloads_nothing_into_the_project() {
    let dir = scenario_dir("published-read-only");
    let work = dir.join("work");
    write(
        &work,
        "pipelines/p/pipeline.yaml",
        &format!(
            "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: official:{ID}@0.1.0\ndestination:\n  manifest: local\n  config:\n    path: data\n    format: parquet\nstreams:\n  - name: pokemon\n"
        ),
    );
    let mirror = mirror();
    let url = mirror.url();
    let mut session = Session::start(&dir, &[], &[(registry::VARIABLE, &url)]);
    let pipeline = json!({"pipeline": "pipelines/p/pipeline.yaml"});

    let validated = session.call("validate", pipeline.clone());
    assert_eq!(
        codes(&validated),
        ["CLY-SOURCE-OFFICIAL-MISSING"],
        "{validated}"
    );
    for tool in ["show_pipeline", "status", "list_runs", "show_state"] {
        session.call(tool, pipeline.clone());
    }
    session.call(
        "query",
        json!({"pipeline": "pipelines/p/pipeline.yaml", "sql": "select 1"}),
    );

    assert_eq!(mirror.requests(), Vec::<String>::new());
    assert!(!work.join("manifests").exists(), "nothing is downloaded");
    assert!(!work.join("product.lock").exists());
    session.finish();
}

#[test]
fn every_command_of_the_server_reads_the_registry_it_was_given() {
    let dir = scenario_dir("published-mirror");
    let work = dir.join("work");
    let mirror = mirror();
    let url = mirror.url();
    let mut session = Session::start(&dir, &["--allow-effects"], &[(registry::VARIABLE, &url)]);
    let created = session.call(
        "create_pipeline",
        json!({
            "name": "p",
            "source": ID,
            "destination": "local",
            "destination_value": [format!("path={}", work.join("data").display()), "format=parquet"],
        }),
    );
    assert_eq!(created["isError"], false, "{created}");
    assert_eq!(
        created["structuredContent"]["output"]["published_manifest"]["id"], ID,
        "{created}"
    );
    // `validate` brings a version the project lost, from the same registry.
    std::fs::remove_dir_all(work.join("manifests/official")).unwrap();
    let validated = session.call("validate", json!({"pipeline": "pipelines/p/pipeline.yaml"}));
    assert_eq!(validated["isError"], false, "{validated}");
    assert!(
        work.join(format!("manifests/official/{ID}/0.1.0/manifest.yaml"))
            .is_file()
    );
    session.finish();
}

#[test]
fn update_of_a_listed_server_names_only_the_listed_pipeline() {
    let dir = scenario_dir("published-update-listed");
    let work = dir.join("work");
    for name in ["listed", "hidden"] {
        write(
            &work,
            &format!("pipelines/{name}/pipeline.yaml"),
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: {name}\nsource:\n  manifest: official:{ID}@0.1.0\ndestination:\n  manifest: local\nstreams:\n  - name: pokemon\n"
            ),
        );
    }
    write(&work, "pipelines/broken/pipeline.yaml", "kind: [\n");
    let mirror = mirror();
    let url = mirror.url();
    let release = registry::release_url();
    let mut session = Session::start(
        &dir,
        &[
            "--allow-pipeline",
            "pipelines/listed/pipeline.yaml",
            "--pass-env",
            "CLYOTE_TEST_RELEASE_URL",
        ],
        &[
            (registry::VARIABLE, &url),
            ("CLYOTE_TEST_RELEASE_URL", &release),
        ],
    );
    let looked = session.call("list_updates", json!({"dir": "."}));
    let output = &looked["structuredContent"]["output"];
    let named: Vec<&str> = output["sources"]
        .as_array()
        .unwrap_or_else(|| panic!("{looked}"))
        .iter()
        .filter_map(|source| source["pipeline"].as_str())
        .collect();
    assert_eq!(named, ["listed"], "{looked}");
    assert_eq!(output["unreadable"], json!([]), "{looked}");
    let said = looked.to_string();
    assert!(
        !said.contains("hidden") && !said.contains("broken"),
        "{said}"
    );
    session.finish();
}

/// What a config location holds is what was published: no tool adds a source to it or to the copy
/// it reads, also on a server that may have effects.
#[test]
fn a_call_that_reads_a_config_location_downloads_nothing_into_it() {
    let dir = scenario_dir("published-location");
    let location = dir.join("location");
    write(
        &location,
        "pipelines/p/pipeline.yaml",
        &format!(
            "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: official:{ID}@0.1.0\ndestination:\n  manifest: local\n  config:\n    path: data\n    format: parquet\nstreams:\n  - name: pokemon\n"
        ),
    );
    let mirror = mirror();
    let url = mirror.url();
    let at = location.display().to_string();
    let mut session = Session::start(
        &dir,
        &["--allow-effects", "--config-location", &at],
        &[(registry::VARIABLE, &url)],
    );
    let validated = session.call("validate", json!({"pipeline": "p"}));
    assert_eq!(
        codes(&validated),
        ["CLY-SOURCE-OFFICIAL-MISSING"],
        "{validated}"
    );
    session.call("show_pipeline", json!({"pipeline": "p"}));
    assert_eq!(mirror.requests(), Vec::<String>::new());
    assert!(!location.join("manifests").exists());
    session.finish();
}
