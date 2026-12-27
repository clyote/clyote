//! A service downloads no published source, whichever of its commands loads the Pipeline: it
//! refuses a version the project lacks, and the registry is not asked.

use crate::update::registry;
use std::path::Path;
use std::process::{Command, Output, Stdio};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

fn clyote(project: &Path, mirror: &str, args: &[&str]) -> Output {
    Command::new(BINARY)
        .args(args)
        .current_dir(project)
        .env(registry::VARIABLE, mirror)
        .env_remove("CLYOTE_SOURCES_DOWNLOAD")
        .env_remove("CLYOTE_CONFIG_DIR")
        .env_remove("CLYOTE_CONFIG_LOCATION")
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .stdin(Stdio::null())
        .output()
        .expect("clyote binary runs")
}

#[test]
fn neither_form_of_serve_brings_a_missing_source() {
    let project =
        std::env::temp_dir().join(format!("clyote-published-serve-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&project);
    let write = |relative: &str, text: &str| {
        let path = project.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    };
    write(
        "pipelines/p/pipeline.yaml",
        "api_version: clyote/v1
kind: pipeline
id: p
source:
  manifest: official:pokeapi@0.1.0
destination:
  manifest: local
  config:
    path: data
    format: parquet
streams:
  - name: pokemon
transform:
  clean:
    inputs: [{stream: pokemon}]
    outputs:
      clean:
        sql: sql/clean.sql
        primary_key: [name]
",
    );
    write("pipelines/p/sql/clean.sql", "select name from pokemon\n");
    write("rules.json", "[]");
    let mirror = registry::published();
    let url = mirror.url();
    let pipeline = "pipelines/p/pipeline.yaml";
    for args in [
        &["serve", "--pipeline", pipeline][..],
        &["serve", "--pipeline", pipeline, "--rules", "rules.json"],
        &[
            "transform",
            "serve",
            "--pipeline",
            pipeline,
            "--rules",
            "rules.json",
        ],
    ] {
        let output = clyote(&project, &url, args);
        assert_ne!(output.status.code(), Some(0), "{args:?}");
        assert_eq!(
            mirror.requests(),
            Vec::<String>::new(),
            "{args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!project.join("manifests").exists(), "{args:?}");
    }
    // The same Pipeline, asked of a command that may download: it does reach the registry.
    let validated = clyote(&project, &url, &["validate", "--pipeline", pipeline]);
    assert!(
        !mirror.requests().is_empty(),
        "{}",
        String::from_utf8_lossy(&validated.stderr)
    );
    let _ = std::fs::remove_dir_all(&project);
}
