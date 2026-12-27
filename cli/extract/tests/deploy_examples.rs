//! The examples of `deploy/`, held to what their commands write: the command of each README is
//! run over a registry of this machine, and the folder it writes is the folder the files of the
//! example name.
#![cfg(all(feature = "http", feature = "gcs"))]
#[path = "support/registry.rs"]
mod registry;

use registry::{Registry, digest};
use serde_json::json;
use std::path::{Path, PathBuf};
use std::process::Command;

fn example(file: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../deploy")
        .join(file);
    std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// A registry that publishes `id` 0.1.0 with the manifest of a shared test API under that id.
fn mirror(id: &str, manifest: &str, was: &str) -> Registry {
    let manifest = manifest.replacen(&format!("id: {was}\n"), &format!("id: {id}\n"), 1);
    let mirror = Registry::empty();
    let file = format!("{id}/0.1.0/manifest.yaml");
    let index = json!({"schema_version": 1, "sources": {id: {"versions": [{
        "version": "0.1.0",
        "min_clyote": "0.1.0",
        "date": registry::DATE,
        "files": [{"path": file, "sha256": digest(manifest.as_bytes())}],
    }]}}});
    mirror.put("/sources/index.json", 200, &index.to_string());
    mirror.put(&format!("/sources/{file}"), 200, &manifest);
    mirror
}

/// Runs the arguments of a command line of a README, with `dir` for its `--dir`, over `mirror`.
fn run(line: &str, after: &str, mirror: &Registry, dir: &Path) {
    let line = line
        .split_once(after)
        .unwrap_or_else(|| panic!("{after} is not in {line}"))
        .1;
    let mut words: Vec<String> = line
        .split_whitespace()
        .map(|word| word.trim_matches('\'').to_owned())
        .collect();
    let at = words
        .iter()
        .position(|word| word == "--dir")
        .expect("the command names its --dir");
    words[at + 1] = dir.display().to_string();
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(&words)
        .env("CLYOTE_SOURCES_URL", mirror.url())
        .env_remove("CLYOTE_SOURCES_DOWNLOAD")
        .env_remove("CLYOTE_CONFIG_DIR")
        .env_remove("CLYOTE_CONFIG_LOCATION")
        .output()
        .expect("clyote binary runs");
    assert!(
        output.status.success(),
        "{words:?}: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn scratch(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("clyote-deploy-{name}-{}", uuid::Uuid::new_v4()))
}

#[test]
fn the_short_interval_example_names_the_folder_its_command_writes() {
    let readme = example("short-interval/README.md");
    let command = readme
        .lines()
        .find(|line| line.starts_with("clyote create manifest "))
        .expect("the README has the command");
    let pipeline = example("short-interval/pipelines/transit-feeds/pipeline.yaml");
    let named = pipeline
        .lines()
        .find_map(|line| line.trim().strip_prefix("manifest: "))
        .expect("the Pipeline names a source");
    let dir = scratch("interval");
    let mirror = mirror(named, registry::POKEAPI, "pokeapi");
    run(command, "clyote ", &mirror, &dir);
    let file = format!("manifests/{named}/manifest.yaml");
    assert!(dir.join(&file).is_file(), "{file}");
    assert!(readme.contains(&format!("\n  {file}\n")), "{file}");
    let kubernetes = example("short-interval/kubernetes-deployment.yaml");
    assert!(kubernetes.contains(&format!("path: {file}\n")), "{file}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_minimal_example_names_the_folder_its_command_writes() {
    let readme = example("example/README.md");
    let command = readme
        .lines()
        .find(|line| line.starts_with("cargo run") && line.contains(" create pipeline "))
        .expect("the README has the command");
    let dir = scratch("minimal");
    let mirror = mirror("github", registry::GITHUB, "github");
    run(command, " -- ", &mirror, &dir);
    assert!(
        readme.contains("`manifests/official/github/<version>/`"),
        "{readme}"
    );
    assert!(
        dir.join("manifests/official/github/0.1.0/manifest.yaml")
            .is_file()
    );
    let _ = std::fs::remove_dir_all(&dir);
}
