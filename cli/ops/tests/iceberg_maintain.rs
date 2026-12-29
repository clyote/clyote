//! `clyote ops expire snapshots` as a binary: its arguments, its default retention, and the refusals that
//! come before any catalog request. The expiry over a REST catalog is tested in the extract crate's
//! `iceberg_rest.rs`, over an in-memory catalog.

use std::{
    path::PathBuf,
    process::{Command, Output},
};

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("clyote-maintain-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, text).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const SOURCE: &str = r#"{"api_version":"clyote/v1","kind":"manifest","id":"source","version":"0.1.0","base_url":"https://example.invalid/","auth":{"type":"none"},"streams":[{"name":"items","path":"items","method":"GET","records_path":["items"],"schema":{"type":"object","properties":{"id":{"type":"integer"}}}}]}"#;

const SCHEMA: &str = r#""schema":{"type":"object","properties":{"id":{"type":"integer"}}}"#;

/// A bundle whose pipeline loads the items of `SOURCE` to the GCS destination `config` describes.
fn pipeline(workspace: &Workspace, config: &str) -> PathBuf {
    std::fs::create_dir_all(workspace.0.join("manifests/source")).unwrap();
    std::fs::create_dir_all(workspace.0.join("pipelines")).unwrap();
    workspace.write("manifests/source/manifest.yaml", SOURCE);
    workspace.write(
        "pipelines/pipeline.yaml",
        &format!(
            r#"{{"api_version":"clyote/v1","kind":"pipeline","id":"iceberg-maintain","source":{{"manifest":"source"}},"destination":{{"manifest":"gcs","config":{config}}},"output":{{"write_mode":"append",{SCHEMA}}},"streams":[{{"name":"items","sync_mode":"full_refresh"}}]}}"#
        ),
    )
}

/// Runs `clyote ops expire snapshots` with the given arguments.
fn maintain(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
        .arg("iceberg")
        .args(args)
        .output()
        .expect("the binary runs")
}

#[test]
fn iceberg_maintain_help_states_the_retained_default() {
    let output = maintain(&["pipeline", "--help"]);
    assert!(output.status.success());
    let text = String::from_utf8_lossy(&output.stdout);
    assert!(text.contains("--retain-snapshots"), "{text}");
    assert!(text.contains("[default: 20]"), "{text}");
}

#[test]
fn iceberg_maintain_help_says_the_retained_count_includes_main_when_main_is_newest() {
    // The code keeps the newest N snapshots in total, and `main` is one of them when it is the
    // newest. It also keeps every ref's snapshot. "Besides `main`" said N more than that.
    let output = maintain(&["pipeline", "--help"]);
    let text = String::from_utf8_lossy(&output.stdout);
    let flat = text.split_whitespace().collect::<Vec<_>>().join(" ");
    assert!(!flat.contains("besides `main`"), "{flat}");
    assert!(
        flat.contains("`main` counts among the newest when it is one of them"),
        "{flat}"
    );
}

#[test]
fn iceberg_maintain_refuses_zero_retained_snapshots_before_reading_any_document() {
    // The argument parser refuses the value, and a command line the parser rejects exits 64
    // (`docs/reference/cli.md`, "Exit codes"); 2 is for a refusal of a command line that parsed.
    let output = maintain(&["--retain-snapshots", "0"]);
    assert_eq!(output.status.code(), Some(64));
    assert_eq!(String::from_utf8_lossy(&output.stdout), "");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--retain-snapshots"), "{stderr}");
}

#[test]
fn iceberg_maintain_refuses_a_destination_that_does_not_declare_an_iceberg_table() {
    let workspace = Workspace::new("no-table");
    let pipeline = pipeline(
        &workspace,
        r#"{"bucket":"warehouse-bucket","format":"parquet"}"#,
    );
    let output = maintain(&["--yes", "--pipeline", pipeline.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "iceberg maintenance failed (the destination does not declare table: iceberg)"
        ),
        "{stderr}"
    );
    assert!(output.stdout.is_empty());

    // With `--json` the refusal is a document too.
    let output = maintain(&["--yes", "--json", "--pipeline", pipeline.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1));
    let document: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(document["status"], "error");
    assert_eq!(document["pipeline"], "iceberg-maintain");
    assert_eq!(
        document["message"],
        "the destination does not declare table: iceberg"
    );
}

#[test]
fn iceberg_maintain_reports_an_unreachable_rest_catalog_by_its_code() {
    // No secret is read: the catalog takes no credential. The first catalog request fails, and the
    // command names the catalog refusal code, not the address or any value.
    let workspace = Workspace::new("unreachable");
    let pipeline = pipeline(
        &workspace,
        r#"{"bucket":"warehouse-bucket","format":"parquet","table":"iceberg","iceberg":{"catalog":{"type":"rest","uri":"https://catalog.invalid/api/catalog"},"namespace":"raw","table":"example_records"}}"#,
    );
    let output = maintain(&["--yes", "--pipeline", pipeline.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("iceberg maintenance failed (CLY-ICEBERG-PUBLICATION-CATALOG)"),
        "{stderr}"
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("iceberg table example_records: refused (CLY-ICEBERG-PUBLICATION-CATALOG)"),
        "an unreachable catalog is a refusal, not a missing table: {stdout}"
    );
}
