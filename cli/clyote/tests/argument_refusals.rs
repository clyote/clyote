//! What a command line that cannot run is answered: the exit code and the words, before any
//! request.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

/// A bundle with one pipeline of two streams whose host is never reached.
fn bundle(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("argument-refusals-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    for (relative, text) in [
        (
            "manifests/shop/manifest.yaml",
            "api_version: clyote/v1
kind: manifest
id: shop
version: 0.1.0
base_url: https://nothing-here.invalid/
check: {stream_names: [orders]}
streams:
  - name: orders
    path: orders
    records_path: []
    schema: {type: object, properties: {id: {type: integer}}}
  - name: customers
    path: customers
    records_path: []
    schema: {type: object, properties: {id: {type: integer}}}
",
        ),
        (
            "pipelines/shop/pipeline.yaml",
            "api_version: clyote/v1
kind: pipeline
id: shop
source:
  manifest: shop
destination:
  manifest: local
  config:
    path: data
    format: jsonl
output:
  write_mode: append
streams:
  - name: orders
    sync_mode: full_refresh
  - name: customers
    sync_mode: full_refresh
",
        ),
    ] {
        let path = dir.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    }
    dir
}

/// The exit code and everything the command printed.
fn answer(dir: &Path, args: &[&str]) -> (Option<i32>, String) {
    let output = Command::new(BINARY)
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .output()
        .expect("the command runs");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status.code(), text)
}

#[test]
fn repair_and_reset_without_a_stream_say_the_form_and_the_streams() {
    let dir = bundle("stream");
    for args in [
        &["reset", "state", "--yes"][..],
        &["reset", "state", "shop", "--yes"],
        &["repair", "--plan"],
        &["repair", "shop", "--plan"],
    ] {
        let (code, text) = answer(&dir, args);
        assert_eq!(code, Some(64), "{args:?}: {text}");
        assert!(
            text.contains("needs a stream: name it as PIPELINE.STREAM, such as `shop.orders`."),
            "{args:?}: {text}"
        );
        assert!(text.contains("orders, customers"), "{args:?}: {text}");
        assert!(!text.contains("--stream"), "{args:?}: {text}");
    }
}

#[test]
fn remove_pipeline_refuses_an_unknown_name_and_a_part_as_usage() {
    let dir = bundle("remove");
    let (code, text) = answer(&dir, &["remove", "pipeline", "nada", "--plan"]);
    assert_eq!(code, Some(64), "{text}");
    assert!(
        text.contains("no pipeline named `nada`. Pipelines found: shop."),
        "{text}"
    );
    for args in [
        &["remove", "pipeline", "shop.orders", "--plan"][..],
        &["remove", "pipeline", "-s", "shop.orders", "--plan"],
    ] {
        let (code, text) = answer(&dir, args);
        assert_eq!(code, Some(64), "{args:?}: {text}");
        assert!(
            text.contains("works on a whole pipeline: `shop.orders` names a part of it."),
            "{args:?}: {text}"
        );
    }
    assert!(dir.join("pipelines/shop/pipeline.yaml").is_file());
}

#[test]
fn reset_state_with_nobody_to_ask_names_yes() {
    let dir = bundle("unasked");
    let (code, text) = answer(&dir, &["reset", "state", "shop.orders"]);
    assert_eq!(code, Some(64), "{text}");
    assert!(
        text.contains("pass --yes") && text.contains("CLY-STATE-RESET-CONFIRMATION-REQUIRED"),
        "{text}"
    );
}

#[test]
fn a_command_started_with_a_kind_names_the_help_of_the_kind() {
    let dir = bundle("kind");
    let (code, text) = answer(&dir, &["pipeline", "run", "shop", "--json"]);
    assert_eq!(code, Some(64), "{text}");
    let said: serde_json::Value = serde_json::from_str(text.trim()).expect("JSON");
    assert_eq!(said["help"], serde_json::json!(["pipeline"]), "{said}");
    assert_eq!(said["help_command"], "clyote help pipeline", "{said}");
}

#[test]
fn zero_pages_and_zero_seconds_are_refused_as_arguments() {
    let dir = bundle("zero");
    for (args, option) in [
        (
            &["check", "shop", "--timeout-seconds", "0"][..],
            "--timeout-seconds",
        ),
        (&["sample", "shop", "--pages", "0"], "--pages"),
    ] {
        let (code, text) = answer(&dir, args);
        assert_eq!(code, Some(64), "{args:?}: {text}");
        assert!(text.contains(option), "{args:?}: {text}");
        // Refused before the source is asked: its host would be named otherwise.
        assert!(!text.contains("nothing-here"), "{args:?}: {text}");
    }
}

#[test]
fn a_serve_project_that_is_no_serve_project_says_why() {
    let dir = bundle("project");
    let (code, text) = answer(&dir, &["validate", "project", "nofile.yaml"]);
    assert_eq!(code, Some(2), "{text}");
    assert!(
        text.contains("There is no file at `nofile.yaml`."),
        "{text}"
    );
    let (code, text) = answer(
        &dir,
        &["validate", "project", "pipelines/shop/pipeline.yaml"],
    );
    assert_eq!(code, Some(2), "{text}");
    assert!(
        text.contains("This file is a pipeline (kind: pipeline)"),
        "{text}"
    );
}

#[cfg(feature = "transform")]
#[test]
fn query_and_export_under_a_pipeline_pin() {
    let dir = bundle("pinned");
    let pipeline = "pipelines/shop/pipeline.yaml";
    for args in [
        &["query", pipeline, "SELECT 1", "--json"][..],
        &["export", pipeline, "--jsonl", "--max-records", "1"][..],
    ] {
        let output = Command::new(BINARY)
            .args(args)
            .current_dir(&dir)
            .stdin(Stdio::null())
            .env("CLYOTE_PIPELINE_CONFIG_SHA256", "0".repeat(64))
            .output()
            .expect("the command runs");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.status.code(), Some(2), "{args:?}\n{text}");
        assert!(
            text.contains("CLY-RUN-PIPELINE-CONFIG-MISMATCH"),
            "{args:?}\n{text}"
        );
    }
}
