//! A double whose shortest spelling hides digits of a whole number, as `1e23`, stays usable once a
//! destination holds it: a later deduplicating run rewrites the file that has it, and `export`
//! writes it to files.

use std::path::Path;
use std::process::{Command, Stdio};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

const LARGE: &str = "99999999999999991611392.0";

#[test]
fn a_large_double_is_rewritten_by_a_later_run_and_exported_to_files() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("large-numbers-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let write = |relative: &str, text: &str| {
        let path = dir.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    };
    write(
        "in/first.jsonl",
        &format!("{{\"id\":1,\"amount\":{LARGE}}}\n{{\"id\":2,\"amount\":1.5}}\n"),
    );
    let dir = dir.canonicalize().expect("the bundle");
    write(
        "manifests/amounts/manifest.yaml",
        &format!(
            "api_version: clyote/v1
kind: files
format: jsonl
streams:
  - name: amounts
    path: file://{}/in/
    primary_key: [id]
    columns:
      - {{name: id, type: integer}}
      - {{name: amount, type: number}}
",
            dir.display()
        ),
    );
    for (id, destination, write_mode) in [
        (
            "flat",
            "manifest: local\n  config:\n    path: data\n    format: parquet",
            "append_deduped",
        ),
        (
            "duck",
            "manifest: duckdb\n  config:\n    path: warehouse/shop.duckdb",
            "overwrite",
        ),
    ] {
        write(
            &format!("pipelines/{id}/pipeline.yaml"),
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: {id}
source:
  manifest: amounts
destination:
  {destination}
output:
  write_mode: {write_mode}
streams:
  - name: amounts
    sync_mode: incremental
"
            ),
        );
    }
    let clyote = |args: &[&str]| {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&dir)
            .env("HOME", &dir)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove(clyote_core::product::env::CONFIG_DIR)
            .stdin(Stdio::null());
        command.output().expect("the binary starts")
    };
    let succeeds = |args: &[&str]| {
        let output = clyote(args);
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        assert_eq!(
            output.status.code(),
            Some(0),
            "{args:?}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout
    };
    succeeds(&["run", "pipeline", "flat"]);
    // A build without DuckDB has no database to write files from.
    let listed = succeeds(&["list", "destinations", "--json"]);
    let listed: serde_json::Value = serde_json::from_str(&listed).expect("the destinations");
    let has_duckdb = listed["destinations"]
        .as_array()
        .expect("destinations")
        .iter()
        .any(|entry| entry["destination_type"] == "duckdb" && entry["available"] == true);
    if has_duckdb {
        succeeds(&["run", "pipeline", "duck"]);
        succeeds(&["export", "pipeline", "duck", "--out", "files"]);
    }
    write("in/second.jsonl", "{\"id\":2,\"amount\":2.5}\n");
    succeeds(&["run", "pipeline", "flat"]);
    let exported = succeeds(&["export", "pipeline", "flat", "--jsonl"]);
    assert!(exported.contains(LARGE), "{exported}");
    assert!(exported.contains("2.5"), "{exported}");
    let _ = std::fs::remove_dir_all(&dir);
}
