//! `clyote show` of a file prints only the documents it knows. A `.env`, a credentials file or any
//! other file is refused, and no byte of it is printed, to a person or to an agent.
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// What the files below hold, made up, and searched in everything the command prints.
const MARKERS: &[&str] = &[
    "madeup-env-value-7f3a",
    "madeup-private-key-91bc",
    "madeup-account-mail",
    "madeup-kind-value",
    "madeup-unknown-value-55de",
];

const UNKNOWN_FILES: &[(&str, &str)] = &[
    (".env", "ORDERS_TOKEN=madeup-env-value-7f3a\nOTHER=1\n"),
    (
        "service-account.json",
        "{\"type\": \"service_account\", \"private_key\": \"madeup-private-key-91bc\", \"client_email\": \"madeup-account-mail@example.invalid\"}\n",
    ),
    (
        "settings.yaml",
        "kind: madeup-kind-value\nstreams:\n  - name: madeup-unknown-value-55de\n",
    ),
    (
        "lookalike.yaml",
        "api_version: clyote/v1\nkind: destination_manifest\nprivate_key: madeup-private-key-91bc\n",
    ),
    (
        "inline.yaml",
        "api_version: clyote/v1\nkind: postgres\nconfig_schema: {}\npassword: madeup-env-value-7f3a\n",
    ),
];

fn directory() -> PathBuf {
    let directory = std::env::temp_dir().join(format!("clyote-show-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&directory).unwrap();
    directory
}

fn show(noun: &str, path: &Path, json: bool) -> (Option<i32>, String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    if json {
        command.arg("--json");
    }
    let output = command.args(["show", noun]).arg(path).output().unwrap();
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn show_prints_no_byte_of_a_file_it_does_not_know() {
    let directory = directory();
    for (name, text) in UNKNOWN_FILES {
        let path = directory.join(name);
        fs::write(&path, text).unwrap();
        for noun in ["pipeline", "manifest", "destination", "run"] {
            for json in [false, true] {
                let (code, stdout, stderr) = show(noun, &path, json);
                let case = format!("show {noun} {name} json={json}: {stdout}{stderr}");
                assert_eq!(code, Some(2), "{case}");
                assert!(stdout.is_empty(), "{case}");
                assert!(stderr.contains("CLY-INSPECT-DOCUMENT-UNKNOWN"), "{case}");
                for marker in MARKERS {
                    assert!(!stderr.contains(marker), "{case}");
                }
            }
        }
    }
}

#[test]
fn show_still_prints_the_documents_it_knows() {
    let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    for (file, kind) in [
        ("destinations/local/manifest.yaml", "destination_manifest"),
        ("sources/bigquery/manifest.yaml", "bigquery"),
        ("sources/duckdb/manifest.yaml", "duckdb"),
        ("sources/files/manifest.yaml", "files"),
        ("sources/mssql/manifest.yaml", "mssql"),
        ("sources/mysql/manifest.yaml", "mysql"),
        ("sources/postgres/manifest.yaml", "postgres"),
        ("sources/sheets/manifest.yaml", "sheets"),
        ("sources/view/manifest.yaml", "clyote-view"),
    ] {
        let (code, stdout, stderr) = show("manifest", &repository.join(file), false);
        assert_eq!(code, Some(0), "{file}: {stderr}");
        assert!(
            stdout.starts_with(&format!("kind: {kind}\n")),
            "{file}: {stdout}"
        );
    }
}

#[test]
fn a_run_record_is_written_again_without_the_keys_it_does_not_have() {
    let directory = directory();
    let path = directory.join("run.json");
    let digest = "0".repeat(64);
    let record = serde_json::json!({
        "schema_version": 1,
        "pipeline_id": "orders",
        "run_id": "run-1",
        "attempt_id": "attempt-1",
        "status": "succeeded",
        "created_at": "2026-12-01T00:00:00Z",
        "finished_at": "2026-12-01T00:00:01Z",
        "configuration": {
            "schema_version": 1,
            "source_sha256": digest,
            "source_semantic_sha256": digest,
            "pipeline_sha256": digest,
            "pipeline_semantic_sha256": digest,
            "destination_sha256": digest,
            "destination_semantic_sha256": digest,
            "destination_type": "local",
            "destination_bucket": "",
            "selected_streams": 1,
            "selected_stream_names": ["items"]
        },
        "counts": {"records": 3, "output_objects": 1},
        "outputs": [],
        "cursor_boundaries": {},
        "access_token": "madeup-env-value-7f3a"
    });
    fs::write(&path, serde_json::to_vec(&record).unwrap()).unwrap();
    let (code, stdout, stderr) = show("run", &path, true);
    assert_eq!(code, Some(0), "{stderr}");
    assert!(!stdout.contains("madeup-env-value-7f3a"), "{stdout}");
    let shown: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(shown["counts"]["records"], 3);
    let (code, stdout, stderr) = show("run", &path, false);
    assert_eq!(code, Some(0), "{stderr}");
    assert!(stdout.starts_with("kind: run record\n"), "{stdout}");
}
