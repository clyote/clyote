//! `clyote create manifest --from-openapi`: where the manifest it derives goes, what names it and which names it
//! refuses. The only format it reads is an OpenAPI 3 document.
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

/// The import with `options`; without `--out` it is a plan, so the manifest is on standard output.
fn import(input: &Path, options: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    command
        .args(["create", "manifest", "--offline", "--from-openapi"])
        .arg(input)
        .args(options);
    if !options.contains(&"--out") {
        command.arg("--plan");
    }
    command.output().unwrap()
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("clyote-import-{label}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// An OpenAPI 3 document of one listing operation, written to `dir/name`.
fn spec(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(
        &path,
        serde_json::json!({
            "openapi": "3.0.3",
            "info": { "title": "Creatures", "version": "1.0.0" },
            "servers": [{ "url": "https://api.example.com/v1" }],
            "components": {
                "securitySchemes": { "bearerAuth": { "type": "http", "scheme": "bearer" } },
                "schemas": {
                    "Creature": {
                        "type": "object",
                        "properties": { "id": { "type": "string" }, "name": { "type": "string" } }
                    }
                }
            },
            "paths": {
                "/creatures": {
                    "get": {
                        "responses": {
                            "200": {
                                "description": "ok",
                                "content": {
                                    "application/json": {
                                        "schema": {
                                            "type": "object",
                                            "properties": {
                                                "data": {
                                                    "type": "array",
                                                    "items": { "$ref": "#/components/schemas/Creature" }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    path
}

#[test]
fn a_planned_import_prints_the_manifest() {
    let dir = temp_dir("stdout");
    let output = import(&spec(&dir, "creatures.json"), &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let manifest: Value = serde_saphyr::from_slice(&output.stdout).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(manifest["api_version"], "clyote/v1");
    assert_eq!(manifest["kind"], "manifest");
    assert_eq!(manifest["streams"][0]["name"], "creatures");
}

#[test]
fn manifest_import_writes_file_and_reports_one_document() {
    let dir = temp_dir("file");
    let path = dir.join("subdirectory/native.yaml");
    let output = import(
        &spec(&dir, "creatures.json"),
        &["--out", path.to_str().unwrap(), "--json"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let native = clyote_core::read_document_value(&path, "source").unwrap();
    let written = std::fs::read_to_string(&path).unwrap();
    // The gaps of the draft are lines of stderr; the report is all of stdout.
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(
        !stderr.lines().any(|line| line.starts_with('{')),
        "{stderr}"
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(native["kind"], "manifest");
    assert_eq!(report["status"], "ok");
    assert_eq!(report["id"], "creatures");
    assert_eq!(report["content"], written.as_str());
    assert!(report.get("plan").is_none(), "{report}");

    // With `--plan` the document holds the manifest, and nothing is written.
    let other = dir.join("planned.yaml");
    let planned = import(
        &spec(&dir, "creatures.json"),
        &["--out", other.to_str().unwrap(), "--plan", "--json"],
    );
    assert!(
        planned.status.success(),
        "{}",
        String::from_utf8_lossy(&planned.stderr)
    );
    let report: Value = serde_json::from_slice(&planned.stdout).unwrap();
    assert_eq!(report["plan"], true);
    assert_eq!(report["content"], written.as_str());
    assert!(!other.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

fn imported_id(input: &Path, options: &[&str]) -> Value {
    let output = import(input, options);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let manifest: Value = serde_saphyr::from_slice(&output.stdout).unwrap();
    manifest["id"].clone()
}

#[test]
fn manifest_import_names_the_manifest_after_its_file_or_name() {
    let dir = temp_dir("names");
    // The file name says what the manifest is called, lowercased and with spaces made hyphens.
    assert_eq!(imported_id(&spec(&dir, "creatures.json"), &[]), "creatures");
    assert_eq!(
        imported_id(&spec(&dir, "Beast Catalog.json"), &[]),
        "beast-catalog"
    );
    assert_eq!(
        imported_id(&spec(&dir, "creatures.json"), &["creatures-api"]),
        "creatures-api"
    );

    // A file name that leaves nothing to name the manifest by: the import refuses and writes
    // nothing, and NAME names it.
    let nameless = spec(&dir, "---.json");
    let output = import(&nameless, &[]);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("valid source id"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(imported_id(&nameless, &["creatures"]), "creatures");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn manifest_import_refuses_an_id_the_manifest_schema_does_not_accept() {
    let dir = temp_dir("bad-id");
    let input = spec(&dir, "creatures.json");
    for id in ["Manifest", "9lives", "has space", ""] {
        let output = import(&input, &[id]);
        assert_eq!(output.status.code(), Some(2), "{id:?}");
        assert!(output.stdout.is_empty(), "{id:?}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("a manifest id is a lowercase letter"),
            "{id:?}"
        );
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// The former name of `--json` here still gives the report, after one line with the new name.
#[test]
fn the_former_report_option_still_gives_the_report() {
    let dir = temp_dir("former-report");
    let path = dir.join("native.yaml");
    let output = import(
        &spec(&dir, "creatures.json"),
        &["--out", path.to_str().unwrap(), "--report-json"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // Byte for byte as it was: nothing on stdout, the report on stderr.
    assert!(output.stdout.is_empty());
    let said = String::from_utf8(output.stderr).unwrap();
    assert_eq!(
        said.lines().next(),
        Some("`--report-json` is now `--json`; the old name goes away in a later release.")
    );
    // The `openapi gap:` lines come before the report, as they did.
    let report: serde_json::Value = serde_json::from_str(said.lines().last().unwrap()).unwrap();
    assert_eq!(report["status"], "ok");
}
