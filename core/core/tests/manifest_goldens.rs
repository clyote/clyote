//! What a manifest means is pinned, so a change in how an existing manifest is lowered is found by
//! a test and not by a user. A published version never changes, and a project keeps the one it
//! downloaded.
//!
//! `core/core/tests/golden/lowered-manifests/<id>/<version>.json` holds, for each manifest of the
//! shared test data (`tests/fixtures/<id>/manifests/<id>/manifest.yaml`), what the loader makes of it
//! when a pipeline reads every one of its streams:
//! - per stream: its name, its sync modes, its primary key, its cursor field, the meaning of its
//!   cursor (`execution::cursor_meaning`: kind, field, value format, partitions) with the digest
//!   a stored cursor is compared by, the digest of its schema, and the digest of its whole
//!   resolved definition (the request, the pagination, the retries and every other default the
//!   lowering fills in);
//! - for the document: the digest of the manifest file and the digest of the lowered graph.
//!
//! A golden that stops matching means the loader now reads the same bytes differently. Two readings
//! are possible and the failure prints the new value of each file so a reviewer can tell them apart:
//! - the cursor meaning, the primary key, the schema or the sync modes moved: a user's stored
//!   cursor or output changes with a Clyote upgrade. That is a break of the manifest contract and
//!   needs the owner's decision and a migration, never a new golden;
//! - only a digest of a definition or of the lowered graph moved: the lowering was reshaped.
//!   Check, field by field, that the same manifest still sends the same requests, then write the
//!   printed value.
//!
//! A golden that does not exist yet fails with the text to write.
mod common;

use clyote_core::{LoadScope, load_pipeline};
use serde_json::{Map, Value, json};
use std::path::{Path, PathBuf};

/// The manifests of the shared test data a golden is kept of.
const MANIFESTS: [&str; 2] = ["github", "pokeapi"];

fn manifest_path(id: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(format!("{id}/manifests/{id}/manifest.yaml"))
}

fn goldens() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/lowered-manifests")
}

/// The config a pipeline gives each manifest, with every setting its schema requires.
fn sample_config(id: &str) -> Value {
    match id {
        "github" => json!({"owner": "rust-lang", "repositories": ["log"]}),
        "pokeapi" => json!({"page_size": 200}),
        other => panic!("{other} has no sample config in manifest_goldens.rs"),
    }
}

/// Keys sorted at every level, so a digest and a printed golden do not depend on the order in
/// which the loader happened to build an object.
fn sorted(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let mut out = Map::new();
            for key in keys {
                out.insert(key.clone(), sorted(&map[key]));
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.iter().map(sorted).collect()),
        other => other.clone(),
    }
}

fn digest_of(value: &Value) -> String {
    clyote_core::digest::sha256_hex(sorted(value).to_string())
}

/// The text of a golden file.
fn render(value: &Value) -> String {
    let mut text = serde_json::to_string_pretty(&sorted(value)).unwrap();
    text.push('\n');
    text
}

fn read_manifest(bytes: &[u8]) -> Value {
    let yaml = std::str::from_utf8(bytes).expect("a manifest is UTF-8");
    serde_saphyr::from_str(yaml).expect("a manifest is YAML")
}

/// A project that holds one manifest and a pipeline that reads every stream of it.
fn project(id: &str, manifest: &Value) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("manifest-goldens")
        .join(id);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("manifests").join(id)).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::copy(
        manifest_path(id),
        dir.join("manifests").join(id).join("manifest.yaml"),
    )
    .unwrap();
    let streams = manifest["streams"]
        .as_array()
        .expect("a manifest has streams");
    let incremental = streams
        .iter()
        .any(|stream| stream.get("incremental").is_some());
    let selected: Vec<Value> = streams
        .iter()
        .map(|stream| {
            let mode = if stream.get("incremental").is_some() {
                "incremental"
            } else {
                "full_refresh"
            };
            json!({"name": stream["name"], "sync_mode": mode})
        })
        .collect();
    let mut source = json!({"manifest": id, "config": sample_config(id)});
    let pipeline = dir.join("pipelines/pipeline.json");
    std::fs::write(
        &pipeline,
        serde_json::to_vec_pretty(&json!({
            "api_version": "clyote/v1", "kind": "pipeline", "id": "golden",
            "source": source,
            "destination": {
                "manifest": "gcs", "config": {"bucket": "example-bucket", "format": "parquet"}
            },
            "streams": selected,
            "output": {
                "prefix": "golden/",
                "write_mode": if incremental { "append" } else { "overwrite" }
            }
        }))
        .unwrap(),
    )
    .unwrap();
    pipeline
}

/// What the loader makes of one manifest, as the golden file says it.
fn describe(id: &str, version: &str, manifest_bytes: &[u8]) -> Value {
    let manifest = read_manifest(manifest_bytes);
    let lowered = clyote_core::native_manifest::lower(&manifest)
        .unwrap_or_else(|error| panic!("{id} {version} no longer lowers: {error}"));
    let pipeline = project(id, &manifest);
    let configuration = load_pipeline(&pipeline, LoadScope::All, None)
        .unwrap_or_else(|error| panic!("{id} {version} no longer loads: {error}"));
    let plan = &configuration.plan;
    let streams: Vec<Value> = plan
        .discover_streams_by_index()
        .into_iter()
        .map(|(index, stream)| {
            let identity = plan
                .cursor_identity_of(index)
                .unwrap_or_else(|| panic!("{id} {version}: stream {index} has no cursor identity"));
            let mut found = serde_json::to_value(&stream).unwrap();
            let schema = found["json_schema"].take();
            found["schema_sha256"] = if schema.is_null() {
                Value::Null
            } else {
                json!(digest_of(&schema))
            };
            found.as_object_mut().unwrap().remove("json_schema");
            found["cursor_meaning"] = identity.cursor_meaning.clone().unwrap_or(Value::Null);
            found["cursor_definition_sha256"] = json!(identity.cursor_definition_sha256);
            found["definition_sha256"] = json!(identity.manifest_sha256);
            found
        })
        .collect();
    json!({
        "id": id,
        "version": version,
        "manifest_sha256": clyote_core::digest::sha256_hex(manifest_bytes),
        "lowered_sha256": digest_of(&lowered),
        "streams": streams
    })
}

/// How a golden file and the value computed now differ: `None` when they are the same.
fn mismatch(path: &Path, actual: &Value) -> Option<String> {
    let wanted = render(actual);
    match std::fs::read_to_string(path) {
        Ok(text) if text == wanted => None,
        Ok(text) => Some(format!(
            "{} differs from what the loader makes of the manifest now.\n--- the file:\n{text}--- now (write this only when the reading of the manifest did not change, see the header of manifest_goldens.rs):\n{wanted}",
            path.display()
        )),
        Err(_) => Some(format!(
            "{} does not exist (needs first CI run). It holds:\n{wanted}",
            path.display()
        )),
    }
}

/// Every manifest of the list reads as its golden says.
#[test]
fn every_manifest_means_what_its_golden_says() {
    common::register_objects();
    let mut failures = Vec::new();
    for id in MANIFESTS {
        let path = manifest_path(id);
        let bytes =
            std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        let version = read_manifest(&bytes)["version"]
            .as_str()
            .expect("a version")
            .to_owned();
        let actual = describe(id, &version, &bytes);
        if let Some(text) = mismatch(
            &goldens().join(id).join(format!("{version}.json")),
            &actual,
        ) {
            failures.push(text);
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn a_golden_digest_does_not_depend_on_the_order_of_keys() {
    let one: Value =
        serde_json::from_str(r#"{"a": 1, "b": {"x": [1, {"q": 1, "p": 2}], "y": 2}}"#).unwrap();
    let other: Value =
        serde_json::from_str(r#"{"b": {"y": 2, "x": [1, {"p": 2, "q": 1}]}, "a": 1}"#).unwrap();
    assert_eq!(digest_of(&one), digest_of(&other));
    assert_eq!(render(&one), render(&other));
    let changed: Value =
        serde_json::from_str(r#"{"a": 1, "b": {"x": [1, {"q": 1, "p": 3}], "y": 2}}"#).unwrap();
    assert_ne!(digest_of(&one), digest_of(&changed));
}

/// A golden that is absent or different is reported with the value to write, and one that matches
/// is not: the check can fail.
#[test]
fn a_missing_or_different_golden_is_reported_with_the_value_to_write() {
    let directory = Path::new(env!("CARGO_TARGET_TMPDIR")).join("manifest-goldens-self");
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("one.json");
    let value = json!({"id": "x", "streams": [{"name": "a", "primary_key": [["id"]]}]});
    let absent = mismatch(&path, &value).expect("an absent golden is reported");
    assert!(absent.contains("needs first CI run"), "{absent}");
    assert!(absent.contains("\"primary_key\""), "{absent}");
    std::fs::write(&path, render(&value)).unwrap();
    assert_eq!(mismatch(&path, &value), None);
    let moved = json!({"id": "x", "streams": [{"name": "a", "primary_key": [["id"], ["day"]]}]});
    let different = mismatch(&path, &moved).expect("a different golden is reported");
    assert!(different.contains("\"day\""), "{different}");
}
