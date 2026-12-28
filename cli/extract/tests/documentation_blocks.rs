//! Runs `clyote validate` over every complete Pipeline that a page under `docs/` shows, offline.
//!
//! The pages show the Pipeline and name its source manifest, which lives in another file. For
//! each block this test writes a bundle: the Pipeline as the page shows it, and a stand-in
//! manifest of the HTTP kind that declares the `config` and `secrets` keys the Pipeline gives
//! and the streams it selects, so what is checked is the Pipeline: its blocks, its `network`, its
//! `budget_group`, its `output` and the settings of its destination. A destination or a source type
//! that this build does not compile in is refused with a `NOT-COMPILED` code, and the block then
//! counts as checked against the JSON Schema only (`core/core/tests/documentation_blocks.rs`).
//! A Pipeline with a `clyote-transform` or an `enrich` block belongs to the companion tests.
#![cfg(all(unix, feature = "http", feature = "localfs"))]

use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

/// Source manifests that are not of the HTTP kind, so no HTTP stand-in is written for them.
const NOT_HTTP: &[&str] = &["orders-db"];

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn pages() -> Vec<PathBuf> {
    fn walk(directory: &Path, found: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "archive") {
                    continue;
                }
                walk(&path, found);
            } else if path.extension().is_some_and(|extension| extension == "md") {
                found.push(path);
            }
        }
    }
    let mut found = Vec::new();
    walk(&repository_root().join("docs"), &mut found);
    found.sort();
    found
}

/// The pages of the destinations that write files: a `destination` block shown alone there is a
/// complete one.
const DESTINATION_PAGES: &[&str] = &["azure_blob.md", "gcs.md", "local.md", "s3.md"];

/// A Pipeline around a `destination` block that a page shows alone.
fn around(destination: &Value) -> Value {
    json!({
        "api_version": "clyote/v1",
        "kind": "pipeline",
        "id": "destination-example",
        "source": {"manifest": "shop", "network": {"allow_hosts": ["stub.example.com"]}},
        "streams": [{"name": "orders", "sync_mode": "full_refresh"}],
        "output": {"write_mode": "append"},
        "destination": destination,
    })
}

/// The Pipeline documents of a page, each with the line of its fence; with `destinations`, also
/// its `destination` blocks, each in a Pipeline.
fn pipelines(text: &str, destinations: bool) -> Vec<(usize, Value)> {
    let mut found = Vec::new();
    let mut open: Option<(usize, String)> = None;
    for (index, line) in text.lines().enumerate() {
        match &mut open {
            None if line.trim_end() == "```yaml" => open = Some((index + 1, String::new())),
            Some(_) if line.trim_end() == "```" => {
                let (line, body) = open.take().unwrap();
                if destinations && body.starts_with("destination:\n") {
                    let document: Value = serde_saphyr::from_str(&body)
                        .unwrap_or_else(|error| panic!("line {line} does not parse: {error}"));
                    found.push((line, around(&document["destination"])));
                } else if body.contains("kind: pipeline\n") {
                    let document: Value = serde_saphyr::from_str(&body)
                        .unwrap_or_else(|error| panic!("line {line} does not parse: {error}"));
                    if document.get("kind") == Some(&json!("pipeline")) {
                        found.push((line, document));
                    }
                }
            }
            Some((_, body)) => {
                body.push_str(line);
                body.push('\n');
            }
            None => {}
        }
    }
    found
}

fn keys(block: Option<&Value>) -> Vec<String> {
    block
        .and_then(Value::as_object)
        .map(|map| map.keys().cloned().collect())
        .unwrap_or_default()
}

/// The block that says what the Pipeline reads and where it writes: `extract`, or the file itself
/// in the older form.
fn extraction(pipeline: &Value) -> &Value {
    pipeline.get("extract").unwrap_or(pipeline)
}

/// A manifest of the HTTP kind that fits the Pipeline: the config and secret keys it gives, the
/// streams it selects, and a base URL on the first host the `network` block allows.
fn stand_in_manifest(pipeline: &Value) -> Value {
    let source = &extraction(pipeline)["source"];
    let mut properties = serde_json::Map::new();
    for key in keys(source.get("config")) {
        properties.insert(
            key,
            json!({"type": ["string", "number", "integer", "boolean", "array", "object"]}),
        );
    }
    for key in keys(source.get("secrets")) {
        properties.insert(key, json!({"type": "string", "secret": true}));
    }
    let network = &source["network"];
    let host = network["allow_hosts"][0]
        .as_str()
        .map_or("stub.example.com", |host| host.trim_start_matches("*."));
    let insecure = network["insecure_http_hosts"]
        .as_array()
        .is_some_and(|hosts| hosts.iter().any(|candidate| candidate == host));
    let streams: Vec<Value> = extraction(pipeline)["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|stream| {
            let mut schema = json!({"type": "object", "properties": {
                "id": {"type": "string"},
                "updated_at": {"type": "string", "format": "date-time"},
            }});
            // The fields the Pipeline protects, as a source that sends them declares them.
            for path in keys(stream.get("protect")) {
                let mut field = &mut schema;
                for name in path.split('.') {
                    field["type"] = json!("object");
                    field = &mut field["properties"][name];
                }
                if field.is_null() {
                    *field = json!({"type": "string"});
                }
            }
            let mut declared = json!({
                "name": stream["name"],
                "path": stream["name"],
                "method": "GET",
                "records_path": ["data"],
                "primary_key": ["id"],
                "schema": schema,
            });
            if stream["sync_mode"] == "incremental" {
                declared["incremental"] = json!({
                    "cursor_field": "updated_at",
                    "format": "%Y-%m-%dT%H:%M:%SZ",
                    "start": "2026-01-01T00:00:00Z",
                });
            }
            declared
        })
        .collect();
    let mut manifest = json!({
        "api_version": "clyote/v1",
        "kind": "manifest",
        "id": clyote_core::official::id_of(source["manifest"].as_str().unwrap()),
        "version": "0.1.0",
        "config_schema": {"type": "object", "additionalProperties": false, "properties": properties},
        "base_url": format!("{}://{host}/", if insecure { "http" } else { "https" }),
        "auth": {"type": "none"},
        "streams": streams,
    });
    // A request budget group shares the window of the manifest's `api_budget`.
    if source.get("budget_group").is_some() {
        manifest["api_budget"] = json!({"max_requests": 60, "window_seconds": 60});
    }
    manifest
}

/// Writes `manifest` where a Pipeline that names `source` reads it: a published version with the
/// record the download keeps beside it.
fn write_stand_in(bundle: &std::path::Path, source: &str, manifest: &[u8]) {
    use clyote_core::official::{SourceName, source_name};
    let SourceName::Official(official) = source_name(source) else {
        let folder = bundle.join("manifests").join(source);
        fs::create_dir_all(&folder).unwrap();
        fs::write(folder.join("manifest.yaml"), manifest).unwrap();
        return;
    };
    let folder = bundle.join(official.folder());
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("manifest.yaml"), manifest).unwrap();
    let record = json!({"schema_version": 1, "sources": {official.id.as_str(): {"versions": [{
        "version": official.version,
        "files": [{
            "path": format!("{}/{}/manifest.yaml", official.id, official.version),
            "sha256": clyote_core::digest::sha256_hex(manifest),
        }],
    }]}}});
    fs::write(folder.join("registry.json"), record.to_string()).unwrap();
}

#[derive(Default)]
struct Outcome {
    validated: Vec<String>,
    schema_only: Vec<String>,
}

fn check(page: &str, line: usize, pipeline: &Value, outcome: &mut Outcome) {
    let label = format!("{page}:{line} ({})", pipeline["id"]);
    let source_manifest = extraction(pipeline)["source"]["manifest"].as_str().unwrap();
    if pipeline.get("transform").is_some() || pipeline.get("enrich").is_some() {
        return;
    }
    if NOT_HTTP.contains(&source_manifest) {
        outcome.schema_only.push(label);
        return;
    }
    let bundle = std::env::temp_dir().join(format!("clyote-doc-block-{}", uuid::Uuid::new_v4()));
    let id = pipeline["id"].as_str().unwrap();
    let folder = bundle.join("pipelines").join(id);
    fs::create_dir_all(&folder).unwrap();
    fs::write(
        folder.join("pipeline.yaml"),
        serde_json::to_vec(pipeline).unwrap(),
    )
    .unwrap();
    let manifest = serde_json::to_vec(&stand_in_manifest(pipeline)).unwrap();
    write_stand_in(&bundle, source_manifest, &manifest);
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .current_dir(&bundle)
        .args(["validate", "--pipeline"])
        .arg(format!("pipelines/{id}/pipeline.yaml"))
        .output()
        .unwrap();
    let text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let _ = fs::remove_dir_all(&bundle);
    if output.status.success() {
        outcome.validated.push(label);
    } else if text.contains("NOT-COMPILED") {
        outcome.schema_only.push(label);
    } else {
        panic!("{label} is refused by `clyote validate`:\n{text}");
    }
}

#[test]
fn every_pipeline_the_pages_show_validates_offline() {
    let root = repository_root();
    let mut outcome = Outcome::default();
    for page in pages() {
        let text = fs::read_to_string(&page).unwrap();
        let name = page.strip_prefix(&root).unwrap().display().to_string();
        let destinations = name.contains("reference/destinations/")
            && DESTINATION_PAGES.iter().any(|page| name.ends_with(page));
        for (line, pipeline) in pipelines(&text, destinations) {
            check(&name, line, &pipeline, &mut outcome);
        }
    }
    eprintln!("validated offline: {:#?}", outcome.validated);
    eprintln!(
        "checked against the schema only: {:#?}",
        outcome.schema_only
    );
    assert!(
        outcome.validated.len() >= 5,
        "only {} Pipeline blocks validated offline",
        outcome.validated.len()
    );
}
