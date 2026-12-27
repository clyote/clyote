//! `sources/` holds the program's own documents, one for each source type: how a database, a file, a
//! spreadsheet or a stage's table is read. The manifest of an API is not part of this repository:
//! the APIs are published in `clyote/clyote-sources`.
use clyote_core::sources::SourceType;
use std::fs;
use std::path::Path;

fn read_yaml(manifest: &Path) -> serde_json::Value {
    let yaml = fs::read_to_string(manifest)
        .unwrap_or_else(|error| panic!("could not read {}: {error}", manifest.display()));
    serde_saphyr::from_str(&yaml)
        .unwrap_or_else(|error| panic!("invalid YAML in {}: {error}", manifest.display()))
}

/// Whether a directory whose manifest is not `kind: manifest` holds the document or the config that
/// its source family reads.
fn is_family_document(name: &str, doc: &serde_json::Value) -> bool {
    match name {
        // The PostgreSQL source family (`--features postgres`).
        "postgres" => doc["kind"] == "postgres",
        // The DuckDB source family (`--features duckdb`).
        "duckdb" => doc["kind"] == "duckdb",
        // The MySQL source family (`--features mysql`).
        "mysql" => doc["kind"] == "mysql",
        // The SQL Server source family (`--features mssql`).
        "mssql" => doc["kind"] == "mssql",
        // The BigQuery source family (`--features bigquery`).
        "bigquery" => doc["kind"] == "bigquery",
        // The files source family, which clyote-transform and clyote enrich register (adapters/files).
        "files" => doc["kind"] == "files",
        // The view source family (`--features view`, adapters/clyote-view).
        "view" => doc["kind"] == "clyote-view",
        // The Google Sheets source family (`--features sheets`): its document holds the tabs, and
        // the config_schema of its values, which the core reads before the adapter.
        "sheets" => {
            doc["kind"] == "sheets"
                && (doc["api_version"].is_null()
                    || doc["api_version"] == clyote_core::product::document::API_VERSION)
                && doc["sheets"].is_array()
                && doc.as_object().is_some_and(|object| {
                    object.keys().all(|key| {
                        matches!(
                            key.as_str(),
                            "api_version" | "kind" | "sheets" | "config_schema"
                        )
                    })
                })
        }
        // The derived source family reads the config of its pipeline (core/runtime/src/derived).
        "derived" => {
            doc["config"]["table"].is_string()
                && doc["config"]["primary_key"].is_array()
                && doc["config"]["slot"].is_string()
        }
        _ => false,
    }
}

/// Every directory of `sources/` holds the document or config of a source family, under a valid
/// adapter selector, and no directory is the manifest of an API.
#[test]
fn every_directory_of_sources_is_a_source_type() {
    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources");
    let mut names = Vec::new();
    for entry in fs::read_dir(&sources).unwrap() {
        let path = entry.unwrap().path();
        // Git tracks no empty directory: one left behind by a local import is not shipped.
        if !path.is_dir() || fs::read_dir(&path).unwrap().next().is_none() {
            assert!(
                path.is_dir(),
                "{} is not the folder of a source type",
                path.display()
            );
            continue;
        }
        let name = path.file_name().unwrap().to_str().unwrap().to_owned();
        assert!(
            is_family_document(&name, &read_yaml(&path.join("manifest.yaml"))),
            "sources/{name} has no adapter that reads it"
        );
        assert!(
            SourceType::is_valid_selector(&name) && name != SourceType::API.as_str(),
            "sources/{name} is not a valid adapter source selector"
        );
        names.push(name);
    }
    names.sort();
    assert_eq!(
        names,
        [
            "bigquery", "derived", "duckdb", "files", "mssql", "mysql", "postgres", "sheets",
            "view"
        ]
    );
}
