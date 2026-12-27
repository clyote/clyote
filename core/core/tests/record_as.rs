//! `destination.record_as` through the loader: the key left out changes nothing, `json` writes
//! the key columns, and the refusals point at the Pipeline.
mod common;

use clyote_core::mapping::RecordContext;
use clyote_core::{ValidatedConfiguration, ValidationFailure};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

/// A temporary bundle holding the shipped PokeAPI manifest, its stream keyed by `name`, with one
/// Pipeline document; removed on drop.
struct Staged(PathBuf);

impl Staged {
    fn new(tag: &str, pipeline: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("clyote-record-as-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(path.join("manifests/pokeapi")).unwrap();
        std::fs::create_dir_all(path.join("pipelines")).unwrap();
        let shipped = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml");
        let records = "    records_path:\n      - results\n";
        let manifest = std::fs::read_to_string(shipped).unwrap();
        assert!(manifest.contains(records));
        std::fs::write(
            path.join("manifests/pokeapi/manifest.yaml"),
            manifest.replace(records, &format!("{records}    primary_key: [name]\n")),
        )
        .unwrap();
        std::fs::write(path.join("pipelines/pipeline.yaml"), pipeline).unwrap();
        Self(path)
    }

    fn load(&self) -> Result<ValidatedConfiguration, ValidationFailure> {
        common::register_objects();
        clyote_core::load_pipeline(
            &self.0.join("pipelines/pipeline.yaml"),
            clyote_core::LoadScope::All,
            None,
        )
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const SCHEMA: &str = "  schema:\n    type: object\n    properties:\n      name: {type: string}\n      url: {type: string}\n    required: [name, url]\n";

/// A Pipeline with `record_as` as written in the destination block and `output` under `output`.
fn pipeline(record_as: &str, output: &str) -> String {
    format!(
        "api_version: clyote/v1\nkind: pipeline\nid: pokeapi-example\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: gcs\n{record_as}  config:\n    bucket: example\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n{output}"
    )
}

fn written(loaded: &ValidatedConfiguration) -> Value {
    serde_json::from_slice(&loaded.destination_bytes).unwrap()
}

/// The code, document and path of each diagnostic of a load that fails.
fn refusals(staged: &Staged) -> Vec<(&'static str, &'static str, String)> {
    match staged.load() {
        Ok(_) => panic!("the pipeline should not load"),
        Err(failure) => failure
            .0
            .into_iter()
            .map(|error| (error.code, error.document, error.path))
            .collect(),
    }
}

#[test]
fn without_the_key_the_destination_bytes_and_the_identity_do_not_change() {
    let loaded = Staged::new("without", &pipeline("", SCHEMA))
        .load()
        .unwrap();
    assert_eq!(
        written(&loaded),
        json!({
            "type": "gcs", "bucket": "example", "format": "parquet", "write_mode": "overwrite",
            "schema": {
                "type": "object",
                "properties": {"name": {"type": "string"}, "url": {"type": "string"}},
                "required": ["name", "url"]
            }
        })
    );
}

#[test]
fn fields_written_out_is_the_same_as_no_key() {
    let without = Staged::new("default", &pipeline("", SCHEMA))
        .load()
        .unwrap();
    let fields = Staged::new("fields", &pipeline("  record_as: fields\n", SCHEMA))
        .load()
        .unwrap();
    assert_eq!(fields.destination_bytes, without.destination_bytes);
    assert_eq!(fields.output_identity, without.output_identity);
    assert_eq!(
        fields.report.destination_sha256,
        without.report.destination_sha256
    );
    assert_eq!(
        fields.report.destination_semantic_sha256,
        without.report.destination_semantic_sha256
    );
}

#[test]
fn json_writes_the_key_columns_of_the_declared_and_of_the_source_schema() {
    for (tag, output) in [("declared", SCHEMA), ("derived", "")] {
        let loaded = Staged::new(tag, &pipeline("  record_as: json\n", output))
            .load()
            .unwrap();
        let destination = written(&loaded);
        assert!(destination.get("record_as").is_none(), "{tag}");
        assert_eq!(
            destination["schema"]["properties"],
            json!({"name": {"type": "string"}}),
            "{tag}"
        );
        assert_eq!(destination["schema"]["required"], json!(["name"]), "{tag}");
    }
}

#[test]
fn the_payload_and_the_row_id_are_equal_in_the_three_values() {
    const NESTED: &str = "  schema:\n    type: object\n    properties:\n      name: {type: string}\n      owner:\n        type: object\n        properties:\n          city: {type: string}\n";
    let context: RecordContext =
        serde_json::from_value(
            serde_json::from_str::<Value>(include_str!("fixtures/record-metadata-v1.json"))
                .unwrap()["context"]
                .clone(),
        )
        .unwrap();
    let record = json!({"name": "bulbasaur", "url": "u", "owner": {"city": "Recife"}});
    let rows: Vec<Value> = ["json", "fields", "flat"]
        .iter()
        .map(|word| {
            let pipeline = pipeline(&format!("  record_as: {word}\n"), NESTED);
            let loaded = Staged::new(&format!("payload-{word}"), &pipeline)
                .load()
                .unwrap();
            loaded
                .plan
                .mapper_of(0)
                .unwrap()
                .map_record_with_context(0, 9, &record, &context, &["name"])
                .unwrap()
        })
        .collect();
    for column in ["_clyote_record_json", "_clyote_raw_id"] {
        assert!(rows[0][column].is_string(), "{column}");
        assert_eq!(rows[0][column], rows[1][column], "{column}");
        assert_eq!(rows[2][column], rows[1][column], "{column}");
    }
    assert!(rows[0].get("owner").is_none(), "{}", rows[0]);
    assert_eq!(rows[1]["owner"], "{\"city\":\"Recife\"}");
    assert_eq!(rows[2]["owner_city"], "Recife");
    assert!(rows[2].get("owner").is_none(), "{}", rows[2]);
}

#[test]
fn a_refusal_is_at_the_key_of_the_pipeline() {
    let other = Staged::new("word", &pipeline("  record_as: nested\n", SCHEMA));
    assert_eq!(
        refusals(&other),
        [(
            "CLY-RECORD-AS-INVALID",
            "pipeline",
            "/destination/record_as".to_owned()
        )]
    );
    let under_extract = "api_version: clyote/v1\nkind: pipeline\nid: pokeapi-example\nextract:\n  source:\n    manifest: pokeapi\n  destination:\n    manifest: gcs\n    record_as: nested\n    config:\n      bucket: example\n      format: parquet\n  streams:\n    - name: pokemon\n      sync_mode: full_refresh\n  output:\n    write_mode: overwrite\n";
    assert_eq!(
        refusals(&Staged::new("extract", under_extract)),
        [(
            "CLY-RECORD-AS-INVALID",
            "pipeline",
            "/extract/destination/record_as".to_owned()
        )]
    );
}

#[test]
fn record_as_in_config_is_misplaced() {
    let pipeline = pipeline("", SCHEMA).replace(
        "    format: parquet\n",
        "    format: parquet\n    record_as: json\n",
    );
    assert!(refusals(&Staged::new("config", &pipeline)).contains(&(
        "CLY-DOCUMENT-FIELD-MISPLACED",
        "pipeline",
        "/destination/config/record_as".to_owned()
    )));
}

#[test]
fn json_refuses_the_undeclared_check() {
    let output = format!("{SCHEMA}  schema_drift:\n    undeclared: warn\n");
    let loaded = Staged::new("undeclared", &pipeline("  record_as: json\n", &output));
    assert_eq!(
        refusals(&loaded),
        [(
            "CLY-SCHEMA-DRIFT-POLICY-UNSUPPORTED",
            "pipeline",
            "/output/schema_drift/undeclared".to_owned()
        )]
    );
    // The same check stands for the columns of `fields`.
    Staged::new("declared-check", &pipeline("", &output))
        .load()
        .unwrap();
}
