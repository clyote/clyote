//! The run limits `clyote-transform run` takes: the pipeline's `limits` block, then `clyote-transform`'s own defaults
//! for the two limits that size a table.

use clyote_core::execution::{Limits, PipelineLimits};
use clyote_runtime::limits::run_limits;

use super::{DEFAULT_MAX_RECORDS, DEFAULT_MAX_TOTAL_BYTES, table_limits};

#[test]
fn a_run_without_a_limits_block_takes_the_table_defaults() {
    let limits = run_limits(&table_limits(PipelineLimits::default()));
    assert_eq!(limits.records, 1_000_000);
    assert_eq!(limits.records, DEFAULT_MAX_RECORDS);
    assert_eq!(limits.total_bytes, 256 * 1024 * 1024);
    assert_eq!(limits.total_bytes, DEFAULT_MAX_TOTAL_BYTES);
    // The limits that do not size a table keep the run's defaults.
    let run_default = Limits::run_default();
    assert_eq!(limits.pages, run_default.pages);
    assert_eq!(limits.elapsed, run_default.elapsed);
}

#[test]
fn the_pipeline_limits_block_wins_over_the_table_defaults() {
    let pipeline = PipelineLimits {
        records: Some(5_000),
        total_bytes: Some(1 << 20),
        ..PipelineLimits::default()
    };
    let limits = run_limits(&table_limits(pipeline));
    assert_eq!(limits.records, 5_000);
    assert_eq!(limits.total_bytes, 1 << 20);
}

/// A relative `local` directory is the Pipeline's directory's, whether or not a schema of the
/// manifest is applied to the destination: a stage reads the same origin in every case.
#[test]
fn a_stage_reads_a_relative_local_directory_with_and_without_a_manifest_schema() {
    let root = std::env::temp_dir().join(format!("clyote-stage-origin-{}", uuid::Uuid::new_v4()));
    let pipeline_dir = root.join("pipelines/probe");
    std::fs::create_dir_all(pipeline_dir.join("transform")).unwrap();
    std::fs::create_dir_all(root.join("manifests/probe")).unwrap();
    std::fs::write(
        pipeline_dir.join("transform/item_count.sql"),
        "SELECT count(*) AS items FROM items",
    )
    .unwrap();
    let load = |manifest_schema: &str, output_schema: &str| {
        std::fs::write(
            root.join("manifests/probe/manifest.yaml"),
            format!(
                "api_version: clyote/v1
kind: manifest
id: probe
version: 0.1.0
base_url: https://example.invalid
streams:
  - name: items
    path: /items
    records_path: [items]
{manifest_schema}"
            ),
        )
        .unwrap();
        let pipeline = pipeline_dir.join("pipeline.yaml");
        std::fs::write(
            &pipeline,
            format!(
                "api_version: clyote/v1
kind: pipeline
id: probe
source: {{manifest: probe}}
destination: {{manifest: local, config: {{format: parquet, path: data}}}}
output: {{write_mode: append{output_schema}}}
streams: [{{name: items, sync_mode: full_refresh}}]
transform:
  counted:
    inputs: [{{stream: items}}]
    outputs:
      item_count:
        sql: transform/item_count.sql
        primary_key: [items]
        schema: {{type: object, properties: {{items: {{type: integer}}}}, required: [items]}}
"
            ),
        )
        .unwrap();
        super::load_documents_offline(Some(&pipeline), Some("counted"))
            .unwrap_or_else(|failure| panic!("{}", failure.stderr_text()))
    };
    const SCHEMA: &str = "{type: object, properties: {name: {type: string}}}";
    let from_manifest = load(&format!("    schema: {SCHEMA}\n"), "");
    let from_pipeline = load("", &format!(", schema: {SCHEMA}"));
    let from_both = load(
        &format!("    schema: {SCHEMA}\n"),
        &format!(", schema: {SCHEMA}"),
    );
    let directory = std::fs::canonicalize(&pipeline_dir).unwrap().join("data");
    for loaded in [&from_manifest, &from_pipeline, &from_both] {
        let origin: serde_json::Value = serde_json::from_slice(&loaded.source_bytes).unwrap();
        assert_eq!(origin["origin"]["path"], directory.to_str().unwrap());
    }
    // The same store gives the stage the same documents, so the same state.
    for loaded in [&from_pipeline, &from_both] {
        assert_eq!(from_manifest.source_bytes, loaded.source_bytes);
        assert_eq!(from_manifest.destination_bytes, loaded.destination_bytes);
    }
    std::fs::remove_dir_all(&root).unwrap();
}

/// A stage's input run holds the only sink that types its pages and asks for the columns of an
/// idle stream. That sink is given no columns for a protected stream, so none may reach it: a
/// Pipeline whose stage reads a `files` source itself cannot protect.
#[test]
fn a_stage_that_reads_the_files_itself_cannot_protect_them() {
    super::register();
    let root = std::env::temp_dir().join(format!("clyote-stage-protect-{}", uuid::Uuid::new_v4()));
    let manifests = root.join("manifests/raw-orders");
    let pipelines = root.join("pipelines");
    std::fs::create_dir_all(&manifests).unwrap();
    std::fs::create_dir_all(&pipelines).unwrap();
    std::fs::write(
        manifests.join("manifest.yaml"),
        "api_version: clyote/v1
kind: files
format: parquet
streams: [{name: orders, path: 'gs://raw-bucket/exports/orders/', primary_key: [order_id]}]
",
    )
    .unwrap();
    let path = pipelines.join("pipeline.yaml");
    let codes = |protect: &str| -> Vec<&'static str> {
        std::fs::write(
            &path,
            format!(
                "api_version: clyote/v1
kind: pipeline
id: orders
source: {{manifest: raw-orders}}
destination: {{manifest: gcs, config: {{bucket: derived-bucket, format: parquet}}}}
streams: [{{name: orders, sync_mode: incremental{protect}}}]
transform:
  orders:
    inputs: [{{stream: orders}}]
    outputs:
      clean:
        sql: clean.sql
        primary_key: [order_id]
        schema: {{type: object, properties: {{order_id: {{type: integer}}}}}}
    output: {{prefix: derived}}
"
            ),
        )
        .unwrap();
        clyote_core::load_pipeline(&path, clyote_core::LoadScope::All, None)
            .err()
            .map(|failure| failure.0.iter().map(|found| found.code).collect())
            .unwrap_or_default()
    };
    // The stage loads without protect, so protect alone is what is refused.
    assert_eq!(codes(""), Vec::<&str>::new());
    assert_eq!(
        codes(", protect: {customer: drop}"),
        ["CLY-PROTECT-SOURCE-UNSUPPORTED"]
    );
    std::fs::remove_dir_all(&root).unwrap();
}
