//! Golden values of the BigQuery metadata contract. Each literal pins one observable output:
//! the partition column, both output identities, the schema digest, one mapped row, and the
//! columns the schema adds.
use clyote_bigquery::bigquery_planner::{
    DestinationConfig, OutputMetadata, ROW_ORDINAL_COLUMN, output_schema,
};
use serde_json::json;
use sha2::{Digest, Sha256};

const GOLDEN_PARTITION: &str = "_clyote_extracted_at";
const GOLDEN_SCHEMA_IDENTITY: &str =
    "111831fab77d09d882249b614655c9cbc521d3b10e000a82f8cf33fbe5436469";
const GOLDEN_FORMAT_IDENTITY: &str =
    "6f3c998c4ef2ad70e9527f1e4fb30d3d138f265b8172cf179e104a67a815221c";
const GOLDEN_ROW: &str = r#"{"_clyote_extracted_at":"2026-11-12 00:00:00","_clyote_generation_id":"3","_clyote_loaded_at":"2026-11-12 00:00:00","_clyote_metadata_json":{"field_changes":[],"origin_type":"run","run_id":"run"},"_clyote_raw_id":"c95d5404-3fd5-5436-b0a7-bb3c5d2b053e","_clyote_record_json":"{\"id\":1,\"name\":\"a\"}","id":"1"}"#;
// Sorted by name, as `added_columns` returns them; the row above is in the canonical key order.
const GOLDEN_ADDED: &[&str] = &[
    "_clyote_extracted_at",
    "_clyote_generation_id",
    "_clyote_loaded_at",
    "_clyote_metadata_json",
    "_clyote_raw_id",
    "_clyote_record_json",
];

fn destination(write_mode: &str) -> DestinationConfig {
    DestinationConfig::parse(&json!({
        "type":"bigquery",
        "project_id":"clyote-test-1",
        "dataset_id":"analytics",
        "location":"US",
        "table_prefix":"api",
        "write_mode":write_mode,
        "schema":{"type":"object","required":["id"],"properties":{
            "id":{"type":"integer"},"payload":{"type":"object"}
        }}
    }))
    .unwrap()
}

fn metadata() -> OutputMetadata {
    let at = chrono::DateTime::parse_from_rfc3339("2026-11-12T00:00:00Z")
        .unwrap()
        .to_utc();
    let context = clyote_core::mapping::RecordContext {
        pipeline_id: "connection".into(),
        stream_key: "items".into(),
        record_offset: 0,
        generation_id: 3,
        extracted_at: at,
        loaded_at: at,
        run_id: "run".into(),
        attempt_id: "attempt".into(),
    };
    OutputMetadata::from_context(&context, "items", 0).unwrap()
}

fn added_columns() -> Vec<String> {
    let source = json!({"type":"object","properties":{"id":{"type":"integer"}}});
    let output = output_schema(&source).unwrap();
    let mut names = output["properties"]
        .as_object()
        .unwrap()
        .keys()
        .filter(|name| name.as_str() != "id")
        .cloned()
        .collect::<Vec<_>>();
    names.sort();
    names
}

/// Records a pin that moved and goes on, so one run shows every value that differs.
fn pin<A: std::fmt::Debug + PartialEq<B>, B: std::fmt::Debug>(
    moved: &mut Vec<String>,
    what: &str,
    actual: &A,
    pinned: &B,
) {
    if *actual != *pinned {
        moved.push(format!("{what}: actual {actual:?}, pinned {pinned:?}"));
    }
}

#[test]
fn metadata_names_match_the_golden_contract() {
    let mut moved = Vec::new();
    let config = destination("append");
    pin(
        &mut moved,
        "metadata_names_match_the_golden_contract #1",
        &config.partition_column(),
        &GOLDEN_PARTITION,
    );
    let (schema_identity, format_identity) = config.output_identity().unwrap();
    pin(
        &mut moved,
        "metadata_names_match_the_golden_contract #2",
        &schema_identity,
        &GOLDEN_SCHEMA_IDENTITY,
    );
    pin(
        &mut moved,
        "metadata_names_match_the_golden_contract #3",
        &format_identity,
        &GOLDEN_FORMAT_IDENTITY,
    );
    let schema_bytes = serde_json_canonicalizer::to_vec(&config.output_schema().unwrap()).unwrap();
    pin(
        &mut moved,
        "metadata_names_match_the_golden_contract #4",
        &hex::encode(Sha256::digest(schema_bytes)),
        &GOLDEN_SCHEMA_IDENTITY,
    );
    let row = config
        .map_configured_record(&json!({"id":1,"name":"a"}), &metadata(), &["id"])
        .unwrap();
    pin(
        &mut moved,
        "metadata_names_match_the_golden_contract #5",
        &serde_json_canonicalizer::to_string(&row).unwrap(),
        &GOLDEN_ROW,
    );
    pin(
        &mut moved,
        "metadata_names_match_the_golden_contract #6",
        &added_columns(),
        &GOLDEN_ADDED,
    );
    assert!(moved.is_empty(), "{}", moved.join("\n"));
}

#[test]
fn row_ordinal_column_is_used_by_every_dedup_plan() {
    assert_eq!(ROW_ORDINAL_COLUMN, "_clyote_stage_ordinal");
    let primary_key = ["id".to_owned()];
    for write_mode in ["append", "overwrite", "append_deduped", "overwrite_deduped"] {
        let config = destination(write_mode);
        let staged = config.staging_definition(&primary_key).unwrap();
        assert!(
            staged["schema"]["fields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|field| field["name"] == ROW_ORDINAL_COLUMN),
            "{write_mode} staging schema lacks {ROW_ORDINAL_COLUMN}"
        );
        let mut planned = 0;
        for source_mode in ["full_refresh", "incremental"] {
            if let Ok(plan) =
                config.plan_stream("conn", source_mode, "items", "stage", &primary_key, None)
            {
                assert!(
                    plan.sql.contains(ROW_ORDINAL_COLUMN),
                    "{write_mode} {source_mode} plan lacks {ROW_ORDINAL_COLUMN}"
                );
                planned += 1;
            }
        }
        assert!(planned > 0, "{write_mode} plans no source mode");
    }
}
