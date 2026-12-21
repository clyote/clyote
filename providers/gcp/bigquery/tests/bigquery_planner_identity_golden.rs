//! Golden values for the BigQuery planner's persisted identities and write plans. The literals
//! were captured from the `clyote-bigquery` crate before the planner moved into the combined GCP crate and back here
//!. A changed literal means a digest preimage, a table or job name, or a write
//! script changed, and existing datasets would no longer match it.
use clyote_bigquery::bigquery_planner::{
    DestinationConfig, TableRef, WriteMode, pipeline_label_value, plan_write, query_job_id,
    scoped_pipeline_label_value,
};
use serde_json::{Value, json};

const OWNER: &str = "0123456789abcdef0123456789abcdef";

fn document() -> Value {
    json!({
        "type": "bigquery",
        "project_id": "clyote-test-1",
        "dataset_id": "analytics",
        "location": "US",
        "table_prefix": "api",
        "write_mode": "append",
        "schema": {"type": "object", "required": ["id"], "properties": {
            "id": {"type": "integer"}, "payload": {"type": "object"}
        }}
    })
}

fn names(table: &TableRef) -> (&str, &str, &str) {
    (&table.project, &table.dataset, &table.table)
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
fn output_identity_pins_the_bigquery_contract() {
    let mut moved = Vec::new();
    let config = DestinationConfig::parse(&document()).unwrap();
    pin(
        &mut moved,
        "output_identity_pins_the_bigquery_contract #1",
        &config.output_identity().unwrap(),
        &(
            "111831fab77d09d882249b614655c9cbc521d3b10e000a82f8cf33fbe5436469".to_owned(),
            "6f3c998c4ef2ad70e9527f1e4fb30d3d138f265b8172cf179e104a67a815221c".to_owned(),
        ),
    );
    assert!(moved.is_empty(), "{}", moved.join("\n"));
}

#[test]
fn table_staging_job_and_label_names_pin_plain_and_namespaced_streams() {
    let mut moved = Vec::new();
    let config = DestinationConfig::parse(&document()).unwrap();
    let plain = "[null,\"items\"]";
    let namespaced = "[\"analytics\",\"items\"]";
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #1",
        &names(&config.table_for_stream("conn", plain).unwrap()),
        &(
            "clyote-test-1",
            "analytics",
            "api_135c3238b1afb92fc1e3c3e54b56af6a",
        ),
    );
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #2",
        &names(&config.table_for_stream("conn", namespaced).unwrap()),
        &(
            "clyote-test-1",
            "analytics",
            "api_85c9f351556881fc30a0ffb6056cc302",
        ),
    );
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #3",
        &names(
            &config
                .table_for_scoped_stream("control-bucket-one", "conn", plain)
                .unwrap(),
        ),
        &(
            "clyote-test-1",
            "analytics",
            "api_def912562c80b4eb983f7768a905d6a3",
        ),
    );
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #4",
        &names(
            &config
                .table_for_scoped_stream("control-bucket-one", "conn", namespaced)
                .unwrap(),
        ),
        &(
            "clyote-test-1",
            "analytics",
            "api_6924b3ed2024e4d1a194addb5f9ae920",
        ),
    );
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #5",
        &config
            .staging_table_for_attempt("run-1", "attempt-1", plain)
            .unwrap(),
        &"stage_cc43805730c9a5027011a48f9908d9be",
    );
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #6",
        &config
            .staging_table_for_attempt("run-1", "attempt-1", namespaced)
            .unwrap(),
        &"stage_f5c0d682867c1a30d1747ca37842d9cd",
    );
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #7",
        &pipeline_label_value("conn").unwrap(),
        &"f522b8ab04cd8033871d94b6181d4ab9",
    );
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #8",
        &scoped_pipeline_label_value("control-bucket-one", "conn").unwrap(),
        &"2ad3df273b9cb9e07b1d56bc3eefdeb5",
    );
    pin(
        &mut moved,
        "table_staging_job_and_label_names_pin_plain_and_namespaced_streams #9",
        &query_job_id("run-1", "attempt-1", "load:x").unwrap(),
        &"clyote_d2f69479b743ad0615ed9e5d6155a9be8b5b49a9e8b81c8f97f68e7bf814d205",
    );
    assert!(moved.is_empty(), "{}", moved.join("\n"));
}

#[test]
fn write_plans_pin_all_five_modes() {
    let target = TableRef {
        project: "my-project".into(),
        dataset: "analytics".into(),
        table: "pokemon".into(),
    };
    let staging = TableRef {
        table: "stage_attempt_123".into(),
        ..target.clone()
    };
    let columns = vec!["id".to_owned(), "extracted_at".to_owned()];
    let plans = [
        (WriteMode::FullRefreshOverwrite, FULL_REFRESH_OVERWRITE),
        (WriteMode::FullRefreshAppend, FULL_REFRESH_APPEND),
        (
            WriteMode::FullRefreshOverwriteDeduped,
            FULL_REFRESH_OVERWRITE_DEDUPED,
        ),
        (WriteMode::IncrementalAppend, INCREMENTAL_APPEND),
        (
            WriteMode::IncrementalAppendDeduped,
            INCREMENTAL_APPEND_DEDUPED,
        ),
    ];
    for (mode, expected) in plans {
        let plan = plan_write(
            mode,
            &target,
            &staging,
            &columns,
            &["id".into()],
            None,
            "extracted_at",
            OWNER,
        )
        .unwrap();
        assert_eq!(plan.sql, expected, "{mode:?}");
    }
}

const FULL_REFRESH_OVERWRITE: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("clyote-pipeline", "0123456789abcdef0123456789abcdef")%') = 1 AS 'CLY-BIGQUERY-TABLE-NOT-OWNED';
DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TRUE;
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `extracted_at`) SELECT `id`, `extracted_at` FROM (SELECT `id`, `extracted_at`, `_clyote_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_clyote_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `extracted_at`)) DESC) = 1);
COMMIT TRANSACTION;"#;

const FULL_REFRESH_APPEND: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("clyote-pipeline", "0123456789abcdef0123456789abcdef")%') = 1 AS 'CLY-BIGQUERY-TABLE-NOT-OWNED';
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `extracted_at`) SELECT `id`, `extracted_at` FROM (SELECT `id`, `extracted_at`, `_clyote_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_clyote_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `extracted_at`)) DESC) = 1);
COMMIT TRANSACTION;"#;

const FULL_REFRESH_OVERWRITE_DEDUPED: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("clyote-pipeline", "0123456789abcdef0123456789abcdef")%') = 1 AS 'CLY-BIGQUERY-TABLE-NOT-OWNED';
CREATE TEMP TABLE `_clyote_replacement` AS SELECT `id`, `extracted_at` FROM (SELECT `id`, `extracted_at`, `_clyote_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_clyote_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `extracted_at`)) DESC) = 1) QUALIFY ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `_clyote_stage_ordinal` DESC, TO_JSON_STRING(STRUCT(`id`, `extracted_at`)) DESC) = 1;
DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TRUE;
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `extracted_at`) SELECT `id`, `extracted_at` FROM `_clyote_replacement`;
COMMIT TRANSACTION;"#;

const INCREMENTAL_APPEND: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("clyote-pipeline", "0123456789abcdef0123456789abcdef")%') = 1 AS 'CLY-BIGQUERY-TABLE-NOT-OWNED';
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `extracted_at`) SELECT `id`, `extracted_at` FROM (SELECT `id`, `extracted_at`, `_clyote_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_clyote_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `extracted_at`)) DESC) = 1);
COMMIT TRANSACTION;"#;

const INCREMENTAL_APPEND_DEDUPED: &str = r#"BEGIN TRANSACTION;
ASSERT (SELECT COUNT(*) FROM `my-project`.`analytics`.INFORMATION_SCHEMA.TABLE_OPTIONS WHERE table_name = 'pokemon' AND option_name = 'labels' AND option_value LIKE '%STRUCT("clyote-pipeline", "0123456789abcdef0123456789abcdef")%') = 1 AS 'CLY-BIGQUERY-TABLE-NOT-OWNED';
CREATE TEMP TABLE `_clyote_delta_keys` AS SELECT DISTINCT TO_JSON_STRING(STRUCT(`id`)) AS `_clyote_key` FROM (SELECT `id`, `extracted_at`, `_clyote_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_clyote_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `extracted_at`)) DESC) = 1);
CREATE TEMP TABLE `_clyote_replacement` AS SELECT `id`, `extracted_at` FROM (SELECT `id`, `extracted_at`, 0 AS `_clyote_source_priority`, 0 AS `_clyote_stage_ordinal` FROM `my-project`.`analytics`.`pokemon` WHERE TO_JSON_STRING(STRUCT(`id`)) IN (SELECT `_clyote_key` FROM `_clyote_delta_keys`) UNION ALL SELECT `id`, `extracted_at`, 1 AS `_clyote_source_priority`, `_clyote_stage_ordinal` FROM (SELECT `id`, `extracted_at`, `_clyote_stage_ordinal` FROM `my-project`.`analytics`.`stage_attempt_123` QUALIFY ROW_NUMBER() OVER (PARTITION BY `_clyote_stage_ordinal` ORDER BY TO_JSON_STRING(STRUCT(`id`, `extracted_at`)) DESC) = 1)) QUALIFY ROW_NUMBER() OVER (PARTITION BY `id` ORDER BY `_clyote_source_priority` DESC, `_clyote_stage_ordinal` DESC, TO_JSON_STRING(STRUCT(`id`, `extracted_at`)) DESC) = 1;
DELETE FROM `my-project`.`analytics`.`pokemon` WHERE TO_JSON_STRING(STRUCT(`id`)) IN (SELECT `_clyote_key` FROM `_clyote_delta_keys`);
INSERT INTO `my-project`.`analytics`.`pokemon` (`id`, `extracted_at`) SELECT `id`, `extracted_at` FROM `_clyote_replacement`;
COMMIT TRANSACTION;"#;
