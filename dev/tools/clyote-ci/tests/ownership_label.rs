//! The smoke script's BigQuery ownership label must equal the planner's
//! `scoped_pipeline_label_value`. The same rows are pinned as literals in
//! `providers/gcp/bigquery/tests/unit/bigquery_planner/table/tests.rs`; a change on either side fails.
use clyote_ci::smoke::ownership_label;

#[test]
fn ownership_label_matches_the_gcp_planner() {
    for (bucket, pipeline, label) in [
        (
            "control-bucket-one",
            "shared",
            "0c537b79ba53efc8ad9fd57fde679408",
        ),
        (
            "control-bucket-two",
            "shared",
            "60f7ea839b67114be0ce22baf209ba9e",
        ),
        (
            "control-bucket-one",
            "conn",
            "2ad3df273b9cb9e07b1d56bc3eefdeb5",
        ),
    ] {
        assert_eq!(ownership_label(bucket, pipeline), label);
    }
}
