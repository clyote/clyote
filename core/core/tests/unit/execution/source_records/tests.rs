use serde_json::{Value, json};

use super::super::ExecutionPlan;
use super::super::compile::compile;
use super::super::tests::{async_documents, documents, parent_config, stream};

fn with_jobs(source: &Value, pipeline: &Value) -> Vec<String> {
    let plan: ExecutionPlan = compile(source, pipeline).expect("a plan");
    plan.streams_with_job_records()
        .into_iter()
        .map(|key| {
            let (_, name): (Value, String) = serde_json::from_str(key).expect("a stream key");
            name
        })
        .collect()
}

#[test]
fn a_stream_that_starts_a_job_keeps_a_record_and_one_that_reads_pages_does_not() {
    let (source, pipeline) = async_documents();
    assert_eq!(with_jobs(&source, &pipeline), ["exports"]);
    let (source, pipeline) = documents();
    assert!(with_jobs(&source, &pipeline).is_empty());
}

/// Only what the Pipeline selects, and what that reads, counts.
#[test]
fn a_job_stream_counts_when_it_is_selected_or_read_as_a_parent() {
    let (mut source, mut pipeline) = async_documents();
    let job = source["streams"][0].clone();
    let mut parent = parent_config("exports", "id", "export_id");
    parent["stream"] = job.clone();
    let mut child = stream("children");
    child["reader"]["partition_by"] = json!({"type": "ParentPartitions", "parent_links": [parent]});
    source["streams"] = json!([job, child, stream("items")]);
    let select = |pipeline: &mut Value, names: &[&str]| {
        pipeline["streams"] = names
            .iter()
            .map(|name| json!({"name": name, "sync_mode": "full_refresh"}))
            .collect();
    };
    select(&mut pipeline, &["items"]);
    assert!(with_jobs(&source, &pipeline).is_empty());
    select(&mut pipeline, &["items", "children"]);
    assert_eq!(with_jobs(&source, &pipeline), ["children"]);
    select(&mut pipeline, &["items", "children", "exports"]);
    assert_eq!(with_jobs(&source, &pipeline), ["children", "exports"]);
}

/// A full refresh always reads the first form of a switching stream; an incremental selection
/// reads either, as its cursor says.
#[test]
fn a_switching_stream_counts_by_the_forms_its_sync_mode_reads() {
    let (mut source, mut pipeline) = async_documents();
    let cursor = json!({
        "type": "DatetimeCursor", "cursor_field": "date",
        "datetime_format": "%Y-%m-%d", "start_datetime": "2026-09-01"
    });
    let mut job = source["streams"][0].clone();
    job["cursor_sync"] = cursor.clone();
    let mut pages = stream("exports");
    pages["cursor_sync"] = cursor;
    let switching = |full: &Value, incremental: &Value| {
        json!({
            "type": "StateSwitchStream", "name": "exports",
            "full_refresh_stream": full, "incremental_stream": incremental
        })
    };
    for (full, incremental, mode, expected) in [
        (&pages, &job, "full_refresh", false),
        (&pages, &job, "incremental", true),
        (&job, &pages, "full_refresh", true),
        (&job, &pages, "incremental", true),
    ] {
        source["streams"][0] = switching(full, incremental);
        pipeline["streams"][0]["sync_mode"] = json!(mode);
        assert_eq!(
            !with_jobs(&source, &pipeline).is_empty(),
            expected,
            "{mode}"
        );
    }
}
