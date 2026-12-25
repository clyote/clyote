//! A stage over a date partitioned origin whose records are changed on the way in: the identity
//! of such a view binds how its records were made around the document of its columns, and the
//! stage reads it all the same.

#[path = "support/local_origin.rs"]
mod local_origin;

use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use clyote_core::commit::{self, CommitControlPort, ObjectRef, ViewCursor};
use clyote_core::execution::DestinationFormat;
use clyote_local::LocalObjectStore;
use serde_json::{Value, json};

/// Publishes three readings of two days with `transformations`, runs one stage over them with
/// `sql` and returns the rows of its table, ordered by `reading_id`.
fn stage_rows(name: &str, transformations: Value, sql: &str) -> Vec<Value> {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-dated-{name}"));
    let _ = std::fs::remove_dir_all(&bundle);
    let dir = bundle.join("pipelines");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    let origin = dir.join("origin");
    local_origin::publish_partitioned(
        &dir.join("origin-documents"),
        &origin,
        "origin-1",
        vec![
            json!({"reading_id": "a", "value": 1, "seen_at": "2026-01-08T10:00:00Z"}),
            json!({"reading_id": "b", "value": 2, "seen_at": "2026-01-09T10:00:00Z"}),
            json!({"reading_id": "c", "value": 3, "seen_at": "2026-01-09T11:00:00Z"}),
        ],
        transformations,
    );
    let derived = dir.join("derived");
    let pipeline = local_origin::write_stage(
        &dir,
        &origin,
        "reading-stage",
        &format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            derived.display()
        ),
    );
    std::fs::write(dir.join("reading_totals.sql"), sql).expect("write the SQL");
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-transform"))
        .args([
            "run",
            "--json",
            "--idempotency-key",
            "dated-1",
            "--pipeline",
        ])
        .arg(&pipeline)
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .env_remove("CLYOTE_TRANSFORM_LOG_LEVEL")
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run clyote transform");
    let result: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    table_rows(&derived, "reading-stage--reading_totals", "reading_totals")
}

fn table_rows(root: &Path, pipeline: &str, stream: &str) -> Vec<Value> {
    const TIMEOUT: Duration = Duration::from_secs(5);
    let mut store = LocalObjectStore::open_existing(root.to_owned()).expect("open the store");
    let mut rows = Vec::new();
    commit::read_view_increment(
        &mut store,
        pipeline,
        &commit::stream_key(None, stream),
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = commit::read_schema_document(store, pipeline, &identity.schema, TIMEOUT)
                .map_err(|error| format!("{error:?}"))?
                .ok_or("no schema document")?;
            for object in batch {
                let bytes = store
                    .read_output(object, 1 << 20, TIMEOUT)
                    .map_err(|error| format!("{error:?}"))?;
                rows.extend(
                    clyote_formats::decode_committed_records(
                        DestinationFormat::Parquet,
                        &bytes,
                        &schema,
                        identity,
                        1 << 20,
                        1_000,
                        64 << 20,
                    )
                    .map_err(|error| format!("{error:?}"))?,
                );
            }
            Ok::<(), String>(())
        },
        |error| format!("{error:?}"),
    )
    .expect("read the view");
    rows.sort_by_key(|row| row["reading_id"].to_string());
    rows
}

fn totals(rows: &[Value]) -> Vec<(&str, i64)> {
    rows.iter()
        .map(|row| {
            (
                row["reading_id"].as_str().expect("a reading id"),
                row["doubled"].as_i64().expect("a total"),
            )
        })
        .collect()
}

#[test]
fn a_stage_reads_a_date_partitioned_stream_with_added_fields() {
    let rows = stage_rows(
        "added",
        json!({"add_fields": {"label": "{{ record['reading_id'] }}"}}),
        // Every row passes only if the added field was read.
        "SELECT reading_id, value * 2 AS doubled FROM readings WHERE label = reading_id",
    );
    assert_eq!(totals(&rows), [("a", 2), ("b", 4), ("c", 6)], "{rows:?}");
}

#[test]
fn a_stage_reads_a_date_partitioned_stream_with_a_record_filter() {
    let rows = stage_rows(
        "filtered",
        json!({"filter": "{{ record['reading_id'] != 'a' }}"}),
        "SELECT reading_id, value * 2 AS doubled FROM readings",
    );
    assert_eq!(totals(&rows), [("b", 4), ("c", 6)], "{rows:?}");
}
