//! `query` over a sample: the child reads it by the document it was written with, and says that
//! the rows are a sample.
#[path = "support/local_origin.rs"]
mod local_origin;

use std::path::Path;
use std::process::{Command, Output, Stdio};

use chrono::Utc;
use clyote_runtime::samples::{self, Key, PipelineFile, Place, Record, StreamCount};
use serde_json::{Value, json};

#[test]
fn a_query_reads_a_sample_and_says_that_it_is_one() {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join("transform-sample-query");
    let _ = std::fs::remove_dir_all(&bundle);
    let documents = bundle.join("pipelines/origin");
    std::fs::create_dir_all(&documents).expect("create the test directory");
    let pipeline = documents.join("pipeline.json");
    let place = Place {
        root: bundle.join(".clyote/samples"),
        keep_days: 7,
    };
    let writing = samples::begin(&place, &Key::Pipeline(pipeline.clone())).expect("a sample");
    local_origin::publish(
        &documents,
        &writing.store(),
        "sample-1",
        vec![
            json!({"reading_id": "a", "value": 1}),
            json!({"reading_id": "b", "value": 2}),
        ],
    );
    let derived = std::fs::read(&pipeline).expect("the Pipeline of the sample");
    writing
        .write_documents(&pipeline, &derived, &[])
        .expect("its documents");
    let folder = writing.folder().to_path_buf();
    let record = Record {
        read_at: Utc::now(),
        pages: 1,
        streams: vec![StreamCount {
            name: local_origin::STREAM.to_owned(),
            rows: 2,
            complete: false,
        }],
        pipeline: Some(PipelineFile::of(&pipeline, &derived)),
        ..Record::default()
    };
    writing
        .finish(record.clone())
        .expect("the sample is in use");
    // The file itself now leads to a place that holds nothing.
    let edited = String::from_utf8(derived)
        .expect("a text document")
        .replace(
            &format!("{}\"", folder.display()),
            &format!("{}/elsewhere\"", folder.display()),
        );
    std::fs::write(&pipeline, edited).expect("edit the Pipeline");

    let query = |sample: Option<&Path>| -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-transform"));
        command
            .args([
                "query",
                "--sql",
                "SELECT reading_id FROM readings ORDER BY reading_id",
                "--pipeline",
            ])
            .arg(&pipeline);
        if let Some(folder) = sample {
            command.arg("--sample-folder").arg(folder);
        }
        command
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_TRANSFORM_LOG_LEVEL")
            .current_dir(&bundle)
            .stdin(Stdio::null())
            .output()
            .expect("run clyote query")
    };

    let output = query(Some(&folder));
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let result: Value = serde_json::from_slice(&output.stdout).expect("one JSON object");
    assert_eq!(result["rows"], 2);
    assert_eq!(
        result["records"],
        json!([{"reading_id": "a"}, {"reading_id": "b"}])
    );
    let mut expected = record.to_json();
    expected["pipeline_changed"] = json!(true);
    assert_eq!(result["sample"], expected);

    // Without the option the command reads what the file says, as before.
    let loaded = query(None);
    assert_eq!(loaded.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&loaded.stderr).contains("CLY-QUERY-TABLE-NOT-COMMITTED"),
        "{}",
        String::from_utf8_lossy(&loaded.stderr)
    );
}

/// The stages of `run --sample` run while the sample is being made: they read its derived
/// Pipeline and write into it, not where the file says.
#[test]
fn a_stage_of_a_sample_being_made_writes_into_the_sample() {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join("transform-sample-stage");
    let _ = std::fs::remove_dir_all(&bundle);
    let dir = bundle.join("pipelines");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    let origin = dir.join("origin");
    local_origin::publish(
        &dir.join("origin-documents"),
        &origin,
        "origin-1",
        vec![json!({"reading_id": "a", "value": 1})],
    );
    let place = Place {
        root: bundle.join(".clyote/samples"),
        keep_days: 7,
    };
    let key = Key::Pipeline(dir.join("reading-stage.yaml"));
    let writing = samples::begin(&place, &key).expect("a sample");
    let destination = |path: &Path| {
        format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            path.display()
        )
    };
    let elsewhere = bundle.join("elsewhere");
    let pipeline = local_origin::write_stage(
        &dir,
        &origin,
        "reading-stage",
        &destination(&writing.store()),
    );
    let derived = std::fs::read(&pipeline).expect("the Pipeline of the sample");
    local_origin::write_stage(&dir, &origin, "reading-stage", &destination(&elsewhere));
    writing
        .write_documents(&pipeline, &derived, &[])
        .expect("its documents");
    let folder = writing.folder().to_path_buf();
    let command = |arguments: &[&str]| -> Value {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-transform"))
            .args(arguments)
            .arg("--pipeline")
            .arg(&pipeline)
            .arg("--sample-folder")
            .arg(&folder)
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_TRANSFORM_LOG_LEVEL")
            .current_dir(&dir)
            .stdin(Stdio::null())
            .output()
            .expect("run clyote transform");
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).expect("one JSON object")
    };

    command(&["run", "--json", "--idempotency-key", "sample-1"]);
    assert!(!elsewhere.exists());
    writing
        .finish(Record {
            read_at: Utc::now(),
            pages: 1,
            ..Record::default()
        })
        .expect("the sample is in use");
    let result = command(&["query", "--sql", "SELECT doubled FROM reading_totals"]);
    assert_eq!(result["records"], json!([{"doubled": 2}]));
}
