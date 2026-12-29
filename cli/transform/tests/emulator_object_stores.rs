//! End-to-end `transform` stage tests against the three real object-store emulators (`floci-gcp`,
//! `floci` S3, and `floci-az`): each stage reads a local origin and writes its output table as
//! Parquet objects under the stage's own pipeline in the emulator bucket or container.

#[cfg(any(feature = "s3", feature = "azure"))]
#[path = "support/committed.rs"]
mod committed;
#[path = "support/local_origin.rs"]
mod local_origin;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
#[cfg(any(feature = "s3", feature = "azure"))]
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(any(feature = "s3", feature = "azure"))]
use arrow::array::{Int64Array, RecordBatch, StringArray};
#[cfg(any(feature = "s3", feature = "azure"))]
use arrow::datatypes::{DataType, Field, Schema};
#[cfg(any(feature = "s3", feature = "azure"))]
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};

/// Runs `command` and collects its output, killing it after three minutes so a hang fails the test
/// with a message instead of holding the shared build lock.
fn output_within(command: &mut std::process::Command) -> std::process::Output {
    use std::io::Read;
    let mut child = command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn child process");
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let out_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stdout.read_to_end(&mut buf);
        buf
    });
    let err_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf);
        buf
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll child process") {
            break status;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child process did not finish within three minutes");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    std::process::Output {
        status,
        stdout: out_reader.join().expect("stdout reader"),
        stderr: err_reader.join().expect("stderr reader"),
    }
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn run_stage(name: &str, destination: &str, environment: &[(&str, &str)]) -> Value {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "transform-emu-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&bundle);
    let dir: PathBuf = bundle.join("pipelines");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    let origin = dir.join("origin");
    local_origin::publish(
        &dir.join("origin-documents"),
        &origin,
        "origin-1",
        vec![
            json!({"reading_id": "a", "value": 1}),
            json!({"reading_id": "b", "value": 2}),
        ],
    );
    let pipeline = local_origin::write_stage(&dir, &origin, "reading-stage", destination);
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-transform"));
    command
        .args([
            "run",
            "--json",
            "--idempotency-key",
            "emu-objects-1",
            "--pipeline",
        ])
        .arg(&pipeline)
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .env_remove("CLYOTE_GCS_LOOPBACK_ENDPOINT")
        .env_remove("CLYOTE_TRANSFORM_LOG_LEVEL")
        .envs(environment.iter().copied())
        .current_dir(&dir)
        .stdin(Stdio::null());
    let output = output_within(&mut command);
    let result: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let _ = std::fs::remove_dir_all(&bundle);
    assert_eq!(output.status.code(), Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    result
}

fn assert_only_the_stage_table(keys: &[String]) {
    let data: Vec<&String> = keys
        .iter()
        .filter(|key| key.ends_with(".parquet"))
        .collect();
    assert!(!data.is_empty(), "no data object: {keys:?}");
    let table = "data/transformed/origin-view/reading_totals/";
    assert!(
        data.iter().any(|key| key.contains(table)),
        "no plain file of the stage's table: {data:?}"
    );
    assert!(
        data.iter()
            .all(|key| key.contains(table) || key.contains("reading-stage--reading_totals")),
        "a data object outside the stage's table: {data:?}"
    );
}

fn http_request(endpoint: &str, request: &str) -> String {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut socket = TcpStream::connect(authority).expect("connect emulator");
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(20)))
        .unwrap();
    socket.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).unwrap();
    answer
}

fn response_body(raw: &str) -> &str {
    raw.split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or(raw)
}

#[cfg(any(feature = "s3", feature = "azure"))]
fn http_put(endpoint: &str, head: &str, body: &[u8]) -> String {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut socket = TcpStream::connect(authority).expect("connect emulator");
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(20)))
        .unwrap();
    socket.write_all(head.as_bytes()).unwrap();
    socket.write_all(body).unwrap();
    let mut answer = Vec::new();
    socket.read_to_end(&mut answer).unwrap();
    String::from_utf8_lossy(&answer).into_owned()
}

/// A Parquet object of orders as an outside writer makes it: plain columns, no `_clyote_*` one.
#[cfg(any(feature = "s3", feature = "azure"))]
fn orders_parquet(rows: &[(i64, &str, i64)]) -> Vec<u8> {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("order_id", DataType::Int64, false),
            Field::new("customer", DataType::Utf8, true),
            Field::new("amount", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            )),
        ],
    )
    .expect("a batch of orders");
    let mut bytes = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).expect("a writer");
    writer.write(&batch).expect("write the batch");
    writer.close().expect("close the writer");
    bytes
}

/// One `clyote-transform run` of the bundle's pipeline: its JSON result. The run must exit 0.
#[cfg(any(feature = "s3", feature = "azure"))]
fn run_pipeline(
    pipeline: &Path,
    directory: &Path,
    key: &str,
    environment: &[(&str, &str)],
) -> Value {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-transform"));
    command
        .args(["run", "--json", "--idempotency-key", key, "--pipeline"])
        .arg(pipeline)
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .env_remove("CLYOTE_GCS_LOOPBACK_ENDPOINT")
        .env_remove("CLYOTE_TRANSFORM_LOG_LEVEL")
        .envs(environment.iter().copied())
        .current_dir(directory)
        .stdin(Stdio::null());
    let output = output_within(&mut command);
    let result: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{key}: {result} {stderr}");
    result
}

/// The rows of the stage's table after its newest run, which merges the rows it read into the table by
/// primary key. The stage's own run commits none: each table is written by a run of its own, of the
/// pipeline `<stage>--<table>`.
#[cfg(any(feature = "s3", feature = "azure"))]
fn table_records(destination: &Path) -> u64 {
    // A run record is read against the destination type it names, so this process needs the types too.
    clyote_transform_cli::command::register();
    let timeout = std::time::Duration::from_secs(5);
    let mut store = clyote_local::LocalObjectStore::open_existing(destination.to_owned())
        .expect("open the destination");
    let mut history = clyote_core::commit::HistoryReadContext::new(timeout, None);
    clyote_core::commit::list_recent_runs(
        &mut store,
        "files-stage--orders_doubled",
        clyote_core::commit::MAX_RECENT_RUNS,
        timeout,
        &mut history,
    )
    .expect("read the runs of the table")
    .expect("the table is known")
    .runs
    .first()
    .expect("the table has a run")
    .rows
}

/// The proof of a `files` source over an object store, whatever the store: a stream whose `path`
/// names `prefix` of the store reads the Parquet objects under it. `source_block` is the pipeline's
/// `source` settings (`config`, `secrets`) that open the store, and `put` writes one object of the
/// store under a key. The runs go through the shipped `clyote-transform`, into a local directory.
#[cfg(any(feature = "s3", feature = "azure"))]
fn assert_a_files_source_reads_a_prefix(
    name: &str,
    stream_path: &str,
    source_block: &str,
    environment: &[(&str, &str)],
    put: &dyn Fn(&str, &[u8]),
) {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "transform-files-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&bundle);
    let directory = bundle.join("pipelines");
    let manifest_directory = bundle.join("manifests").join("raw-orders");
    std::fs::create_dir_all(&directory).expect("create the pipelines directory");
    std::fs::create_dir_all(&manifest_directory).expect("create the manifest directory");
    std::fs::write(
        manifest_directory.join("manifest.yaml"),
        format!(
            "api_version: clyote/v1\nkind: files\nformat: parquet\nstreams:\n  - name: orders\n    path: {stream_path}\n    primary_key: [order_id]\n"
        ),
    )
    .expect("write the files document");
    std::fs::write(
        directory.join("orders_doubled.sql"),
        "SELECT order_id, amount * 2 AS doubled FROM orders",
    )
    .expect("write the SQL");
    let pipeline = directory.join("files-stage.yaml");
    std::fs::write(
        &pipeline,
        format!(
            "api_version: clyote/v1
kind: pipeline
id: files-stage
source:
  manifest: raw-orders
{source_block}destination:
  manifest: local
  config:
    path: {}
    format: parquet
streams:
  - name: orders
    sync_mode: incremental
transform:
  files-stage:
    inputs: [{{stream: orders}}]
    outputs:
      orders_doubled:
        sql: orders_doubled.sql
        primary_key: [order_id]
        schema:
          type: object
          required: [order_id]
          properties:
            order_id: {{type: integer}}
            doubled: {{type: integer}}
",
            bundle.join("out").display()
        ),
    )
    .expect("write the pipeline");
    let run = |key: &str| run_pipeline(&pipeline, &directory, key, environment);

    // Two objects, a marker that is not read, and an object of a sibling prefix that is not this one.
    put(
        "exports/orders/a.parquet",
        &orders_parquet(&[(1, "ana", 10), (2, "bo", 20)]),
    );
    put(
        "exports/orders/b.parquet",
        &orders_parquet(&[(3, "cy", 30)]),
    );
    put("exports/orders/_SUCCESS", b"");
    put(
        "exports/orders_old/z.parquet",
        &orders_parquet(&[(99, "zed", 990)]),
    );

    let first = run("files-1");
    assert_eq!(first["status"], "succeeded", "{first}");
    assert_ne!(first["idle"], true, "{first}");
    assert_eq!(table_records(&bundle.join("out")), 3, "{first}");

    // Nothing new: the cursor holds both objects, so the run is idle and reads nothing.
    let second = run("files-2");
    assert_eq!(second["idle"], true, "{second}");

    // A new object is the only one read.
    put(
        "exports/orders/c.parquet",
        &orders_parquet(&[(4, "di", 40), (5, "ed", 50)]),
    );
    let third = run("files-3");
    assert_eq!(third["status"], "succeeded", "{third}");
    assert_ne!(third["idle"], true, "{third}");
    assert_eq!(table_records(&bundle.join("out")), 5, "{third}");

    let fourth = run("files-4");
    assert_eq!(fourth["idle"], true, "{fourth}");
    assert_eq!(table_records(&bundle.join("out")), 5, "{fourth}");
    let _ = std::fs::remove_dir_all(&bundle);
}

#[cfg(any(feature = "s3", feature = "azure"))]
fn xml_tag_values(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else {
            break;
        };
        out.push(after[..end].to_owned());
        rest = &after[end + close.len()..];
    }
    out
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn gcs_emulator_stage_writes_its_table() {
    if std::env::var_os("CLYOTE_TEST_FLOCI_GCP").is_none() {
        return;
    }
    let endpoint = std::env::var("CLYOTE_FLOCI_GCP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let bucket = format!(
        "transform-gcs-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let body = format!(r#"{{"name":"{bucket}"}}"#);
    let create = http_request(
        &endpoint,
        &format!(
            "POST /storage/v1/b?project=test HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(create.starts_with("HTTP/1.1 200"), "{create}");

    run_stage(
        "gcs",
        &format!(
            "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\n"
        ),
        &[("CLYOTE_GCS_LOOPBACK_ENDPOINT", &endpoint)],
    );

    let listed = http_request(
        &endpoint,
        &format!(
            "GET /storage/v1/b/{bucket}/o HTTP/1.0\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(listed.starts_with("HTTP/1."), "{listed}");
    let json: Value = serde_json::from_str(response_body(&listed)).expect("parse GCS listing");
    let keys: Vec<String> = json["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["name"].as_str().map(str::to_owned))
        .collect();
    assert_only_the_stage_table(&keys);
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
fn s3_emulator_stage_writes_its_table() {
    if std::env::var("CLYOTE_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
        return;
    }
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let bucket = format!(
        "transform-s3-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_request(
        &endpoint,
        &format!(
            "PUT /{bucket} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(create.starts_with("HTTP/1.1 200"), "{create}");

    run_stage(
        "s3",
        &format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n"
        ),
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
    );

    let listed = http_request(
        &endpoint,
        &format!(
            "GET /{bucket}?list-type=2 HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(listed.starts_with("HTTP/1.1 200"), "{listed}");
    let keys = xml_tag_values(response_body(&listed), "Key");
    assert_only_the_stage_table(&keys);
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
fn azure_emulator_stage_writes_its_table() {
    let Ok(endpoint) = std::env::var("CLYOTE_TEST_FLOCI_AZ") else {
        return;
    };
    const KEY_ENV: &str = "CLYOTE_TEST_FLOCI_AZ_KEY";
    let key = std::env::var(KEY_ENV)
        .unwrap_or_else(|_| "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let container = format!(
        "transform-az-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_request(
        &endpoint,
        &format!(
            "PUT /devacct/{container}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(create.starts_with("HTTP/1.1 201"), "{create}");

    run_stage(
        "azure",
        &format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: devacct\n    container: {container}\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n"
        ),
        &[(KEY_ENV, &key)],
    );

    let listed = http_request(
        &endpoint,
        &format!(
            "GET /devacct/{container}?restype=container&comp=list HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(listed.starts_with("HTTP/1.1 200"), "{listed}");
    let keys = xml_tag_values(response_body(&listed), "Name");
    assert_only_the_stage_table(&keys);
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
fn s3_emulator_files_source_reads_a_prefix() {
    if std::env::var("CLYOTE_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
        return;
    }
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let bucket = format!(
        "files-s3-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_request(
        &endpoint,
        &format!(
            "PUT /{bucket} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(create.starts_with("HTTP/1.1 200"), "{create}");

    let put = |key: &str, body: &[u8]| {
        let answer = http_put(
            &endpoint,
            &format!(
                "PUT /{bucket}/{key} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            ),
            body,
        );
        assert!(answer.starts_with("HTTP/1.1 200"), "{key}: {answer}");
    };
    // The credentials are the AWS chain, from the environment; the settings of the endpoint are the
    // pipeline's, named as the S3 destination names them.
    assert_a_files_source_reads_a_prefix(
        "s3",
        &format!("s3://{bucket}/exports/orders/"),
        &format!(
            "  config:\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n"
        ),
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
        &put,
    );
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
fn azure_emulator_files_source_reads_a_prefix() {
    let Ok(endpoint) = std::env::var("CLYOTE_TEST_FLOCI_AZ") else {
        return;
    };
    const KEY_ENV: &str = "CLYOTE_TEST_FLOCI_AZ_KEY";
    let key = std::env::var(KEY_ENV)
        .unwrap_or_else(|_| "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let container = format!(
        "files-az-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_request(
        &endpoint,
        &format!(
            "PUT /devacct/{container}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(create.starts_with("HTTP/1.1 201"), "{create}");

    let put = |name: &str, body: &[u8]| {
        let answer = http_put(
            &endpoint,
            &format!(
                "PUT /devacct/{container}/{name} HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nx-ms-blob-type: BlockBlob\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            ),
            body,
        );
        assert!(answer.starts_with("HTTP/1.1 201"), "{name}: {answer}");
    };
    // The account key is the pipeline's source secret, a reference to the environment, as the
    // Azure Blob Storage destination takes it.
    assert_a_files_source_reads_a_prefix(
        "azure",
        &format!("az://{container}/exports/orders/"),
        &format!(
            "  config:\n    account: devacct\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n  secrets:\n    secret: env:{KEY_ENV}\n"
        ),
        &[(KEY_ENV, &key)],
        &put,
    );
}

/// `query` over what was loaded into an emulator's bucket or container.
#[cfg(any(feature = "s3", feature = "azure"))]
mod query_reads {
    use super::*;
    use crate::committed::{commit_rows, orders, projected, write_orders};

    /// A directory of its own for one test.
    pub(super) fn bundle(name: &str) -> PathBuf {
        let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "transform-query-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&bundle);
        std::fs::create_dir_all(&bundle).expect("create the test directory");
        bundle
    }

    /// `clyote-transform query` over `pipeline`: its exit code, its JSON and all it wrote.
    pub(super) fn query(
        pipeline: &Path,
        sql: &str,
        environment: &[(&str, &str)],
    ) -> (Option<i32>, Value, String) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-transform"));
        command
            .args(["query", "--json", "--sql", sql, "--pipeline"])
            .arg(pipeline)
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_GCS_LOOPBACK_ENDPOINT")
            .env_remove("AWS_ACCESS_KEY_ID")
            .env_remove("AWS_SECRET_ACCESS_KEY")
            .env_remove("AWS_SESSION_TOKEN")
            .envs(environment.iter().copied())
            .current_dir(pipeline.parent().expect("a directory"))
            .stdin(Stdio::null());
        let output = output_within(&mut command);
        let result = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        (output.status.code(), result, said)
    }

    const ORDERS_SQL: &str = "SELECT id, label FROM raw.orders ORDER BY id";

    /// Commits the orders where `destination` says, under the prefix in `output`, and reads them
    /// back: every row, in more than one object.
    pub(super) fn assert_the_loaded_rows_are_queried(
        name: &str,
        destination: &str,
        output: &str,
        environment: &[(&str, &str)],
        secret: Option<&str>,
    ) {
        let bundle = bundle(name);
        let pipeline = write_orders(&bundle, destination, output);
        commit_rows(&pipeline, name, &orders(), secret);

        let (code, result, said) = query(&pipeline, ORDERS_SQL, environment);

        assert_eq!(code, Some(0), "{name}: {said}");
        let records = result["records"].as_array().expect("records");
        assert_eq!(projected(records), projected(&orders()), "{name}: {result}");
        let (code, result, said) = query(
            &pipeline,
            "SELECT count(*) AS n FROM raw.orders",
            environment,
        );
        assert_eq!(code, Some(0), "{name}: {said}");
        assert_eq!(result["records"], json!([{"n": 5}]), "{name}");
        let _ = std::fs::remove_dir_all(&bundle);
    }

    /// A query of a destination that holds nothing is told that nothing was committed.
    pub(super) fn assert_an_empty_destination_has_no_rows(
        name: &str,
        destination: &str,
        environment: &[(&str, &str)],
    ) {
        let bundle = bundle(name);
        let pipeline = write_orders(&bundle, destination, "");

        let (code, _, said) = query(&pipeline, ORDERS_SQL, environment);

        assert_eq!(code, Some(2), "{name}: {said}");
        assert!(said.contains("CLY-QUERY-TABLE-NOT-COMMITTED"), "{said}");
        assert!(said.contains("has no committed rows"), "{said}");
        let _ = std::fs::remove_dir_all(&bundle);
    }

    /// A query whose credentials cannot be used is refused, and says none of them.
    pub(super) fn assert_bad_credentials_are_refused_unsaid(
        name: &str,
        destination: &str,
        environment: &[(&str, &str)],
        marker: &str,
    ) {
        let bundle = bundle(name);
        let pipeline = write_orders(&bundle, destination, "");

        let (code, result, said) = query(&pipeline, ORDERS_SQL, environment);

        assert!(matches!(code, Some(2 | 3)), "{name}: {code:?} {said}");
        assert!(result.get("records").is_none(), "{said}");
        assert!(!said.contains("has no committed rows"), "{said}");
        assert!(!said.contains(marker), "{said}");
        let _ = std::fs::remove_dir_all(&bundle);
    }

    /// The table a stage wrote, under `transformed`.
    pub(super) fn assert_the_stage_table_is_queried(
        name: &str,
        destination: &str,
        environment: &[(&str, &str)],
    ) {
        let bundle = bundle(name).join("pipelines");
        std::fs::create_dir_all(&bundle).expect("create the pipelines directory");
        let origin = bundle.join("origin");
        local_origin::publish(
            &bundle.join("origin-documents"),
            &origin,
            "origin-1",
            vec![
                json!({"reading_id": "a", "value": 1}),
                json!({"reading_id": "b", "value": 2}),
            ],
        );
        let pipeline = local_origin::write_stage(&bundle, &origin, "reading-stage", destination);
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-transform"));
        command
            .args([
                "run",
                "--json",
                "--idempotency-key",
                "query-1",
                "--pipeline",
            ])
            .arg(&pipeline)
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_GCS_LOOPBACK_ENDPOINT")
            .envs(environment.iter().copied())
            .current_dir(&bundle)
            .stdin(Stdio::null());
        let output = output_within(&mut command);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );

        let (code, result, said) = query(
            &pipeline,
            "SELECT reading_id, doubled FROM transformed.reading_totals ORDER BY reading_id",
            environment,
        );

        assert_eq!(code, Some(0), "{name}: {said}");
        assert_eq!(
            result["records"],
            json!([{"reading_id": "a", "doubled": 2}, {"reading_id": "b", "doubled": 4}]),
            "{name}"
        );
        let _ = std::fs::remove_dir_all(&bundle);
    }
}

/// A new bucket of the floci AWS emulator.
#[cfg(feature = "s3")]
fn s3_bucket(endpoint: &str, label: &str) -> String {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let bucket = format!(
        "{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_request(
        endpoint,
        &format!(
            "PUT /{bucket} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(create.starts_with("HTTP/1.1 200"), "{create}");
    bucket
}

#[cfg(feature = "s3")]
fn s3_keys(endpoint: &str, bucket: &str) -> Vec<String> {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let listed = http_request(
        endpoint,
        &format!(
            "GET /{bucket}?list-type=2 HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(listed.starts_with("HTTP/1.1 200"), "{listed}");
    xml_tag_values(response_body(&listed), "Key")
}

/// The keys an emulator takes: `dev/scripts/test-s3-emulator.sh` gives the test process the same
/// ones, with which it commits the rows.
#[cfg(feature = "s3")]
const S3_KEYS: [(&str, &str); 2] = [
    ("AWS_ACCESS_KEY_ID", "test"),
    ("AWS_SECRET_ACCESS_KEY", "test"),
];

#[cfg(feature = "s3")]
fn s3_endpoint() -> Option<String> {
    (std::env::var("CLYOTE_TEST_FLOCI_AWS").ok().as_deref() == Some("1")).then(|| {
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned())
    })
}

#[cfg(feature = "s3")]
fn s3_destination(endpoint: &str, bucket: &str, more: &str) -> String {
    format!(
        "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n{more}"
    )
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
fn s3_emulator_query_reads_what_was_loaded() {
    let Some(endpoint) = s3_endpoint() else {
        return;
    };
    // Under a prefix.
    let data = s3_bucket(&endpoint, "query-s3");
    query_reads::assert_the_loaded_rows_are_queried(
        "s3-prefix",
        &s3_destination(&endpoint, &data, ""),
        "  prefix: lake/\n",
        &S3_KEYS,
        None,
    );
    assert!(
        s3_keys(&endpoint, &data)
            .iter()
            .all(|key| key.starts_with("lake/")),
        "{:?}",
        s3_keys(&endpoint, &data)
    );
    // With the control records in another bucket.
    let data = s3_bucket(&endpoint, "query-s3-data");
    let records = s3_bucket(&endpoint, "query-s3-records");
    let control = format!(
        "    control:\n      type: s3\n      bucket: {records}\n      region: us-east-1\n      endpoint: {endpoint}\n      allow_insecure_loopback: true\n"
    );
    query_reads::assert_the_loaded_rows_are_queried(
        "s3-control",
        &s3_destination(&endpoint, &data, &control),
        "",
        &S3_KEYS,
        None,
    );
    assert!(!s3_keys(&endpoint, &records).is_empty());
    // The table of a stage.
    let data = s3_bucket(&endpoint, "query-s3-stage");
    query_reads::assert_the_stage_table_is_queried(
        "s3-stage",
        &s3_destination(&endpoint, &data, ""),
        &S3_KEYS,
    );
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
fn s3_emulator_query_of_nothing_or_without_keys_is_refused() {
    let Some(endpoint) = s3_endpoint() else {
        return;
    };
    let data = s3_bucket(&endpoint, "query-s3-empty");
    let destination = s3_destination(&endpoint, &data, "");
    query_reads::assert_an_empty_destination_has_no_rows("s3-empty", &destination, &S3_KEYS);
    assert!(s3_keys(&endpoint, &data).is_empty(), "a query wrote");
    // The emulator takes any key, so what is refused is a key that cannot sign: half of a pair.
    query_reads::assert_bad_credentials_are_refused_unsaid(
        "s3-no-key",
        &destination,
        &[
            ("AWS_ACCESS_KEY_ID", "AKIAUNSAIDMARKER"),
            ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials"),
            ("AWS_CONFIG_FILE", "/nonexistent/config"),
        ],
        "AKIAUNSAIDMARKER",
    );
}

/// A new container of the floci-az emulator.
#[cfg(feature = "azure")]
fn azure_container(endpoint: &str, label: &str) -> String {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let container = format!(
        "{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_request(
        endpoint,
        &format!(
            "PUT /devacct/{container}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(create.starts_with("HTTP/1.1 201"), "{create}");
    container
}

#[cfg(feature = "azure")]
fn azure_blobs(endpoint: &str, container: &str) -> Vec<String> {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let listed = http_request(
        endpoint,
        &format!(
            "GET /devacct/{container}?restype=container&comp=list HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(listed.starts_with("HTTP/1.1 200"), "{listed}");
    xml_tag_values(response_body(&listed), "Name")
}

#[cfg(feature = "azure")]
const AZURE_KEY_ENV: &str = "CLYOTE_TEST_FLOCI_AZ_KEY";

#[cfg(feature = "azure")]
fn azure_key() -> String {
    std::env::var(AZURE_KEY_ENV)
        .unwrap_or_else(|_| "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=".to_owned())
}

#[cfg(feature = "azure")]
fn azure_destination(endpoint: &str, container: &str, more: &str, secrets: &str) -> String {
    format!(
        "destination:\n  manifest: azure_blob\n  config:\n    account: devacct\n    container: {container}\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n{more}  secrets:\n    secret: env:{AZURE_KEY_ENV}\n{secrets}"
    )
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
fn azure_emulator_query_reads_what_was_loaded() {
    let Ok(endpoint) = std::env::var("CLYOTE_TEST_FLOCI_AZ") else {
        return;
    };
    let key = azure_key();
    let environment = [(AZURE_KEY_ENV, key.as_str())];
    // Under a prefix.
    let data = azure_container(&endpoint, "query-az");
    query_reads::assert_the_loaded_rows_are_queried(
        "az-prefix",
        &azure_destination(&endpoint, &data, "", ""),
        "  prefix: lake/\n",
        &environment,
        Some(&key),
    );
    assert!(
        azure_blobs(&endpoint, &data)
            .iter()
            .all(|blob| blob.starts_with("lake/")),
        "{:?}",
        azure_blobs(&endpoint, &data)
    );
    // With the control records in another container.
    let data = azure_container(&endpoint, "query-az-data");
    let records = azure_container(&endpoint, "query-az-records");
    let control = format!(
        "    control:\n      type: azure_blob\n      account: devacct\n      container: {records}\n      endpoint: {endpoint}\n      allow_insecure_loopback: true\n      auth: shared_key\n"
    );
    query_reads::assert_the_loaded_rows_are_queried(
        "az-control",
        &azure_destination(
            &endpoint,
            &data,
            &control,
            &format!("    control_secret: env:{AZURE_KEY_ENV}\n"),
        ),
        "",
        &environment,
        Some(&key),
    );
    assert!(!azure_blobs(&endpoint, &records).is_empty());
    // The table of a stage.
    let data = azure_container(&endpoint, "query-az-stage");
    query_reads::assert_the_stage_table_is_queried(
        "az-stage",
        &azure_destination(&endpoint, &data, "", ""),
        &environment,
    );
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
fn azure_emulator_query_of_nothing_or_with_a_bad_key_is_refused() {
    let Ok(endpoint) = std::env::var("CLYOTE_TEST_FLOCI_AZ") else {
        return;
    };
    let key = azure_key();
    let data = azure_container(&endpoint, "query-az-empty");
    let destination = azure_destination(&endpoint, &data, "", "");
    query_reads::assert_an_empty_destination_has_no_rows(
        "az-empty",
        &destination,
        &[(AZURE_KEY_ENV, key.as_str())],
    );
    assert!(azure_blobs(&endpoint, &data).is_empty(), "a query wrote");
    // The emulator takes any account key, so what is refused is one that is no key at all.
    query_reads::assert_bad_credentials_are_refused_unsaid(
        "az-bad-key",
        &destination,
        &[(AZURE_KEY_ENV, "unsaid marker, not base64!")],
        "unsaid marker",
    );
}
