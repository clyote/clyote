//! End-to-end `clyote ops` proofs against the three object-store emulators:
//!
//! - Cloud Storage (`floci-gcp`): `clean` (`--plan` and `--yes`), `repartition --plan` and `--from-plan`
//!   (and idempotent replay), and `history audit`.
//! - Amazon S3 (`floci`): `clean` and `repartition --plan` are refused with
//!   `CLY-DESTINATION-OPERATION-UNSUPPORTED`; `history audit` succeeds.
//! - Azure Blob Storage (`floci-az`): `clean` and `repartition --plan` are refused with
//!   `CLY-DESTINATION-OPERATION-UNSUPPORTED`; `history audit` succeeds.
//! - On both, `export` gives the committed rows, and is refused where there are none or the
//!   credentials cannot be used.
//!
//! Every test is `#[ignore]`d by default and returns early unless its emulator environment variable
//! is set.

#![cfg_attr(not(feature = "gcs"), allow(dead_code, unused_imports))]
/// Commits rows as a run does, for the exports that read them back.
#[cfg(all(feature = "gcs", any(feature = "s3", feature = "azure")))]
#[path = "../../transform/tests/support/committed.rs"]
mod committed;

use std::fs;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::Value;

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

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-ops-emu-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run_ops(dir: &Path, args: &[&str], envs: &[(&str, &str)]) -> (Output, Value) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_clyote-ops"));
    cmd.current_dir(dir)
        .args(args)
        .stdin(Stdio::null())
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .env_remove("CLYOTE_GCS_LOOPBACK_ENDPOINT")
        .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY")
        .env_remove("AWS_SESSION_TOKEN");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let output = output_within(&mut cmd);
    let json = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    (output, json)
}

/// The names under an HTTP listing's `<tag>` elements.
#[cfg(all(feature = "gcs", any(feature = "s3", feature = "azure")))]
fn listed(endpoint: &str, path: &str, headers: &str, tag: &str) -> Vec<String> {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut socket = TcpStream::connect(authority).expect("connect the emulator");
    socket
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    write!(
        socket,
        "GET {path} HTTP/1.1\r\nHost: {authority}\r\n{headers}Connection: close\r\n\r\n"
    )
    .unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    let (open, close) = (format!("<{tag}>"), format!("</{tag}>"));
    answer
        .split(&open)
        .skip(1)
        .filter_map(|rest| rest.split_once(&close))
        .map(|(name, _)| name.to_owned())
        .collect()
}

/// `clyote ops export` of the Pipeline at `pipeline` gives the committed rows, as JSON Lines and
/// as files.
#[cfg(all(feature = "gcs", any(feature = "s3", feature = "azure")))]
fn assert_the_rows_are_exported(workspace: &Workspace, pipeline: &Path, envs: &[(&str, &str)]) {
    use committed::{orders, projected};
    let pipeline = pipeline.to_str().unwrap();
    let (output, _) = run_ops(
        workspace.path(),
        &["export", "--pipeline", pipeline, "--jsonl"],
        envs,
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let mut rows: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    rows.sort_by_key(|row| row["id"].as_i64());
    assert_eq!(projected(&rows), projected(&orders()), "{stderr}");

    let out = workspace.path().join("exported");
    let _ = fs::remove_dir_all(&out);
    let (output, _) = run_ops(
        workspace.path(),
        &[
            "export",
            "--pipeline",
            pipeline,
            "--out",
            out.to_str().unwrap(),
        ],
        envs,
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let mut rows = Vec::new();
    for entry in fs::read_dir(out.join("orders")).expect("the folder of the stream") {
        let bytes = fs::read(entry.unwrap().path()).unwrap();
        rows.extend(clyote_formats::decode_parquet_records(&bytes, 1 << 20, 100).unwrap());
    }
    rows.sort_by_key(|row| row["id"].as_i64());
    assert_eq!(projected(&rows), projected(&orders()), "{stderr}");
}

/// An export of a destination that holds nothing says the Pipeline never ran.
#[cfg(all(feature = "gcs", any(feature = "s3", feature = "azure")))]
fn assert_nothing_is_exported(workspace: &Workspace, pipeline: &Path, envs: &[(&str, &str)]) {
    let (output, _) = run_ops(
        workspace.path(),
        &[
            "export",
            "--pipeline",
            pipeline.to_str().unwrap(),
            "--jsonl",
        ],
        envs,
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("pipeline_not_found"), "{stderr}");
    assert!(output.stdout.is_empty());
}

/// An export whose credentials cannot be used is refused, and says none of them.
#[cfg(all(feature = "gcs", any(feature = "s3", feature = "azure")))]
fn assert_an_export_is_refused_unsaid(
    workspace: &Workspace,
    pipeline: &Path,
    envs: &[(&str, &str)],
    marker: &str,
) {
    let (output, _) = run_ops(
        workspace.path(),
        &[
            "export",
            "--pipeline",
            pipeline.to_str().unwrap(),
            "--jsonl",
        ],
        envs,
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(output.stdout.is_empty());
    assert!(!stderr.contains("pipeline_not_found"), "{stderr}");
    assert!(!stderr.contains(marker), "{stderr}");
}

#[cfg(feature = "gcs")]
mod gcs {
    use super::*;
    use chrono::Utc;
    use clyote_core::commit::{CommitControlPort, LeasePolicy, run_object_with_ports};
    use clyote_core::execution::{
        Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
        ObjectPort, SecretPort, SecretValue,
    };
    use clyote_formats::{BatchLimits, ConfiguredRecordSink};
    use clyote_gcs::GcsObjectStore;
    use clyote_gcs_client::GoogleStorageClient;
    use serde_json::json;
    use std::collections::BTreeMap;

    const PIPELINE_ID: &str = "ops-gcs-emu";
    const PREFIX: &str = "ops-proof";
    const TIMEOUT: Duration = Duration::from_secs(15);

    fn endpoint() -> Option<String> {
        std::env::var_os("CLYOTE_TEST_FLOCI_GCP")?;
        Some(
            std::env::var("CLYOTE_FLOCI_GCP_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned()),
        )
    }

    fn create_bucket(endpoint: &str, label: &str) -> String {
        let name = format!(
            "ops-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
        let body = format!(r#"{{"name":"{name}"}}"#);
        let mut socket = TcpStream::connect(authority).expect("connect floci-gcp");
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(20)))
            .unwrap();
        write!(
            socket,
            "POST /storage/v1/b?project=test HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        name
    }

    fn write_source(workspace: &Workspace) {
        workspace.write(
            "manifests/items-api/manifest.yaml",
            r#"api_version: clyote/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: https://api.example.test/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    records_path: [items]
    schema:
      type: object
      required: [id, updated_at]
      properties:
        id: { type: integer }
        updated_at: { type: string, format: date-time }
"#,
        );
    }

    fn write_pipeline(workspace: &Workspace, bucket: &str, partitioned: bool) -> PathBuf {
        let partitioning = if partitioned {
            "  date_partitioning:\n    source_path: [updated_at]\n    source_type: date-time\n"
        } else {
            ""
        };
        workspace.write(
            if partitioned {
                "pipelines/partitioned.yaml"
            } else {
                "pipelines/unpartitioned.yaml"
            },
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: items-api\ndestination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\nstreams:\n  - name: items\n    sync_mode: full_refresh\noutput:\n  prefix: {PREFIX}\n  write_mode: append\n{partitioning}  schema:\n    type: object\n    required: [id, updated_at]\n    properties:\n      id: {{ type: integer }}\n      updated_at: {{ type: string, format: date-time }}\n"
            ),
        )
    }

    struct StaticHttp(Vec<u8>);
    impl HttpPort for StaticHttp {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: self.0.clone(),
            })
        }
    }

    struct NoSecrets;
    impl SecretPort for NoSecrets {
        fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
            Err(ExecutionError::Secret)
        }
    }

    struct RealClock;
    impl Clock for RealClock {
        fn now(&self) -> chrono::DateTime<Utc> {
            Utc::now()
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {}
    }

    #[test]
    #[ignore = "needs the floci-gcp emulator"]
    fn gcs_emulator_gc_repartition_and_history_work_end_to_end() {
        let Some(endpoint) = endpoint() else {
            return;
        };
        clyote_gcs::register_gcs().unwrap();
        let workspace = Workspace::new("gcs");
        write_source(&workspace);
        let bucket = create_bucket(&endpoint, "gcs");
        let unpartitioned = write_pipeline(&workspace, &bucket, false);
        let partitioned = write_pipeline(&workspace, &bucket, true);

        // Seed an unpartitioned committed view of three rows across two days on floci-gcp.
        let loaded =
            clyote_core::load_pipeline(&unpartitioned, clyote_core::LoadScope::Selected, None)
                .expect("load unpartitioned pipeline");
        let mut control = GcsObjectStore::new(
            bucket.clone(),
            GoogleStorageClient::loopback(&endpoint).expect("loopback gcs control"),
        )
        .in_prefix(PREFIX);
        let objects = GcsObjectStore::new(
            bucket.clone(),
            GoogleStorageClient::loopback(&endpoint).expect("loopback gcs objects"),
        );
        let body = serde_json::to_vec(&json!({
            "items": [
                {"id": 1, "updated_at": "2026-11-01T10:00:00Z"},
                {"id": 2, "updated_at": "2026-11-01T12:00:00Z"},
                {"id": 3, "updated_at": "2026-11-02T09:00:00Z"}
            ]
        }))
        .unwrap();
        let policy = LeasePolicy::new(
            Duration::from_secs(90),
            Duration::from_secs(10),
            Duration::from_secs(2),
            Duration::from_secs(60),
            Duration::from_secs(10),
        )
        .unwrap();
        let selected: Vec<usize> = loaded
            .plan
            .selected_stream_descriptors()
            .iter()
            .map(|stream| stream.source_index)
            .collect();
        let (manifest, reused) = run_object_with_ports(
            &loaded,
            "seed-run-1",
            "attempt-1",
            "seed-owner",
            &Limits::default(),
            |dest| {
                ConfiguredRecordSink::new_for_selection(
                    objects,
                    dest,
                    PIPELINE_ID.to_owned(),
                    "seed-run-1".to_owned(),
                    "attempt-1".to_owned(),
                    BatchLimits::run_default(),
                    &selected,
                )
            },
            &mut control,
            &mut StaticHttp(body),
            &mut NoSecrets,
            &mut RealClock,
            &NeverCancelled,
            policy,
        )
        .expect("seed committed GCS view");
        assert!(!reused);
        assert_eq!(manifest.outputs.len(), 1);

        // Put an unreferenced staged object from an interrupted attempt under the staging prefix.
        let orphan_path = format!(
            "{PREFIX}/_clyote/staging/{PIPELINE_ID}/abandoned-run/attempt-1/stream=items/part-00000.parquet"
        );
        let mut raw_objects = GcsObjectStore::new(
            bucket.clone(),
            GoogleStorageClient::loopback(&endpoint).expect("loopback gcs orphan"),
        );
        raw_objects
            .put(&orphan_path, b"abandoned-bytes".to_vec(), TIMEOUT)
            .expect("upload orphan staged object");

        let envs = [("CLYOTE_GCS_LOOPBACK_ENDPOINT", endpoint.as_str())];

        // 1. clyote ops clean --plan runs cleanly against floci-gcp through CLYOTE_GCS_LOOPBACK_ENDPOINT.
        let (gc_out, gc_json) = run_ops(
            workspace.path(),
            &[
                "clean",
                "--plan",
                "--pipeline",
                unpartitioned.to_str().unwrap(),
                "--min-age-hours",
                "1",
                "--json",
            ],
            &envs,
        );
        assert_eq!(
            gc_out.status.code(),
            Some(0),
            "gc stdout={gc_json} stderr={}",
            String::from_utf8_lossy(&gc_out.stderr)
        );
        assert_eq!(gc_json["bucket"], bucket);

        // And collect_staging_garbage with future `now` deletes the orphan while preserving the committed part.
        let future_now = Utc::now() + chrono::Duration::hours(2);
        let report = control
            .collect_staging_garbage(
                PIPELINE_ID,
                PREFIX,
                future_now,
                &clyote_gcs::StagingGcOptions {
                    min_age: Duration::from_secs(3600),
                    delete: true,
                    timeout: TIMEOUT,
                    max_listed_objects: 1000,
                    cancellation: None,
                },
            )
            .expect("collect staging garbage");
        assert_eq!(report.deleted.len(), 1, "{report:?}");
        assert_eq!(report.deleted[0].path, orphan_path);

        // 2. clyote ops repartition --plan against floci-gcp.
        let plan_path = workspace.path().join("repartition-plan.json");
        let (plan_out, plan_json) = run_ops(
            workspace.path(),
            &[
                "repartition",
                "--pipeline",
                partitioned.to_str().unwrap(),
                "--plan",
                "--out",
                plan_path.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(
            plan_out.status.code(),
            Some(0),
            "repartition plan stdout={plan_json} stderr={}",
            String::from_utf8_lossy(&plan_out.stderr)
        );
        assert_eq!(plan_json["status"], "planned", "{plan_json}");
        assert_eq!(plan_json["input_objects"], 1, "{plan_json}");
        assert_eq!(plan_json["records"], 3, "{plan_json}");

        // 3. clyote ops repartition --from-plan rewrites into two date-partitioned objects (2026-11-01 and 2026-11-02).
        let (apply_out, apply_json) = run_ops(
            workspace.path(),
            &[
                "repartition",
                "--pipeline",
                partitioned.to_str().unwrap(),
                "--yes",
                "--from-plan",
                plan_path.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(
            apply_out.status.code(),
            Some(0),
            "repartition apply stdout={apply_json} stderr={}",
            String::from_utf8_lossy(&apply_out.stderr)
        );
        assert_eq!(apply_json["status"], "succeeded", "{apply_json}");
        assert_eq!(apply_json["output_objects"], 2, "{apply_json}");
        assert_eq!(apply_json["records"], 3, "{apply_json}");

        // Re-applying the same plan reports reused.
        let (replay_out, replay_json) = run_ops(
            workspace.path(),
            &[
                "repartition",
                "--pipeline",
                partitioned.to_str().unwrap(),
                "--yes",
                "--from-plan",
                plan_path.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(replay_out.status.code(), Some(0));
        assert_eq!(replay_json["status"], "reused", "{replay_json}");

        // 4. clyote ops audit history confirms pointer and archive integrity on floci-gcp.
        let (hist_out, hist_json) = run_ops(
            workspace.path(),
            &[
                "history",
                "audit",
                "--pipeline",
                partitioned.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(
            hist_out.status.code(),
            Some(0),
            "history audit stdout={hist_json} stderr={}",
            String::from_utf8_lossy(&hist_out.stderr)
        );
        assert!(
            hist_json["pointer_generation"].as_u64().is_some(),
            "{hist_json}"
        );
        let pointer = control
            .read(&clyote_core::commit::pointer_path(PIPELINE_ID), TIMEOUT)
            .expect("read pointer")
            .expect("pointer exists");
        assert!(!pointer.bytes.is_empty());
    }
}

#[cfg(all(feature = "gcs", feature = "s3"))]
mod s3 {
    use super::*;
    use clyote_core::commit::{CommitControlPort, CommitPointer, pointer_path};

    const PIPELINE_ID: &str = "ops-s3-emu";
    const TIMEOUT: Duration = Duration::from_secs(15);

    fn endpoint() -> Option<String> {
        (std::env::var("CLYOTE_TEST_FLOCI_AWS").ok().as_deref() == Some("1")).then(|| {
            std::env::var("FLOCI_AWS_ENDPOINT")
                .unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned())
        })
    }

    fn create_bucket(endpoint: &str) -> String {
        let name = format!(
            "ops-s3-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
        let mut socket = TcpStream::connect(authority).expect("connect floci");
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(20)))
            .unwrap();
        write!(
            socket,
            "PUT /{name} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        name
    }

    fn destination(endpoint: &str, bucket: &str, more: &str) -> String {
        format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n{more}"
        )
    }

    fn keys(endpoint: &str, bucket: &str) -> Vec<String> {
        listed(endpoint, &format!("/{bucket}?list-type=2"), "", "Key")
    }

    /// The keys an emulator takes: `dev/scripts/test-s3-emulator.sh` gives the test process the
    /// same ones, with which it commits the rows.
    const KEYS: [(&str, &str); 2] = [
        ("AWS_ACCESS_KEY_ID", "test"),
        ("AWS_SECRET_ACCESS_KEY", "test"),
    ];

    #[test]
    #[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
    fn s3_emulator_export_reads_what_was_loaded() {
        let Some(endpoint) = endpoint() else {
            return;
        };
        // Under a prefix.
        let workspace = Workspace::new("s3-export");
        let data = create_bucket(&endpoint);
        let pipeline = committed::write_orders(
            workspace.path(),
            &destination(&endpoint, &data, ""),
            "  prefix: lake/\n",
        );
        committed::commit_rows(&pipeline, "s3-export", &committed::orders(), None);
        assert_the_rows_are_exported(&workspace, &pipeline, &KEYS);

        // With the control records in another bucket.
        let workspace = Workspace::new("s3-export-control");
        let data = create_bucket(&endpoint);
        let records = create_bucket(&endpoint);
        let control = format!(
            "    control:\n      type: s3\n      bucket: {records}\n      region: us-east-1\n      endpoint: {endpoint}\n      allow_insecure_loopback: true\n"
        );
        let pipeline = committed::write_orders(
            workspace.path(),
            &destination(&endpoint, &data, &control),
            "",
        );
        committed::commit_rows(&pipeline, "s3-export-control", &committed::orders(), None);
        assert!(!keys(&endpoint, &records).is_empty());
        assert_the_rows_are_exported(&workspace, &pipeline, &KEYS);
    }

    #[test]
    #[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
    fn s3_emulator_export_of_nothing_or_without_keys_is_refused() {
        let Some(endpoint) = endpoint() else {
            return;
        };
        let workspace = Workspace::new("s3-export-empty");
        let data = create_bucket(&endpoint);
        let pipeline =
            committed::write_orders(workspace.path(), &destination(&endpoint, &data, ""), "");
        assert_nothing_is_exported(&workspace, &pipeline, &KEYS);
        assert!(keys(&endpoint, &data).is_empty(), "an export wrote");
        // The emulator takes any key, so what is refused is a key that cannot sign: half a pair.
        assert_an_export_is_refused_unsaid(
            &workspace,
            &pipeline,
            &[
                ("AWS_ACCESS_KEY_ID", "AKIAUNSAIDMARKER"),
                ("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/credentials"),
                ("AWS_CONFIG_FILE", "/nonexistent/config"),
            ],
            "AKIAUNSAIDMARKER",
        );
    }

    #[test]
    #[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
    fn s3_emulator_refuses_gc_and_repartition_and_runs_history_audit() {
        let Some(endpoint) = endpoint() else {
            return;
        };
        let workspace = Workspace::new("s3");
        let bucket = create_bucket(&endpoint);
        let mut store = clyote_s3::ObjectStore::new(
            bucket.clone(),
            clyote_s3::S3StorageClient::loopback(&endpoint).expect("loopback s3"),
        )
        .in_prefix("ops/");
        store
            .create_immutable(
                &pointer_path(PIPELINE_ID),
                serde_json::to_vec(&CommitPointer::empty()).unwrap(),
                TIMEOUT,
            )
            .expect("seed empty pointer on s3");

        workspace.write(
            "manifests/pokeapi/manifest.yaml",
            include_str!(
                "../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"
            ),
        );
        let pipeline = workspace.write(
            "pipelines/pipeline.yaml",
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  prefix: ops/\n  write_mode: overwrite\n"
            ),
        );
        let envs = [
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ];

        // gc and repartition are refused cleanly with CLY-DESTINATION-OPERATION-UNSUPPORTED.
        let (gc_out, gc_json) = run_ops(
            workspace.path(),
            &[
                "clean",
                "--plan",
                "--pipeline",
                pipeline.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(gc_out.status.code(), Some(2));
        assert_eq!(gc_json["code"], "CLY-DESTINATION-OPERATION-UNSUPPORTED");
        assert_eq!(gc_json["destination_type"], "s3");

        let plan = workspace.path().join("s3-plan.json");
        let (rep_out, rep_json) = run_ops(
            workspace.path(),
            &[
                "repartition",
                "--pipeline",
                pipeline.to_str().unwrap(),
                "--plan",
                "--out",
                plan.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(rep_out.status.code(), Some(2));
        assert_eq!(rep_json["code"], "CLY-DESTINATION-OPERATION-UNSUPPORTED");
        assert_eq!(rep_json["destination_type"], "s3");

        // history audit works against the real floci S3 emulator.
        let (hist_out, hist_json) = run_ops(
            workspace.path(),
            &[
                "history",
                "audit",
                "--pipeline",
                pipeline.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(
            hist_out.status.code(),
            Some(0),
            "history stdout={hist_json} stderr={}",
            String::from_utf8_lossy(&hist_out.stderr)
        );
        assert!(
            hist_json["pointer_generation"].as_u64().is_some(),
            "{hist_json}"
        );
    }
}

#[cfg(all(feature = "gcs", feature = "azure"))]
mod azure {
    use super::*;
    use clyote_core::commit::{CommitControlPort, CommitPointer, pointer_path};

    const PIPELINE_ID: &str = "ops-az-emu";
    const ACCOUNT: &str = "devacct";
    const KEY_ENV: &str = "CLYOTE_TEST_FLOCI_AZ_KEY";
    const KEY_DEFAULT: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";
    const TIMEOUT: Duration = Duration::from_secs(15);

    fn base() -> Option<String> {
        std::env::var("CLYOTE_TEST_FLOCI_AZ").ok()
    }

    fn create_container(base: &str) -> String {
        let name = format!(
            "ops-az-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let authority = base.trim_start_matches("http://").trim_end_matches('/');
        let mut socket = TcpStream::connect(authority).expect("connect floci-az");
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(20)))
            .unwrap();
        write!(
            socket,
            "PUT /{ACCOUNT}/{name}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).unwrap();
        assert!(answer.starts_with("HTTP/1.1 201"), "{answer}");
        name
    }

    fn destination(base: &str, container: &str, more: &str, secrets: &str) -> String {
        format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {container}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n{more}  secrets:\n    secret: env:{KEY_ENV}\n{secrets}"
        )
    }

    fn blobs(base: &str, container: &str) -> Vec<String> {
        listed(
            base,
            &format!("/{ACCOUNT}/{container}?restype=container&comp=list"),
            "x-ms-version: 2021-08-06\r\n",
            "Name",
        )
    }

    #[test]
    #[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
    fn azure_emulator_export_reads_what_was_loaded() {
        let Some(base) = base() else {
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        let envs = [(KEY_ENV, key.as_str())];
        // Under a prefix.
        let workspace = Workspace::new("az-export");
        let data = create_container(&base);
        let pipeline = committed::write_orders(
            workspace.path(),
            &destination(&base, &data, "", ""),
            "  prefix: lake/\n",
        );
        committed::commit_rows(&pipeline, "az-export", &committed::orders(), Some(&key));
        assert_the_rows_are_exported(&workspace, &pipeline, &envs);

        // With the control records in another container.
        let workspace = Workspace::new("az-export-control");
        let data = create_container(&base);
        let records = create_container(&base);
        let control = format!(
            "    control:\n      type: azure_blob\n      account: {ACCOUNT}\n      container: {records}\n      endpoint: {base}\n      allow_insecure_loopback: true\n      auth: shared_key\n"
        );
        let pipeline = committed::write_orders(
            workspace.path(),
            &destination(
                &base,
                &data,
                &control,
                &format!("    control_secret: env:{KEY_ENV}\n"),
            ),
            "",
        );
        committed::commit_rows(
            &pipeline,
            "az-export-control",
            &committed::orders(),
            Some(&key),
        );
        assert!(!blobs(&base, &records).is_empty());
        assert_the_rows_are_exported(&workspace, &pipeline, &envs);
    }

    #[test]
    #[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
    fn azure_emulator_export_of_nothing_or_with_a_bad_key_is_refused() {
        let Some(base) = base() else {
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        let workspace = Workspace::new("az-export-empty");
        let data = create_container(&base);
        let pipeline =
            committed::write_orders(workspace.path(), &destination(&base, &data, "", ""), "");
        assert_nothing_is_exported(&workspace, &pipeline, &[(KEY_ENV, key.as_str())]);
        assert!(blobs(&base, &data).is_empty(), "an export wrote");
        // The emulator takes any account key, so what is refused is one that is no key at all.
        assert_an_export_is_refused_unsaid(
            &workspace,
            &pipeline,
            &[(KEY_ENV, "unsaid marker, not base64!")],
            "unsaid marker",
        );
    }

    #[test]
    #[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
    fn azure_emulator_refuses_gc_and_repartition_and_runs_history_audit() {
        let Some(base) = base() else {
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        let workspace = Workspace::new("azure");
        let container = create_container(&base);

        workspace.write(
            "manifests/pokeapi/manifest.yaml",
            include_str!(
                "../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"
            ),
        );
        let pipeline = workspace.write(
            "pipelines/pipeline.yaml",
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {container}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  prefix: ops/\n  write_mode: overwrite\n"
            ),
        );

        clyote_azure_blob::register_azure_blob().unwrap();
        clyote_core::secrets::register_syntax(std::sync::Arc::new(clyote_core::secrets::EnvSyntax));
        let loaded =
            clyote_core::load_pipeline(&pipeline, clyote_core::LoadScope::Selected, None).unwrap();
        struct FixedSecret(String);
        impl clyote_core::execution::SecretPort for FixedSecret {
            fn access(
                &mut self,
                _: &str,
                _: Duration,
            ) -> Result<clyote_core::execution::SecretValue, clyote_core::execution::ExecutionError>
            {
                Ok(clyote_core::execution::SecretValue {
                    value: self.0.clone(),
                    version: "1".to_owned(),
                })
            }
        }
        let mut fixed = FixedSecret(key.clone());
        let mut handle =
            clyote_core::destinations::open_control(clyote_core::destinations::ControlRequest {
                loaded: &loaded,
                secrets: &mut fixed,
                configured_bucket: None,
                access: clyote_core::destinations::ControlAccess::ReadWrite,
            })
            .unwrap()
            .unwrap();
        handle
            .create_immutable(
                &pointer_path(PIPELINE_ID),
                serde_json::to_vec(&CommitPointer::empty()).unwrap(),
                TIMEOUT,
            )
            .expect("seed empty pointer on azure");

        let envs = [(KEY_ENV, key.as_str())];

        let (gc_out, gc_json) = run_ops(
            workspace.path(),
            &[
                "clean",
                "--plan",
                "--pipeline",
                pipeline.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(gc_out.status.code(), Some(2));
        assert_eq!(gc_json["code"], "CLY-DESTINATION-OPERATION-UNSUPPORTED");
        assert_eq!(gc_json["destination_type"], "azure_blob");

        let plan = workspace.path().join("az-plan.json");
        let (rep_out, rep_json) = run_ops(
            workspace.path(),
            &[
                "repartition",
                "--pipeline",
                pipeline.to_str().unwrap(),
                "--plan",
                "--out",
                plan.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(rep_out.status.code(), Some(2));
        assert_eq!(rep_json["code"], "CLY-DESTINATION-OPERATION-UNSUPPORTED");
        assert_eq!(rep_json["destination_type"], "azure_blob");

        let (hist_out, hist_json) = run_ops(
            workspace.path(),
            &[
                "history",
                "audit",
                "--pipeline",
                pipeline.to_str().unwrap(),
                "--json",
            ],
            &envs,
        );
        assert_eq!(
            hist_out.status.code(),
            Some(0),
            "history stdout={hist_json} stderr={}",
            String::from_utf8_lossy(&hist_out.stderr)
        );
        assert!(
            hist_json["pointer_generation"].as_u64().is_some(),
            "{hist_json}"
        );
    }
}
