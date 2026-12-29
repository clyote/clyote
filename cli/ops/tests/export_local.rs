#![cfg(feature = "local")]
//! End-to-end tests for `clyote export` against a real local object store.
//!
//! Each fixture commits through `clyote_core::commit::run_object_with_ports` and
//! `clyote_formats::ConfiguredRecordSink`, so the store holds real commit pointers,
//! schema documents, and Parquet, Avro, CSV or ORC parts.

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::{DateTime, Utc};
use clyote_core::commit::{
    CommitControlPort, LeasePolicy, TerminalStatus, parse_pointer_object, pointer_path,
    run_object_with_ports,
};
use clyote_core::execution::{
    Clock, DestinationFormat, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits,
    NeverCancelled, ObjectPort, SecretPort, SecretValue,
};
use clyote_formats::{BatchLimits, ConfiguredRecordSink};
use clyote_local::LocalObjectStore;
use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BYTES: usize = 4 * 1024 * 1024;
const PIPELINE_ID: &str = "sample-local";
static NEXT: AtomicUsize = AtomicUsize::new(0);

const MANIFEST_YAML: &str = r#"api_version: clyote/v1
kind: manifest
id: sample-api
version: 0.1.0
base_url: https://example.invalid/
auth:
  type: none
streams:
  - name: alpha
    path: alpha
    method: GET
    records_path: [items]
    pagination:
      type: none
    schema:
      type: object
      properties:
        id: {type: integer}
        label: {type: string}
        active: {type: boolean}
      required: [id, label, active]
  - name: beta
    path: beta
    method: GET
    records_path: [items]
    pagination:
      type: none
    schema:
      type: object
      properties:
        id: {type: integer}
        label: {type: string}
      required: [id, label]
"#;

struct Fixture {
    dir: PathBuf,
    format: DestinationFormat,
}

impl Fixture {
    fn new(name: &str, format: DestinationFormat, streams: &[&str]) -> Self {
        let dir = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "clyote-ops-export-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let format_name = match format {
            DestinationFormat::Parquet => "parquet",
            DestinationFormat::Avro => "avro",
            DestinationFormat::Csv => "csv",
            DestinationFormat::Orc => "orc",
            DestinationFormat::Jsonl => "jsonl",
        };
        let fixture = Self { dir, format };
        fixture.write("manifests/sample-source/manifest.yaml", MANIFEST_YAML);
        let mut pipeline = format!(
            "api_version: clyote/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: sample-source\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: {format_name}\nstreams:\n",
            fixture.store_dir().display()
        );
        for stream in streams {
            pipeline.push_str(&format!(
                "  - name: {stream}\n    sync_mode: full_refresh\n"
            ));
        }
        pipeline.push_str("output:\n  write_mode: overwrite\n");
        fixture.write("pipelines/pipeline.yaml", &pipeline);
        fixture
    }

    fn write(&self, name: &str, contents: &str) {
        let path = self.dir.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }

    fn pipeline_path(&self) -> PathBuf {
        self.dir.join("pipelines/pipeline.yaml")
    }

    fn store_dir(&self) -> PathBuf {
        self.dir.join("store")
    }

    fn out_dir(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    fn commit(&self, run_id: &str, replies: Vec<Value>, part_records: usize) {
        clyote_local::register_local().unwrap();
        let loaded =
            clyote_core::load_pipeline(&self.pipeline_path(), clyote_core::LoadScope::All, None)
                .unwrap_or_else(|failure| panic!("load pipeline: {failure:?}"));
        let mut store = LocalObjectStore::new(self.store_dir()).unwrap();
        let output = store.clone();
        let mut http = FakeHttp {
            replies: replies.into(),
        };
        let mut clock = FixedClock(
            DateTime::parse_from_rfc3339("2026-05-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        );
        let (manifest, reused) = run_object_with_ports(
            &loaded,
            run_id,
            "attempt-1",
            "test-worker",
            &Limits {
                requests: 16,
                pages: 16,
                records: 100,
                response_bytes: MAX_BYTES,
                total_bytes: MAX_BYTES,
                retries: 0,
                ..Limits::default()
            },
            |destination| {
                ConfiguredRecordSink::new(
                    output,
                    destination,
                    loaded.pipeline_id.clone(),
                    run_id.to_owned(),
                    "attempt-1".to_owned(),
                    BatchLimits {
                        records: part_records,
                        bytes: MAX_BYTES,
                        upload_timeout: TIMEOUT,
                    },
                )
            },
            &mut store,
            &mut http,
            &mut NoSecrets,
            &mut clock,
            &NeverCancelled,
            LeasePolicy::new(
                Duration::from_secs(30),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(300),
                Duration::from_secs(10),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(!reused);
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
    }

    fn export(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
            .arg("export")
            .arg("--pipeline")
            .arg(self.pipeline_path())
            .args(args)
            .output()
            .expect("run clyote export")
    }

    /// Decode one exported part. An ORC part carries no Clyote metadata, so its reader takes the
    /// format schema the runtime compiles for the stream, control columns included. Parquet and
    /// Avro parts carry their own.
    fn decode_file(&self, path: &Path, schema: &Value) -> Vec<Value> {
        let bytes = fs::read(path).unwrap();
        match self.format {
            DestinationFormat::Parquet => {
                clyote_formats::decode_parquet_records(&bytes, MAX_BYTES, 1_000).unwrap()
            }
            DestinationFormat::Avro => {
                clyote_formats::decode_avro_records(&bytes, MAX_BYTES, 1_000).unwrap()
            }
            DestinationFormat::Orc => {
                let mapper = clyote_core::mapping::Mapper::compile_with_metadata(schema, "orc");
                let format_schema = mapper.unwrap().format_schema().clone();
                clyote_formats::decode_orc_records(&bytes, &format_schema, MAX_BYTES, 1_000)
                    .unwrap()
            }
            DestinationFormat::Jsonl => {
                let mapper = clyote_core::mapping::Mapper::compile_with_metadata(schema, "jsonl");
                let format_schema = mapper.unwrap().format_schema().clone();
                clyote_formats::decode_jsonl_records(&bytes, &format_schema, MAX_BYTES, 1_000)
                    .unwrap()
            }
            DestinationFormat::Csv => {
                unreachable!("CSV parts are checked as text, not decoded here")
            }
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct FakeHttp {
    replies: VecDeque<Value>,
}

impl HttpPort for FakeHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let reply = self.replies.pop_front().expect("unexpected HTTP request");
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&reply).unwrap(),
        })
    }
}

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        panic!("unexpected secret lookup")
    }
}

struct FixedClock(DateTime<Utc>);

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        self.0
    }

    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }

    fn sleep(&mut self, _: Duration) {
        panic!("unexpected sleep")
    }
}

/// Snapshot of every file path and its bytes in a directory tree.
fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let mut entries: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(base, &path, out);
            } else {
                let rel = path.strip_prefix(base).unwrap().to_path_buf();
                out.insert(rel, fs::read(&path).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn project_alpha(rows: &[Value]) -> Vec<(i64, String, bool)> {
    rows.iter()
        .map(|row| {
            (
                row["id"].as_i64().unwrap(),
                row["label"].as_str().unwrap().to_owned(),
                row["active"].as_bool().unwrap(),
            )
        })
        .collect()
}

/// The schema of stream `alpha` in `MANIFEST_YAML`.
fn alpha_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "label": {"type": "string"}, "active": {"type": "boolean"}},
        "required": ["id", "label", "active"]
    })
}

/// The schema of stream `beta` in `MANIFEST_YAML`.
fn beta_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"id": {"type": "integer"}, "label": {"type": "string"}},
        "required": ["id", "label"]
    })
}

fn project_beta(rows: &[Value]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|row| {
            (
                row["id"].as_i64().unwrap(),
                row["label"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

#[test]
fn exports_committed_records_for_every_format_without_mutating_store() {
    for (label, format, ext) in [
        ("parquet", DestinationFormat::Parquet, "parquet"),
        ("avro", DestinationFormat::Avro, "avro"),
        ("csv", DestinationFormat::Csv, "csv"),
        ("orc", DestinationFormat::Orc, "orc"),
        ("jsonl", DestinationFormat::Jsonl, "jsonl"),
    ] {
        let fixture = Fixture::new(label, format, &["alpha", "beta"]);
        fixture.commit(
            "run-1",
            vec![
                json!({"items": [
                    {"id": 1, "label": "one", "active": true},
                    {"id": 2, "label": "two", "active": false},
                    {"id": 3, "label": "three", "active": true},
                ]}),
                json!({"items": [
                    {"id": 10, "label": "ten"},
                    {"id": 20, "label": "twenty"},
                ]}),
            ],
            2,
        );

        // Add an unreferenced staging object; export must ignore it.
        let mut store = LocalObjectStore::new(fixture.store_dir()).unwrap();
        store
            .put(
                &format!("staging/{PIPELINE_ID}/uncommitted/a/part-00000000.{ext}"),
                b"not-committed".to_vec(),
                TIMEOUT,
            )
            .unwrap();

        let before = snapshot_tree(&fixture.store_dir());

        // 1. Export to directory (plain text summary).
        let out_text = fixture.out_dir("out-text");
        let output = fixture.export(&["--out", out_text.to_str().unwrap()]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{label}: stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty(), "{label}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(stdout.contains("alpha"), "{label}: {stdout}");
        assert!(stdout.contains("beta"), "{label}: {stdout}");
        assert!(stdout.contains("2 stream(s)"), "{label}: {stdout}");
        assert!(stdout.contains("3 part(s)"), "{label}: {stdout}");
        assert!(stdout.contains("5 record(s)"), "{label}: {stdout}");

        // Check files per stream. Parquet and Avro parts decode as plain files; a CSV part is text.
        let alpha_part_0 = out_text.join(format!("alpha/part-00000000.{ext}"));
        let alpha_part_1 = out_text.join(format!("alpha/part-00000001.{ext}"));
        let beta_part_0 = out_text.join(format!("beta/part-00000000.{ext}"));
        assert!(alpha_part_0.is_file(), "{label}");
        assert!(alpha_part_1.is_file(), "{label}");
        assert!(beta_part_0.is_file(), "{label}");

        if fixture.format == DestinationFormat::Csv {
            // A header naming the control columns and the declared ones, then the two records of the part.
            let text = fs::read_to_string(&alpha_part_0).unwrap();
            let header: Vec<&str> = text.lines().next().unwrap().split(',').collect();
            assert!(
                ["_clyote_raw_id", "id", "label", "active"]
                    .iter()
                    .all(|column| header.contains(column)),
                "{label}: {header:?}"
            );
            assert_eq!(header.last(), Some(&"_clyote_record_json"), "{label}");
            assert_eq!(text.lines().count(), 3, "{label}: a header and two records");
        } else {
            let mut exported_alpha = fixture.decode_file(&alpha_part_0, &alpha_schema());
            exported_alpha.extend(fixture.decode_file(&alpha_part_1, &alpha_schema()));
            assert_eq!(
                project_alpha(&exported_alpha),
                vec![
                    (1, "one".into(), true),
                    (2, "two".into(), false),
                    (3, "three".into(), true),
                ],
                "{label}"
            );
            let exported_beta = fixture.decode_file(&beta_part_0, &beta_schema());
            assert_eq!(
                project_beta(&exported_beta),
                vec![(10, "ten".into()), (20, "twenty".into())],
                "{label}"
            );
        }

        // 2. Export to directory with --json summary.
        let out_json = fixture.out_dir("out-json");
        let json_output = fixture.export(&["--out", out_json.to_str().unwrap(), "--json"]);
        assert_eq!(json_output.status.code(), Some(0), "{label}");
        assert!(json_output.stderr.is_empty(), "{label}");
        let report: Value = serde_json::from_slice(&json_output.stdout).unwrap();
        assert_eq!(report["totals"]["streams"], 2);
        assert_eq!(report["totals"]["parts"], 3);
        assert_eq!(report["totals"]["records"], 5);
        assert!(report["totals"]["bytes"].as_u64().unwrap() > 0);

        // 3. Export as JSONL (all streams, stable order).
        let jsonl_output = fixture.export(&["--jsonl"]);
        assert_eq!(
            jsonl_output.status.code(),
            Some(0),
            "{label}: stderr={}",
            String::from_utf8_lossy(&jsonl_output.stderr)
        );
        assert!(jsonl_output.stderr.is_empty(), "{label}");
        let lines: Vec<Value> = String::from_utf8(jsonl_output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(lines.len(), 5, "{label}");
        assert_eq!(
            project_alpha(&lines[..3]),
            vec![
                (1, "one".into(), true),
                (2, "two".into(), false),
                (3, "three".into(), true),
            ]
        );
        assert_eq!(
            project_beta(&lines[3..]),
            vec![(10, "ten".into()), (20, "twenty".into())]
        );

        // 4. Filter to one stream by label and by raw stream key.
        for selector in ["beta", r#"[null,"beta"]"#] {
            let filtered = fixture.export(&["--stream", selector, "--jsonl"]);
            assert_eq!(filtered.status.code(), Some(0), "{label} {selector}");
            assert!(filtered.stderr.is_empty(), "{label} {selector}");
            let filtered_rows: Vec<Value> = String::from_utf8(filtered.stdout)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(
                project_beta(&filtered_rows),
                vec![(10, "ten".into()), (20, "twenty".into())],
                "{label} {selector}"
            );
        }

        // Verify the local store was not modified in any way.
        let after = snapshot_tree(&fixture.store_dir());
        assert_eq!(before, after, "{label}: export must not modify the store");
    }
}

#[test]
fn jsonl_max_records_returns_exact_count_in_stable_order() {
    let fixture = Fixture::new("max-records", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [
            {"id": 1, "label": "r1", "active": true},
            {"id": 2, "label": "r2", "active": false},
            {"id": 3, "label": "r3", "active": true},
            {"id": 4, "label": "r4", "active": false},
            {"id": 5, "label": "r5", "active": true},
        ]})],
        3,
    );

    for limit in [1usize, 3, 4] {
        let output = fixture.export(&["--jsonl", "--max-records", &limit.to_string()]);
        assert_eq!(
            output.status.code(),
            Some(0),
            "limit={limit}, stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
        // Rows that are not printed are counted on standard error, with how to get them.
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).trim(),
            format!(
                "Printed {limit} of 5 rows. For all of them, add --limit 5, or write the files with --out DIR."
            )
        );
        let rows: Vec<Value> = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(rows.len(), limit);
        let ids: Vec<i64> = rows.iter().map(|r| r["id"].as_i64().unwrap()).collect();
        let expected: Vec<i64> = (1..=limit as i64).collect();
        assert_eq!(ids, expected);
    }

    let program = fixture.export(&["--jsonl", "--json", "--max-records", "2"]);
    let notice: Value = serde_json::from_slice(&program.stderr).unwrap();
    assert_eq!(
        (&notice["printed"], &notice["total"]),
        (&json!(2), &json!(5))
    );
    let all = fixture.export(&["--jsonl", "--max-records", "5"]);
    assert!(all.stderr.is_empty());

    let zero = fixture.export(&["--jsonl", "--max-records", "0"]);
    assert_eq!(zero.status.code(), Some(64));
    assert!(zero.stdout.is_empty());
}

/// `clyote export --jsonl | head`: the reader takes a few lines and closes the pipe. The export ends
/// quietly with exit code 0, and the store is as it was.
#[test]
fn a_reader_that_closes_the_pipe_ends_the_export_quietly() {
    let fixture = Fixture::new("closed-pipe", DestinationFormat::Jsonl, &["alpha"]);
    // Far more than a pipe holds, so the export is still writing when the reader leaves.
    let items: Vec<Value> = (1..=100)
        .map(|id| json!({"id": id, "label": "x".repeat(4096), "active": true}))
        .collect();
    fixture.commit("run-1", vec![json!({ "items": items })], 100);
    let before = snapshot_tree(&fixture.store_dir());

    let mut child = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
        .arg("export")
        .arg("--pipeline")
        .arg(fixture.pipeline_path())
        .args(["--jsonl", "--max-records", "100"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run clyote export");
    let mut reader = child.stdout.take().unwrap();
    reader.read_exact(&mut [0; 16]).unwrap();
    drop(reader);
    let output = child.wait_with_output().unwrap();

    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    assert_eq!(snapshot_tree(&fixture.store_dir()), before);
}

/// A table of one stream shows what fits a screen without `--max-records`, and says what was
/// left.
#[test]
fn a_table_of_one_stream_shows_ten_rows() {
    let fixture = Fixture::new("table-default", DestinationFormat::Parquet, &["alpha"]);
    let items: Vec<Value> = (1..=12)
        .map(|id| json!({"id": id, "label": "r", "active": true}))
        .collect();
    fixture.commit("run-1", vec![json!({ "items": items })], 100);
    let table = fixture.export(&["--table"]);
    assert_eq!(table.status.code(), Some(0), "{table:?}");
    assert_eq!(
        String::from_utf8_lossy(&table.stderr).trim(),
        "Printed 10 of 12 rows. For the full records, use --jsonl; for all of them, add --limit 12, or write the files with --out DIR."
    );
}

/// `--max-records` is shared by the streams in JSON Lines, and each stream's own in the table, so
/// no stream goes unseen without being named.
#[test]
fn a_row_limit_leaves_no_stream_out_unsaid() {
    let fixture = Fixture::new(
        "stream-limit",
        DestinationFormat::Parquet,
        &["alpha", "beta"],
    );
    fixture.commit(
        "run-1",
        vec![
            json!({"items": [
                {"id": 1, "label": "one", "active": true},
                {"id": 2, "label": "two", "active": false},
                {"id": 3, "label": "three", "active": true},
            ]}),
            json!({"items": [
                {"id": 10, "label": "ten"},
                {"id": 20, "label": "twenty"},
            ]}),
        ],
        2,
    );
    let said = |output: &Output| String::from_utf8_lossy(&output.stderr).trim().to_owned();

    let lines = fixture.export(&["--jsonl", "--max-records", "2"]);
    assert_eq!(lines.status.code(), Some(0), "{}", said(&lines));
    assert_eq!(String::from_utf8_lossy(&lines.stdout).lines().count(), 2);
    assert_eq!(
        said(&lines),
        "Printed 2 of 5 rows. For all of them, add --limit 5, or write the files with --out DIR. Not reached: beta."
    );

    let table = fixture.export(&["--table", "--max-records", "1"]);
    assert_eq!(table.status.code(), Some(0), "{}", said(&table));
    let shown = String::from_utf8_lossy(&table.stdout);
    let counts: Vec<&str> = shown
        .lines()
        .filter(|line| line.starts_with("Stream ") || line.ends_with(" rows."))
        .collect();
    assert_eq!(
        counts,
        [
            "Stream alpha:",
            "1 of 3 rows.",
            "Stream beta:",
            "1 of 2 rows."
        ],
        "{shown}"
    );
    assert_eq!(
        said(&table),
        "Printed 2 of 5 rows. For the full records, use --jsonl; for all of them, add --limit 3, or write the files with --out DIR."
    );
}

/// The tables of a stage are pipelines of their own, `<stage>--<table>`, which `--stage` reads.
#[test]
fn a_stage_exports_the_tables_it_wrote() {
    let fixture = Fixture::new("stage", DestinationFormat::Parquet, &["alpha"]);
    let path = fixture.pipeline_path();
    let pipeline = fs::read_to_string(&path).unwrap();
    // What a run of the stage leaves: the rows of table `alpha` under `tidy--alpha`.
    fixture.write(
        "pipelines/pipeline.yaml",
        &pipeline.replace(&format!("id: {PIPELINE_ID}"), "id: tidy--alpha"),
    );
    fixture.commit(
        "run-1",
        vec![json!({"items": [{"id": 1, "label": "a", "active": true}]})],
        100,
    );
    fixture.write(
        "pipelines/pipeline.yaml",
        &format!(
            "{pipeline}transform:\n  tidy:\n    inputs: [{{stream: alpha}}]\n    outputs:\n      alpha:\n        sql: sql/alpha.sql\n        primary_key: [id]\n        schema: {{type: object, required: [id], properties: {{id: {{type: integer}}}}}}\n"
        ),
    );

    let output = fixture.export(&["--stage", "tidy", "--jsonl"]);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let rows: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(project_alpha(&rows), [(1, "a".to_owned(), true)]);

    let other = fixture.export(&["--stage", "tidy", "--stream", "gamma", "--jsonl"]);
    let stderr = String::from_utf8_lossy(&other.stderr);
    assert_eq!(other.status.code(), Some(64), "{stderr}");
    assert!(stderr.contains("Stage tidy writes: alpha."), "{stderr}");

    // The part names the same tables, whole or one of them, said either way.
    for words in [
        ["--tables", "transformed"],
        ["--tables", "transformed.alpha"],
        ["--stream", "transformed"],
    ] {
        let part = fixture.export(&[words[0], words[1], "--jsonl"]);
        let stderr = String::from_utf8_lossy(&part.stderr);
        assert_eq!(part.status.code(), Some(0), "{words:?}: {stderr}");
        assert_eq!(part.stdout, output.stdout, "{words:?}");
    }
    for (words, said) in [
        (
            "transform",
            "`transform` is a step; its tables are in `transformed`: clyote export pipeline ",
        ),
        ("enriched", "This Pipeline has no `enriched` table."),
        (
            "enriched.alpha",
            "it is `transformed.alpha`: clyote export pipeline ",
        ),
    ] {
        let part = fixture.export(&["--tables", words, "--jsonl"]);
        let stderr = String::from_utf8_lossy(&part.stderr);
        assert_eq!(part.status.code(), Some(64), "{words}: {stderr}");
        assert!(stderr.contains(said), "{words}: {stderr}");
    }
}

#[test]
fn an_export_of_the_pipeline_alone_says_which_tables_it_left_out() {
    let fixture = Fixture::new("left-out", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [{"id": 1, "label": "a", "active": true}]})],
        100,
    );
    let pipeline = fs::read_to_string(fixture.pipeline_path()).unwrap();
    fixture.write(
        "pipelines/pipeline.yaml",
        &format!(
            "{pipeline}transform:\n  tidy:\n    inputs: [{{stream: alpha}}]\n    outputs:\n      tidy_alpha:\n        sql: sql/alpha.sql\n        primary_key: [id]\n        schema: {{type: object, required: [id], properties: {{id: {{type: integer}}}}}}\n"
        ),
    );

    let rows = fixture.export(&["--jsonl"]);
    let stderr = String::from_utf8_lossy(&rows.stderr);
    assert_eq!(rows.status.code(), Some(0), "{stderr}");
    assert_eq!(String::from_utf8_lossy(&rows.stdout).lines().count(), 1);
    assert!(
        stderr
            .contains("Not exported: transformed.tidy_alpha. Add it with clyote export pipeline ")
            && stderr.contains(".transformed --jsonl"),
        "{stderr}"
    );

    let out = fixture.out_dir("left-out-files");
    let files = fixture.export(&["--out", out.to_str().unwrap()]);
    let stdout = String::from_utf8_lossy(&files.stdout);
    assert_eq!(files.status.code(), Some(0), "{stdout}");
    let last = stdout.lines().last().unwrap_or_default();
    assert!(
        last.starts_with("Not exported: transformed.tidy_alpha."),
        "{stdout}"
    );
}

#[test]
fn a_stage_that_has_not_run_is_told_to_run() {
    let fixture = Fixture::new("stage-not-run", DestinationFormat::Parquet, &["alpha"]);
    let pipeline = fs::read_to_string(fixture.pipeline_path()).unwrap();
    fixture.write(
        "pipelines/pipeline.yaml",
        &format!(
            "{pipeline}transform:\n  tidy:\n    inputs: [{{stream: alpha}}]\n    outputs:\n      alpha:\n        sql: sql/alpha.sql\n        primary_key: [id]\n        schema: {{type: object, required: [id], properties: {{id: {{type: integer}}}}}}\n"
        ),
    );
    // Before anything ran, and after the store exists with no commit of the stage.
    for _ in 0..2 {
        let output = fixture.export(&["--stage", "tidy", "--jsonl"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("Stage tidy has not run"), "{stderr}");
        assert!(
            stderr.contains(&format!("run pipeline {PIPELINE_ID}.tidy`")),
            "{stderr}"
        );
        assert!(!stderr.contains("Check the pipeline ID"), "{stderr}");
        LocalObjectStore::new(fixture.store_dir()).unwrap();
    }
}

#[test]
fn unknown_stream_exits_with_usage_code_and_lists_existing_streams() {
    let fixture = Fixture::new(
        "unknown-stream",
        DestinationFormat::Parquet,
        &["alpha", "beta"],
    );
    fixture.commit(
        "run-1",
        vec![
            json!({"items": [{"id": 1, "label": "one", "active": true}]}),
            json!({"items": [{"id": 2, "label": "two"}]}),
        ],
        10,
    );

    let out_dir = fixture.out_dir("unused-out");
    for args in [
        vec!["--stream", "gamma", "--jsonl"],
        vec!["--stream", "gamma", "--out", out_dir.to_str().unwrap()],
    ] {
        let output = fixture.export(&args);
        assert_eq!(output.status.code(), Some(64), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("gamma"), "{stderr}");
        assert!(stderr.contains("alpha"), "{stderr}");
        assert!(stderr.contains("beta"), "{stderr}");
    }
    assert!(!out_dir.exists());
}

#[test]
fn store_with_no_commit_reports_documented_condition() {
    let fixture = Fixture::new("no-commit", DestinationFormat::Parquet, &["alpha"]);

    // Case 1: store directory does not exist yet.
    let out_a = fixture.out_dir("out-a");
    for args in [vec!["--jsonl"], vec!["--out", out_a.to_str().unwrap()]] {
        let output = fixture.export(&args);
        assert_eq!(output.status.code(), Some(1), "missing dir: {args:?}");
        assert!(output.stdout.is_empty(), "missing dir: {args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("pipeline_not_found"), "{stderr}");
    }
    assert!(!out_a.exists());

    // Case 2: store directory exists, initialized, but no commit pointer yet.
    let _store = LocalObjectStore::new(fixture.store_dir()).unwrap();
    let output = fixture.export(&["--out", out_a.to_str().unwrap(), "--json"]);
    assert_eq!(output.status.code(), Some(1));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["code"], "pipeline_not_found");
    assert!(!out_a.exists());
}

#[test]
fn a_local_path_that_is_not_a_directory_is_said_to_be_one() {
    let fixture = Fixture::new("not-a-directory", DestinationFormat::Parquet, &["alpha"]);
    fs::write(fixture.store_dir(), b"a file").unwrap();

    let output = fixture.export(&["--jsonl"]);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(output.stdout.is_empty());
    assert!(stderr.contains("storage_failed"), "{stderr}");
    assert!(
        stderr.contains(&format!(
            "Local destination path {} is not a directory.",
            fixture.store_dir().display()
        )),
        "{stderr}"
    );
}

#[test]
fn a_destination_export_does_not_read_is_refused_with_every_type_it_reads() {
    let fixture = Fixture::new("unread", DestinationFormat::Parquet, &["alpha"]);
    fixture.write(
        "pipelines/pipeline.yaml",
        &format!(
            "api_version: clyote/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: sample-source\ndestination:\n  manifest: devnull\nstreams:\n  - name: alpha\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n"
        ),
    );

    let output = fixture.export(&["--jsonl"]);

    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(output.stdout.is_empty());
    assert!(
        stderr.contains("CLY-DESTINATION-OPERATION-UNSUPPORTED"),
        "{stderr}"
    );
    // Every type of this build, in one list.
    let mut types = vec!["local"];
    if cfg!(feature = "gcs") {
        types.push("gcs");
    }
    if cfg!(feature = "s3") {
        types.push("s3");
    }
    if cfg!(feature = "azure") {
        types.push("azure_blob");
    }
    // Then those with tables, in the order they were registered.
    clyote_destinations::register().expect("destination registration");
    types.extend(
        clyote_core::destinations::registered_runtime_types()
            .into_iter()
            .filter(|kind| matches!(*kind, "duckdb" | "postgres")),
    );
    assert!(
        stderr.contains(&format!("(supported types: {})", types.join(", "))),
        "{stderr}"
    );
}

#[test]
fn existing_output_file_is_not_overwritten() {
    let fixture = Fixture::new("no-overwrite", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [{"id": 1, "label": "one", "active": true}]})],
        10,
    );

    let out_dir = fixture.out_dir("out");
    let first = fixture.export(&["--out", out_dir.to_str().unwrap()]);
    assert_eq!(first.status.code(), Some(0));

    let part_file = out_dir.join("alpha/part-00000000.parquet");
    let sentinel = b"existing-file-must-stay-intact";
    fs::write(&part_file, sentinel).unwrap();

    let second = fixture.export(&["--out", out_dir.to_str().unwrap()]);
    assert_eq!(second.status.code(), Some(2));
    assert!(second.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&second.stderr);
    assert!(stderr.contains("export_output_exists"), "{stderr}");
    assert_eq!(fs::read(&part_file).unwrap(), sentinel);
}

#[test]
fn rejects_output_inside_the_local_store() {
    let fixture = Fixture::new("store-output", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [{"id": 1, "label": "one", "active": true}]})],
        10,
    );
    let before = snapshot_tree(&fixture.store_dir());
    let out = fixture.store_dir().join("exported");
    let output = fixture.export(&["--out", out.to_str().unwrap()]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("export_output_path_invalid"));
    assert!(!out.exists());
    assert_eq!(snapshot_tree(&fixture.store_dir()), before);
}

#[test]
fn corrupted_object_is_detected_and_nothing_is_reported_exported() {
    let fixture = Fixture::new("corrupt", DestinationFormat::Parquet, &["alpha"]);
    fixture.commit(
        "run-1",
        vec![json!({"items": [
            {"id": 1, "label": "one", "active": true},
            {"id": 2, "label": "two", "active": false},
        ]})],
        10,
    );

    // Flip one byte in the committed object file on disk.
    let mut store = LocalObjectStore::open_existing(fixture.store_dir()).unwrap();
    let pointer_obj = store
        .read(&pointer_path(PIPELINE_ID), TIMEOUT)
        .unwrap()
        .unwrap();
    let pointer = parse_pointer_object(&pointer_obj).unwrap();
    let object_ref = &pointer.streams[r#"[null,"alpha"]"#].objects[0];
    let object_file = fixture
        .store_dir()
        .join("_clyote/objects")
        .join(clyote_core::digest::sha256_hex(&object_ref.path));
    let mut raw = fs::read(&object_file).unwrap();
    let last = raw.len() - 1;
    raw[last] ^= 0x01;
    fs::write(&object_file, raw).unwrap();

    // --out mode: detects corruption, writes no exported part, reports nothing exported.
    let out_dir = fixture.out_dir("out-corrupt");
    let out_res = fixture.export(&["--out", out_dir.to_str().unwrap()]);
    assert_eq!(out_res.status.code(), Some(1));
    assert!(
        out_res.stdout.is_empty(),
        "stdout must stay empty on corruption: {}",
        String::from_utf8_lossy(&out_res.stdout)
    );
    let stderr = String::from_utf8_lossy(&out_res.stderr);
    assert!(stderr.contains("export_object_corrupt"), "{stderr}");
    assert!(!out_dir.join("alpha/part-00000000.parquet").exists());

    // --jsonl mode: detects corruption, emits no JSONL lines on stdout.
    let jsonl_res = fixture.export(&["--jsonl"]);
    assert_eq!(jsonl_res.status.code(), Some(1));
    assert!(
        jsonl_res.stdout.is_empty(),
        "stdout must stay empty on corruption: {}",
        String::from_utf8_lossy(&jsonl_res.stdout)
    );
    let stderr = String::from_utf8_lossy(&jsonl_res.stderr);
    assert!(stderr.contains("export_object_corrupt"), "{stderr}");
}

#[test]
fn mode_conflicts_and_missing_flags_exit_with_usage_code() {
    let fixture = Fixture::new("usage", DestinationFormat::Parquet, &["alpha"]);
    let out_dir = fixture.out_dir("out");

    for args in [
        vec![],
        vec!["--out", out_dir.to_str().unwrap(), "--jsonl"],
        vec!["--out", out_dir.to_str().unwrap(), "--max-records", "5"],
    ] {
        let output = fixture.export(&args);
        assert_eq!(output.status.code(), Some(64), "{args:?}");
        assert!(output.stdout.is_empty(), "{args:?}");
    }
}

/// Whether this build has a writer for the `duckdb` destination. The feature of this package is not the
/// only way to it: a workspace build can turn on `duckdb` of `clyote-destinations` for another package.
/// The `clyote ops` binary of this package is built in the same Cargo invocation as this test
/// executable, so both have the same answer, provided no test replaces the binary (the nested builds of
/// the tests of other packages go to a target directory of their own).
fn duckdb_compiled() -> bool {
    clyote_destinations::register().expect("destination registration");
    clyote_core::destinations::runtime("duckdb").is_some()
}

#[test]
fn a_duckdb_pipeline_that_never_ran_has_nothing_to_export() {
    let fixture = Fixture::new("duckdb-never-ran", DestinationFormat::Parquet, &["alpha"]);
    fixture.write(
        "pipelines/pipeline.yaml",
        &format!(
            "api_version: clyote/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: sample-source\ndestination:\n  manifest: duckdb\n  config:\n    path: sample.duckdb\nstreams:\n  - name: alpha\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  table_prefix: clyote\n"
        ),
    );
    let output = fixture.export(&["--jsonl"]);
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&output.stderr);
    if duckdb_compiled() {
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        assert!(stderr.contains("pipeline_not_found"), "{stderr}");
        assert!(stderr.contains("sample.duckdb"), "{stderr}");
    } else {
        assert_eq!(output.status.code(), Some(2), "{stderr}");
        assert!(stderr.contains("CLY-TYPE-NOT-COMPILED"), "{stderr}");
        assert!(stderr.contains("feature `duckdb`"), "{stderr}");
    }
}

/// Moves the committed store of `fixture` into a finished sample of its Pipeline, as
/// `run --sample` leaves one, and returns the sample's folder.
fn into_a_sample(fixture: &Fixture, read_at: DateTime<Utc>) -> PathBuf {
    use clyote_runtime::samples::{self, Key, Place, Record, StreamCount};

    let place = Place {
        root: fixture.dir.join(".clyote/samples"),
        keep_days: 7,
    };
    let writing = samples::begin(&place, &Key::Pipeline(fixture.pipeline_path())).unwrap();
    for entry in fs::read_dir(fixture.store_dir()).unwrap() {
        let entry = entry.unwrap();
        fs::rename(entry.path(), writing.store().join(entry.file_name())).unwrap();
    }
    let derived = fs::read_to_string(fixture.pipeline_path())
        .unwrap()
        .replace(
            &fixture.store_dir().display().to_string(),
            &writing.store().display().to_string(),
        );
    writing
        .write_documents(&fixture.pipeline_path(), derived.as_bytes(), &[])
        .unwrap();
    let folder = writing.folder().to_path_buf();
    let stream = |name: &str, rows| StreamCount {
        name: name.to_owned(),
        rows,
        complete: true,
    };
    writing
        .finish(Record {
            read_at,
            pages: 1,
            streams: vec![stream("alpha", 2), stream("beta", 1)],
            ..Record::default()
        })
        .unwrap();
    folder
}

#[test]
fn a_sample_is_exported_as_loaded_rows_are_and_says_that_it_is_one() {
    let fixture = Fixture::new("sample", DestinationFormat::Parquet, &["alpha", "beta"]);
    fixture.commit(
        "run-1",
        vec![
            json!({"items": [
                {"id": 1, "label": "one", "active": true},
                {"id": 2, "label": "two", "active": false},
            ]}),
            json!({"items": [{"id": 10, "label": "ten"}]}),
        ],
        2,
    );
    let loaded = fixture.export(&["--jsonl"]);
    assert_eq!(loaded.status.code(), Some(0));
    // Now, so that the sweep of `finish` keeps it.
    let read_at = Utc::now();
    let folder = into_a_sample(&fixture, read_at);
    let folder = folder.to_str().unwrap();
    let sample = |args: &[&str]| {
        let output = fixture.export(&[&["--sample-folder", folder][..], args].concat());
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    };

    let person = sample(&["--jsonl"]);
    assert_eq!(person.stdout, loaded.stdout);
    assert_eq!(
        String::from_utf8_lossy(&person.stderr),
        format!(
            "Sample, not all the data: 2 rows of alpha, 1 of beta, read {} (1 page of each).\n",
            read_at.format("%Y-%m-%d %H:%M")
        )
    );

    let program = sample(&["--jsonl", "--json"]);
    assert_eq!(program.stdout, loaded.stdout);
    let note: Value = serde_json::from_slice(&program.stderr).unwrap();
    assert_eq!(
        (&note["severity"], &note["printed"], &note["total"]),
        (&json!("INFO"), &json!(3), &json!(3))
    );
    assert_eq!(
        (&note["sample"]["rows"], &note["sample"]["complete"]),
        (&json!(3), &json!(true))
    );

    let cut = sample(&["--jsonl", "--json", "--max-records", "1"]);
    let note: Value = serde_json::from_slice(&cut.stderr).unwrap();
    assert_eq!(
        (&note["severity"], &note["printed"]),
        (&json!("WARNING"), &json!(1))
    );
    assert_eq!(note["sample"]["rows"], 3);

    // A reader that leaves before the rows, as `head` does: the program is told all the same.
    let mut left = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
        .arg("export")
        .arg("--pipeline")
        .arg(fixture.pipeline_path())
        .args(["--sample-folder", folder, "--jsonl", "--json"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run clyote export");
    drop(left.stdout.take());
    let left = left.wait_with_output().expect("clyote export ends");
    let stderr = String::from_utf8_lossy(&left.stderr);
    assert_eq!(left.status.code(), Some(0), "{stderr}");
    let note: Value = serde_json::from_str(stderr.trim()).expect("one line about the sample");
    assert_eq!(note["sample"]["rows"], 3, "{stderr}");

    let out = fixture.out_dir("out-sample");
    let written = sample(&["--out", out.to_str().unwrap(), "--json"]);
    let report: Value = serde_json::from_slice(&written.stdout).unwrap();
    assert_eq!(report["totals"]["records"], 3);
    assert_eq!(report["sample"]["pages"], 1);

    let refused = fixture.export(&["--sample-folder", &format!("{folder}0"), "--jsonl"]);
    assert_eq!(refused.status.code(), Some(2));
    assert!(refused.stdout.is_empty());
}
