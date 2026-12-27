//! Each stream of a Pipeline gets a table of its own columns, and an empty stream takes away no
//! rows. The sources have the shapes of the published manifests that could not be created into
//! DuckDB: an `id` of unlike types, and a column that one stream alone has.

#[path = "../../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use clyote_core::commit::TerminalStatus;
use clyote_core::execution::{
    CancellationPort, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, SecretPort,
    SecretValue,
};

const SOURCE: &str = r#"api_version: clyote/v1
kind: manifest
id: fixture-source
version: 0.1.0
base_url: https://fake.example/api/
config_schema:
  type: object
  additionalProperties: false
  properties: {}
check:
  stream_names: [orders]
streams:
  - name: orders
    path: orders
    records_path: [results]
    schema:
      type: object
      properties:
        id: {type: integer}
        total: {type: number}
  - name: tags
    path: tags
    records_path: [results]
    schema:
      type: object
      properties:
        id: {type: string}
        color: {type: string}
"#;

/// Answers each stream with one record, and with none for the streams of `empty`.
struct Http {
    empty: &'static [&'static str],
}

impl HttpPort for Http {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let (stream, record) = if request.url.contains("/orders") {
            ("orders", r#"{"id":1,"total":9.5}"#)
        } else {
            ("tags", r#"{"id":"a","color":"red"}"#)
        };
        let record = if self.empty.contains(&stream) {
            ""
        } else {
            record
        };
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: format!(r#"{{"results":[{record}]}}"#).into_bytes(),
        })
    }
}

struct NoSecrets;

impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

struct NotCancelled;

impl CancellationPort for NotCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }

    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(Self))
    }
}

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let folder = std::env::temp_dir().join(format!("clyote-streams-{name}-{nonce}"));
        std::fs::create_dir_all(&folder).unwrap();
        Self(folder)
    }

    fn database(&self) -> PathBuf {
        self.0.join("out.duckdb")
    }

    /// A Pipeline of both streams that writes no schema of its own.
    fn load(&self, database: &Path) -> clyote_core::ValidatedConfiguration {
        crate::register().unwrap();
        let source = self.0.join("source.yaml");
        let pipeline = self.0.join("pipeline.yaml");
        let destination = self.0.join("destination.yaml");
        std::fs::write(&source, SOURCE).unwrap();
        std::fs::write(
            &pipeline,
            "id: shop\nstreams:\n  - name: orders\n    sync_mode: full_refresh\n  - name: tags\n    sync_mode: full_refresh\nconfig: {}\n",
        )
        .unwrap();
        std::fs::write(
            &destination,
            format!(
                "type: duckdb\npath: {:?}\nwrite_mode: overwrite\n",
                database.to_string_lossy()
            ),
        )
        .unwrap();
        fixture_pipeline::load(&source, &pipeline, &destination)
            .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"))
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Whether a run succeeded, the code it ended with, and the rows of each stream of its report.
type Ended = (bool, Option<String>, Vec<(String, u64)>);

fn run(
    loaded: &clyote_core::ValidatedConfiguration,
    control: &mut crate::DuckDbControlStore,
    run_id: &str,
    empty: &'static [&'static str],
) -> Ended {
    let limits = Limits {
        requests: 100,
        pages: 100,
        records: 1_000,
        response_bytes: 1024 * 1024,
        total_bytes: 8 * 1024 * 1024,
        partitions: 10,
        retries: 0,
        retry_delay: Duration::from_secs(1),
        elapsed: Duration::from_secs(60),
    };
    let outcome = crate::run_duckdb_with_ports(
        loaded,
        run_id,
        "attempt",
        "owner",
        &limits,
        control,
        &mut Http { empty },
        &mut NoSecrets,
        &mut clyote_core::execution::SystemClock::default(),
        &NotCancelled,
        crate::duckdb_run_lease_policy(60).unwrap(),
    );
    match outcome {
        Ok((manifest, _)) => {
            let mut streams: Vec<(String, u64)> = manifest
                .external_outputs
                .iter()
                .map(|output| (output.stream.clone(), output.records))
                .collect();
            streams.sort();
            (
                manifest.status == TerminalStatus::Succeeded,
                manifest.safe_error_code,
                streams,
            )
        }
        Err(failure) => (false, Some(failure.safe_code().to_owned()), Vec::new()),
    }
}

/// The name and type of each column of `table` that the source declares.
fn columns(control: &crate::DuckDbControlStore, table: &str) -> BTreeSet<(String, String)> {
    let connection = control.connection();
    let connection = connection.lock().unwrap();
    let mut statement = connection
        .prepare("SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = ?")
        .unwrap();
    statement
        .query_map(duckdb::params![table], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .filter(|(name, _)| !name.starts_with('_'))
        .collect()
}

fn rows(control: &crate::DuckDbControlStore, table: &str) -> i64 {
    control
        .connection()
        .lock()
        .unwrap()
        .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
            row.get(0)
        })
        .unwrap()
}

#[test]
fn each_stream_gets_its_own_columns() {
    let workspace = Workspace::new("own-columns");
    let database = workspace.database();
    let loaded = workspace.load(&database);
    let mut control = crate::DuckDbControlStore::open(&database).unwrap();
    assert!(run(&loaded, &mut control, "run-1", &[]).0);
    let of = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(name, kind)| ((*name).to_owned(), (*kind).to_owned()))
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(
        columns(&control, "clyote_orders"),
        of(&[("id", "BIGINT"), ("total", "DOUBLE")])
    );
    assert_eq!(
        columns(&control, "clyote_tags"),
        of(&[("id", "VARCHAR"), ("color", "VARCHAR")])
    );
}

#[test]
fn an_empty_stream_of_a_first_run_writes_an_empty_table() {
    let workspace = Workspace::new("empty-first");
    let database = workspace.database();
    let loaded = workspace.load(&database);
    let mut control = crate::DuckDbControlStore::open(&database).unwrap();
    let (succeeded, _, streams) = run(&loaded, &mut control, "run-1", &["tags"]);
    assert!(succeeded);
    // The report lists the empty stream too.
    assert_eq!(
        streams,
        [
            (r#"[null,"orders"]"#.to_owned(), 1),
            (r#"[null,"tags"]"#.to_owned(), 0)
        ]
    );
    assert_eq!(rows(&control, "clyote_orders"), 1);
    assert_eq!(rows(&control, "clyote_tags"), 0);
    // A table with no row has nothing to protect, so the next empty answer passes too.
    assert!(run(&loaded, &mut control, "run-2", &["tags"]).0);
}

#[test]
fn an_empty_stream_is_refused_for_a_table_with_rows_and_named() {
    let workspace = Workspace::new("empty-rows");
    let database = workspace.database();
    let loaded = workspace.load(&database);
    let mut control = crate::DuckDbControlStore::open(&database).unwrap();
    assert!(run(&loaded, &mut control, "run-1", &[]).0);
    let _ = clyote_core::sources::failure::take_refused_source();
    let (succeeded, code, _) = run(&loaded, &mut control, "run-2", &["tags"]);
    assert_eq!(
        (succeeded, code.as_deref()),
        (false, Some("empty_overwrite_rejected"))
    );
    assert_eq!(
        clyote_core::sources::failure::take_refused_source().as_deref(),
        Some(
            "CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED: stream tags gave no row and its table holds rows, so nothing was changed (reject_empty_overwrite is not false)."
        )
    );
    assert_eq!(rows(&control, "clyote_orders"), 1);
    assert_eq!(rows(&control, "clyote_tags"), 1);
}
