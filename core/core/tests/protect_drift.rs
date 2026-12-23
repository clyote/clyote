//! `protect` against a pipeline that already wrote rows: what each write mode refuses or takes,
//! the ways out of a refusal, and what the stream's record keeps.
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;

mod common;

use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, LeasePolicy, ObjectRef, VersionedObject,
    read_stream_definition, reset_stream_state,
};
use clyote_core::execution::{
    CancellationPort, Clock, CommittedExecutionError, CompletingRecordSink, DeduplicationInput,
    DestinationRecordSink, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, RecordSink,
    SecretPort, SecretValue,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(5);
const KEY_REFERENCE: &str = "projects/1/secrets/protect-key/versions/1";
const FIRST_KEY: &str = "protect-drift-first-key-0123456789";
const SECOND_KEY: &str = "protect-drift-second-key-012345678";
const EMAIL: &str = "ada@example.com";

struct NeverCancelled;
impl CancellationPort for NeverCancelled {
    fn is_cancelled(&self) -> bool {
        false
    }
}

#[derive(Default)]
struct StepClock(Duration);
impl Clock for StepClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-12-01T12:00:00Z")
            .unwrap()
            .with_timezone(&chrono::Utc)
            + chrono::Duration::from_std(self.0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.0
    }
    fn sleep(&mut self, duration: Duration) {
        self.0 += duration;
    }
}

struct Key(&'static str);
impl SecretPort for Key {
    fn access(&mut self, resource: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: resource.to_owned(),
            value: self.0.to_owned(),
        })
    }
}

/// One page of one record, newer in each run, or the refusal of a source that is down.
struct Api {
    down: bool,
    run: u32,
}
impl HttpPort for Api {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(HttpResponse {
            status: if self.down { 400 } else { 200 },
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&json!({"items": [{
                "id": "1",
                "email": EMAIL,
                "score": 7,
                "updated_at": format!("2026-11-{:02}T00:00:00Z", self.run)
            }]}))
            .unwrap(),
        })
    }
}

#[derive(Default)]
struct Store {
    generation: u64,
    objects: BTreeMap<String, VersionedObject>,
}

impl CommitControlPort for Store {
    fn read(&mut self, path: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(self.objects.get(path).cloned())
    }

    fn create_immutable(
        &mut self,
        path: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        if self.objects.contains_key(path) {
            return Err(CommitError::ConcurrentModification);
        }
        self.generation += 1;
        let generation = self.generation;
        self.objects
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        Ok(generation)
    }

    fn compare_and_swap(
        &mut self,
        path: &str,
        expected_generation: Option<u64>,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        if self.objects.get(path).map(|object| object.generation) != expected_generation {
            return Ok(CasResult::Conflict);
        }
        self.generation += 1;
        let generation = self.generation;
        self.objects
            .insert(path.to_owned(), VersionedObject { bytes, generation });
        Ok(CasResult::Written { generation })
    }

    fn verify_output(&mut self, _: &ObjectRef, _: Duration) -> Result<(), CommitError> {
        Ok(())
    }

    /// A deduplicating run reads what was committed; the sink here does not look at it.
    fn read_output(
        &mut self,
        object: &ObjectRef,
        _: usize,
        _: Duration,
    ) -> Result<Vec<u8>, CommitError> {
        Ok(vec![0; object.bytes as usize])
    }
}

/// Keeps the rows it is given and names one object for them.
struct Sink {
    object: String,
    rows: Arc<Mutex<Vec<Value>>>,
}

impl RecordSink for Sink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.rows.lock().unwrap().extend_from_slice(records);
        Ok(())
    }

    fn wants_record_contexts(&self) -> bool {
        true
    }
}

impl CompletingRecordSink for Sink {
    fn finish(self) -> Result<Vec<ObjectRef>, ExecutionError> {
        let records = self.rows.lock().unwrap().len() as u64;
        Ok(vec![ObjectRef {
            path: self.object,
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 64,
            records,
        }])
    }

    fn finish_deduplicated(self, _: DeduplicationInput) -> Result<Vec<ObjectRef>, ExecutionError> {
        self.finish()
    }
}

impl DestinationRecordSink for Sink {
    type Input = Self;
    fn finish_selected(
        self,
        _: &BTreeMap<usize, clyote_core::commit::CursorCheckpoint>,
    ) -> Result<Self, ExecutionError> {
        Ok(self)
    }
}

/// The Pipeline of one stream `name`, whose records have a text key, a text and a number.
fn pipeline(label: &str, name: &str, write_mode: &str, protect: Value) -> ValidatedConfiguration {
    common::register_objects();
    let directory =
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("protect-drift-{label}"));
    std::fs::create_dir_all(&directory).unwrap();
    // This write mode takes only an incremental stream.
    let incremental = write_mode == "append_deduped";
    let mut source = json!({
        "api_version": "clyote/v1",
        "kind": "manifest",
        "id": "protect-drift",
        "version": "0.1.0",
        "base_url": "https://api.example.com",
        "auth": {"type": "none"},
        "check": {"stream_names": [name]},
        "config_schema": {"type": "object", "additionalProperties": false, "properties": {}},
        "streams": [{
            "name": name,
            "path": "/people",
            "records_path": ["items"],
            "primary_key": ["id"],
            "schema": {"type": "object", "properties": {
                "id": {"type": "string"},
                "email": {"type": "string"},
                "score": {"type": "integer"},
                "updated_at": {"type": "string", "format": "date-time"}
            }}
        }]
    });
    if incremental {
        source["streams"][0]["incremental"] = json!({
            "cursor_field": "updated_at",
            "format": "%Y-%m-%dT%H:%M:%SZ",
            "start": "2026-10-01T00:00:00Z"
        });
    }
    let sync_mode = if incremental {
        "incremental"
    } else {
        "full_refresh"
    };
    let mut stream = json!({"name": name, "sync_mode": sync_mode});
    let mut settings = json!({"id": "protect-drift", "config": {}});
    if let Some(fields) = protect.as_object().filter(|fields| !fields.is_empty()) {
        if fields.values().any(|action| action == "hash") {
            settings["output"] = json!({"protect_key": KEY_REFERENCE});
        }
        stream["protect"] = protect;
    }
    settings["streams"] = json!([stream]);
    let destination = json!({
        "type": "gcs",
        "bucket": "example-bucket",
        "format": "parquet",
        "write_mode": write_mode
    });
    let write = |file: &str, document: &Value| {
        let path = directory.join(file);
        std::fs::write(&path, serde_json::to_vec(document).unwrap()).unwrap();
        path
    };
    fixture_pipeline::load(
        &write("manifest.json", &source),
        &write("pipeline.json", &settings),
        &write("destination.json", &destination),
    )
    .unwrap()
}

#[derive(Default)]
struct World {
    store: Store,
    runs: u32,
}

impl World {
    fn run_with(
        &mut self,
        loaded: &ValidatedConfiguration,
        key: &'static str,
        down: bool,
    ) -> Result<Vec<Value>, CommittedExecutionError> {
        self.runs += 1;
        let run = format!("run-{}", self.runs);
        let attempt = format!("attempt-{}", self.runs);
        let rows = Arc::new(Mutex::new(Vec::new()));
        let stream = loaded.plan.discover_streams()[0].name.clone();
        let sink = Sink {
            object: format!(
                "staging/{}/{run}/{attempt}/stream={stream}/part-00000.parquet",
                loaded.pipeline_id
            ),
            rows: rows.clone(),
        };
        loaded.plan.execute_and_commit_selected_streams(
            &mut self.store,
            &loaded.pipeline_id,
            run,
            attempt,
            "worker",
            LeasePolicy::new(
                Duration::from_secs(60),
                Duration::from_secs(5),
                Duration::from_secs(1),
                Duration::from_secs(30),
                Duration::from_secs(5),
            )
            .unwrap(),
            &NeverCancelled,
            &mut Api {
                down,
                run: self.runs,
            },
            &mut Key(key),
            &mut StepClock::default(),
            sink,
            &Limits::default(),
            &BTreeMap::new(),
        )?;
        let rows = rows.lock().unwrap().clone();
        Ok(rows)
    }

    fn run(
        &mut self,
        loaded: &ValidatedConfiguration,
    ) -> Result<Vec<Value>, CommittedExecutionError> {
        self.run_with(loaded, FIRST_KEY, false)
    }

    fn refused(&mut self, loaded: &ValidatedConfiguration, key: &'static str) {
        assert_eq!(
            self.run_with(loaded, key, false),
            Err(CommittedExecutionError::Commit(CommitError::ProtectChanged))
        );
    }

    fn reset(&mut self, loaded: &ValidatedConfiguration, stream: &str) {
        self.runs += 1;
        reset_stream_state(
            &mut self.store,
            &loaded.pipeline_id,
            &format!("[null,\"{stream}\"]"),
            &format!("reset-{}", self.runs),
            StepClock::default().now(),
            TIMEOUT,
        )
        .unwrap();
    }

    fn recorded(
        &mut self,
        loaded: &ValidatedConfiguration,
    ) -> (BTreeMap<String, String>, Option<String>) {
        read_stream_definition(
            &mut self.store,
            &loaded.pipeline_id,
            "[null,\"people\"]",
            TIMEOUT,
        )
        .unwrap()
        .map(|(_, definition)| (definition.protect, definition.protect_key_check))
        .unwrap_or_default()
    }
}

/// The codes of the lines the last run noted.
fn noted() -> Vec<String> {
    clyote_core::schema_drift::take_refused()
        .into_iter()
        .map(|line| line.code)
        .collect()
}

fn hashed(rows: &[Value]) -> bool {
    rows.len() == 1
        && rows[0]["email"] != EMAIL
        && rows[0]["email"]
            .as_str()
            .is_some_and(|text| text.len() == 64)
}

/// Adding, changing and removing `protect` over written rows.
fn changes() -> [(&'static str, Value, Value); 3] {
    [
        ("add", json!({}), json!({"email": "hash"})),
        ("change", json!({"email": "hash"}), json!({"email": "drop"})),
        ("remove", json!({"email": "hash"}), json!({})),
    ]
}

#[test]
fn an_append_refuses_a_change_of_protect_over_written_rows() {
    for mode in ["append", "append_deduped"] {
        for (change, before, after) in changes() {
            let label = format!("{mode}-{change}");
            let mut world = World::default();
            let first = pipeline(&label, "people", mode, before.clone());
            world.run(&first).unwrap();
            let record = world.recorded(&first);
            let second = pipeline(&label, "people", mode, after);
            world.refused(&second, FIRST_KEY);
            assert_eq!(noted(), ["CLY-PROTECT-CHANGED"], "{label}");
            // Nothing moved: the record still says what the rows were written under.
            assert_eq!(world.recorded(&first), record, "{label}");
            world.run(&first).unwrap();
        }
    }
}

#[test]
fn an_overwrite_takes_a_change_of_protect_and_says_what_old_versions_keep() {
    for mode in ["overwrite", "overwrite_deduped"] {
        for (change, before, after) in changes() {
            let label = format!("{mode}-{change}");
            let mut world = World::default();
            world
                .run(&pipeline(&label, "people", mode, before))
                .unwrap();
            let second = pipeline(&label, "people", mode, after.clone());
            let rows = world.run(&second).unwrap();
            let lines = clyote_core::schema_drift::take_refused();
            assert_eq!(lines.len(), 1, "{label}");
            assert!(lines[0].message.contains("old versions of the table keep"));
            assert_eq!(
                world.recorded(&second).0,
                serde_json::from_value(after.clone()).unwrap(),
                "{label}"
            );
            assert_eq!(hashed(&rows), after["email"] == "hash", "{label}");
            // Applied once: the next run has nothing to say.
            world.run(&second).unwrap();
            assert!(noted().is_empty(), "{label}");
        }
    }
}

#[test]
fn a_run_that_fails_after_the_check_leaves_the_record_of_the_written_rows() {
    let mut world = World::default();
    let label = "failed-overwrite";
    world
        .run(&pipeline(label, "people", "overwrite", json!({})))
        .unwrap();
    let protected = pipeline(label, "people", "overwrite", json!({"email": "hash"}));
    assert!(world.run_with(&protected, FIRST_KEY, true).is_err());
    assert!(world.recorded(&protected).0.is_empty());
    // The rows are still the unprotected ones, so an append of hashes is still refused.
    let appends = pipeline(label, "people", "append", json!({"email": "hash"}));
    world.refused(&appends, FIRST_KEY);
}

#[test]
fn another_key_warns_once_on_an_append_and_refuses_a_hashed_key_that_rows_match_on() {
    let protect = json!({"email": "hash"});
    for mode in ["append", "append_deduped", "overwrite"] {
        let label = format!("key-{mode}");
        let mut world = World::default();
        let loaded = pipeline(&label, "people", mode, protect.clone());
        let first = world.run(&loaded).unwrap();
        let (_, check) = world.recorded(&loaded);
        let check = check.unwrap();
        assert_eq!(check.len(), 16);
        assert!(!FIRST_KEY.contains(&check));
        let second = world.run_with(&loaded, SECOND_KEY, false).unwrap();
        assert_eq!(noted(), ["CLY-PROTECT-KEY-CHANGED"], "{mode}");
        assert!(hashed(&first) && hashed(&second));
        assert_ne!(first[0]["email"], second[0]["email"]);
        assert_ne!(world.recorded(&loaded).1.unwrap(), check);
        world.run_with(&loaded, SECOND_KEY, false).unwrap();
        assert!(noted().is_empty(), "{mode}");
    }
    let mut world = World::default();
    let loaded = pipeline("key-id", "people", "append_deduped", json!({"id": "hash"}));
    world.run(&loaded).unwrap();
    world.refused(&loaded, SECOND_KEY);
    assert_eq!(noted(), ["CLY-PROTECT-CHANGED"]);
    world.run(&loaded).unwrap();
}

#[test]
fn a_state_reset_then_a_reload_takes_the_change() {
    for (field, action) in [("email", "hash"), ("email", "drop"), ("score", "hash")] {
        let label = format!("reset-{field}-{action}");
        let mut world = World::default();
        let plain = pipeline(&label, "people", "append", json!({}));
        world.run(&plain).unwrap();
        let protected = pipeline(&label, "people", "append", json!({ field: action }));
        world.refused(&protected, FIRST_KEY);
        world.reset(&protected, "people");
        world.run(&protected).unwrap();
        assert_eq!(noted(), ["CLY-PROTECT-CHANGED"], "{label}");
        assert_eq!(world.recorded(&protected).0[field], action);
        world.run(&protected).unwrap();
        assert!(noted().is_empty(), "{label}");
    }
}

#[test]
fn a_new_stream_name_starts_protected() {
    let mut world = World::default();
    let label = "new-name";
    world
        .run(&pipeline(label, "people", "append", json!({})))
        .unwrap();
    let renamed = pipeline(label, "people_v2", "append", json!({"email": "hash"}));
    assert!(hashed(&world.run(&renamed).unwrap()));
}
