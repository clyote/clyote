//! Streams that are unlike, each written with the columns of its own schema.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use clyote_core::commit::{
    CommitPointer, ExternalCommittedOutput, ExternalTableRef, SourceSyncMode, WriteMode,
};
use clyote_core::destinations::{StreamSelection, registered};
use clyote_core::execution::{DestinationRecordSink, ExecutionError, ObjectPort, RecordSink};
use clyote_core::mapping::RecordContext;
use serde_json::{Value, json};

use crate::auth::Auth;
use crate::control::{Config, digest};
use crate::publication::Publisher;
use crate::sql_api::SqlApi;
use crate::staging::Sink;

use super::loopback::{Never, serve};

const USERS: &str = "[null,\"users\"]";
const EVENTS: &str = "[null,\"events\"]";

fn users() -> Value {
    json!({"type":"object","required":["id"],"properties":{
        "id":{"type":"integer"},"email":{"type":"string"}}})
}

fn events() -> Value {
    json!({"type":"object","required":["event_id"],"properties":{
        "event_id":{"type":"integer"},"kind":{"type":"string"},"referrer":{"type":"string"}}})
}

/// The merged destination of a Pipeline of two unlike streams: the first stream's schema, and
/// one entry per stream.
fn document() -> Value {
    let mut document = super::config::document();
    document["publication"] = json!("separate");
    document["schema"] = users();
    document["stream_schemas"] = json!({"users": users(), "events": events()});
    document
}

fn names(config: &Config, stream: &str) -> Vec<String> {
    config
        .columns_of(stream)
        .iter()
        .map(|column| column.name.clone())
        .collect()
}

#[test]
fn a_stream_with_a_schema_of_its_own_has_its_columns_identity_and_key() {
    crate::control::register().unwrap();
    let config = Config::parse(&document()).unwrap();
    assert_eq!(names(&config, USERS), ["email", "id"]);
    assert_eq!(names(&config, EVENTS), ["event_id", "kind", "referrer"]);

    let contract = &registered("databricks").unwrap().contract;
    let loaded = contract.load(&document()).unwrap();
    assert_eq!(
        loaded.stream_output_identity(USERS),
        Some(loaded.output_identity())
    );
    let events_identity = loaded.stream_output_identity(EVENTS).unwrap();
    assert_ne!(events_identity, loaded.output_identity());
    // What a Pipeline of one schema wrote stays under the identity it had.
    let mut one = document();
    one.as_object_mut().unwrap().remove("stream_schemas");
    assert_eq!(
        contract.load(&one).unwrap().output_identity(),
        loaded.output_identity()
    );

    let selection = |name: &str, key: &str| StreamSelection {
        index: 0,
        name: Some(name.to_owned()),
        sync_mode: Some("full_refresh".to_owned()),
        primary_key: Ok(Some(vec![vec![key.to_owned()]])),
        cursor: None,
    };
    let mut deduped = document();
    deduped["write_mode"] = json!("overwrite_deduped");
    let errors = contract.validate(
        &deduped,
        &[selection("users", "id"), selection("events", "event_id")],
    );
    assert!(errors.is_empty(), "{errors:?}");
    let errors = contract.validate(&deduped, &[selection("events", "id")]);
    assert_eq!(errors[0].code, "CLY-DATABRICKS-PRIMARY-KEY");
}

fn answer(columns: &[&str], rows: &[&[&str]]) -> String {
    let columns: Vec<_> = columns
        .iter()
        .enumerate()
        .map(|(position, name)| json!({"name": name, "position": position}))
        .collect();
    json!({
        "statement_id": "stmt",
        "status": {"state": "SUCCEEDED"},
        "manifest": {"total_chunk_count": 1, "truncated": false, "schema": {"columns": columns}},
        "result": {"data_array": rows},
    })
    .to_string()
}

#[test]
fn each_stream_gets_a_table_of_its_own_columns() {
    const PIPELINE: &str = "support";
    let owner = |of: &str| answer(&["key", "value"], &[&["clyote.owner", of]]);
    let delta = answer(&["format"], &[&["delta"]]);
    let done = answer(&[], &[]);
    let mut script = vec![
        (200, done.clone()),
        (200, owner(&digest(PIPELINE))),
        (200, delta.clone()),
        (
            200,
            answer(
                &["holder", "version", "run_key", "committed"],
                &[&["holder", "3", "", "true"]],
            ),
        ),
    ];
    // Per stream: the table, its owner, its format, its columns (none yet) and the ones added.
    for stream in [USERS, EVENTS] {
        script.extend([
            (200, done.clone()),
            (200, owner(&digest(&format!("{PIPELINE}\0{stream}")))),
            (200, delta.clone()),
            (200, done.clone()),
            (200, done.clone()),
        ]);
    }
    let (base, server) = serve(script);
    let mut nullable = document();
    for schema in ["users", "events"] {
        nullable["stream_schemas"][schema]["required"] = json!([]);
    }
    nullable["schema"]["required"] = json!([]);
    let config = Config::parse(&nullable).unwrap();
    let mut api = SqlApi::new(base, "warehouse-1".into(), Auth::Pat("pat".into()), false)
        .expect("the loopback client builds");
    let output = |stream: &str, table: &str| ExternalCommittedOutput {
        stream: stream.to_owned(),
        identity: config.identity_of(stream),
        target: ExternalTableRef {
            project: "main".to_owned(),
            dataset: "clyote".to_owned(),
            table: table.to_owned(),
        },
        mode: WriteMode::Overwrite,
        source_mode: SourceSyncMode::FullRefresh,
        records: 1,
        evolution: None,
    };
    Publisher {
        config: &config,
        api: &mut api,
        end: Instant::now() + Duration::from_secs(20),
        cancel: &Never,
    }
    .prepare(
        PIPELINE,
        &[
            output(USERS, "clyote_users"),
            output(EVENTS, "clyote_events"),
        ],
        &CommitPointer::default(),
    )
    .expect("the tables are prepared");
    let sent: Vec<String> = server
        .join()
        .expect("the server")
        .into_iter()
        .map(|request| request.body)
        .collect();
    assert_eq!(sent.len(), 14, "{sent:?}");
    for (table, own, other) in [(4, "email", "kind"), (9, "kind", "email")] {
        for statement in [&sent[table], &sent[table + 4]] {
            assert!(statement.contains(own), "{statement}");
            assert!(!statement.contains(other), "{statement}");
        }
    }
}

#[derive(Clone, Default)]
struct Memory(Arc<Mutex<Vec<Vec<u8>>>>);

impl ObjectPort for Memory {
    fn put(&mut self, _: &str, data: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
        let mut objects = self.0.lock().unwrap();
        objects.push(data);
        Ok(objects.len() as u64)
    }
}

#[test]
fn each_stream_is_staged_in_a_file_of_its_own_columns() {
    let config = Config::parse(&document()).unwrap();
    let store = Memory::default();
    let keys = BTreeMap::from([(0, USERS.to_owned()), (1, EVENTS.to_owned())]);
    let mut sink = Sink::new(
        store.clone(),
        &config,
        "support",
        "run-1",
        "attempt-1",
        BTreeMap::new(),
        keys.clone(),
        16 * 1024 * 1024,
    )
    .unwrap();
    let at = chrono::DateTime::parse_from_rfc3339("2026-11-18T00:00:00Z")
        .unwrap()
        .to_utc();
    sink.set_record_contexts(
        keys.values()
            .map(|key| {
                let context = RecordContext {
                    pipeline_id: "support".into(),
                    stream_key: key.clone(),
                    record_offset: 0,
                    generation_id: 1,
                    extracted_at: at,
                    loaded_at: at,
                    run_id: "run-1".into(),
                    attempt_id: "attempt-1".into(),
                };
                (key.clone(), context)
            })
            .collect(),
    );
    sink.page(0, &[json!({"id": 1, "email": "a@b.c"})]).unwrap();
    // `id` is required of a user and is not a column of an event.
    sink.page(1, &[json!({"event_id": 2, "kind": "login"})])
        .unwrap();
    sink.finish_selected(&BTreeMap::new()).unwrap();
    // A Parquet footer names every column of its file, also one no row has a value for.
    let files = store.0.lock().unwrap();
    let names_column = |file: &[u8]| file.windows(8).any(|bytes| bytes == b"referrer");
    assert_eq!(files.len(), 2);
    assert_eq!(files.iter().filter(|file| names_column(file)).count(), 1);
}
