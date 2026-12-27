//! Streams that are unlike, each written with the columns of its own schema.
use super::empty_overwrite_tests::*;
use super::*;
use crate::bigquery_planner::DestinationConfig;
use crate::tests::*;
use crate::*;
use clyote_core::commit::{SourceSyncMode, read_run_manifest};
use clyote_core::destinations::DestinationContract;
use clyote_core::execution::{RecordSink, SelectedStreamDescriptor};
use serde_json::{Value, json};
use std::collections::{BTreeMap, VecDeque};

const USERS: &str = "[null,\"users\"]";
const EVENTS: &str = "[null,\"events\"]";

fn users() -> Value {
    json!({"type":"object","required":["id"],"properties":{
        "id":{"type":"integer"},"email":{"type":"string"}}})
}

fn events() -> Value {
    json!({"type":"object","required":["event_id"],"properties":{
        "event_id":{"type":"integer"},"kind":{"type":"string"}}})
}

/// The merged destination of a Pipeline of two unlike streams: the first stream's schema, and
/// one entry per stream.
fn document(mode: &str) -> Value {
    json!({
        "type":"bigquery", "project":"demo-project", "dataset":"analytics",
        "location":"US", "table_prefix":"clyote", "write_mode":mode,
        "schema":users(), "stream_schemas":{"users":users(), "events":events()}
    })
}

fn config(mode: &str) -> DestinationConfig {
    DestinationConfig::parse(&document(mode)).unwrap()
}

fn columns(table: &Value) -> Vec<String> {
    table["schema"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| field["name"].as_str().unwrap().to_owned())
        .filter(|name| !name.starts_with("_clyote"))
        .collect()
}

#[test]
fn a_stream_with_a_schema_of_its_own_has_its_columns_and_key() {
    let config = config("overwrite_deduped");
    let events_table = config
        .for_stream(EVENTS)
        .table_definition(&["event_id".into()])
        .unwrap();
    assert_eq!(columns(&events_table), ["event_id", "kind"]);
    assert_eq!(
        events_table["clustering"]["fields"][1],
        json!("event_id"),
        "{events_table}"
    );
    let users_table = config
        .for_stream(USERS)
        .table_definition(&["id".into()])
        .unwrap();
    assert_eq!(columns(&users_table), ["email", "id"]);

    // An entry that says what `schema` says is no entry: nothing differs from the one schema.
    let mut plain = document("overwrite");
    plain.as_object_mut().unwrap().remove("stream_schemas");
    let mut repeated = plain.clone();
    repeated["stream_schemas"] = json!({"users": users()});
    assert_eq!(
        DestinationConfig::parse(&repeated).unwrap(),
        DestinationConfig::parse(&plain).unwrap()
    );

    // A column BigQuery cannot take is named below its stream.
    let mut refused = document("overwrite");
    refused["stream_schemas"]["events"]["properties"]["bad name"] = json!({"type":"string"});
    assert_eq!(
        DestinationConfig::parse(&refused).unwrap_err().path,
        "/stream_schemas/events/properties/bad name"
    );
}

#[test]
fn unlike_streams_are_published_each_into_a_table_of_its_own_columns() {
    let config = config("overwrite_deduped");
    let (mut store, generation, fence) = claim(&[USERS, EVENTS]);
    let mut responses = VecDeque::new();
    for (key, primary_key) in [(USERS, "id"), (EVENTS, "event_id")] {
        let of_stream = config.for_stream(key);
        let primary_key = [primary_key.to_owned()];
        for definition in [
            of_stream.table_definition(&primary_key).unwrap(),
            of_stream.staging_definition(&primary_key).unwrap(),
        ] {
            // The table is not there, so it is created.
            let table = owned_by_scoped(definition, "legacy", "conn");
            responses.push_back(status(404));
            responses.push_back(ok(table.to_string().into_bytes()));
        }
        responses.push_back(ok(br#"{"insertErrors":[]}"#.to_vec()));
    }
    responses.extend([submitted(), done(), status(204), status(204)]);
    let mut client = BigQueryRestClient::new(
        FakeBigQueryHttp {
            responses,
            ..Default::default()
        },
        FakeBigQueryAuth,
    );
    let input = |key: &str, primary_key: &str, record: Value| BigQueryStreamInput {
        stream_key: key.into(),
        source_mode: SourceSyncMode::FullRefresh,
        primary_keys: vec![primary_key.into()],
        cursor_field: None,
        records: vec![(record, output_metadata(RUN, key, 0, now()).unwrap())],
        cursor_checkpoint: None,
        windows_remaining: false,
        partition_states_evicted: 0,
        source_schema_observation: None,
    };
    publish(
        &mut client,
        &mut store,
        &config,
        generation,
        fence,
        vec![
            input(USERS, "id", json!({"id":1,"email":"a@b.c"})),
            input(EVENTS, "event_id", json!({"event_id":2,"kind":"login"})),
        ],
    )
    .unwrap();
    assert!(client.http.responses.is_empty());

    let body = |url_end: &str| {
        client
            .http
            .requests
            .iter()
            .filter(|(method, url, _, _)| {
                *method == BigQueryHttpMethod::Post && url.ends_with(url_end)
            })
            .map(|(_, _, _, body)| serde_json::from_slice::<Value>(body.as_ref().unwrap()).unwrap())
            .collect::<Vec<_>>()
    };
    // The tables and their staging tables, in the order of the streams.
    let created = body("/tables");
    assert_eq!(created.len(), 4);
    assert_eq!(columns(&created[0]), ["email", "id"]);
    assert_eq!(columns(&created[2]), ["event_id", "kind"]);
    assert_eq!(created[2]["clustering"]["fields"][1], json!("event_id"));
    let rows = body("/insertAll");
    assert_eq!(
        rows[1]["rows"][0]["json"]["kind"],
        json!("login"),
        "{rows:?}"
    );

    let query = body("/jobs")[0]["configuration"]["query"]["query"]
        .as_str()
        .unwrap()
        .to_owned();
    let insert_into = |key: &str| {
        let table = config
            .table_for_scoped_stream("legacy", "conn", key)
            .unwrap()
            .table;
        query
            .lines()
            .find(|line| line.starts_with("INSERT INTO") && line.contains(&table))
            .unwrap()
            .to_owned()
    };
    assert!(insert_into(EVENTS).contains("`kind`"), "{query}");
    assert!(!insert_into(EVENTS).contains("`email`"), "{query}");
    assert!(insert_into(USERS).contains("`email`"), "{query}");

    // Each table is committed under the identity of its own columns, the one the run plan
    // looks for in the next run.
    let loaded = crate::bigquery_control::BigQueryDestinationContract
        .load(&document("overwrite_deduped"))
        .unwrap();
    let manifest = read_run_manifest(&mut store, "conn", RUN, Duration::from_secs(2)).unwrap();
    let identity = |stream: &str| {
        manifest
            .external_outputs
            .iter()
            .find(|output| output.stream == stream)
            .unwrap()
            .identity
            .clone()
    };
    assert_eq!(identity(USERS), loaded.output_identity());
    assert_eq!(
        Some(identity(EVENTS)),
        loaded.stream_output_identity(EVENTS)
    );
    assert_ne!(identity(EVENTS), identity(USERS));
}

#[test]
fn unlike_streams_are_collected_each_with_its_own_columns() {
    let selected = [USERS, EVENTS]
        .iter()
        .enumerate()
        .map(|(source_index, key)| SelectedStreamDescriptor {
            source_index,
            stream_key: (*key).to_owned(),
            source_mode: SourceSyncMode::FullRefresh,
            primary_key_paths: Vec::new(),
            cursor_field: None,
        })
        .collect();
    let stager = RecordingStager::default();
    let mut collector = collector(
        config("append"),
        RUN,
        now(),
        selected,
        BigQueryStageLimits {
            records: 10,
            bytes: 1024 * 1024,
        },
        Box::new(stager.clone()),
    )
    .unwrap();
    collector
        .page(0, &[json!({"id":1,"email":"a@b.c"})])
        .unwrap();
    collector
        .page(1, &[json!({"event_id":2,"kind":"login"})])
        .unwrap();
    collector.into_staged_run(&BTreeMap::new()).unwrap();
    let batches = stager.batches.borrow();
    assert_eq!(batches[0].2[0]["email"], json!("a@b.c"));
    assert_eq!(batches[1].2[0]["kind"], json!("login"));
    // An integer goes to BigQuery as text, which keeps every digit.
    assert_eq!(batches[1].2[0]["event_id"], json!("2"));
}

#[test]
fn a_primary_key_of_a_stream_is_checked_against_that_streams_columns() {
    let selection = |index, name: &str, key: &str| clyote_core::destinations::StreamSelection {
        index,
        name: Some(name.to_owned()),
        sync_mode: Some("full_refresh".to_owned()),
        primary_key: Ok(Some(vec![vec![key.to_owned()]])),
        cursor: None,
    };
    let contract = crate::bigquery_control::BigQueryDestinationContract;
    let streams = [
        selection(0, "users", "id"),
        selection(1, "events", "event_id"),
    ];
    let errors = contract.validate(&document("overwrite_deduped"), &streams);
    assert!(errors.is_empty(), "{errors:?}");
    let errors = contract.validate(
        &document("overwrite_deduped"),
        &[selection(1, "events", "id")],
    );
    assert_eq!(errors[0].code, "CLY-BIGQUERY-PRIMARY-KEY-INVALID");
}
