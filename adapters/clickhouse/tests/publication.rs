//! The publication path of the runtime against a transport fake that records every statement
//! in the order it was sent. No server is needed: each test asserts the exact statements.

use clyote_clickhouse::client::ClickHouseClient;
use clyote_clickhouse::config::{CLICKHOUSE_MODE_PAIRS, DestinationConfig};
use clyote_clickhouse::control::{
    ClickHouseControlStore, PriorPublication, PublicationMarker, StreamEnd, TerminalRecord,
    prior_publication,
};
use clyote_clickhouse::publish::{PublishedStream, Publisher, StreamRows};
use clyote_clickhouse::sink::staging_table_name;
use clyote_clickhouse::types::{ClickHouseColumn, ClickHouseType};
use clyote_core::commit::{SourceSyncMode, WriteMode};
use clyote_core::destinations::{DestinationOperation, preflight_operation};
use clyote_core::execution::{ExecutionError, HttpPort, HttpRequest, HttpResponse};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;
use url::Url;

const CONTROL: &str = "`db`.`clyote_control`";
const TARGET: &str = "`db`.`clyote_users`";

/// Records each statement and answers it with the first scripted reply whose needle it contains.
#[derive(Default)]
struct Wire {
    statements: Vec<String>,
    bodies: Vec<String>,
    urls: Vec<String>,
    replies: Vec<(&'static str, String)>,
}

impl Wire {
    fn reply(mut self, needle: &'static str, body: impl Into<String>) -> Self {
        self.replies.push((needle, body.into()));
        self
    }

    /// The statements without the marker inserts' payloads, for order assertions.
    fn sent(&self) -> Vec<&str> {
        self.statements.iter().map(String::as_str).collect()
    }
}

impl HttpPort for Wire {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let url = Url::parse(&request.url).unwrap();
        let body = String::from_utf8(request.body.clone().unwrap_or_default()).unwrap();
        // An insert names its statement in the URL and sends rows; anything else sends the SQL.
        let statement = url
            .query_pairs()
            .find(|(key, _)| key == "query")
            .map_or_else(|| body.clone(), |(_, value)| value.into_owned());
        let answer = self
            .replies
            .iter()
            .find(|(needle, _)| statement.contains(needle))
            .map(|(_, reply)| reply.clone())
            .unwrap_or_default();
        self.statements.push(statement);
        self.bodies.push(body);
        self.urls.push(request.url.clone());
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: answer.into_bytes(),
        })
    }
}

fn columns() -> Vec<ClickHouseColumn> {
    vec![
        ClickHouseColumn {
            name: "id".to_owned(),
            ty: ClickHouseType::Int64,
        },
        ClickHouseColumn {
            name: "_clyote_metadata_json".to_owned(),
            ty: ClickHouseType::String,
        },
    ]
}

fn rows() -> Vec<Value> {
    vec![
        json!({"id": 1, "_clyote_metadata_json": "{\"run_id\":\"run-1\"}"}),
        json!({"id": 2, "_clyote_metadata_json": "{\"run_id\":\"run-1\"}"}),
    ]
}

fn publish(
    wire: &mut Wire,
    mode: WriteMode,
    attempt: &str,
    rows: &[Value],
) -> Result<Vec<PublishedStream>, &'static str> {
    publish_read(wire, mode, attempt, rows, None)
}

fn publish_read(
    wire: &mut Wire,
    mode: WriteMode,
    attempt: &str,
    rows: &[Value],
    end: Option<StreamEnd>,
) -> Result<Vec<PublishedStream>, &'static str> {
    let client = ClickHouseClient::with_credentials("https://ch.invalid", "db", "u", "p").unwrap();
    let control = ClickHouseControlStore::new("db", "clyote");
    let columns = columns();
    let key = ["id".to_owned()];
    Publisher {
        client: &client,
        control: &control,
        write_mode: mode,
        pipeline_id: "conn",
        run_id: "run-1",
        attempt_id: attempt,
        version: 7,
        lease: None,
    }
    .publish(
        wire,
        &[StreamRows {
            columns: &columns,
            stream_key: "users",
            primary_key: &key,
            rows,
            cursor: None,
            end,
        }],
    )
}

fn staging(attempt: &str) -> String {
    staging_table_name("clyote", "conn", "run-1", attempt, "users")
}

fn marker_row(status: &str, attempt: &str, rows: u64) -> String {
    let payload = serde_json::to_string(&PublicationMarker {
        stream_key: "users".to_owned(),
        attempt_id: attempt.to_owned(),
        staging_table: staging(attempt),
        target_table: "clyote_users".to_owned(),
        rows,
        cursor: None,
        end: None,
    })
    .unwrap();
    format!("{}\n", json!({"status": status, "payload": payload}))
}

fn markers_query() -> String {
    format!(
        "SELECT status, payload FROM {CONTROL} WHERE pipeline_id = {{conn:String}} AND run_id = {{run:String}} AND status IN ('publishing', 'published') ORDER BY recorded_at FORMAT JSONEachRow"
    )
}

fn control_insert() -> String {
    format!("INSERT INTO {CONTROL} FORMAT JSONEachRow")
}

const IN_FLIGHT: &str = "FROM system.processes WHERE query_id";

const LAYOUT_QUERY: &str = "SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {table:String} ORDER BY position FORMAT JSONEachRow";

// An overwrite with no rows is refused before anything is sent.

#[test]
fn an_empty_overwrite_of_a_table_with_rows_is_refused_before_anything_changes() {
    for mode in [WriteMode::Overwrite, WriteMode::OverwriteDeduped] {
        let mut wire = Wire::default()
            .reply("FROM system.tables", "1\n")
            .reply("SELECT count() FROM `db`.`clyote_users`", "2\n");
        assert_eq!(
            publish(&mut wire, mode, "a1", &[]),
            Err("empty_overwrite_rejected")
        );
        assert!(
            wire.statements
                .iter()
                .all(|statement| statement.starts_with("SELECT count()")),
            "{mode:?}: {:?}",
            wire.statements
        );
    }
}

#[test]
fn an_empty_overwrite_of_a_missing_table_writes_an_empty_table() {
    let mut wire = Wire::default()
        .reply("FROM system.tables", "0\n")
        .reply("SELECT count() FROM `db`.`clyote_stg_", "0\n");
    let published = publish(&mut wire, WriteMode::Overwrite, "a1", &[]).unwrap();
    assert_eq!(published[0].records, 0);
    assert!(
        wire.statements
            .iter()
            .any(|statement| statement.starts_with("EXCHANGE TABLES")),
        "{:?}",
        wire.statements
    );
}

#[test]
fn the_empty_overwrite_refusal_cannot_be_switched_off() {
    let document = |extra: Value| {
        let mut value = json!({
            "type": "clickhouse",
            "url": "https://ch.invalid",
            "database": "db",
            "schema": {"type": "object"},
            "user_secret": "u",
            "password_secret": "p",
        });
        value
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        value
    };
    assert!(DestinationConfig::parse(&document(json!({}))).is_ok());
    assert!(DestinationConfig::parse(&document(json!({"reject_empty_overwrite": true}))).is_ok());
    assert_eq!(
        DestinationConfig::parse(&document(json!({"reject_empty_overwrite": false}))),
        Err("/reject_empty_overwrite".to_owned())
    );
    // A deduplicating append needs a merge this destination does not implement.
    assert_eq!(
        DestinationConfig::parse(&document(json!({"write_mode": "append_deduped"}))),
        Err("/write_mode".to_owned())
    );
}

#[test]
fn an_overwrite_exchanges_only_after_the_whole_replacement_is_staged_and_counted() {
    let mut wire = Wire::default().reply("SELECT count() FROM `db`.`clyote_stg_", "2\n");
    let published = publish(&mut wire, WriteMode::Overwrite, "a1", &rows()).unwrap();
    assert_eq!(published[0].records, 2);
    let stg = format!("`db`.`{}`", staging("a1"));
    let definition =
        "(`id` Int64, `_clyote_metadata_json` String) ENGINE = MergeTree() ORDER BY tuple()";
    assert_eq!(
        wire.sent(),
        vec![
            markers_query(),
            format!("DROP TABLE IF EXISTS {stg}"),
            format!("CREATE TABLE {stg} {definition}"),
            format!("INSERT INTO {stg} FORMAT JSONEachRow"),
            format!("SELECT count() FROM {stg} FORMAT TabSeparated"),
            format!("CREATE TABLE IF NOT EXISTS {TARGET} {definition}"),
            control_insert(),
            format!("EXCHANGE TABLES {TARGET} AND {stg}"),
            control_insert(),
            format!("DROP TABLE IF EXISTS {stg}"),
        ]
    );
    // The marker before the exchange says `publishing`, the one after it `published`.
    assert!(wire.bodies[6].contains("\"status\":\"publishing\""));
    assert!(wire.bodies[8].contains("\"status\":\"published\""));
}

#[test]
fn a_staging_table_that_lost_rows_is_never_exchanged() {
    let mut wire = Wire::default().reply("SELECT count() FROM `db`.`clyote_stg_", "1\n");
    assert_eq!(
        publish(&mut wire, WriteMode::Overwrite, "a1", &rows()),
        Err("staging_incomplete")
    );
    assert!(!wire.statements.iter().any(|s| s.starts_with("EXCHANGE")));
}

// Staging is isolated per attempt and an unconfirmed exchange is reconciled.

#[test]
fn two_attempts_of_a_run_never_share_a_staging_table() {
    assert_ne!(staging("a1"), staging("a2"));
    assert!(staging("a1").starts_with("clyote_stg_"));
}

#[test]
fn a_retry_drops_the_table_an_unconfirmed_exchange_left_and_never_loads_into_it() {
    // Attempt a1 recorded its intent and died: its staging name may now hold the old target.
    let mut wire = Wire::default()
        .reply("SELECT status, payload", marker_row("publishing", "a1", 2))
        .reply("SELECT count() FROM `db`.`clyote_stg_", "2\n");
    publish(&mut wire, WriteMode::Overwrite, "a2", &rows()).unwrap();
    let old = format!("`db`.`{}`", staging("a1"));
    let new = format!("`db`.`{}`", staging("a2"));
    let sent = wire.sent();
    assert_eq!(sent[1], format!("DROP TABLE IF EXISTS {old}"));
    assert!(
        !sent
            .iter()
            .any(|s| s.contains(&old) && !s.starts_with("DROP TABLE"))
    );
    // The replacement is built in a table created for this attempt, never one that existed.
    assert!(sent.contains(&format!("INSERT INTO {new} FORMAT JSONEachRow").as_str()));
    assert!(
        sent.iter()
            .any(|s| s.starts_with(&format!("CREATE TABLE {new} ")))
    );
    assert!(
        !sent
            .iter()
            .any(|s| s.contains("IF NOT EXISTS `db`.`clyote_stg_"))
    );
    assert_eq!(sent.iter().filter(|s| s.starts_with("EXCHANGE")).count(), 1);
}

#[test]
fn a_stream_an_earlier_attempt_published_is_not_published_again() {
    for mode in [WriteMode::Overwrite, WriteMode::Append] {
        let mut wire = Wire::default().reply(
            "SELECT status, payload",
            format!(
                "{}{}",
                marker_row("publishing", "a1", 2),
                marker_row("published", "a1", 2)
            ),
        );
        let published = publish(&mut wire, mode, "a2", &rows()).unwrap();
        assert_eq!(published[0].records, 2);
        let old = format!("DROP TABLE IF EXISTS `db`.`{}`", staging("a1"));
        assert_eq!(wire.sent(), vec![markers_query(), old.clone(), old]);
    }
}

#[test]
fn markers_reduce_to_the_state_of_one_stream() {
    let marker = |attempt: &str| PublicationMarker {
        stream_key: "users".to_owned(),
        attempt_id: attempt.to_owned(),
        staging_table: staging(attempt),
        target_table: "clyote_users".to_owned(),
        rows: 2,
        cursor: None,
        end: None,
    };
    let intent = ("publishing".to_owned(), marker("a1"));
    let confirmed = ("published".to_owned(), marker("a1"));
    assert_eq!(prior_publication(&[], "users"), PriorPublication::None);
    assert_eq!(
        prior_publication(std::slice::from_ref(&intent), "users"),
        PriorPublication::Unconfirmed(vec![marker("a1")])
    );
    assert_eq!(
        prior_publication(&[intent.clone(), confirmed], "users"),
        PriorPublication::Published(marker("a1"))
    );
    assert_eq!(
        prior_publication(&[intent], "orders"),
        PriorPublication::None
    );
}

#[test]
fn a_marker_that_names_a_table_outside_the_staging_prefix_is_refused() {
    let payload = json!({"stream_key": "users", "attempt_id": "a1", "staging_table": "clyote_users", "target_table": "clyote_users", "rows": 2}).to_string();
    let mut wire = Wire::default().reply(
        "SELECT status, payload",
        format!("{}\n", json!({"status": "publishing", "payload": payload})),
    );
    assert_eq!(
        publish(&mut wire, WriteMode::Overwrite, "a2", &rows()),
        Err("control_state_invalid")
    );
    assert_eq!(wire.statements.len(), 1);
}

// An append checks the columns of an existing table before it writes.

#[test]
fn an_append_into_a_table_with_other_columns_is_refused_before_any_write() {
    for layout in [
        // An older layout that lacks a column.
        "{\"name\":\"id\",\"type\":\"Int64\"}\n",
        // The same columns in another order.
        "{\"name\":\"_clyote_metadata_json\",\"type\":\"String\"}\n{\"name\":\"id\",\"type\":\"Int64\"}\n",
        // The same names with another type.
        "{\"name\":\"id\",\"type\":\"String\"}\n{\"name\":\"_clyote_metadata_json\",\"type\":\"String\"}\n",
    ] {
        let mut wire = Wire::default().reply("FROM system.columns", layout);
        assert_eq!(
            publish(&mut wire, WriteMode::Append, "a1", &rows()),
            Err("append_layout_mismatch")
        );
        assert_eq!(wire.sent(), vec![markers_query(), LAYOUT_QUERY.to_owned()]);
    }
}

#[test]
fn an_append_into_a_matching_or_absent_table_stages_then_inserts() {
    for layout in [
        "",
        "{\"name\":\"id\",\"type\":\"Int64\"}\n{\"name\":\"_clyote_metadata_json\",\"type\":\"String\"}\n",
    ] {
        let mut wire = Wire::default()
            .reply("FROM system.columns", layout)
            .reply("SELECT count() FROM `db`.`clyote_stg_", "2\n");
        publish(&mut wire, WriteMode::Append, "a1", &rows()).unwrap();
        let stg = format!("`db`.`{}`", staging("a1"));
        let definition =
            "(`id` Int64, `_clyote_metadata_json` String) ENGINE = MergeTree() ORDER BY tuple()";
        assert_eq!(
            wire.sent(),
            vec![
                markers_query(),
                LAYOUT_QUERY.to_owned(),
                format!("DROP TABLE IF EXISTS {stg}"),
                format!("CREATE TABLE {stg} {definition}"),
                format!("INSERT INTO {stg} FORMAT JSONEachRow"),
                format!("SELECT count() FROM {stg} FORMAT TabSeparated"),
                format!("CREATE TABLE IF NOT EXISTS {TARGET} {definition}"),
                control_insert(),
                format!(
                    "INSERT INTO {TARGET} (`id`, `_clyote_metadata_json`) SELECT `id`, `_clyote_metadata_json` FROM {stg}"
                ),
                control_insert(),
                format!("DROP TABLE IF EXISTS {stg}"),
            ]
        );
    }
}

#[test]
fn an_unconfirmed_append_is_counted_in_the_target_before_anything_is_replayed() {
    let count =
        "WHERE JSONExtractString(toString(`_clyote_metadata_json`), 'run_id') = {run:String}";
    let run = |landed: &str| {
        let mut wire = Wire::default()
            .reply("SELECT status, payload", marker_row("publishing", "a1", 2))
            .reply(IN_FLIGHT, "0\n")
            .reply(count, format!("{landed}\n"))
            .reply("SELECT count() FROM `db`.`clyote_stg_", "2\n");
        let result = publish(&mut wire, WriteMode::Append, "a2", &rows());
        (result, wire)
    };
    let appends = |wire: &Wire| {
        wire.statements
            .iter()
            .filter(|s| s.starts_with(&format!("INSERT INTO {TARGET} (")))
            .count()
    };

    // Every row of the run is in the target: the append landed and is only confirmed.
    let (result, wire) = run("2");
    let published = result.unwrap();
    assert_eq!((published[0].records, published[0].earlier), (2, true));
    assert_eq!(appends(&wire), 0);
    assert!(
        wire.bodies
            .iter()
            .any(|b| b.contains("\"status\":\"published\""))
    );

    // No row of the run is in the target: the append is sent, once.
    let (result, wire) = run("0");
    let published = result.unwrap();
    assert_eq!((published[0].records, published[0].earlier), (2, false));
    assert_eq!(appends(&wire), 1);

    // Part of the rows are in the target: replaying would duplicate them, so the run stops.
    let (result, wire) = run("1");
    assert_eq!(result, Err("append_publication_incomplete"));
    assert_eq!(appends(&wire), 0);
}

/// The rows of a stream that an earlier attempt published stand, so how that attempt read the
/// stream to its end, or not, stands too, whatever this attempt read.
#[test]
fn a_published_stream_ends_as_the_attempt_that_published_it_read_it() {
    use StreamEnd::{Ended, Left};
    let marker = |status: &str, end: Option<StreamEnd>| {
        let mut row: Value = serde_json::from_str(&marker_row(status, "a1", 2)).unwrap();
        let mut payload: Value = serde_json::from_str(row["payload"].as_str().unwrap()).unwrap();
        // A marker of release 0.1.8 has no such field.
        assert!(payload.get("end").is_none());
        if let Some(end) = end {
            payload["end"] = serde_json::to_value(end).unwrap();
        }
        row["payload"] = Value::String(payload.to_string());
        format!("{row}\n")
    };
    for status in ["publishing", "published"] {
        for (published, read) in [(Some(Left), Ended), (Some(Ended), Left), (None, Ended)] {
            let mut wire = Wire::default()
                .reply("SELECT status, payload", marker(status, published))
                .reply(IN_FLIGHT, "0\n")
                .reply("WHERE JSONExtractString", "2\n");
            let mut streams =
                publish_read(&mut wire, WriteMode::Append, "a2", &rows(), Some(read)).unwrap();
            assert_eq!(streams[0].end, published, "{status}");
            assert!(streams[0].earlier, "{status}");

            // The record of the run names the ended streams when another was left.
            streams.push(PublishedStream {
                stream_key: "orders".to_owned(),
                end: Some(Left),
                ..streams[0].clone()
            });
            let ended = if published == Some(Ended) {
                vec!["users".to_owned()]
            } else {
                Vec::new()
            };
            assert_eq!(
                TerminalRecord::of(&streams),
                TerminalRecord {
                    windows_remaining: true,
                    ended_streams: ended,
                }
            );
        }
    }
    // The marker of a stream that this attempt publishes says how it read it.
    let mut wire = Wire::default().reply("SELECT count() FROM `db`.`clyote_stg_", "2\n");
    let streams = publish_read(&mut wire, WriteMode::Append, "a1", &rows(), Some(Ended)).unwrap();
    let marked = |body: &&String| body.contains(r#"\"end\":\"ended\""#);
    assert_eq!(wire.bodies.iter().filter(marked).count(), 2);
    // Nothing is left, so the record is the one that every release writes.
    let record = serde_json::to_string(&TerminalRecord::of(&streams)).unwrap();
    assert_eq!(record, "{}");
}

// overwrite_deduped publishes a complete staged replacement.

#[test]
fn overwrite_deduped_exchanges_a_complete_replacement_and_never_inserts_into_the_target() {
    let mut wire = Wire::default().reply("SELECT count() FROM `db`.`clyote_stg_", "2\n");
    publish(&mut wire, WriteMode::OverwriteDeduped, "a1", &rows()).unwrap();
    let stg = format!("`db`.`{}`", staging("a1"));
    let definition = "(`id` Int64, `_clyote_metadata_json` String, `_clyote_version` UInt64) ENGINE = ReplacingMergeTree(`_clyote_version`) ORDER BY (`id`)";
    assert_eq!(
        wire.sent(),
        vec![
            markers_query(),
            format!("DROP TABLE IF EXISTS {stg}"),
            format!("CREATE TABLE {stg} {definition}"),
            format!("INSERT INTO {stg} FORMAT JSONEachRow"),
            format!("SELECT count() FROM {stg} FORMAT TabSeparated"),
            format!("CREATE TABLE IF NOT EXISTS {TARGET} {definition}"),
            control_insert(),
            format!("EXCHANGE TABLES {TARGET} AND {stg}"),
            control_insert(),
            format!("DROP TABLE IF EXISTS {stg}"),
        ]
    );
    // Each staged row carries the version of the run, so the staging table is a whole table.
    for line in wire.bodies[3].lines() {
        assert_eq!(
            serde_json::from_str::<Value>(line).unwrap()["_clyote_version"],
            7
        );
    }
}

// An incremental stream appends: the committed cursor lives in the publication markers, and a
// replacement would drop the rows an earlier run kept.

#[test]
fn incremental_selections_are_accepted_with_append_only() {
    assert!(CLICKHOUSE_MODE_PAIRS.iter().any(|pair| {
        pair.source == SourceSyncMode::Incremental && pair.destination == WriteMode::Append
    }));
    assert!(
        CLICKHOUSE_MODE_PAIRS
            .iter()
            .filter(|pair| pair.source == SourceSyncMode::Incremental)
            .all(|pair| pair.destination == WriteMode::Append)
    );
    let _ = clyote_clickhouse::register();
    let append = json!({"type": "clickhouse", "write_mode": "append"});
    for source in [SourceSyncMode::FullRefresh, SourceSyncMode::Incremental] {
        assert!(
            preflight_operation(
                "clickhouse",
                DestinationOperation::NativeRun,
                &append,
                &[source],
            )
            .is_ok()
        );
    }
    let overwrite = json!({"type": "clickhouse", "write_mode": "overwrite"});
    let refused = preflight_operation(
        "clickhouse",
        DestinationOperation::NativeRun,
        &overwrite,
        &[SourceSyncMode::Incremental],
    )
    .unwrap_err();
    assert_eq!(refused.code, "CLY-SYNC-DESTINATION-INCOMPATIBLE");
    let deduped = json!({"type": "clickhouse", "write_mode": "append_deduped"});
    let refused = preflight_operation(
        "clickhouse",
        DestinationOperation::NativeRun,
        &deduped,
        &[SourceSyncMode::Incremental],
    )
    .unwrap_err();
    assert_eq!(refused.code, "CLY-DESTINATION-WRITE-MODE-UNSUPPORTED");

    // Validation names the stream that asked for it, and the setting it needs.
    let contract = &clyote_core::destinations::registered("clickhouse")
        .unwrap()
        .contract;
    let document = |write_mode: &str| {
        json!({
            "type": "clickhouse",
            "url": "https://ch.invalid",
            "database": "db",
            "schema": {"type": "object"},
            "user_secret": "u",
            "password_secret": "p",
            "write_mode": write_mode,
        })
    };
    let selection = |mode: &str| clyote_core::destinations::StreamSelection {
        index: 3,
        name: None,
        sync_mode: Some(mode.to_owned()),
        primary_key: Ok(None),
        cursor: None,
    };
    assert!(
        contract
            .validate(&document("append"), &[selection("incremental")])
            .is_empty()
    );
    assert!(
        contract
            .validate(&document("overwrite"), &[selection("full_refresh")])
            .is_empty()
    );
    let errors = contract.validate(&document("overwrite"), &[selection("incremental")]);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code, "CLY-SYNC-DESTINATION-INCOMPATIBLE");
    assert_eq!(errors[0].path, "/streams/3/sync_mode");
    assert!(errors[0].message.contains("write_mode append"));
}

/// The control table is the state of a stream: the generation of a run is one more than the number
/// of other runs of the pipeline that published it, asked for by stream and with the run's own
/// markers left out, so a retry of the run takes the same generation.
#[test]
fn a_stream_takes_one_more_than_the_runs_that_published_it() {
    let client = ClickHouseClient::with_credentials("https://ch.invalid", "db", "u", "p").unwrap();
    let control = ClickHouseControlStore::new("db", "clyote");
    let generation = |published: &str| {
        let mut wire = Wire::default().reply("uniqExact(run_id)", published);
        let generation = control
            .stream_generation(&client, &mut wire, "conn", "run-3", "[null,\"users\"]")
            .unwrap();
        let sent = wire.sent();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("run_id != {run:String}"));
        assert!(sent[0].contains("status = 'published'"));
        assert!(sent[0].contains("JSONExtractString(payload, 'stream_key') = {stream:String}"));
        generation
    };
    assert_eq!(
        generation("0\n"),
        1,
        "a stream nothing published has its first generation"
    );
    assert_eq!(generation("1\n"), 2);
    assert_eq!(generation("4\n"), 5);
    let mut wire = Wire::default().reply("uniqExact(run_id)", "many\n");
    assert_eq!(
        control.stream_generation(&client, &mut wire, "conn", "run-3", "[null,\"users\"]"),
        Err("clickhouse_response_invalid")
    );
}

// An append whose statement the server still runs is never counted or replayed.

#[test]
fn an_append_the_server_still_runs_is_neither_counted_nor_replayed() {
    // The first attempt timed out at the client, and the server is still executing its insert.
    let mut wire = Wire::default()
        .reply("SELECT status, payload", marker_row("publishing", "a1", 2))
        .reply(IN_FLIGHT, "1\n")
        .reply("SELECT count() FROM `db`.`clyote_stg_", "2\n");
    assert_eq!(
        publish(&mut wire, WriteMode::Append, "a2", &rows()),
        Err("append_in_flight")
    );
    assert!(
        !wire
            .statements
            .iter()
            .any(|s| s.starts_with("INSERT INTO `db`.`clyote_users` (")
                || s.starts_with("CREATE TABLE")
                || s.contains("JSONExtractString")),
        "{:?}",
        wire.statements
    );
}

#[test]
fn every_attempt_names_the_append_statement_by_run_and_stream() {
    let query_id = |attempt: &str| {
        let mut wire = Wire::default()
            .reply("SELECT count() FROM `db`.`clyote_stg_", "2\n")
            .reply(IN_FLIGHT, "0\n");
        publish(&mut wire, WriteMode::Append, attempt, &rows()).unwrap();
        let index = wire
            .statements
            .iter()
            .position(|s| s.starts_with("INSERT INTO `db`.`clyote_users` ("))
            .unwrap();
        Url::parse(&wire.urls[index])
            .unwrap()
            .query_pairs()
            .find(|(key, _)| key == "query_id")
            .map(|(_, value)| value.into_owned())
            .unwrap()
    };
    assert_eq!(query_id("a1"), query_id("a2"));
    assert!(query_id("a1").starts_with("clyote-append-"));
}

#[test]
fn an_append_reconciles_against_the_attempt_whose_row_count_it_landed() {
    // Attempt a1 read 3 rows and never landed them. Attempt a2 read 2 rows, recorded its intent
    // and landed them. A third attempt finds 2 rows of the run: a2 landed, and a1's count of 3 is
    // no reason to call the append incomplete.
    let markers = format!(
        "{}{}",
        marker_row("publishing", "a1", 3),
        marker_row("publishing", "a2", 2)
    );
    let mut wire = Wire::default()
        .reply("SELECT status, payload", markers)
        .reply(IN_FLIGHT, "0\n")
        .reply("JSONExtractString", "2\n");
    let published = publish(&mut wire, WriteMode::Append, "a3", &rows()).unwrap();
    assert_eq!(published[0].records, 2);
    assert!(
        !wire
            .statements
            .iter()
            .any(|s| s.starts_with("INSERT INTO `db`.`clyote_users` (")),
        "{:?}",
        wire.statements
    );
    assert!(
        wire.bodies
            .iter()
            .any(|b| b.contains("\"status\":\"published\"") && b.contains(&staging("a2")))
    );

    // A count that no attempt recorded stays refused.
    let markers = format!(
        "{}{}",
        marker_row("publishing", "a1", 3),
        marker_row("publishing", "a2", 2)
    );
    let mut wire = Wire::default()
        .reply("SELECT status, payload", markers)
        .reply(IN_FLIGHT, "0\n")
        .reply("JSONExtractString", "4\n");
    assert_eq!(
        publish(&mut wire, WriteMode::Append, "a3", &rows()),
        Err("append_publication_incomplete")
    );
}

#[test]
fn the_lease_is_renewed_and_checked_before_a_stream_becomes_visible() {
    let lease = clyote_clickhouse::control::Lease {
        pipeline_id: "conn".to_owned(),
        run_id: "run-1".to_owned(),
        attempt_id: "a1".to_owned(),
        owner: "owner".to_owned(),
        ttl_ms: 120_000,
    };
    let run = |rivals: &'static str| {
        let client =
            ClickHouseClient::with_credentials("https://ch.invalid", "db", "u", "p").unwrap();
        let control = ClickHouseControlStore::new("db", "clyote");
        let columns = columns();
        let key = ["id".to_owned()];
        let mut wire = Wire::default()
            .reply("SELECT count() FROM (SELECT run_id", rivals)
            .reply("SELECT count() FROM `db`.`clyote_stg_", "2\n");
        let result = Publisher {
            client: &client,
            control: &control,
            write_mode: WriteMode::Overwrite,
            pipeline_id: "conn",
            run_id: "run-1",
            attempt_id: "a1",
            version: 7,
            lease: Some(&lease),
        }
        .publish(
            &mut wire,
            &[StreamRows {
                columns: &columns,
                stream_key: "users",
                primary_key: &key,
                rows: &rows(),
                cursor: None,
                end: None,
            }],
        );
        (result, wire)
    };
    let position =
        |wire: &Wire, needle: &str| wire.statements.iter().position(|s| s.contains(needle));

    // Nobody else holds the pipeline: the claim is renewed, then the intent is recorded.
    let (result, wire) = run("0\n");
    result.unwrap();
    let renewed = position(&wire, "clyote_lease_log` (pipeline_id").unwrap();
    let intent = wire
        .bodies
        .iter()
        .position(|b| b.contains("\"status\":\"publishing\""))
        .unwrap();
    assert!(renewed < intent);

    // Another run claimed the pipeline while this one loaded: nothing becomes visible.
    let (result, wire) = run("1\n");
    assert_eq!(result, Err("lease_lost"));
    assert!(position(&wire, "EXCHANGE").is_none());
    assert!(
        !wire
            .bodies
            .iter()
            .any(|b| b.contains("\"status\":\"publishing\""))
    );
}
