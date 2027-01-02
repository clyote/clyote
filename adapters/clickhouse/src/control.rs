//! ClickHouse control table, insert-only lease log, and the publication markers that decide how
//! a retry recovers.

use crate::client::ClickHouseClient;
use crate::types::quote_identifier;
use clyote_core::commit::CursorCheckpoint;
use clyote_core::execution::{HttpPort, StreamTurns};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

/// One holder of the run lease of a pipeline. The lease is a claim in the insert-only log
/// `<table_prefix>_lease_log`; see [`ClickHouseControlStore::acquire_lease`] for what it does and
/// does not guarantee.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Lease {
    pub pipeline_id: String,
    pub run_id: String,
    pub attempt_id: String,
    pub owner: String,
    /// How long one claim lasts, in milliseconds of the server's clock.
    pub ttl_ms: u64,
}

impl Lease {
    fn params(&self) -> BTreeMap<String, String> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), self.pipeline_id.clone());
        params.insert("run".to_owned(), self.run_id.clone());
        params.insert("att".to_owned(), self.attempt_id.clone());
        params.insert("owner".to_owned(), self.owner.clone());
        params
    }
}

/// The control status of a stream whose visibility statement is about to be sent.
pub const STATUS_PUBLISHING: &str = "publishing";
/// The control status of a stream whose visibility statement the server confirmed.
pub const STATUS_PUBLISHED: &str = "published";
/// What the row that counts the failed attempts holds as its status; no control row has it.
const STATUS_FAILED_ATTEMPTS: &str = "failed_attempts";
/// The control status of a run whose every stream was published.
pub const STATUS_SUCCEEDED: &str = "succeeded";

/// The `generation` of the row that ends the claim of a run.
const RELEASED: u64 = 1;
/// The one that ends the claim of an attempt that was no run: it was refused with `lease_held`, or
/// it gave the stored result of its key. Every reader of the log takes a generation above 0 for the
/// end of the claim.
const WITHDRAWN: u64 = 2;

/// How many runs back the turns of the streams are counted. It bounds the answer of the server; the
/// count ends by itself at the last run that left no work.
const COUNTED_RUNS: usize = 256;

/// The committed cursor of one incremental stream, as a publication marker carries it.
///
/// The cursor is part of the marker that records the rows it covers: it is written with the
/// `publishing` marker, before the visibility statement, and it counts as committed only when a
/// `published` marker carries it. There is no other place a cursor is kept, so it cannot advance
/// without the publication it belongs to. It can stay behind a publication the server confirmed
/// when the `published` marker is not written after the visibility statement succeeded. A retry
/// of the same run then confirms the rows from the target and writes the marker with the
/// cursor, so the rows stay once. A new run reads the older cursor and publishes the range
/// again: the delivery is at-least-once.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CursorRecord {
    /// The generation the publishing run gave the stream. A later run always has a higher one,
    /// so the committed cursor is the one with the highest generation, whatever the clocks of
    /// the machines that wrote the markers say.
    pub generation: i64,
    pub checkpoint: CursorCheckpoint,
}

/// How the read of a published stream ended, where its source says so.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamEnd {
    /// With work left for the next run.
    Left,
    /// At the end of its table.
    Ended,
}

/// What the `succeeded` record of a run says beside its status: `{}` for a run that left no work.
/// Release 0.1.8 reads the status only.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TerminalRecord {
    /// See [`clyote_core::commit::RunManifest::windows_remaining`].
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub windows_remaining: bool,
    /// See [`clyote_core::commit::RunManifest::ended_streams`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ended_streams: Vec<String>,
}

/// What the runs before this one left, for the order in which a source reads its tables.
///
/// The runs are in the order of the clocks that recorded them, so clocks that differ can change
/// which stream begins a run, and nothing else.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EarlierRuns {
    /// The ones that succeeded, the newest first: for each that left work, the streams that were
    /// where they are now and had not reached their end, and `None` for one that left none.
    waiting: Vec<Option<BTreeSet<String>>>,
    /// How many attempts took the lease after the newest of them and did not succeed.
    failed: usize,
}

impl EarlierRuns {
    /// From the rows of [`ClickHouseControlStore::recorded_runs`]. A row that does not read
    /// counts for nothing.
    fn of(rows: &[serde_json::Value]) -> Self {
        #[derive(Default)]
        struct Run<'a> {
            recorded: &'a str,
            left: bool,
            waiting: BTreeSet<String>,
            settled: BTreeSet<String>,
        }
        let mut runs: BTreeMap<&str, Run<'_>> = BTreeMap::new();
        let mut failed = 0;
        for row in rows {
            let text = |key: &str| row.get(key).and_then(serde_json::Value::as_str);
            let (Some(run), Some(record)) = (text("run_id"), text("record")) else {
                continue;
            };
            match text("status") {
                Some(STATUS_FAILED_ATTEMPTS) => failed = record.parse().unwrap_or(0),
                Some(STATUS_SUCCEEDED) => {
                    let of_run = runs.entry(run).or_default();
                    of_run.recorded = of_run.recorded.max(text("recorded").unwrap_or_default());
                    of_run.left |= serde_json::from_str::<TerminalRecord>(record)
                        .is_ok_and(|record| record.windows_remaining);
                }
                Some(STATUS_PUBLISHED) => {
                    let Some(stream) = text("stream").map(str::to_owned) else {
                        continue;
                    };
                    let of_run = runs.entry(run).or_default();
                    if row.get("settled").and_then(serde_json::Value::as_u64) == Some(0) {
                        of_run.waiting.insert(stream);
                    } else {
                        of_run.settled.insert(stream);
                    }
                }
                _ => {}
            }
        }
        let mut runs: Vec<Run<'_>> = runs.into_values().collect();
        runs.sort_by(|a, b| b.recorded.cmp(a.recorded));
        Self {
            waiting: runs
                .into_iter()
                .map(|run| {
                    run.left
                        .then(|| run.waiting.difference(&run.settled).cloned().collect())
                })
                .collect(),
            failed,
        }
    }

    /// See [`clyote_core::execution::LeaseSupervisor::stream_turns`].
    pub fn turns(&self, streams: &[&str]) -> StreamTurns {
        let waited = streams
            .iter()
            .map(|stream| {
                self.waiting
                    .iter()
                    .take_while(|run| run.as_ref().is_some_and(|run| run.contains(*stream)))
                    .count()
            })
            .collect();
        StreamTurns {
            waited,
            failed: self.failed,
        }
    }
}

/// What a publication marker records about one stream of one attempt. It is written to the
/// control table once before the visibility statement (`publishing`) and once after the server
/// confirmed it (`published`), so a later attempt of the same run can tell what happened.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationMarker {
    pub stream_key: String,
    pub attempt_id: String,
    pub staging_table: String,
    pub target_table: String,
    pub rows: u64,
    /// The cursor the rows of this publication end at, for an incremental stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Box<CursorRecord>>,
    /// How the read behind these rows ended. Release 0.1.8 writes none and ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<StreamEnd>,
}

/// What earlier attempts of this run left behind for one stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PriorPublication {
    /// No earlier attempt reached the visibility statement.
    None,
    /// An earlier attempt recorded its intent and never recorded the confirmation: whether its
    /// visibility statement ran is unknown and must be reconciled before anything is replayed.
    Unconfirmed(Vec<PublicationMarker>),
    /// An earlier attempt published this stream and the server confirmed it.
    Published(PublicationMarker),
}

/// Reduce the markers of one run, in the order they were recorded, to the state of one stream.
pub fn prior_publication(
    markers: &[(String, PublicationMarker)],
    stream_key: &str,
) -> PriorPublication {
    let of_stream = || {
        markers
            .iter()
            .filter(move |(_, marker)| marker.stream_key == stream_key)
    };
    if let Some((_, marker)) = of_stream().find(|(status, _)| status == STATUS_PUBLISHED) {
        return PriorPublication::Published(marker.clone());
    }
    let intents: Vec<PublicationMarker> = of_stream()
        .filter(|(status, _)| status == STATUS_PUBLISHING)
        .map(|(_, marker)| marker.clone())
        .collect();
    if intents.is_empty() {
        PriorPublication::None
    } else {
        PriorPublication::Unconfirmed(intents)
    }
}

/// Hexadecimal SHA-256 of the parts joined by `|`.
pub fn digest_parts(parts: &[&str]) -> String {
    let mut hasher = Sha256::new();
    for (index, part) in parts.iter().enumerate() {
        if index > 0 {
            hasher.update(b"|");
        }
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

/// Deterministic `insert_deduplication_token` derived from pipeline, run key, and stream key.
pub fn deduplication_token(pipeline_id: &str, run_key: &str, stream_key: &str) -> String {
    digest_parts(&[pipeline_id, run_key, stream_key])
}

/// The `query_id` of the statement that appends the rows of one stream of one run. It does not
/// contain the attempt, so a retry names the statement an earlier attempt sent.
pub fn append_query_id(pipeline_id: &str, run_id: &str, stream_key: &str) -> String {
    format!(
        "clyote-append-{}",
        &digest_parts(&[pipeline_id, run_id, stream_key])[..32]
    )
}

pub struct ClickHouseControlStore {
    pub database: String,
    pub table_prefix: String,
}

impl ClickHouseControlStore {
    pub fn new(database: impl Into<String>, table_prefix: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            table_prefix: table_prefix.into(),
        }
    }

    pub fn control_table(&self) -> String {
        format!(
            "{}.{}",
            quote_identifier(&self.database),
            quote_identifier(&format!("{}_control", self.table_prefix))
        )
    }

    pub fn lease_table(&self) -> String {
        format!(
            "{}.{}",
            quote_identifier(&self.database),
            quote_identifier(&format!("{}_lease_log", self.table_prefix))
        )
    }

    pub fn ensure_tables(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
    ) -> Result<(), &'static str> {
        let control_sql = format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                pipeline_id String, \
                run_id String, \
                status String, \
                recorded_at DateTime64(6, 'UTC'), \
                payload String\
            ) ENGINE = MergeTree() ORDER BY (pipeline_id, run_id)",
            self.control_table()
        );
        client.execute_sql(http, &control_sql, &BTreeMap::new(), None)?;

        let lease_sql = format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                pipeline_id String, \
                run_id String, \
                attempt_id String, \
                owner String, \
                acquired_at_ms Int64, \
                expires_at_ms Int64, \
                generation UInt64\
            ) ENGINE = MergeTree() ORDER BY (pipeline_id, generation, acquired_at_ms)",
            self.lease_table()
        );
        client.execute_sql(http, &lease_sql, &BTreeMap::new(), None)?;
        Ok(())
    }

    /// Take the run lease of the pipeline, or fail with `lease_held`.
    ///
    /// ClickHouse has no conditional write, so the lease is built from an insert-only log and a
    /// read that follows the writer's own insert: the claim is inserted (the server's clock sets
    /// its start and its end), then every live claim of another holder is counted. A writer that
    /// finds none proceeds; a writer that finds one withdraws its own claim and fails. Two
    /// writers can therefore both fail, never both proceed: the writer whose insert finished
    /// last reads the claim of the other. This holds on one server, where a finished insert is
    /// visible to the next read. It does not fence a holder that stalls longer than `ttl_ms`.
    ///
    /// # Errors
    /// `lease_held` when another holder has a live claim, or the code of the statement that failed.
    pub fn acquire_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        self.claim_lease(client, http, lease)?;
        if self.rival_claims(client, http, lease)? > 0 {
            self.withdraw_lease(client, http, lease)?;
            return Err("lease_held");
        }
        Ok(())
    }

    /// Extend the claim of a holder and check that nobody else claimed meanwhile.
    ///
    /// # Errors
    /// `lease_lost` when another holder has a live claim, or the code of the statement that failed.
    pub fn renew_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        self.claim_lease(client, http, lease)?;
        if self.rival_claims(client, http, lease)? > 0 {
            return Err("lease_lost");
        }
        Ok(())
    }

    /// Insert one claim row. `generation` is `0` for a claim, [`RELEASED`] or [`WITHDRAWN`] for
    /// its end.
    pub fn claim_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        let mut params = lease.params();
        params.insert("ttl".to_owned(), lease.ttl_ms.to_string());
        let sql = format!(
            "INSERT INTO {} (pipeline_id, run_id, attempt_id, owner, acquired_at_ms, expires_at_ms, generation) SELECT {{conn:String}}, {{run:String}}, {{att:String}}, {{owner:String}}, toUnixTimestamp64Milli(now64(3)), toUnixTimestamp64Milli(now64(3)) + {{ttl:UInt64}}, toUInt64(0)",
            self.lease_table()
        );
        client.execute_sql(http, &sql, &params, None)?;
        Ok(())
    }

    /// End the claim of a holder by inserting its release row.
    pub fn release_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        self.end_claim(client, http, lease, RELEASED)
    }

    /// End the claim of an attempt that was no run. It frees the pipeline as
    /// [`Self::release_lease`] does, and [`Self::recorded_runs`] leaves the attempt out.
    pub fn withdraw_lease(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(), &'static str> {
        self.end_claim(client, http, lease, WITHDRAWN)
    }

    fn end_claim(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
        generation: u64,
    ) -> Result<(), &'static str> {
        let sql = format!(
            "INSERT INTO {} (pipeline_id, run_id, attempt_id, owner, acquired_at_ms, expires_at_ms, generation) SELECT {{conn:String}}, {{run:String}}, {{att:String}}, {{owner:String}}, toUnixTimestamp64Milli(now64(3)), toUInt64(0), toUInt64({generation})",
            self.lease_table()
        );
        client.execute_sql(http, &sql, &lease.params(), None)?;
        Ok(())
    }

    /// The number of holders other than `lease` whose claim is live: not released and not past
    /// its end on the server's clock.
    pub fn rival_claims(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<u64, &'static str> {
        let sql = format!(
            "SELECT count() FROM (SELECT run_id, attempt_id, owner FROM {} WHERE pipeline_id = {{conn:String}} GROUP BY run_id, attempt_id, owner HAVING max(generation) = 0 AND max(expires_at_ms) > toUnixTimestamp64Milli(now64(3)) AND NOT (run_id = {{run:String}} AND attempt_id = {{att:String}} AND owner = {{owner:String}})) FORMAT TabSeparated",
            self.lease_table()
        );
        client
            .execute_sql(http, &sql, &lease.params(), None)?
            .body
            .trim()
            .parse()
            .map_err(|_| "clickhouse_response_invalid")
    }

    /// Whether the server still runs a statement named `query_id`.
    pub fn query_in_flight(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        query_id: &str,
    ) -> Result<bool, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("qid".to_owned(), query_id.to_owned());
        let running: u64 = client
            .execute_sql(
                http,
                "SELECT count() FROM system.processes WHERE query_id = {qid:String} FORMAT TabSeparated",
                &params,
                None,
            )?
            .body
            .trim()
            .parse()
            .map_err(|_| "clickhouse_response_invalid")?;
        Ok(running > 0)
    }

    /// The `succeeded` record of a run, when it has one.
    ///
    /// # Errors
    /// `control_state_invalid` when it does not read, or the code of the statement that failed.
    pub fn terminal_record(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        pipeline_id: &str,
        run_id: &str,
    ) -> Result<Option<TerminalRecord>, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), pipeline_id.to_owned());
        params.insert("run".to_owned(), run_id.to_owned());
        let sql = format!(
            "SELECT payload FROM {} WHERE pipeline_id = {{conn:String}} AND run_id = {{run:String}} AND status = '{STATUS_SUCCEEDED}' ORDER BY recorded_at LIMIT 1 FORMAT JSONEachRow",
            self.control_table()
        );
        let rows = client.query_json_rows(http, &sql, &params)?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        row.get("payload")
            .and_then(serde_json::Value::as_str)
            .and_then(|payload| serde_json::from_str(payload).ok())
            .map(Some)
            .ok_or("control_state_invalid")
    }

    /// [`Self::terminal_record`] of a run, and in the same statement what the runs that succeeded
    /// before it left, back to the last one that left no work. A server that refuses the statement
    /// is asked for the record alone: the order of the streams is never why a run fails.
    ///
    /// # Errors
    /// As [`Self::terminal_record`].
    pub fn recorded_runs(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        lease: &Lease,
    ) -> Result<(Option<TerminalRecord>, EarlierRuns), &'static str> {
        let mut params = lease.params();
        params.remove("owner");
        let control = self.control_table();
        let log = self.lease_table();
        let succeeded = format!(
            "SELECT run_id FROM {control} WHERE pipeline_id = {{conn:String}} AND status = '{STATUS_SUCCEEDED}'"
        );
        // The runs after the last one that read every stream to its end, the newest first.
        let counted = format!(
            "{succeeded} AND run_id != {{run:String}} AND recorded_at > (SELECT max(recorded_at) FROM {control} WHERE pipeline_id = {{conn:String}} AND status = '{STATUS_SUCCEEDED}' AND run_id != {{run:String}} AND NOT JSONExtractBool(payload, 'windows_remaining')) GROUP BY run_id ORDER BY max(recorded_at) DESC LIMIT {COUNTED_RUNS}"
        );
        // An attempt counts as failed when one claim of it was not withdrawn. The count begins after
        // the last claim of a run that succeeded, and there too a withdrawn attempt is left out: a
        // stored result that is given again after a failed run does not hide that run.
        let failed = format!(
            "SELECT 1 FROM {log} WHERE pipeline_id = {{conn:String}} AND NOT (run_id = {{run:String}} AND attempt_id = {{att:String}}) AND run_id NOT IN ({succeeded}) AND acquired_at_ms > (SELECT max(acquired_at_ms) FROM {log} WHERE pipeline_id = {{conn:String}} AND generation = 0 AND run_id IN ({succeeded}) AND (run_id, attempt_id) NOT IN (SELECT run_id, attempt_id FROM {log} WHERE pipeline_id = {{conn:String}} AND generation = {WITHDRAWN})) GROUP BY run_id, attempt_id HAVING countIf(generation = 0) > countIf(generation = {WITHDRAWN})"
        );
        // A marker holds the whole cursor, so only what the count needs of it is sent: a stream
        // whose marker has a cursor moved, and one that ended had no more rows. The attempts are
        // compared on the clock of the server only, which dates every claim.
        let sql = format!(
            "SELECT run_id, status, if(status = '{STATUS_SUCCEEDED}', payload, '') AS record, if(status = '{STATUS_PUBLISHED}', JSONExtractString(payload, 'stream_key'), '') AS stream, toUInt8(JSONHas(payload, 'cursor') OR JSONExtractString(payload, 'end') = 'ended') AS settled, toString(recorded_at) AS recorded FROM {control} WHERE pipeline_id = {{conn:String}} AND ((run_id = {{run:String}} AND status = '{STATUS_SUCCEEDED}') OR (status IN ('{STATUS_PUBLISHED}', '{STATUS_SUCCEEDED}') AND run_id IN ({counted}))) UNION ALL SELECT '', '{STATUS_FAILED_ATTEMPTS}', toString(count()), '', toUInt8(0), '' FROM ({failed}) FORMAT JSONEachRow"
        );
        let Ok(rows) = client.query_json_rows(http, &sql, &params) else {
            let record = self.terminal_record(client, http, &lease.pipeline_id, &lease.run_id)?;
            return Ok((record, EarlierRuns::default()));
        };
        let text = |row: &serde_json::Value, key: &str| {
            row.get(key)
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        };
        let record = rows
            .iter()
            .filter(|row| text(row, "run_id").as_deref() == Some(&lease.run_id))
            .min_by_key(|row| text(row, "recorded"))
            .map(|row| {
                text(row, "record")
                    .and_then(|record| serde_json::from_str(&record).ok())
                    .ok_or("control_state_invalid")
            })
            .transpose()?;
        Ok((record, EarlierRuns::of(&rows)))
    }

    /// The generation a run gives a stream: one more than the number of other runs of the
    /// pipeline that published the stream. The control table is the only state of the
    /// stream, and a publication marker with the status `published` is the record that a run
    /// replaced or extended it. A retry of the same run counts the same runs and takes the same
    /// generation, because its own markers are left out.
    pub fn stream_generation(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        pipeline_id: &str,
        run_id: &str,
        stream_key: &str,
    ) -> Result<i64, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), pipeline_id.to_owned());
        params.insert("run".to_owned(), run_id.to_owned());
        params.insert("stream".to_owned(), stream_key.to_owned());
        let sql = format!(
            "SELECT uniqExact(run_id) FROM {} WHERE pipeline_id = {{conn:String}} AND run_id != {{run:String}} AND status = '{STATUS_PUBLISHED}' AND JSONExtractString(payload, 'stream_key') = {{stream:String}} FORMAT TabSeparated",
            self.control_table()
        );
        let resp = client.execute_sql(http, &sql, &params, None)?;
        let published: i64 = resp
            .body
            .trim()
            .parse()
            .map_err(|_| "clickhouse_response_invalid")?;
        published
            .checked_add(1)
            .filter(|generation| *generation > 0)
            .ok_or("control_state_invalid")
    }

    /// The committed cursor of one stream: the cursor of the `published` marker with the highest
    /// generation among the other runs of the pipeline. A marker of the run itself is left
    /// out, so a retry reads the range its first attempt read, and a stream that run already
    /// published keeps the cursor of that publication.
    pub fn committed_cursor(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        pipeline_id: &str,
        run_id: &str,
        stream_key: &str,
    ) -> Result<Option<CursorRecord>, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), pipeline_id.to_owned());
        params.insert("run".to_owned(), run_id.to_owned());
        params.insert("stream".to_owned(), stream_key.to_owned());
        let sql = format!(
            "SELECT payload FROM {} WHERE pipeline_id = {{conn:String}} AND run_id != {{run:String}} AND status = '{STATUS_PUBLISHED}' AND JSONExtractString(payload, 'stream_key') = {{stream:String}} AND JSONHas(payload, 'cursor') ORDER BY JSONExtractInt(payload, 'cursor', 'generation') DESC, recorded_at DESC LIMIT 1 FORMAT JSONEachRow",
            self.control_table()
        );
        let rows = client.query_json_rows(http, &sql, &params)?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let marker = row
            .get("payload")
            .and_then(serde_json::Value::as_str)
            .and_then(|payload| serde_json::from_str::<PublicationMarker>(payload).ok())
            .ok_or("control_state_invalid")?;
        marker
            .cursor
            .map(|cursor| Some(*cursor))
            .ok_or("control_state_invalid")
    }

    /// The publication markers of one run, in the order they were recorded.
    pub fn publication_markers(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        pipeline_id: &str,
        run_id: &str,
    ) -> Result<Vec<(String, PublicationMarker)>, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("conn".to_owned(), pipeline_id.to_owned());
        params.insert("run".to_owned(), run_id.to_owned());
        let sql = format!(
            "SELECT status, payload FROM {} WHERE pipeline_id = {{conn:String}} AND run_id = {{run:String}} AND status IN ('{STATUS_PUBLISHING}', '{STATUS_PUBLISHED}') ORDER BY recorded_at FORMAT JSONEachRow",
            self.control_table()
        );
        let mut markers = Vec::new();
        for row in client.query_json_rows(http, &sql, &params)? {
            let status = row
                .get("status")
                .and_then(serde_json::Value::as_str)
                .ok_or("control_state_invalid")?;
            let marker = row
                .get("payload")
                .and_then(serde_json::Value::as_str)
                .and_then(|payload| serde_json::from_str::<PublicationMarker>(payload).ok())
                .ok_or("control_state_invalid")?;
            markers.push((status.to_owned(), marker));
        }
        Ok(markers)
    }

    /// Record one publication marker of a stream.
    pub fn record_marker(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        pipeline_id: &str,
        run_id: &str,
        status: &str,
        marker: &PublicationMarker,
    ) -> Result<(), &'static str> {
        let payload = serde_json::to_string(marker).map_err(|_| "json_serialize_failed")?;
        self.record_terminal(client, http, pipeline_id, run_id, status, &payload)
    }

    pub fn record_terminal(
        &self,
        client: &ClickHouseClient,
        http: &mut (impl HttpPort + ?Sized),
        pipeline_id: &str,
        run_id: &str,
        status: &str,
        terminal_json: &str,
    ) -> Result<(), &'static str> {
        let row = serde_json::json!({
            "pipeline_id": pipeline_id,
            "run_id": run_id,
            "status": status,
            "recorded_at": chrono::Utc::now().format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
            "payload": terminal_json,
        });
        let body = format!("{}\n", row).into_bytes();
        client.insert_json_each_row(http, &self.control_table(), body, None)?;
        Ok(())
    }
}
