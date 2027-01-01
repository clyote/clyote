//! Publication of the rows of a run: validation of every stream, staging per attempt,
//! publication markers, and reconciliation of what an earlier attempt left behind.
//!
//! The server has no transaction that spans statements, so the order of the statements is the
//! guarantee. For one stream it is:
//!
//! 1. drop what an unconfirmed earlier attempt staged, after reconciling whether it published;
//! 2. create this attempt's own staging table and load every row into it;
//! 3. count the staged rows, and stop when the count is not the number of rows read;
//! 4. renew the run lease and record the `publishing` marker;
//! 5. send the visibility statement;
//! 6. record the `published` marker and drop the staging table. The rows are published by then,
//!    so a drop that fails is a warning.
//!
//! Nothing is sent for any stream before every stream passed validation: an overwrite with an
//! empty stream is refused, and an append into a table whose columns differ is refused.

use crate::client::ClickHouseClient;
use crate::control::{
    ClickHouseControlStore, CursorRecord, Lease, PriorPublication, PublicationMarker,
    STATUS_PUBLISHED, STATUS_PUBLISHING, StreamEnd, TerminalRecord, append_query_id,
    prior_publication,
};
use crate::sink::{
    ClickHouseRecordSink, create_staging_table_sql, create_target_table_sql, drop_table_sql,
    physical_layout, staging_prefix, staging_table_name, target_table_name,
};
use crate::types::{ClickHouseColumn, quote_identifier};
use clyote_core::commit::WriteMode;
use clyote_core::destinations::note_empty_overwrite;
use clyote_core::execution::HttpPort;
use clyote_core::output_contract::META_COLUMN;
use serde_json::Value;
use std::collections::BTreeMap;

/// The encoded rows of one selected stream.
pub struct StreamRows<'a> {
    pub stream_key: &'a str,
    pub primary_key: &'a [String],
    pub rows: &'a [Value],
    /// The cursor the rows of this stream end at: set for an incremental stream whose source
    /// proposed one. It is committed by the `published` marker of the stream, and by nothing else.
    pub cursor: Option<CursorRecord>,
    /// How the read of this stream ended.
    pub end: Option<StreamEnd>,
    /// The data columns of the stream's table, followed by the output contract columns.
    pub columns: &'a [ClickHouseColumn],
}

/// One stream this run made visible, by this attempt or by an earlier attempt of the same run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishedStream {
    pub stream_key: String,
    pub target_table: String,
    pub records: u64,
    /// How the read behind the published rows ended: of the attempt that published them, which
    /// may be an earlier one that read less, or more, than this one.
    pub end: Option<StreamEnd>,
    /// An earlier attempt of the run published the rows, so those this attempt read are put
    /// aside: they are in no table.
    pub earlier: bool,
    /// The staging table that could not be dropped after the publication.
    pub left_staging: Option<String>,
}

impl TerminalRecord {
    /// What the run of `published` leaves. It follows the published rows and not what this
    /// attempt read, whose rows are put aside for a stream that an earlier attempt published.
    pub fn of(published: &[PublishedStream]) -> Self {
        let named = |end: StreamEnd| {
            published
                .iter()
                .filter(move |stream| stream.end == Some(end))
                .map(|stream| stream.stream_key.clone())
        };
        let windows_remaining = named(StreamEnd::Left).next().is_some();
        Self {
            windows_remaining,
            ended_streams: named(StreamEnd::Ended)
                .filter(|_| windows_remaining)
                .collect(),
        }
    }
}

pub struct Publisher<'a> {
    pub client: &'a ClickHouseClient,
    pub control: &'a ClickHouseControlStore,
    pub write_mode: WriteMode,
    pub pipeline_id: &'a str,
    pub run_id: &'a str,
    pub attempt_id: &'a str,
    pub version: u64,
    /// The run lease, renewed and checked before each stream becomes visible. `None` only where
    /// no lease is held.
    pub lease: Option<&'a Lease>,
}

impl Publisher<'_> {
    /// Publish every stream, or change nothing when a stream fails validation.
    ///
    /// # Errors
    /// `empty_overwrite_rejected` when an overwrite has a stream with no rows and a table
    /// with rows,
    /// `append_layout_mismatch` when an append target holds other columns,
    /// `append_publication_incomplete` when an earlier attempt appended only part of its rows,
    /// `append_in_flight` when the server still runs the append of an earlier attempt,
    /// `lease_lost` when another run claimed the pipeline while this one was loading,
    /// `staging_incomplete` when the staging table does not hold every row, or the code of the
    /// statement that failed.
    pub fn publish(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        streams: &[StreamRows<'_>],
    ) -> Result<Vec<PublishedStream>, &'static str> {
        let exchanges = match self.write_mode {
            WriteMode::Overwrite | WriteMode::OverwriteDeduped => true,
            WriteMode::Append => false,
            // A deduplicating append needs a merge this destination does not implement.
            WriteMode::AppendDeduped => return Err("destination_invalid"),
        };
        // An empty answer never replaces rows. Nothing was changed yet, so the refusal leaves
        // every table as it was. A table that is missing or has no row takes the empty answer.
        if exchanges {
            for stream in streams.iter().filter(|stream| stream.rows.is_empty()) {
                let target = target_table_name(&self.control.table_prefix, stream.stream_key);
                if self.holds_rows(http, &target)? {
                    note_empty_overwrite(stream.stream_key, "its table", false);
                    return Err("empty_overwrite_rejected");
                }
            }
        }
        let markers =
            self.control
                .publication_markers(self.client, http, self.pipeline_id, self.run_id)?;
        let prefix = staging_prefix(&self.control.table_prefix);
        if markers
            .iter()
            .any(|(_, marker)| !marker.staging_table.starts_with(&prefix))
        {
            return Err("control_state_invalid");
        }

        let mut plans = Vec::with_capacity(streams.len());
        for stream in streams {
            let target = target_table_name(&self.control.table_prefix, stream.stream_key);
            let prior = prior_publication(&markers, stream.stream_key);
            if !exchanges && !matches!(prior, PriorPublication::Published(_)) {
                self.check_layout(http, &target, stream.columns)?;
            }
            plans.push((stream, target, prior));
        }

        let mut published = Vec::with_capacity(plans.len());
        for (stream, target, prior) in plans {
            let ((records, left_staging), end, earlier) = match prior {
                PriorPublication::Published(marker) => {
                    // Visible already: only the staging tables of this stream are left to remove.
                    for (_, stale) in &markers {
                        if stale.stream_key == stream.stream_key {
                            self.drop_table(http, &stale.staging_table)?;
                        }
                    }
                    ((marker.rows, None), marker.end, true)
                }
                PriorPublication::Unconfirmed(intents) => {
                    let landed = if exchanges {
                        None
                    } else {
                        self.reconcile_append(http, stream.stream_key, &intents)?
                    };
                    // After an exchange this name holds the previous target, before it the
                    // rows of the dead attempt. Neither is loaded into again: it is dropped.
                    for intent in &intents {
                        self.drop_table(http, &intent.staging_table)?;
                    }
                    match landed {
                        Some(intent) => ((intent.rows, None), intent.end, true),
                        None => (
                            self.publish_stream(http, stream, &target)?,
                            stream.end,
                            false,
                        ),
                    }
                }
                PriorPublication::None => (
                    self.publish_stream(http, stream, &target)?,
                    stream.end,
                    false,
                ),
            };
            published.push(PublishedStream {
                stream_key: stream.stream_key.to_owned(),
                target_table: target,
                records,
                end,
                earlier,
                left_staging,
            });
        }
        Ok(published)
    }

    fn publish_stream(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        stream: &StreamRows<'_>,
        target: &str,
    ) -> Result<(u64, Option<String>), &'static str> {
        let database = &self.control.database;
        let create_target = create_target_table_sql(
            database,
            target,
            stream.columns,
            self.write_mode,
            stream.primary_key,
        );
        let staging = staging_table_name(
            &self.control.table_prefix,
            self.pipeline_id,
            self.run_id,
            self.attempt_id,
            stream.stream_key,
        );
        let overwrites = self.write_mode != WriteMode::Append;
        if stream.rows.is_empty() && !overwrites {
            // An append with no rows: the table exists, nothing is added.
            self.execute(http, &create_target)?;
            // No visibility statement follows, so there is nothing to reconcile and one `published`
            // marker is enough. It moves the cursor, if there is one, and says that the run has
            // finished with this stream.
            let marker = PublicationMarker {
                stream_key: stream.stream_key.to_owned(),
                attempt_id: self.attempt_id.to_owned(),
                staging_table: staging,
                target_table: target.to_owned(),
                rows: 0,
                cursor: stream.cursor.clone().map(Box::new),
                end: stream.end,
            };
            if let Some(lease) = self.lease {
                self.control.renew_lease(self.client, http, lease)?;
            }
            self.record(http, STATUS_PUBLISHED, &marker)?;
            return Ok((0, None));
        }
        // No marker names this table, so no exchange has moved a target under its name: what is
        // there, if anything, is what this same attempt staged before it was interrupted.
        self.drop_table(http, &staging)?;
        self.execute(
            http,
            &create_staging_table_sql(
                database,
                &staging,
                stream.columns,
                self.write_mode,
                stream.primary_key,
            ),
        )?;
        let sink = ClickHouseRecordSink {
            database: database.clone(),
            table_prefix: self.control.table_prefix.clone(),
            write_mode: self.write_mode,
        };
        let written = sink.write_batch(self.client, http, &staging, stream.rows, self.version)?;
        let staged = self.count(
            http,
            &format!(
                "SELECT count() FROM {}.{} FORMAT TabSeparated",
                quote_identifier(database),
                quote_identifier(&staging)
            ),
            &BTreeMap::new(),
        )?;
        if staged != written {
            return Err("staging_incomplete");
        }
        self.execute(http, &create_target)?;

        let marker = PublicationMarker {
            stream_key: stream.stream_key.to_owned(),
            attempt_id: self.attempt_id.to_owned(),
            staging_table: staging.clone(),
            target_table: target.to_owned(),
            rows: written,
            cursor: stream.cursor.clone().map(Box::new),
            end: stream.end,
        };
        // The load can take long: confirm that no other run claimed the pipeline meanwhile.
        if let Some(lease) = self.lease {
            self.control.renew_lease(self.client, http, lease)?;
        }
        self.record(http, STATUS_PUBLISHING, &marker)?;
        sink.make_visible(
            self.client,
            http,
            self.pipeline_id,
            self.run_id,
            stream.stream_key,
            &staging,
            target,
            stream.columns,
            self.version,
        )?;
        self.record(http, STATUS_PUBLISHED, &marker)?;
        let left = match self.drop_table(http, &staging) {
            Ok(()) => None,
            Err(code) => {
                crate::refusal::warn_drop_failed(code);
                Some(staging)
            }
        };
        Ok((written, left))
    }

    /// Refuse an append into a table that exists with other columns, types or column order.
    fn check_layout(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        target: &str,
        columns: &[ClickHouseColumn],
    ) -> Result<(), &'static str> {
        let mut params = BTreeMap::new();
        params.insert("db".to_owned(), self.control.database.clone());
        params.insert("table".to_owned(), target.to_owned());
        let rows = self.client.query_json_rows(
            http,
            "SELECT name, type FROM system.columns WHERE database = {db:String} AND table = {table:String} ORDER BY position FORMAT JSONEachRow",
            &params,
        )?;
        if rows.is_empty() {
            return Ok(());
        }
        let mut existing = Vec::with_capacity(rows.len());
        for row in &rows {
            let field = |name: &str| row.get(name).and_then(Value::as_str).map(str::to_owned);
            existing.push((
                field("name").ok_or("clickhouse_response_invalid")?,
                field("type").ok_or("clickhouse_response_invalid")?,
            ));
        }
        if existing == physical_layout(columns, self.write_mode) {
            Ok(())
        } else {
            Err("append_layout_mismatch")
        }
    }

    /// The marker of the unconfirmed attempt whose append reached the target, if one did.
    ///
    /// The statement of every attempt of one run and stream carries the same `query_id`, so the
    /// server tells whether an earlier attempt's statement still runs: if it does, the target is
    /// still changing and nothing is counted or replayed (`append_in_flight`). Otherwise every
    /// row carries the run in its metadata column and the rows of this run in the target are
    /// counted once. None means no attempt appended. A count that is the row count of an intent
    /// means that attempt landed, whatever the other attempts read, because each attempt reads
    /// the source again and may have read another number of rows. Any other count is refused,
    /// because replaying it would add the landed part a second time.
    fn reconcile_append(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        stream_key: &str,
        intents: &[PublicationMarker],
    ) -> Result<Option<PublicationMarker>, &'static str> {
        if self.control.query_in_flight(
            self.client,
            http,
            &append_query_id(self.pipeline_id, self.run_id, stream_key),
        )? {
            return Err("append_in_flight");
        }
        let Some(first) = intents.first() else {
            return Ok(None);
        };
        let mut params = BTreeMap::new();
        params.insert("run".to_owned(), self.run_id.to_owned());
        let landed = self.count(
            http,
            &format!(
                "SELECT count() FROM {}.{} WHERE JSONExtractString(toString({}), 'run_id') = {{run:String}} FORMAT TabSeparated",
                quote_identifier(&self.control.database),
                quote_identifier(&first.target_table),
                quote_identifier(META_COLUMN)
            ),
            &params,
        )?;
        if landed == 0 {
            return Ok(None);
        }
        // The latest attempt that recorded this many rows is the one whose append is confirmed.
        match intents.iter().rev().find(|intent| intent.rows == landed) {
            Some(intent) => {
                self.record(http, STATUS_PUBLISHED, intent)?;
                Ok(Some(intent.clone()))
            }
            None => Err("append_publication_incomplete"),
        }
    }

    fn record(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        status: &str,
        marker: &PublicationMarker,
    ) -> Result<(), &'static str> {
        self.control.record_marker(
            self.client,
            http,
            self.pipeline_id,
            self.run_id,
            status,
            marker,
        )
    }

    fn execute(&self, http: &mut (impl HttpPort + ?Sized), sql: &str) -> Result<(), &'static str> {
        self.client
            .execute_sql(http, sql, &BTreeMap::new(), None)
            .map(|_| ())
    }

    fn drop_table(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        table: &str,
    ) -> Result<(), &'static str> {
        self.execute(http, &drop_table_sql(&self.control.database, table))
    }

    /// Whether the table is there and has at least one row.
    fn holds_rows(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        table: &str,
    ) -> Result<bool, &'static str> {
        let mut params = BTreeMap::new();
        params.insert("db".to_owned(), self.control.database.clone());
        params.insert("table".to_owned(), table.to_owned());
        let exists = self.count(
            http,
            "SELECT count() FROM system.tables WHERE database = {db:String} AND name = {table:String} FORMAT TabSeparated",
            &params,
        )?;
        if exists == 0 {
            return Ok(false);
        }
        let rows = self.count(
            http,
            &format!(
                "SELECT count() FROM {}.{} FORMAT TabSeparated",
                quote_identifier(&self.control.database),
                quote_identifier(table)
            ),
            &BTreeMap::new(),
        )?;
        Ok(rows > 0)
    }

    fn count(
        &self,
        http: &mut (impl HttpPort + ?Sized),
        sql: &str,
        params: &BTreeMap<String, String>,
    ) -> Result<u64, &'static str> {
        self.client
            .execute_sql(http, sql, params, None)?
            .body
            .trim()
            .parse()
            .map_err(|_| "clickhouse_response_invalid")
    }
}
