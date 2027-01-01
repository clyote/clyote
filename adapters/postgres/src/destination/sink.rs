//! Page-bounded staging: each source page is streamed with `COPY` into a session-local table.
//!
//! Nothing but counters stays in memory between pages, so the destination's peak is one page
//! (the records the core already budgeted) plus one `COPY` chunk, whatever the size of the
//! stream. A failed or abandoned run drops its staging with the connection.
use super::config::{CONTROL_TABLE, DestinationConfig};
use super::control::{PgControlStore, SharedSession, connection_lost, lock};
use super::ddl::{ensure_schema, ensure_table};
use super::publish::{after_lost_commit, move_rows};
use super::refusal;
use super::sql::{
    copy_stage_sql, create_stage_sql, drop_stage_sql, insert_staged_sql, qualified,
    repair_delete_changed_sql, repair_delete_window_sql, repair_insert_absent_sql, stage_qualified,
    upsert_winners_sql,
};
use super::types::{Column, RowEncoder};
use clyote_core::commit::{
    CommitError, CommitPointer, CursorCheckpoint, EvolutionProof, ExternalCommittedOutput,
    ExternalTableRef, SourceSyncMode, WriteMode, check_external_commit,
};
use clyote_core::execution::ExecutionError;
use clyote_core::mapping::RecordContext;
use clyote_core::schema_drift::Change;
use serde_json::Value;
use std::collections::BTreeMap;
use std::io::Write;

/// The bytes of `COPY` text held before they are sent to the server.
const COPY_CHUNK_BYTES: usize = 64 * 1024;

type StreamInput = (
    usize,
    String,
    SourceSyncMode,
    Vec<Vec<String>>,
    Option<String>,
);

struct StreamState {
    key: String,
    table: String,
    source_mode: SourceSyncMode,
    /// The key columns, set when the pipeline deduplicates.
    key_columns: Vec<String>,
    primary_key: Vec<Vec<String>>,
    cursor_field: Option<String>,
    copy_sql: String,
    next_ordinal: u64,
    /// The columns of the stream's own schema.
    columns: Vec<Column>,
    encoder: RowEncoder,
}

impl StreamState {
    /// What publication and a window's commit need of the stream, as it stands now.
    fn run(&self, index: usize, checkpointed: u64) -> StreamRun {
        StreamRun {
            index,
            key: self.key.clone(),
            table: self.table.clone(),
            source_mode: self.source_mode,
            key_columns: self.key_columns.clone(),
            cursor_field: self.cursor_field.clone(),
            staged: self.next_ordinal,
            checkpointed,
            columns: self.columns.clone(),
        }
    }
}

/// What publication needs of one stream.
pub(crate) struct StreamRun {
    pub(crate) index: usize,
    pub(crate) key: String,
    pub(crate) table: String,
    pub(crate) source_mode: SourceSyncMode,
    pub(crate) key_columns: Vec<String>,
    pub(crate) cursor_field: Option<String>,
    /// Rows staged for the stream and not committed yet.
    pub(crate) staged: u64,
    /// Rows the windows of the run already committed.
    pub(crate) checkpointed: u64,
    /// The columns of the stream's table.
    pub(crate) columns: Vec<Column>,
}

pub struct PostgresRecordSink {
    session: SharedSession,
    epoch: u64,
    streams: BTreeMap<usize, StreamState>,
    deduplicates: bool,
    required_cursors: BTreeMap<usize, (clyote_core::dedup::CursorColumn, bool)>,
    records: u64,
    windows_remaining: bool,
    partition_states_evicted: usize,
    source_schema_observations: BTreeMap<usize, clyote_core::execution::SourceSchemaObservation>,
    /// The durable context of each stream, by stream key: the source of the contract columns.
    contexts: BTreeMap<String, clyote_core::mapping::RecordContext>,
    /// Set for a repair run: each window commits its rows and the repair's progress in one
    /// transaction.
    repair: Option<RepairCommit>,
    /// `commit_granularity: window`: each window commits its rows, the cursor and the pointer
    /// in one transaction while the run goes.
    window_commits: Option<WindowCommits>,
    /// Rows the windows committed, by stream.
    checkpointed: BTreeMap<usize, u64>,
    /// A record without a primary key is refused, whether or not the pipeline deduplicates.
    require_keys: bool,
}

/// What a repair run's sink needs to commit a window.
struct RepairCommit {
    config: DestinationConfig,
    pipeline_id: String,
}

/// What a run's sink needs to commit a window while it goes.
struct WindowCommits {
    config: DestinationConfig,
    pipeline_id: String,
    /// Per stream, the proof that this run's schema continues the view the pointer holds.
    evolutions: BTreeMap<String, EvolutionProof>,
}

/// What a transaction in the middle of a run writes besides the rows: the table it makes, and
/// the pointer it swaps.
struct Unit<'a> {
    session: &'a SharedSession,
    epoch: u64,
    pipeline_id: &'a str,
    schema: &'a str,
    table: &'a str,
    index: usize,
    stream: &'a str,
    columns: &'a [Column],
    /// The columns of the unique index a merge needs, or none.
    keys: &'a [String],
    /// The changes of the schema the drift policy approved.
    changes: &'a [Change],
    /// Rows staged for the stream.
    staged: u64,
}

/// A transaction that committed: the pointer's generation, and the context of the next unit when
/// this one held a record.
struct Landed {
    generation: u64,
    context: Option<RecordContext>,
}

/// One transaction in the middle of a run, for a repair's window and a live window alike: the
/// pointer's row is locked, the stream's table is made as the end of the run makes it, `apply`
/// moves the staged rows and answers with the next pointer, and the rows, the empty stage and the
/// pointer are committed together. A commit whose answer was lost is decided by reading the
/// pointer back. `None`, with everything rolled back, when `apply` leaves the pointer as it is.
fn commit_unit(
    unit: &Unit<'_>,
    apply: impl FnOnce(
        &mut postgres::Transaction<'_>,
        u64,
        &[u8],
    ) -> Result<Option<(CommitPointer, Vec<u8>)>, &'static str>,
) -> Result<Option<Landed>, &'static str> {
    let objects = qualified(unit.schema, CONTROL_TABLE);
    let pointer_path = clyote_core::commit::pointer_path(unit.pipeline_id);
    let mut session = lock(unit.session).map_err(|_| "database_lock_failed")?;
    session.client().map_err(|_| refusal::connection_failed())?;
    // The staging tables belong to the pipeline that built them.
    if session.epoch != unit.epoch {
        return Err("staging_lost");
    }
    let client = session.client().map_err(|_| refusal::connection_failed())?;
    let mut transaction = client
        .transaction()
        .map_err(|error| super::refusal::saw(&error, "database_transaction_failed"))?;
    transaction
        .batch_execute("SET LOCAL lock_timeout = 60000; SET LOCAL statement_timeout = 3600000")
        .map_err(|error| super::refusal::saw(&error, "database_transaction_failed"))?;
    // The pointer row is locked for the rest of the transaction: a second writer waits here
    // and, once this one commits, finds the pointer moved.
    let row = transaction
        .query_opt(
            format!("SELECT generation, bytes FROM {objects} WHERE path = $1 FOR UPDATE").as_str(),
            &[&pointer_path],
        )
        .map_err(|_| "pointer_read_failed")?
        .ok_or("pointer_missing")?;
    let generation = u64::try_from(row.get::<_, i64>(0)).map_err(|_| "pointer_invalid")?;
    let bytes: Vec<u8> = row.get(1);
    ensure_schema(&mut transaction, unit.schema)?;
    ensure_table(
        &mut transaction,
        unit.schema,
        unit.table,
        unit.pipeline_id,
        unit.columns,
        unit.keys,
        unit.changes,
    )?;
    let Some((pointer, next_bytes)) = apply(&mut transaction, generation, &bytes)? else {
        // Nothing changed in the pointer: the transaction is dropped and rolls back.
        return Ok(None);
    };
    // `TRUNCATE`, not `DELETE`: deleted rows would stay in the table until the run ends.
    if unit.staged > 0 {
        transaction
            .batch_execute(&format!("TRUNCATE {}", stage_qualified(unit.index)))
            .map_err(|error| super::refusal::saw(&error, "database_write_failed"))?;
    }
    let next_generation = generation + 1;
    let next_signed = i64::try_from(next_generation).map_err(|_| "pointer_invalid")?;
    let observed = i64::try_from(generation).map_err(|_| "pointer_invalid")?;
    let updated = transaction
        .execute(
            format!(
                "UPDATE {objects} SET generation = $3, bytes = $2, updated_at = now() WHERE path = $1 AND generation = $4"
            )
            .as_str(),
            &[&pointer_path, &next_bytes, &next_signed, &observed],
        )
        .map_err(|_| "pointer_write_failed")?;
    if updated != 1 {
        return Err("pointer_conflict");
    }
    let context = match pointer.active_run.as_ref() {
        Some(active) if unit.staged > 0 => clyote_core::commit::record_context_in(
            &pointer,
            unit.pipeline_id,
            &active.run_id,
            &active.attempt_id,
            unit.stream,
        )
        .map_err(|_| "pointer_invalid")?,
        _ => None,
    };
    match transaction.commit() {
        Ok(()) => {}
        Err(error) if !connection_lost(&error) => {
            return Err(refusal::saw(&error, "database_commit_failed"));
        }
        // The connection went away with the commit in flight. The pointer row was locked, so
        // it holds the next generation only when this transaction landed.
        Err(_) => {
            refusal::saw_connection_lost();
            let row = after_lost_commit(&mut session, &objects, &pointer_path, |transaction, _| {
                let sql = format!("SELECT generation, bytes FROM {objects} WHERE path = $1");
                let row = transaction.query_opt(sql.as_str(), &[&pointer_path])?;
                Ok(row.map(|row| (row.get::<_, i64>(0), row.get::<_, Vec<u8>>(1))))
            })
            .map_err(|()| "commit_outcome_unknown")?;
            let row = row
                .as_ref()
                .map(|(held, bytes)| (u64::try_from(*held).unwrap_or(0), bytes.as_slice()));
            check_external_commit(row, generation, &next_bytes).map_err(|error| match error {
                CommitError::StoreFailure => "database_commit_failed",
                CommitError::FencedOwner => "lease_lost",
                _ => "commit_outcome_unknown",
            })?;
            // The staging tables went with the old connection: the run stops at this commit.
            refusal::note("staging_lost");
        }
    }
    Ok(Some(Landed {
        generation: next_generation,
        context,
    }))
}

/// A completed extraction, staged in the session and waiting to be published.
pub struct StagedRun {
    pub(crate) memory_estimate: Option<clyote_core::execution::MemoryMetrics>,
    pub(crate) session: SharedSession,
    pub(crate) epoch: u64,
    pub(crate) streams: Vec<StreamRun>,
    pub(crate) records: u64,
    pub(crate) windows_remaining: bool,
    pub(crate) partition_states_evicted: usize,
    pub(crate) ended_streams: Vec<String>,
    pub(crate) source_schema_observations:
        BTreeMap<usize, clyote_core::execution::SourceSchemaObservation>,
}

impl PgControlStore {
    /// A staging sink on this store's session, for the selected streams of a run.
    pub fn record_sink(
        &self,
        config: &DestinationConfig,
        streams: impl IntoIterator<Item = StreamInput>,
    ) -> Result<PostgresRecordSink, ExecutionError> {
        PostgresRecordSink::new(self.session(), config, streams)
    }
}

impl PostgresRecordSink {
    fn new(
        session: SharedSession,
        config: &DestinationConfig,
        streams: impl IntoIterator<Item = StreamInput>,
    ) -> Result<Self, ExecutionError> {
        let deduplicates = config.deduplicates();
        let mut states = BTreeMap::new();
        let mut tables = std::collections::BTreeSet::new();
        for (index, key, source_mode, primary_key, cursor_field) in streams {
            let table = config.table_name(&key).map_err(|reason| {
                refusal::note(if reason == "table_name_conflict" {
                    "table_name_conflict"
                } else {
                    "table_name_invalid"
                });
                ExecutionError::Configuration
            })?;
            // Two streams that flatten to one table would interleave their rows.
            if !tables.insert(table.clone()) || states.contains_key(&index) {
                refusal::note("table_name_conflict");
                return Err(ExecutionError::Configuration);
            }
            let of_stream = config.for_stream(&key);
            let columns = of_stream
                .columns()
                .map_err(|_| ExecutionError::Configuration)?;
            let key_columns = if deduplicates {
                primary_key
                    .iter()
                    .map(|path| of_stream.key_column(path))
                    .collect::<Option<Vec<_>>>()
                    .filter(|keys| !keys.is_empty())
                    .ok_or(ExecutionError::Configuration)?
            } else {
                Vec::new()
            };
            states.insert(
                index,
                StreamState {
                    key,
                    table,
                    source_mode,
                    key_columns,
                    primary_key,
                    cursor_field,
                    copy_sql: copy_stage_sql(index, &columns),
                    next_ordinal: 0,
                    encoder: RowEncoder::new(&columns),
                    columns,
                },
            );
        }
        let epoch = {
            let mut guard = lock(&session).map_err(|_| ExecutionError::Sink)?;
            let client = guard.client().map_err(|_| ExecutionError::Sink)?;
            for (index, state) in &states {
                client
                    .batch_execute(&drop_stage_sql(*index))
                    .and_then(|()| client.batch_execute(&create_stage_sql(*index, &state.columns)))
                    .map_err(|_| ExecutionError::Sink)?;
            }
            guard.epoch
        };
        let mut required_cursors = BTreeMap::new();
        if deduplicates {
            for (index, state) in &states {
                let of_stream = config.for_stream(&state.key);
                let required = of_stream.schema.get("required").and_then(Value::as_array);
                if let Some(field) = &state.cursor_field
                    && required.is_some_and(|required| required.iter().any(|name| name == field))
                    && let Some(kind) =
                        clyote_core::dedup::declared_cursor(&of_stream.schema, field)
                {
                    required_cursors.insert(
                        *index,
                        (
                            clyote_core::dedup::CursorColumn {
                                field: field.clone(),
                                kind,
                            },
                            clyote_core::dedup::cursor_allows_null(&of_stream.schema, field),
                        ),
                    );
                }
            }
        }
        Ok(Self {
            session,
            epoch,
            streams: states,
            deduplicates,
            required_cursors,
            records: 0,
            windows_remaining: false,
            partition_states_evicted: 0,
            source_schema_observations: BTreeMap::new(),
            contexts: BTreeMap::new(),
            repair: None,
            window_commits: None,
            checkpointed: BTreeMap::new(),
            require_keys: false,
        })
    }

    /// Commit each window of a repair in one PostgreSQL transaction: the rows, as the repair's
    /// deduplication says, and the repair's progress in the commit pointer.
    pub fn with_repair_commits(mut self, config: DestinationConfig, pipeline_id: &str) -> Self {
        self.repair = Some(RepairCommit {
            config,
            pipeline_id: pipeline_id.to_owned(),
        });
        self
    }

    /// `commit_granularity: window`: commit each window of the run in one PostgreSQL
    /// transaction, its rows, the cursor and the commit pointer. `evolutions` holds, per stream,
    /// the proof that this run's schema continues the view the pointer holds.
    pub fn with_window_commits(
        mut self,
        config: DestinationConfig,
        pipeline_id: &str,
        evolutions: BTreeMap<String, EvolutionProof>,
    ) -> Self {
        self.window_commits = Some(WindowCommits {
            config,
            pipeline_id: pipeline_id.to_owned(),
            evolutions,
        });
        self
    }

    /// Refuse a record that has no primary key, as a repair that compares keys must.
    pub fn with_required_primary_keys(mut self, required: bool) -> Self {
        self.require_keys = required;
        self
    }

    /// Commit the staged rows of a window, the stream's cursor and the commit pointer in one
    /// transaction. `None` when there was nothing to commit.
    fn commit_checkpoint(
        &mut self,
        index: usize,
        checkpoint: &CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>, &'static str> {
        // Without the generation the lease holder last saw there is no fence.
        let expected_generation = expected_generation.ok_or("checkpoint_unsupported")?;
        let commits = self
            .window_commits
            .as_ref()
            .ok_or("checkpoint_unsupported")?;
        let state = self.streams.get(&index).ok_or("checkpoint_unsupported")?;
        let of_stream = commits.config.for_stream(&state.key).into_owned();
        let config = &of_stream;
        let write_mode = config
            .mode_for_source(state.source_mode)
            .map_err(|_| "write_mode_unsupported")?;
        if state.source_mode != SourceSyncMode::Incremental
            || !matches!(write_mode, WriteMode::Append | WriteMode::AppendDeduped)
        {
            return Err("checkpoint_unsupported");
        }
        let run = state.run(index, 0);
        if !self.contexts.contains_key(&run.key) {
            return Err("record_context_missing");
        }
        let evolution = commits.evolutions.get(&run.key);
        let observation = self.source_schema_observations.get(&index).copied();
        let output = ExternalCommittedOutput {
            stream: run.key.clone(),
            identity: config
                .output_identity()
                .map_err(|_| "destination_identity_invalid")?,
            target: ExternalTableRef {
                project: config.database.clone(),
                dataset: config.target_schema.clone(),
                table: run.table.clone(),
            },
            mode: write_mode,
            source_mode: run.source_mode,
            records: run.staged,
            evolution: evolution.cloned(),
        };
        let unit = Unit {
            session: &self.session,
            epoch: self.epoch,
            pipeline_id: &commits.pipeline_id,
            schema: &config.target_schema,
            table: &run.table,
            index,
            stream: &run.key,
            columns: &run.columns,
            keys: &run.key_columns,
            changes: evolution.map_or(&[][..], |proof| proof.changes()),
            staged: run.staged,
        };
        let landed = commit_unit(&unit, |transaction, generation, bytes| {
            if run.staged > 0 {
                move_rows(transaction, config, &run.columns, &run, write_mode)?;
            }
            clyote_core::commit::external_checkpoint_pointer(
                generation,
                bytes,
                expected_generation,
                &output,
                checkpoint,
                observation,
                now(),
            )
            .map_err(|error| pointer_refusal(&error))
        })?;
        let Some(Landed {
            generation,
            context,
        }) = landed
        else {
            return Ok(None);
        };
        *self.checkpointed.entry(index).or_insert(0) += run.staged;
        self.restart_stage(index, &run.key, context);
        Ok(Some(generation))
    }

    /// The stage holds no committed row: its positions start again, and the next unit takes the
    /// context the pointer now holds.
    fn restart_stage(&mut self, index: usize, stream: &str, context: Option<RecordContext>) {
        if let Some(state) = self.streams.get_mut(&index) {
            state.next_ordinal = 0;
        }
        if let Some(next) = context {
            self.contexts.insert(stream.to_owned(), next);
        }
    }

    fn commit_repair(
        &mut self,
        index: usize,
        window: &clyote_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<clyote_core::execution::RepairWindowCommitted, &'static str> {
        use clyote_core::commit::RepairDedup;
        let expected_generation = expected_generation.ok_or("checkpoint_unsupported")?;
        let repair = self.repair.as_ref().ok_or("checkpoint_unsupported")?;
        let (config, pipeline_id) = (repair.config.clone(), repair.pipeline_id.clone());
        let state = self.streams.get(&index).ok_or("checkpoint_unsupported")?;
        let (stream, table, source_mode) =
            (state.key.clone(), state.table.clone(), state.source_mode);
        let config = config.for_stream(&stream).into_owned();
        let staged = state.next_ordinal;
        let write_mode = config
            .mode_for_source(source_mode)
            .map_err(|_| "write_mode_unsupported")?;
        if !matches!(write_mode, WriteMode::Append | WriteMode::AppendDeduped) {
            return Err("checkpoint_unsupported");
        }
        let merges = write_mode == WriteMode::AppendDeduped;
        let key_columns = if window.dedup == RepairDedup::Replace && !merges {
            Vec::new()
        } else {
            state
                .primary_key
                .iter()
                .map(|path| config.key_column(path))
                .collect::<Option<Vec<_>>>()
                .filter(|keys| !keys.is_empty())
                .ok_or("primary_key_schema_mismatch")?
        };
        let cursor = state.cursor_field.clone();
        if !self.contexts.contains_key(&stream) {
            return Err("record_context_missing");
        }
        let target = qualified(&config.target_schema, &table);
        let columns = state.columns.clone();
        let columns = &columns;
        let ensure_keys: &[String] = if merges { &key_columns } else { &[] };
        let unit = Unit {
            session: &self.session,
            epoch: self.epoch,
            pipeline_id: &pipeline_id,
            schema: &config.target_schema,
            table: &table,
            index,
            stream: &stream,
            columns,
            // The merge upserts by key: the table keeps the unique index a live run builds.
            keys: ensure_keys,
            changes: &[],
            staged,
        };
        let mut counts = window.counts;
        counts.rows_written = 0;
        let landed = commit_unit(&unit, |transaction, generation, bytes| {
            if staged > 0 {
                let write = |transaction: &mut postgres::Transaction<'_>, sql: &str| {
                    transaction
                        .execute(sql, &[])
                        .map_err(|error| super::refusal::saw(&error, "database_write_failed"))
                };
                let inserted = match window.dedup {
                    // The stream's own rule, the live run's statement: one row per key, the version
                    // with the greatest cursor value, and on a tie the row extracted last. Rows of
                    // keys the window does not hold stay as they are.
                    RepairDedup::Replace | RepairDedup::Merge if merges => {
                        let ranked = match cursor.as_deref() {
                            Some(field) => {
                                clyote_core::dedup::declared_cursor(&config.schema, field)
                                    .ok_or("cursor_type_invalid")?;
                                Some(field)
                            }
                            None => None,
                        };
                        write(
                            transaction,
                            &upsert_winners_sql(&target, index, columns, &key_columns, ranked),
                        )?
                    }
                    RepairDedup::Replace | RepairDedup::Merge => {
                        let cursor = cursor
                            .as_deref()
                            .ok_or("repair_cursor_column_unsupported")?;
                        let kind = columns
                            .iter()
                            .find(|column| column.name == cursor)
                            .map(|column| column.kind)
                            .ok_or("repair_cursor_column_unsupported")?;
                        write(
                            transaction,
                            &repair_delete_window_sql(
                                &target,
                                cursor,
                                kind,
                                window.begin,
                                window.end,
                            )?,
                        )?;
                        write(transaction, &insert_staged_sql(&target, index, columns))?
                    }
                    RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
                        if window.dedup == RepairDedup::WhenChanged {
                            write(
                                transaction,
                                &repair_delete_changed_sql(&target, index, columns, &key_columns),
                            )?;
                        }
                        write(
                            transaction,
                            &repair_insert_absent_sql(&target, index, columns, &key_columns),
                        )?
                    }
                };
                counts.rows_written = inserted;
                let kept_out = staged.saturating_sub(inserted);
                match window.dedup {
                    RepairDedup::Replace | RepairDedup::Merge => {}
                    RepairDedup::SkipExisting => counts.rows_skipped_existing += kept_out,
                    RepairDedup::WhenChanged => counts.rows_skipped_unchanged += kept_out,
                }
            }
            let output = clyote_core::commit::ExternalCommittedOutput {
                stream: stream.clone(),
                identity: config
                    .output_identity()
                    .map_err(|_| "destination_identity_invalid")?,
                target: clyote_core::commit::ExternalTableRef {
                    project: config.database.clone(),
                    dataset: config.target_schema.clone(),
                    table: table.clone(),
                },
                mode: WriteMode::Append,
                source_mode,
                records: staged,
                evolution: None,
            };
            let progress = clyote_core::commit::RepairProgress {
                repair_id: window.repair_id.to_owned(),
                done_through: window.done_through,
                windows: window.windows,
                counts,
            };
            clyote_core::commit::external_repair_window_pointer(
                generation,
                bytes,
                expected_generation,
                &output,
                &progress,
                now(),
            )
            .map_err(|error| pointer_refusal(&error))
        })?;
        let Some(Landed {
            generation,
            context,
        }) = landed
        else {
            return Ok(clyote_core::execution::RepairWindowCommitted {
                generation: None,
                counts,
            });
        };
        self.restart_stage(index, &stream, context);
        Ok(clyote_core::execution::RepairWindowCommitted {
            generation: Some(generation),
            counts,
        })
    }
}

/// The closed reason of a pointer a window's commit could not swap.
fn pointer_refusal(error: &CommitError) -> &'static str {
    match error {
        CommitError::ConcurrentModification => "pointer_conflict",
        CommitError::LeaseExpired => "lease_expired",
        CommitError::FencedOwner => "lease_lost",
        CommitError::AppendIdentityMismatch => "append_identity_mismatch",
        _ => "pointer_invalid",
    }
}

impl clyote_core::execution::RecordSink for PostgresRecordSink {
    /// The contract columns come from the run's durable context, which the core reserves on the
    /// commit pointer before the source is read.
    fn wants_record_contexts(&self) -> bool {
        true
    }

    fn set_record_contexts(
        &mut self,
        contexts: BTreeMap<String, clyote_core::mapping::RecordContext>,
    ) {
        self.contexts = contexts;
    }

    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, clyote_core::execution::SourceSchemaObservation>,
    ) {
        self.source_schema_observations = observations
            .iter()
            .filter(|(index, _)| self.streams.contains_key(index))
            .map(|(index, value)| (*index, *value))
            .collect();
    }

    fn windows_remaining(&mut self, _stream_index: usize) {
        self.windows_remaining = true;
    }

    fn wants_checkpoints(&self) -> bool {
        self.repair.is_some() || self.window_commits.is_some()
    }

    fn has_lost_staging(&self) -> bool {
        !lock(&self.session).is_ok_and(|session| session.epoch == self.epoch)
    }

    fn discard_uncommitted(&mut self, stream_index: usize) -> Result<bool, ExecutionError> {
        if self.window_commits.is_none() {
            return Ok(false);
        }
        let state = self
            .streams
            .get_mut(&stream_index)
            .ok_or(ExecutionError::Sink)?;
        let mut guard = lock(&self.session).map_err(|_| ExecutionError::Sink)?;
        guard.client().map_err(|_| ExecutionError::Sink)?;
        // A new connection has none of the staging tables: the rows went with the old one.
        if guard.epoch != self.epoch {
            return Err(ExecutionError::Sink);
        }
        guard
            .client()
            .map_err(|_| ExecutionError::Sink)?
            .batch_execute(&format!("TRUNCATE {}", stage_qualified(stream_index)))
            .map_err(|_| ExecutionError::Sink)?;
        self.records = self.records.saturating_sub(state.next_ordinal);
        state.next_ordinal = 0;
        Ok(true)
    }

    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> Result<Option<u64>, ExecutionError> {
        self.checkpoint_with_clock(
            stream_index,
            checkpoint,
            expected_generation,
            &chrono::Utc::now,
        )
    }

    fn checkpoint_with_clock(
        &mut self,
        stream_index: usize,
        checkpoint: &CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>, ExecutionError> {
        self.commit_checkpoint(stream_index, checkpoint, expected_generation, now)
            .map_err(|code| {
                refusal::note(code);
                match code {
                    "commit_outcome_unknown" => ExecutionError::CheckpointOutcomeUnknown,
                    "append_identity_mismatch" => ExecutionError::CheckpointAppendIdentityMismatch,
                    "lease_lost" => ExecutionError::Lease,
                    _ => ExecutionError::CheckpointCommit,
                }
            })
    }

    fn repair_commits_in_destination(&self) -> bool {
        self.repair.is_some()
    }

    fn commit_repair_window(
        &mut self,
        stream_index: usize,
        window: &clyote_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<clyote_core::execution::RepairWindowCommitted, ExecutionError> {
        self.commit_repair(stream_index, window, expected_generation, now)
            .map_err(|code| {
                refusal::note(code);
                match code {
                    "lease_lost" => ExecutionError::Lease,
                    _ => ExecutionError::CheckpointCommit,
                }
            })
    }

    fn partition_states_evicted(&mut self, _stream_index: usize, count: usize) {
        self.partition_states_evicted = self.partition_states_evicted.saturating_add(count);
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let state = self
            .streams
            .get(&stream_index)
            .ok_or(ExecutionError::Sink)?;
        let first = usize::try_from(state.next_ordinal).map_err(|_| ExecutionError::Sink)?;
        // A deduplicating pipeline ranks rows by their key, so a record without one has no
        // place to compete: it is refused with its position, never merged with other keyless rows.
        if self.deduplicates || self.require_keys {
            for (offset, record) in records.iter().enumerate() {
                if let Some(path) =
                    clyote_core::dedup::missing_primary_key_path(record, &state.primary_key)
                {
                    return Err(refusal::note_mapping(
                        "primary_key_missing",
                        clyote_core::dedup::primary_key_missing_error(
                            stream_index,
                            first.saturating_add(offset),
                            path,
                        ),
                    ));
                }
            }
        }
        if let Some((cursor, allows_null)) = self.required_cursors.get(&stream_index) {
            for (offset, record) in records.iter().enumerate() {
                let value = record.get(&cursor.field);
                let valid = value.is_some()
                    && match clyote_core::dedup::cursor_value(cursor.kind, value) {
                        Ok(Some(_)) => true,
                        Ok(None) => *allows_null,
                        Err(_) => false,
                    };
                if !valid {
                    return Err(refusal::note_mapping(
                        "cursor_value_missing",
                        clyote_core::dedup::required_cursor_error(
                            stream_index,
                            first.saturating_add(offset),
                            &cursor.field,
                        ),
                    ));
                }
            }
        }
        let copy_sql = state.copy_sql.clone();
        let mut ordinal = state.next_ordinal;
        let context = self
            .contexts
            .get(&state.key)
            .cloned()
            .ok_or(ExecutionError::Sink)?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let mut guard = lock(&self.session).map_err(|_| ExecutionError::Sink)?;
        guard.client().map_err(|_| ExecutionError::Sink)?;
        // The staging tables belong to one connection. A new one means the old was lost, and the
        // rows already staged with it are gone.
        if guard.epoch != self.epoch {
            return Err(ExecutionError::Sink);
        }
        let client = guard.client().map_err(|_| ExecutionError::Sink)?;
        let mut writer = client
            .copy_in(copy_sql.as_str())
            .map_err(|_| ExecutionError::Sink)?;
        let mut buffer: Vec<u8> = Vec::with_capacity(COPY_CHUNK_BYTES + 4096);
        for record in records {
            let canonical = clyote_core::output_contract::canonical_json(record).map_err(|_| {
                refusal::note("json_invalid");
                ExecutionError::Sink
            })?;
            let record_index = usize::try_from(ordinal)
                .ok()
                .and_then(|position| position.checked_add(offset))
                .ok_or(ExecutionError::Sink)?;
            let control = clyote_core::output_contract::ControlValues::derive(
                &clyote_core::output_contract::RowInput {
                    context: Some(&context),
                    stream_index,
                    record_index,
                    canonical: &canonical,
                    content_identity: false,
                    extracted_at: context.extracted_at,
                    changes: &[],
                },
            )
            .map_err(|error| refusal::note_mapping("metadata_invalid", error))?;
            state
                .encoder
                .encode(record, &control, ordinal, &mut buffer)
                .map_err(|error| {
                    refusal::note(error.reason);
                    ExecutionError::Sink
                })?;
            ordinal = ordinal.checked_add(1).ok_or(ExecutionError::Sink)?;
            if buffer.len() >= COPY_CHUNK_BYTES {
                writer
                    .write_all(&buffer)
                    .map_err(|_| ExecutionError::Sink)?;
                buffer.clear();
            }
        }
        if !buffer.is_empty() {
            writer
                .write_all(&buffer)
                .map_err(|_| ExecutionError::Sink)?;
        }
        writer.finish().map_err(|_| ExecutionError::Sink)?;
        drop(guard);
        if let Some(state) = self.streams.get_mut(&stream_index) {
            state.next_ordinal = ordinal;
        }
        self.records = self.records.saturating_add(records.len() as u64);
        Ok(())
    }
}

impl clyote_core::execution::DestinationRecordSink for PostgresRecordSink {
    type Input = StagedRun;

    fn finish_selected(
        self,
        _cursor_checkpoints: &BTreeMap<usize, clyote_core::commit::CursorCheckpoint>,
    ) -> Result<Self::Input, ExecutionError> {
        let streams = self
            .streams
            .iter()
            .map(|(index, state)| {
                state.run(*index, self.checkpointed.get(index).copied().unwrap_or(0))
            })
            .collect();
        Ok(StagedRun {
            memory_estimate: None,
            session: self.session,
            epoch: self.epoch,
            streams,
            records: self.records,
            windows_remaining: self.windows_remaining,
            partition_states_evicted: self.partition_states_evicted,
            ended_streams: Vec::new(),
            source_schema_observations: self.source_schema_observations,
        })
    }
}

impl StagedRun {
    /// Carry the source execution's observations into the terminal record.
    pub(crate) fn with_memory_estimate(
        mut self,
        memory: clyote_core::execution::MemoryMetrics,
    ) -> Self {
        self.memory_estimate = Some(memory);
        self
    }

    /// Carry the streams the run read to their end into the terminal record.
    pub(crate) fn with_ended_streams(mut self, ended: Vec<String>) -> Self {
        self.ended_streams = ended;
        self
    }

    pub fn record_count(&self) -> u64 {
        self.records
    }
}
