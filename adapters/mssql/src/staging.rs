//! Each run has one session, one temporary table per stream and no durable staging.
use std::{borrow::Cow, collections::BTreeMap};

use clyote_core::commit::{
    CommitError, CommitPointer, CursorCheckpoint, EvolutionProof, ExternalCommittedOutput,
    ExternalTableRef, SourceSyncMode, VersionedObject, WriteMode, check_external_commit,
};
use clyote_core::execution::{
    DestinationBufferMetrics, DestinationRecordSink, ExecutionError, RecordSink,
    SelectedStreamDescriptor, SourceSchemaObservation,
};
use clyote_core::mapping::RecordContext;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tiberius::{ColumnData, TokenRow};

use crate::DestinationConfig;
use crate::control::{CONTROL_TABLE, Connector, Control, OWNERS_TABLE, Session, TIMEOUT};
use crate::refusal;
use crate::sql::{Column, columns, move_rows, quote};

#[cfg(test)]
#[path = "staging_tests.rs"]
mod tests;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Layout {
    pub(crate) stream: String,
    pub(crate) columns: Vec<Column>,
    primary_key: Vec<Vec<String>>,
    cursor: Option<String>,
}

impl Layout {
    /// The text of the layout a table was registered with, with each column of `renames` under its
    /// new name; `None` when the text names no column to rename, holds the new name as well, or is
    /// not a layout. A run compares the registered layout with its own and refuses a table whose
    /// registered columns are not all in it, so the registration follows the column.
    pub(crate) fn renamed(text: &str, renames: &[(&str, &str)]) -> Option<String> {
        let mut layout = serde_json::from_str::<Self>(text).ok()?;
        let mut changed = false;
        for (from, to) in renames {
            if layout.columns.iter().any(|column| column.name == *to) {
                continue;
            }
            for column in layout
                .columns
                .iter_mut()
                .filter(|column| column.name == *from)
            {
                column.name = (*to).to_owned();
                changed = true;
            }
        }
        changed
            .then(|| serde_json::to_string(&layout).ok())
            .flatten()
    }
}

pub(crate) struct Stage {
    name: String,
    pub(crate) target: String,
    /// Rows staged and not committed yet.
    pub(crate) count: i64,
    /// Rows the windows of the run already committed.
    checkpointed: u64,
    pub(crate) mode: WriteMode,
    pub(crate) layout: Layout,
    required_cursor: Option<(String, bool)>,
    source_mode: clyote_core::commit::SourceSyncMode,
    /// The cursor field of the stream, which a repair that replaces rows by their cursor reads.
    repair_cursor: Option<String>,
    /// The primary key a repair that compares keys requires on every record: the layout keeps the
    /// key only for a deduplicating destination, and a repair changes no layout.
    repair_keys: Vec<Vec<String>>,
}

type SinkResult<T> = Result<T, ExecutionError>;

pub(crate) struct Staging {
    pub(crate) session: Session,
    pub(crate) tables: BTreeMap<usize, Stage>,
    pub(crate) buffer: DestinationBufferMetrics,
    /// The durable context of each stream, by stream key: the source of the contract columns.
    contexts: BTreeMap<String, clyote_core::mapping::RecordContext>,
    connector: Connector,
    /// Set for a repair run: each window commits its rows and the repair's progress in one
    /// transaction.
    repair: Option<RepairCommit>,
    /// `commit_granularity: window`: each window commits its rows, the cursor and the pointer
    /// in one transaction while the run goes.
    window_commits: Option<WindowCommits>,
    source_schema_observations: BTreeMap<usize, SourceSchemaObservation>,
    /// A commit landed on a session that was then lost, and the stages with it.
    staging_lost: bool,
}

/// What a run's sink needs to commit a window while it goes.
struct WindowCommits {
    settings: DestinationConfig,
    pipeline_id: String,
    /// Per stream key, the proof that this run's schema continues the view the pointer holds.
    evolutions: BTreeMap<String, EvolutionProof>,
}

/// A transaction in the middle of a run that committed: the pointer's generation, and the
/// context of the next unit when this one held a record.
struct Landed {
    generation: u64,
    context: Option<RecordContext>,
    /// The session went with the answer to the commit, and the stages with it.
    staging_lost: bool,
}

/// What a repair run's sink needs to commit a window.
struct RepairCommit {
    settings: DestinationConfig,
    pipeline_id: String,
}

/// The longest one statement of a commit in the middle of a run may run.
const REPAIR_STATEMENT: std::time::Duration = std::time::Duration::from_secs(600);

impl Staging {
    pub(crate) fn new(
        settings: &DestinationConfig,
        connector: Connector,
        streams: &[SelectedStreamDescriptor],
        buffer_limit: usize,
    ) -> Result<Self, CommitError> {
        let columns = columns(&settings.schema)?;
        let mut session = Session::new(connector.clone())?;
        let mut tables = BTreeMap::new();
        for stream in streams {
            let mode = settings
                .mode_for_source(stream.source_mode)
                .map_err(|_| CommitError::InvalidPreparedOutput)?;
            let target = settings.table_name(&stream.stream_key);
            if quote(&target).is_err() {
                refusal::note("table_name_invalid");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if [CONTROL_TABLE, OWNERS_TABLE]
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&target))
                || tables
                    .values()
                    .any(|stage: &Stage| stage.target.eq_ignore_ascii_case(&target))
            {
                refusal::note("table_name_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            let dedup = settings.deduplicates();
            if dedup && stream.primary_key_paths.is_empty() {
                refusal::note("write_mode_unsupported");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if dedup
                && stream
                    .primary_key_paths
                    .iter()
                    .any(|path| !crate::sql::is_key_path(&columns, path))
            {
                refusal::note("key_policy_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            let name = format!("#clyote_stage_{}", stream.source_index);
            session.batch(
                &format!(
                    "CREATE TABLE {name} ([ordinal] bigint NOT NULL, [fields] nvarchar(max) NOT NULL);"
                ),
                TIMEOUT,
            )?;
            tables.insert(
                stream.source_index,
                Stage {
                    name,
                    target,
                    count: 0,
                    checkpointed: 0,
                    mode,
                    repair_keys: Vec::new(),
                    source_mode: stream.source_mode,
                    repair_cursor: stream.cursor_field.clone(),
                    required_cursor: stream
                        .cursor_field
                        .as_ref()
                        .filter(|field| {
                            dedup
                                && settings.schema["required"]
                                    .as_array()
                                    .is_some_and(|required| {
                                        required.iter().any(|name| name.as_str() == Some(field))
                                    })
                        })
                        .map(|field| {
                            (
                                field.clone(),
                                clyote_core::dedup::cursor_allows_null(&settings.schema, field),
                            )
                        }),
                    layout: Layout {
                        stream: stream.stream_key.clone(),
                        columns: columns.clone(),
                        primary_key: if dedup {
                            stream.primary_key_paths.clone()
                        } else {
                            Vec::new()
                        },
                        cursor: if dedup {
                            stream.cursor_field.clone()
                        } else {
                            None
                        },
                    },
                },
            );
        }
        Ok(Self {
            session,
            tables,
            buffer: DestinationBufferMetrics {
                limit_bytes: buffer_limit,
                ..Default::default()
            },
            contexts: BTreeMap::new(),
            connector,
            repair: None,
            window_commits: None,
            source_schema_observations: BTreeMap::new(),
            staging_lost: false,
        })
    }

    /// `commit_granularity: window`: commit each window of the run in one SQL Server
    /// transaction, its rows, the cursor and the commit pointer. `evolutions` holds, per stream
    /// key, the proof that this run's schema continues the view the pointer holds.
    pub(crate) fn with_window_commits(
        mut self,
        settings: &DestinationConfig,
        pipeline_id: &str,
        evolutions: BTreeMap<String, EvolutionProof>,
    ) -> Self {
        self.window_commits = Some(WindowCommits {
            settings: settings.clone(),
            pipeline_id: pipeline_id.to_owned(),
            evolutions,
        });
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
    ) -> Result<Option<u64>, CommitError> {
        // Without the generation the lease holder last saw there is no fence.
        let expected = expected_generation.ok_or(CommitError::InvalidPreparedOutput)?;
        let commits = self
            .window_commits
            .as_ref()
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let settings = &commits.settings;
        let stage = self
            .tables
            .get(&index)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let stream_key = stage.layout.stream.clone();
        if stage.source_mode != SourceSyncMode::Incremental
            || !matches!(stage.mode, WriteMode::Append | WriteMode::AppendDeduped)
            || !self.contexts.contains_key(&stream_key)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let staged = u64::try_from(stage.count).map_err(|_| CommitError::StoreFailure)?;
        let output = ExternalCommittedOutput {
            stream: stream_key.clone(),
            identity: settings
                .output_identity()
                .map_err(|_| CommitError::InvalidPreparedOutput)?,
            target: ExternalTableRef {
                project: settings.database.clone(),
                dataset: settings.target_schema.clone(),
                table: stage.target.clone(),
            },
            mode: stage.mode,
            source_mode: stage.source_mode,
            records: staged,
            evolution: commits.evolutions.get(&stream_key).cloned(),
        };
        let observation = self.source_schema_observations.get(&index).copied();
        let landed = commit_unit(
            &mut self.session,
            &self.connector,
            stage,
            settings,
            &commits.pipeline_id,
            expected,
            |tx, target, current| {
                if staged > 0 {
                    stage.move_into(&mut tx.session, target, REPAIR_STATEMENT)?;
                }
                clyote_core::commit::external_checkpoint_pointer(
                    current.generation,
                    &current.bytes,
                    expected,
                    &output,
                    checkpoint,
                    observation,
                    now(),
                )
            },
        )?;
        let Some(landed) = landed else {
            return Ok(None);
        };
        if let Some(stage) = self.tables.get_mut(&index) {
            stage.checkpointed += staged;
        }
        self.staging_lost |= landed.staging_lost;
        self.restart_stage(index, landed.context);
        Ok(Some(landed.generation))
    }

    /// The stage holds no committed row: its positions start again, and the next unit takes the
    /// context the pointer now holds.
    fn restart_stage(&mut self, index: usize, context: Option<RecordContext>) {
        if let Some(stage) = self.tables.get_mut(&index) {
            stage.count = 0;
            if let Some(next) = context {
                self.contexts.insert(stage.layout.stream.clone(), next);
            }
        }
    }

    /// Commit each window of a repair in one SQL Server transaction: the rows, as the repair's
    /// deduplication says, and the repair's progress in the commit pointer. `compares_keys` is set
    /// for a repair that deduplicates, which refuses a record without a primary key.
    pub(crate) fn with_repair(
        mut self,
        settings: &DestinationConfig,
        pipeline_id: &str,
        compares_keys: bool,
        streams: &[SelectedStreamDescriptor],
    ) -> Self {
        self.repair = Some(RepairCommit {
            settings: settings.clone(),
            pipeline_id: pipeline_id.to_owned(),
        });
        if compares_keys {
            for stream in streams {
                if let Some(stage) = self.tables.get_mut(&stream.source_index) {
                    stage.repair_keys = stream.primary_key_paths.clone();
                }
            }
        }
        self
    }

    fn commit_repair(
        &mut self,
        index: usize,
        window: &clyote_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<clyote_core::execution::RepairWindowCommitted, CommitError> {
        use clyote_core::commit::RepairDedup;
        let expected = expected_generation.ok_or(CommitError::InvalidPreparedOutput)?;
        let repair = self
            .repair
            .as_ref()
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let (settings, pipeline_id) = (repair.settings.clone(), repair.pipeline_id.clone());
        let stage = self
            .tables
            .get(&index)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        if !matches!(stage.mode, WriteMode::Append | WriteMode::AppendDeduped) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let stream_key = stage.layout.stream.clone();
        if !self.contexts.contains_key(&stream_key) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let keys = if window.dedup == RepairDedup::Replace {
            Vec::new()
        } else {
            stage
                .repair_keys
                .iter()
                .map(|path| match path.as_slice() {
                    [name] => Ok(name.clone()),
                    _ => Err(CommitError::InvalidPreparedOutput),
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut counts = window.counts;
        counts.rows_written = 0;
        let landed = commit_unit(
            &mut self.session,
            &self.connector,
            stage,
            &settings,
            &pipeline_id,
            expected,
            |tx, target, current| {
                let staged = u64::try_from(stage.count).map_err(|_| CommitError::StoreFailure)?;
                if staged > 0 {
                    let columns = &stage.layout.columns;
                    let written = |row: Option<tiberius::Row>| -> Result<u64, CommitError> {
                        let count: i32 = row
                            .ok_or(CommitError::StoreFailure)?
                            .try_get(0)
                            .map_err(|_| CommitError::StoreFailure)?
                            .ok_or(CommitError::StoreFailure)?;
                        u64::try_from(count).map_err(|_| CommitError::StoreFailure)
                    };
                    let inserted = match window.dedup {
                        // An `append_deduped` stream's window goes through the statement a live run
                        // merges its rows with: the row with the greatest cursor value stays, a tie
                        // goes to the row extracted last, and rows of keys the window does not hold
                        // stay as they are.
                        RepairDedup::Replace | RepairDedup::Merge
                            if stage.mode == WriteMode::AppendDeduped =>
                        {
                            stage.move_into(&mut tx.session, target, REPAIR_STATEMENT)?;
                            staged
                        }
                        RepairDedup::Replace | RepairDedup::Merge => {
                            let cursor = stage
                                .layout
                                .cursor
                                .as_deref()
                                .or(stage.repair_cursor.as_deref())
                                .ok_or(CommitError::InvalidPreparedOutput)?;
                            let kind = columns
                                .iter()
                                .find(|column| column.name == cursor)
                                .map(|column| column.kind)
                                .ok_or(CommitError::InvalidPreparedOutput)?;
                            tx.session.batch(
                                &crate::sql::repair_delete_window(
                                    target,
                                    cursor,
                                    kind,
                                    window.begin,
                                    window.end,
                                )?,
                                REPAIR_STATEMENT,
                            )?;
                            written(tx.session.query(
                                &crate::sql::repair_insert_all(target, &stage.name, columns)?,
                                &[],
                                REPAIR_STATEMENT,
                            )?)?
                        }
                        RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
                            if window.dedup == RepairDedup::WhenChanged {
                                tx.session.batch(
                                    &crate::sql::repair_delete_changed(
                                        target,
                                        &stage.name,
                                        columns,
                                        &keys,
                                    )?,
                                    REPAIR_STATEMENT,
                                )?;
                            }
                            written(tx.session.query(
                                &crate::sql::repair_insert_absent(
                                    target,
                                    &stage.name,
                                    columns,
                                    &keys,
                                )?,
                                &[],
                                REPAIR_STATEMENT,
                            )?)?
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
                    stream: stream_key.clone(),
                    identity: settings
                        .output_identity()
                        .map_err(|_| CommitError::InvalidPreparedOutput)?,
                    target: clyote_core::commit::ExternalTableRef {
                        project: settings.database.clone(),
                        dataset: settings.target_schema.clone(),
                        table: stage.target.clone(),
                    },
                    mode: WriteMode::Append,
                    source_mode: window_source_mode(stage),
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
                    current.generation,
                    &current.bytes,
                    expected,
                    &output,
                    &progress,
                    now(),
                )
            },
        )?;
        let Some(landed) = landed else {
            return Ok(clyote_core::execution::RepairWindowCommitted {
                generation: None,
                counts: window.counts,
            });
        };
        self.staging_lost |= landed.staging_lost;
        self.restart_stage(index, landed.context);
        Ok(clyote_core::execution::RepairWindowCommitted {
            generation: Some(landed.generation),
            counts,
        })
    }
}

/// One transaction in the middle of a run, for a repair's window and a live window alike: the
/// pointer is read under an update lock at the generation the lease holder last saw, the stream's
/// table is made as the end of the run makes it, `apply` moves the staged rows and answers with
/// the next pointer, and the rows, the empty stage and the pointer are committed together. A
/// commit whose answer was lost is decided by reading the pointer back. `None`, with everything
/// rolled back, when `apply` leaves the pointer as it is.
fn commit_unit(
    session: &mut Session,
    connector: &Connector,
    stage: &Stage,
    settings: &DestinationConfig,
    pipeline_id: &str,
    expected: u64,
    apply: impl FnOnce(
        &mut Control,
        &str,
        &VersionedObject,
    ) -> Result<Option<(CommitPointer, Vec<u8>)>, CommitError>,
) -> Result<Option<Landed>, CommitError> {
    use clyote_core::commit::{CasResult, CommitControlPort};
    // The pointer, the table and the stage are one session's transaction.
    let placeholder = Session::new(connector.clone())?;
    let taken = std::mem::replace(session, placeholder);
    let mut tx = Control::new(taken, &settings.target_schema, true)?;
    let outcome = (|| -> Result<Option<Landed>, CommitError> {
        tx.session.batch(
            "SET XACT_ABORT ON; SET TRANSACTION ISOLATION LEVEL READ COMMITTED; BEGIN TRANSACTION;",
            REPAIR_STATEMENT,
        )?;
        let path = clyote_core::commit::pointer_path(pipeline_id);
        let current = tx
            .read(&path, REPAIR_STATEMENT)?
            .ok_or(CommitError::InvalidPointer)?;
        if current.generation != expected {
            return Err(CommitError::FencedOwner);
        }
        let target = stage.prepare_target(&mut tx.session, settings, pipeline_id)?;
        let Some((pointer, next_bytes)) = apply(&mut tx, &target, &current)? else {
            return Ok(None);
        };
        // `TRUNCATE`, not `DELETE`: a heap keeps the pages of deleted rows.
        if stage.count > 0 {
            tx.session
                .batch(&format!("TRUNCATE TABLE {}", stage.name), REPAIR_STATEMENT)?;
        }
        let CasResult::Written { generation } = tx.compare_and_swap(
            &path,
            Some(current.generation),
            next_bytes.clone(),
            REPAIR_STATEMENT,
        )?
        else {
            return Err(CommitError::ConcurrentModification);
        };
        let context = match pointer.active_run.as_ref() {
            Some(active) if stage.count > 0 => clyote_core::commit::record_context_in(
                &pointer,
                pipeline_id,
                &active.run_id,
                &active.attempt_id,
                &stage.layout.stream,
            )?,
            _ => None,
        };
        // A lost answer: the next statement opens a session again, and its update lock waits
        // for a commit the server is still finishing.
        let staging_lost = tx
            .session
            .batch("COMMIT TRANSACTION;", REPAIR_STATEMENT)
            .is_err();
        if staging_lost {
            let held = tx
                .read(&path, REPAIR_STATEMENT)
                .map_err(|_| CommitError::OutcomeUnknown)?;
            let row = held
                .as_ref()
                .map(|held| (held.generation, held.bytes.as_slice()));
            check_external_commit(row, current.generation, &next_bytes)?;
            refusal::note("staging_lost");
        }
        Ok(Some(Landed {
            generation,
            context,
            staging_lost,
        }))
    })();
    if !outcome.as_ref().is_ok_and(Option::is_some) {
        let _ = tx
            .session
            .batch("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;", TIMEOUT);
    }
    tx.session.clear_deadline();
    *session = tx.session;
    outcome
}

fn window_source_mode(stage: &Stage) -> clyote_core::commit::SourceSyncMode {
    stage.source_mode
}

impl RecordSink for Staging {
    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.buffer
    }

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

    fn wants_checkpoints(&self) -> bool {
        self.repair.is_some() || self.window_commits.is_some()
    }

    fn has_lost_staging(&self) -> bool {
        self.staging_lost
    }

    fn discard_uncommitted(&mut self, stream_index: usize) -> SinkResult<bool> {
        if self.window_commits.is_none() {
            return Ok(false);
        }
        let stage = self
            .tables
            .get_mut(&stream_index)
            .ok_or(ExecutionError::Sink)?;
        // A new session has none of the staging tables, so the statement fails on one.
        self.session
            .batch(&format!("TRUNCATE TABLE {}", stage.name), TIMEOUT)
            .map_err(|_| ExecutionError::Sink)?;
        stage.count = 0;
        Ok(true)
    }

    fn source_schema_observations(
        &mut self,
        observations: &BTreeMap<usize, SourceSchemaObservation>,
    ) {
        self.source_schema_observations = observations
            .iter()
            .filter(|(index, _)| self.tables.contains_key(index))
            .map(|(index, value)| (*index, *value))
            .collect();
    }

    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> SinkResult<Option<u64>> {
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
    ) -> SinkResult<Option<u64>> {
        self.commit_checkpoint(stream_index, checkpoint, expected_generation, now)
            .map_err(|error| match error {
                CommitError::OutcomeUnknown => ExecutionError::CheckpointOutcomeUnknown,
                CommitError::AppendIdentityMismatch => {
                    ExecutionError::CheckpointAppendIdentityMismatch
                }
                CommitError::FencedOwner => ExecutionError::Lease,
                _ => {
                    refusal::note("database_commit_failed");
                    ExecutionError::CheckpointCommit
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
    ) -> SinkResult<clyote_core::execution::RepairWindowCommitted> {
        self.commit_repair(stream_index, window, expected_generation, now)
            .map_err(|error| match error {
                CommitError::FencedOwner => ExecutionError::Lease,
                _ => {
                    refusal::note("database_commit_failed");
                    ExecutionError::CheckpointCommit
                }
            })
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> SinkResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        let stage = self
            .tables
            .get_mut(&stream_index)
            .ok_or(ExecutionError::Sink)?;
        let context = self
            .contexts
            .get(&stage.layout.stream)
            .cloned()
            .ok_or(ExecutionError::Sink)?;
        // Refused before the bulk insert starts: a session dropped in the middle of one takes the
        // staged rows with it, and a run that stops at its last commit still has to clear them.
        for record in records {
            // Admission covers a conservative allowance for field encoding, the TDS UTF-16 copy
            // and the negotiated packet scratch, one row at a time.
            let estimate = clyote_core::execution::retained_value_bytes(record)
                .saturating_mul(16)
                .saturating_add(stage.layout.columns.len().saturating_mul(128))
                .saturating_add(128 * 1024);
            if estimate > self.buffer.limit_bytes {
                return Err(ExecutionError::Budget);
            }
            self.buffer.peak_buffered_bytes = self.buffer.peak_buffered_bytes.max(estimate);
        }
        let (runtime, client) = self.session.existing().map_err(|_| ExecutionError::Sink)?;
        let result = runtime.block_on(async {
            tokio::time::timeout(TIMEOUT, async {
                let mut bulk = client
                    .bulk_insert(&stage.name)
                    .await
                    .map_err(|_| ExecutionError::Sink)?;
                for record in records {
                    if !record.is_object() {
                        refusal::note("value_refused");
                        return Err(ExecutionError::Sink);
                    }
                    let row = stage.row(stream_index, stage.count as usize, record, &context)?;
                    bulk.send(row).await.map_err(|_| ExecutionError::Sink)?;
                    stage.count = stage.count.checked_add(1).ok_or(ExecutionError::Sink)?;
                }
                bulk.finalize().await.map_err(|_| ExecutionError::Sink)?;
                Ok(())
            })
            .await
        });
        match result {
            Ok(Ok(())) => Ok(()),
            other => {
                self.session.disconnect();
                other.unwrap_or(Err(ExecutionError::Sink))
            }
        }
    }
}

impl DestinationRecordSink for Staging {
    type Input = Self;

    fn finish_selected(self, _: &BTreeMap<usize, CursorCheckpoint>) -> SinkResult<Self> {
        Ok(self)
    }
}

/// A contract cell as the text its column stores, the form `OPENJSON` hands back to `CONVERT`.
fn cell_text(cell: &clyote_core::output_contract::Cell) -> Option<String> {
    use clyote_core::output_contract::Cell;
    match cell {
        Cell::Text(text) | Cell::Json(text) => Some(text.clone()),
        Cell::Timestamp(at) => Some(at.to_rfc3339_opts(chrono::SecondsFormat::Micros, false)),
        Cell::Integer(number) => number.map(|number| number.to_string()),
    }
}

impl Stage {
    fn row(
        &self,
        stream_index: usize,
        index: usize,
        record: &Value,
        context: &clyote_core::mapping::RecordContext,
    ) -> SinkResult<TokenRow<'static>> {
        // A deduplicating stream's rows compete by their key, so a record without one has no place
        // to compete: it is refused with its position.
        let required_keys = if self.layout.primary_key.is_empty() {
            &self.repair_keys
        } else {
            &self.layout.primary_key
        };
        if !required_keys.is_empty()
            && let Some(path) = clyote_core::dedup::missing_primary_key_path(record, required_keys)
        {
            return Err(refusal::note_mapping(
                "primary_key_missing",
                clyote_core::dedup::primary_key_missing_error(stream_index, index, path),
            ));
        }
        if let Some((field, nullable)) = &self.required_cursor
            && record
                .get(field)
                .is_none_or(|value| value.is_null() && !*nullable)
        {
            return Err(refusal::note_mapping(
                "cursor_value_missing",
                clyote_core::dedup::required_cursor_error(stream_index, index, field),
            ));
        }
        // The payload and the control columns come from the contract, already as the text each
        // column stores; the declared columns are encoded by their type.
        let canonical = clyote_core::output_contract::canonical_json(record).map_err(|_| {
            refusal::note("value_refused");
            ExecutionError::Sink
        })?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let record_index = index.checked_add(offset).ok_or(ExecutionError::Sink)?;
        let control = clyote_core::output_contract::ControlValues::derive(
            &clyote_core::output_contract::RowInput {
                context: Some(context),
                stream_index,
                record_index,
                canonical: &canonical,
                content_identity: false,
                extracted_at: context.extracted_at,
                changes: &[],
            },
        )
        .map_err(|error| refusal::note_mapping("metadata_invalid", error))?;
        let mut generated = BTreeMap::new();
        generated.insert(
            clyote_core::output_contract::PAYLOAD_COLUMN,
            Some(control.payload.clone()),
        );
        for (column, cell) in control.cells() {
            generated.insert(column.name, cell_text(&cell));
        }
        let fields = self
            .layout
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                if let Some(text) = generated.get(column.name.as_str()) {
                    return Ok((format!("c{index}"), text.clone()));
                }
                match record.get(&column.name) {
                    None | Some(Value::Null) => Ok((format!("c{index}"), None)),
                    Some(value) => column
                        .kind
                        .encode(value)
                        .map(|value| (format!("c{index}"), Some(value)))
                        .ok_or_else(|| {
                            refusal::note("value_refused");
                            ExecutionError::Sink
                        }),
                }
            })
            .collect::<SinkResult<BTreeMap<_, _>>>()?;
        let mut row = TokenRow::with_capacity(2);
        row.push(ColumnData::I64(Some(self.count)));
        row.push(ColumnData::String(Some(Cow::Owned(
            serde_json::to_string(&fields).map_err(|_| ExecutionError::Sink)?,
        ))));
        Ok(row)
    }

    /// Make the stream's table exist and fit the layout, or refuse: the table is created and marked
    /// with the pipeline that owns it, or an owned table gains the columns the layout adds.
    /// Returns the quoted name of the table.
    pub(crate) fn prepare_target(
        &self,
        session: &mut Session,
        settings: &DestinationConfig,
        pipeline_id: &str,
    ) -> Result<String, CommitError> {
        let schema = quote(&settings.target_schema)?;
        let target = format!("{schema}.{}", quote(&self.target)?);
        let owners = format!("{schema}.[{}]", crate::control::OWNERS_TABLE);
        let existing = session
            .query("SELECT OBJECT_ID(@P1, 'U')", &[&target], TIMEOUT)?
            .ok_or(CommitError::StoreFailure)?
            .try_get::<i32, _>(0)
            .map_err(|_| CommitError::StoreFailure)?;
        let layout =
            serde_json::to_string(&self.layout).map_err(|_| CommitError::InvalidPreparedOutput)?;
        if let Some(object) = existing {
            let registered = session
                .query(
                    &format!(
                        "SELECT owned.[owner], owned.[layout]
                 FROM {owners} AS owned WITH (UPDLOCK, HOLDLOCK)
                 JOIN sys.extended_properties AS marker
                   ON marker.class = 1 AND marker.major_id = owned.[object_id]
                   AND marker.minor_id = 0 AND marker.name = N'clyote_owner_v1'
                 WHERE owned.[object_id] = @P1 AND CONVERT(nvarchar(128), marker.value) = @P2"
                    ),
                    &[&object, &pipeline_id],
                    TIMEOUT,
                )?
                .ok_or_else(|| {
                    refusal::note("table_not_owned");
                    CommitError::InvalidPreparedOutput
                })?;
            let owner = registered
                .try_get::<&str, _>(0)
                .map_err(|_| CommitError::StoreFailure)?;
            let old = registered
                .try_get::<&str, _>(1)
                .map_err(|_| CommitError::StoreFailure)?
                .and_then(|value| serde_json::from_str::<Layout>(value).ok())
                .ok_or(CommitError::InvalidPreparedOutput)?;
            if owner != Some(pipeline_id) || old.stream != self.layout.stream {
                refusal::note("table_not_owned");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if old.primary_key != self.layout.primary_key || old.cursor != self.layout.cursor {
                refusal::note("key_policy_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if old
                .columns
                .iter()
                .any(|column| !self.layout.columns.contains(column))
            {
                refusal::note("schema_type_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            for column in &self.layout.columns {
                if !old.columns.contains(column) {
                    session.batch(
                        &format!("ALTER TABLE {target} ADD {}", column.definition()?),
                        TIMEOUT,
                    )?;
                }
            }
            session.query(
                &format!("UPDATE {owners} SET [layout] = @P1 WHERE [object_id] = @P2"),
                &[&layout, &object],
                TIMEOUT,
            )?;
        } else {
            let fields = self
                .layout
                .columns
                .iter()
                .map(Column::definition)
                .collect::<Result<Vec<_>, _>>()?;
            session.batch(
                &format!("CREATE TABLE {target} ({})", fields.join(", ")),
                TIMEOUT,
            )?;
            session.query(
                "EXEC sys.sp_addextendedproperty @name = N'clyote_owner_v1', @value = @P1,
                    @level0type = N'SCHEMA', @level0name = @P2,
                    @level1type = N'TABLE', @level1name = @P3",
                &[&pipeline_id, &settings.target_schema, &self.target],
                TIMEOUT,
            )?;
            session.query(&format!(
                "INSERT INTO {owners} ([object_id], [owner], [layout]) VALUES (OBJECT_ID(@P1, 'U'), @P2, @P3)"
            ), &[&target, &pipeline_id, &layout], TIMEOUT)?;
        }
        Ok(target)
    }

    /// Move the staged rows into the table, as the write mode says, inside the caller's
    /// transaction.
    fn move_into(
        &self,
        session: &mut Session,
        target: &str,
        timeout: std::time::Duration,
    ) -> Result<(), CommitError> {
        session.batch(
            &move_rows(
                target,
                &self.name,
                &self.layout.columns,
                self.mode,
                self.layout.cursor.as_deref(),
                &self
                    .layout
                    .primary_key
                    .iter()
                    .map(|path| path[0].clone())
                    .collect::<Vec<_>>(),
            )?,
            timeout,
        )
    }

    pub(crate) fn publish(
        &self,
        session: &mut Session,
        settings: &DestinationConfig,
        pipeline_id: &str,
    ) -> Result<u64, CommitError> {
        let target = self.prepare_target(session, settings, pipeline_id)?;
        self.move_into(session, &target, TIMEOUT)?;
        if matches!(self.mode, WriteMode::Append | WriteMode::Overwrite) {
            return Ok(self.count as u64 + self.checkpointed);
        }
        let count = session
            .query(&format!("SELECT COUNT_BIG(*) FROM {target}"), &[], TIMEOUT)?
            .ok_or(CommitError::StoreFailure)?
            .try_get::<i64, _>(0)
            .map_err(|_| CommitError::StoreFailure)?
            .ok_or(CommitError::StoreFailure)?;
        Ok(count as u64)
    }
}

#[cfg(test)]
mod layout_tests {
    use super::*;
    use crate::sql::SqlType;

    fn layout(payload: &str) -> String {
        serde_json::to_string(&Layout {
            stream: "items".into(),
            columns: vec![
                Column {
                    name: "id".into(),
                    kind: SqlType::Integer,
                },
                Column {
                    name: payload.into(),
                    kind: SqlType::Json,
                },
            ],
            primary_key: vec![vec!["id".into()]],
            cursor: None,
        })
        .unwrap()
    }

    #[test]
    fn a_registered_layout_follows_the_renamed_column() {
        let renames = [("_clyote_data_json", "_clyote_record_json")];
        let migrated = Layout::renamed(&layout("_clyote_data_json"), &renames).unwrap();
        // The registration of a table a run of the current version made.
        assert_eq!(migrated, layout("_clyote_record_json"));
        // A second pass changes nothing, and neither does a text that is no layout.
        assert_eq!(Layout::renamed(&migrated, &renames), None);
        assert_eq!(Layout::renamed("not a layout", &renames), None);
    }

    #[test]
    fn a_layout_with_both_names_is_left_as_it_is() {
        let both = serde_json::to_string(&Layout {
            stream: "items".into(),
            columns: vec![
                Column {
                    name: "_clyote_data_json".into(),
                    kind: SqlType::Json,
                },
                Column {
                    name: "_clyote_record_json".into(),
                    kind: SqlType::Json,
                },
            ],
            primary_key: Vec::new(),
            cursor: None,
        })
        .unwrap();
        assert_eq!(
            Layout::renamed(&both, &[("_clyote_data_json", "_clyote_record_json")]),
            None
        );
    }
}
