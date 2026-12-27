use crate::config::Config;
use crate::control::{IO, OBJECTS, Result, STORAGE, Session, Shared};
use crate::refusal;
use crate::sql::{self, Column, quote};
use clyote_core::commit::{
    CommitError, CommitPointer, CursorCheckpoint, EvolutionProof, ExternalCommittedOutput,
    ExternalTableRef, SourceSyncMode, WriteMode, check_external_commit,
};
use clyote_core::destinations::is_deduplicated;
use clyote_core::execution::{
    DestinationRecordSink, ExecutionError, ExecutionPlan, RecordSink, SelectedStreamDescriptor,
};
use clyote_core::mapping::{OutputIdentity, RecordContext};
use clyote_core::schema_drift::{Change, DriftClass};
use mysql_async::{Opts, Params, Value as Parameter};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

pub(crate) struct Sink {
    pub db: Shared,
    /// The durable context of each stream, by stream key: the source of the contract columns.
    contexts: BTreeMap<String, clyote_core::mapping::RecordContext>,
    pub streams: BTreeMap<usize, Stream>,
    keyed: bool,
    batch_bytes: usize,
    batch_records: usize,
    pub windows_remaining: bool,
    pub partition_states_evicted: usize,
    pub source_schema_observations:
        BTreeMap<usize, clyote_core::execution::SourceSchemaObservation>,
    /// Set for a repair run: each window commits its rows and the repair's progress in one
    /// transaction.
    repair: Option<RepairCommit>,
    /// `commit_granularity: window`: each window commits its rows, the cursor and the pointer
    /// in one transaction while the run goes.
    window_commits: Option<WindowCommits>,
    /// How to open the session again when a commit lost it.
    reconnect: Option<Opts>,
    /// A commit landed on a connection that was then lost, and the stages with it.
    staging_lost: bool,
    /// A record without a primary key is refused, whether or not the pipeline deduplicates.
    require_keys: bool,
}

/// What a repair run's sink needs to commit a window.
struct RepairCommit {
    database: String,
    pipeline_id: String,
}

/// What a run's sink needs to commit a window while it goes.
struct WindowCommits {
    database: String,
    mode: WriteMode,
    pipeline_id: String,
    /// Per stream key, the proof that this run's schema continues the view the pointer holds.
    evolutions: BTreeMap<String, EvolutionProof>,
}

/// A transaction in the middle of a run that committed: the context of the next unit, when this
/// one held a record.
struct Landed {
    context: Option<RecordContext>,
    /// The pointer the transaction wrote.
    bytes: Vec<u8>,
    /// The connection went with the answer to the commit, and the stages with it.
    staging_lost: bool,
}

/// The longest one statement of a commit in the middle of a run may run.
const REPAIR_STATEMENT: Duration = Duration::from_secs(600);

pub(crate) struct Stream {
    pub descriptor: SelectedStreamDescriptor,
    pub target: String,
    pub stage: String,
    /// What the table comment says about the pipeline and stream that own the table.
    pub marker: String,
    /// Rows staged and not committed yet.
    pub rows: u64,
    /// Rows the windows of the run already committed.
    pub checkpointed: u64,
    /// The columns of the stream's own schema, and the identity its table is written under.
    columns: Vec<Column>,
    pub identity: OutputIdentity,
    encoded: BTreeSet<String>,
    cursor: Option<clyote_core::dedup::CursorColumn>,
    /// The cursor field the schema requires on every record, and whether it may be null.
    required_cursor: Option<bool>,
}

/// The table of one stream, as the sink names it.
pub(crate) fn table_name(config: &Config, stream_key: &str) -> Option<String> {
    let stem = match serde_json::from_str::<(Option<String>, String)>(stream_key) {
        Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
        Ok((None, name)) => name,
        Err(_) => stream_key.to_owned(),
    };
    let target = format!("{}_{stem}", config.prefix);
    (sql::valid_identifier(&target) && !target.contains(['.', '/', '\\'])).then_some(target)
}

pub(crate) fn overwrites(mode: WriteMode) -> bool {
    matches!(mode, WriteMode::Overwrite | WriteMode::OverwriteDeduped)
}

impl Sink {
    pub fn new(db: Shared, config: &Config, plan: &ExecutionPlan, pipeline: &str) -> Result<Self> {
        let keyed = is_deduplicated(config.mode);
        let mut streams = BTreeMap::new();
        let mut table_names = BTreeSet::new();
        for descriptor in plan.selected_stream_descriptors() {
            let index = descriptor.source_index;
            let stem =
                match serde_json::from_str::<(Option<String>, String)>(&descriptor.stream_key) {
                    Ok((Some(namespace), name)) => format!("{namespace}_{name}"),
                    Ok((None, name)) => name,
                    Err(_) => descriptor.stream_key.clone(),
                };
            let target = format!("{}_{stem}", config.prefix);
            if !sql::valid_identifier(&target) || target.contains(['.', '/', '\\']) {
                refusal::note("table_name_invalid");
                return Err(CommitError::InvalidPreparedOutput);
            }
            if target
                .to_ascii_lowercase()
                .starts_with(clyote_core::mapping::CLYOTE_COLUMN_PREFIX)
                || target.eq_ignore_ascii_case(OBJECTS)
                || !table_names.insert(target.to_lowercase())
            {
                refusal::note("table_name_conflict");
                return Err(CommitError::InvalidPreparedOutput);
            }
            let stage = format!("_clyote_stage_{index}");
            let key_policy = if keyed {
                if descriptor.primary_key_paths.is_empty() {
                    refusal::note("key_policy_conflict");
                    return Err(CommitError::InvalidPreparedOutput);
                }
                serde_json::to_string(&(&descriptor.primary_key_paths, &descriptor.cursor_field))
                    .map_err(|_| CommitError::InvalidPreparedOutput)?
            } else {
                "unkeyed".into()
            };
            let owner = crate::digest(format!("{pipeline}:{}", descriptor.stream_key));
            let policy = crate::digest(key_policy);
            let marker = format!("clyote-mysql-v1-{owner}-{policy}");
            let of_stream = config.for_stream(&descriptor.stream_key);
            let columns = sql::columns(&of_stream.schema)?;
            let identity = of_stream.identity()?;
            let cursor = descriptor.cursor_field.as_ref().and_then(|field| {
                clyote_core::dedup::declared_cursor(&of_stream.schema, field).map(|kind| {
                    clyote_core::dedup::CursorColumn {
                        field: field.clone(),
                        kind,
                    }
                })
            });
            if keyed && descriptor.cursor_field.is_some() && cursor.is_none() {
                refusal::note("cursor_type_invalid");
                return Err(CommitError::InvalidPreparedOutput);
            }
            let required_cursor = descriptor
                .cursor_field
                .as_ref()
                .filter(|field| {
                    keyed
                        && cursor.is_some()
                        && of_stream
                            .schema
                            .get("required")
                            .and_then(Value::as_array)
                            .is_some_and(|required| required.iter().any(|name| name == *field))
                })
                .map(|field| clyote_core::dedup::cursor_allows_null(&of_stream.schema, field));
            let encoded = columns
                .iter()
                .filter(|column| {
                    plan.mapper_of(index)
                        .is_some_and(|mapper| mapper.json_encoded(&column.name))
                })
                .map(|column| column.name.clone())
                .collect();
            // A repair that compares keys picks, among the window's rows of one key, the one
            // extracted last, so its staging table keeps the position of each row.
            let ordinal = plan
                .repair()
                .is_some_and(|repair| repair.dedup.compares_keys());
            db.lock().map_err(|_| STORAGE)?.text(
                &sql::create_with_ordinal(&stage, &columns, keyed, true, ordinal, ""),
                IO,
            )?;
            streams.insert(
                index,
                Stream {
                    descriptor,
                    target,
                    stage,
                    marker,
                    rows: 0,
                    checkpointed: 0,
                    columns,
                    identity,
                    encoded,
                    cursor,
                    required_cursor,
                },
            );
        }
        let resources = plan.resources();
        let widest = streams.values().map(|stream| stream.columns.len()).max();
        let column_limit = 65_535 / (widest.unwrap_or(0) + 2);
        Ok(Self {
            db,
            contexts: BTreeMap::new(),
            streams,
            keyed,
            batch_bytes: resources.batch_bytes.min(1024 * 1024),
            batch_records: resources.batch_records.min(column_limit),
            windows_remaining: false,
            partition_states_evicted: 0,
            source_schema_observations: BTreeMap::new(),
            repair: plan.repair().map(|_| RepairCommit {
                database: config.database.clone(),
                pipeline_id: pipeline.to_owned(),
            }),
            window_commits: None,
            reconnect: None,
            staging_lost: false,
            require_keys: plan
                .repair()
                .is_some_and(|repair| repair.dedup.compares_keys()),
        })
    }

    /// The key columns a repair of `dedup` compares: every path of the stream's primary key must be
    /// one declared column that holds a scalar.
    fn repair_key_columns(&self, stream: &Stream) -> Result<Vec<String>> {
        let paths = &stream.descriptor.primary_key_paths;
        if paths.is_empty() {
            return Err(CommitError::InvalidPreparedOutput);
        }
        paths
            .iter()
            .map(|path| match path.as_slice() {
                [name]
                    if stream.columns.iter().any(|column| {
                        &column.name == name
                            && !matches!(column.kind, sql::Kind::Json | sql::Kind::Null)
                    }) && !stream.encoded.contains(name) =>
                {
                    Ok(name.clone())
                }
                _ => Err(CommitError::InvalidPreparedOutput),
            })
            .collect()
    }

    /// `commit_granularity: window`: commit each window of the run in one InnoDB transaction,
    /// its rows, the cursor and the commit pointer. `evolutions` holds, per stream key, the proof
    /// that this run's schema continues the view the pointer holds.
    pub fn with_window_commits(
        mut self,
        config: &Config,
        pipeline_id: &str,
        evolutions: BTreeMap<String, EvolutionProof>,
    ) -> Result<Self> {
        self.window_commits = Some(WindowCommits {
            database: config.database.clone(),
            mode: config.mode,
            pipeline_id: pipeline_id.to_owned(),
            evolutions,
        });
        Ok(self)
    }

    /// The options to open the session again with when a commit loses it.
    pub fn with_reconnect(mut self, options: Opts) -> Self {
        self.reconnect = Some(options);
        self
    }

    /// Open a session in place of one that was given up, so that the run can still be read and
    /// recorded. The staging tables went with the old one.
    fn replace_lost(&self, db: &mut Session) {
        if db.is_lost()
            && let Some(options) = &self.reconnect
            && let Ok(session) = Session::connect(options.clone())
        {
            *db = session;
        }
    }

    /// One transaction in the middle of a run, for a repair's window and a live window alike:
    /// the pointer's row is locked at the generation the lease holder last saw, `apply` moves the
    /// staged rows and answers with the next pointer, and the rows, the empty stage and the
    /// pointer are committed together. A commit whose answer was lost is decided by reading the
    /// pointer back. `None`, with everything rolled back, when `apply` leaves the pointer as it
    /// is. The stream's table must be ready: MySQL commits DDL at once.
    fn commit_unit(
        &self,
        index: usize,
        pipeline_id: &str,
        expected: u64,
        apply: impl FnOnce(&mut Session, u64, &[u8]) -> Result<Option<(CommitPointer, Vec<u8>)>>,
    ) -> Result<Option<Landed>> {
        let stream = self
            .streams
            .get(&index)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let path = clyote_core::commit::pointer_path(pipeline_id);
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        db.text("START TRANSACTION", REPAIR_STATEMENT)?;
        let result = (|| -> Result<Option<Landed>> {
            let rows: Vec<(u64, Vec<u8>)> = db.query(
                "SELECT generation, bytes FROM clyote_control_objects WHERE path = ? AND generation = ? FOR UPDATE",
                (&path, expected),
                REPAIR_STATEMENT,
            )?;
            let [(generation, bytes)] = rows.as_slice() else {
                return Err(CommitError::FencedOwner);
            };
            let Some((pointer, next_bytes)) = apply(&mut db, *generation, bytes)? else {
                return Ok(None);
            };
            // `DELETE`, not `TRUNCATE`: MySQL would commit the transaction with it.
            if stream.rows > 0 {
                db.text(
                    &format!("DELETE FROM {}", quote(&stream.stage)),
                    REPAIR_STATEMENT,
                )?;
            }
            if crate::control::update_pointer(
                &mut db,
                &path,
                *generation,
                next_bytes.clone(),
                REPAIR_STATEMENT,
            )? != 1
            {
                return Err(CommitError::ConcurrentModification);
            }
            let context = match pointer.active_run.as_ref() {
                Some(active) if stream.rows > 0 => clyote_core::commit::record_context_in(
                    &pointer,
                    pipeline_id,
                    &active.run_id,
                    &active.attempt_id,
                    &stream.descriptor.stream_key,
                )?,
                _ => None,
            };
            Ok(Some(Landed {
                context,
                bytes: next_bytes,
                staging_lost: false,
            }))
        })();
        let mut landed = match result {
            Ok(Some(landed)) => landed,
            other => {
                let _ = db.text("ROLLBACK", IO);
                self.replace_lost(&mut db);
                return other;
            }
        };
        if let Err(error) = db.commit() {
            self.replace_lost(&mut db);
            if error != CommitError::OutcomeUnknown {
                return Err(error);
            }
            let row = read_pointer_row(&mut db, &path).map_err(|_| CommitError::OutcomeUnknown)?;
            let row = row.as_ref().map(|(held, bytes)| (*held, bytes.as_slice()));
            check_external_commit(row, expected, &landed.bytes)?;
            refusal::note("staging_lost");
            landed.staging_lost = true;
        }
        Ok(Some(landed))
    }

    /// The stage holds no committed row: its positions start again, and the next unit takes the
    /// context the pointer now holds.
    fn restart_stage(&mut self, index: usize, context: Option<RecordContext>) {
        if let Some(stream) = self.streams.get_mut(&index) {
            stream.rows = 0;
            if let Some(next) = context {
                self.contexts
                    .insert(stream.descriptor.stream_key.clone(), next);
            }
        }
    }

    /// What a window's transaction asks of the pointer under its lock, asked before it: MySQL
    /// commits a table change at once, so a commit that is going to be refused changes no table.
    /// `None` from `next` when there is nothing to commit.
    fn check_pointer(
        &self,
        pipeline_id: &str,
        expected: u64,
        next: impl FnOnce(u64, &[u8]) -> Result<Option<(CommitPointer, Vec<u8>)>>,
    ) -> Result<bool> {
        let path = clyote_core::commit::pointer_path(pipeline_id);
        let rows: Vec<(u64, Vec<u8>)> = self.db.lock().map_err(|_| STORAGE)?.query(
            &format!("SELECT generation, bytes FROM {OBJECTS} WHERE path = ? AND generation = ?"),
            (&path, expected),
            REPAIR_STATEMENT,
        )?;
        let [(generation, bytes)] = rows.as_slice() else {
            return Err(CommitError::FencedOwner);
        };
        Ok(next(*generation, bytes)?.is_some())
    }

    /// Commit the staged rows of a window, the stream's cursor and the commit pointer in one
    /// transaction. `None` when there was nothing to commit.
    fn commit_checkpoint(
        &mut self,
        index: usize,
        checkpoint: &CursorCheckpoint,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<u64>> {
        // Without the generation the lease holder last saw there is no fence.
        let expected = expected_generation.ok_or(CommitError::InvalidPreparedOutput)?;
        let commits = self
            .window_commits
            .as_ref()
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let stream = self
            .streams
            .get(&index)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let source_mode = stream.descriptor.source_mode;
        if source_mode != SourceSyncMode::Incremental
            || !matches!(commits.mode, WriteMode::Append | WriteMode::AppendDeduped)
            || !self.contexts.contains_key(&stream.descriptor.stream_key)
        {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let staged = stream.rows;
        let evolution = commits.evolutions.get(&stream.descriptor.stream_key);
        let output = ExternalCommittedOutput {
            stream: stream.descriptor.stream_key.clone(),
            identity: stream.identity.clone(),
            target: ExternalTableRef {
                project: crate::DESTINATION_TYPE.into(),
                dataset: commits.database.clone(),
                table: stream.target.clone(),
            },
            mode: commits.mode,
            source_mode,
            records: staged,
            evolution: evolution.cloned(),
        };
        let observation = self.source_schema_observations.get(&index).copied();
        let changes: BTreeMap<usize, Vec<Change>> = evolution
            .map(|proof| (index, proof.changes().to_vec()))
            .into_iter()
            .collect();
        let next = |generation: u64, bytes: &[u8]| {
            clyote_core::commit::external_checkpoint_pointer(
                generation,
                bytes,
                expected,
                &output,
                checkpoint,
                observation,
                now(),
            )
        };
        if !self.check_pointer(&commits.pipeline_id, expected, next)? {
            return Ok(None);
        }
        self.prepare_tables(&changes, REPAIR_STATEMENT)?;
        let landed = self.commit_unit(
            index,
            &commits.pipeline_id,
            expected,
            |db, generation, bytes| {
                if staged > 0 {
                    self.move_stream(db, stream, commits.mode, REPAIR_STATEMENT)?;
                }
                next(generation, bytes)
            },
        )?;
        let Some(landed) = landed else {
            return Ok(None);
        };
        if let Some(stream) = self.streams.get_mut(&index) {
            stream.checkpointed += staged;
        }
        self.staging_lost |= landed.staging_lost;
        self.restart_stage(index, landed.context);
        Ok(Some(expected + 1))
    }

    /// Commit one window of a repair in one InnoDB transaction: the rows, as the repair's
    /// deduplication says, and the repair's progress in the commit pointer. The tables are made
    /// ready before it, because MySQL commits DDL at once.
    fn commit_repair(
        &mut self,
        index: usize,
        window: &clyote_core::execution::RepairWindowCommit<'_>,
        expected_generation: Option<u64>,
        now: &dyn Fn() -> chrono::DateTime<chrono::Utc>,
    ) -> Result<clyote_core::execution::RepairWindowCommitted> {
        use clyote_core::commit::RepairDedup;
        let expected = expected_generation.ok_or(CommitError::InvalidPreparedOutput)?;
        let repair = self
            .repair
            .as_ref()
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let (database, pipeline_id) = (repair.database.clone(), repair.pipeline_id.clone());
        let stream = self
            .streams
            .get(&index)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let identity = stream.identity.clone();
        let (stream_key, target, staged, stage, source_mode) = (
            stream.descriptor.stream_key.clone(),
            stream.target.clone(),
            stream.rows,
            stream.stage.clone(),
            stream.descriptor.source_mode,
        );
        let keys = if window.dedup == RepairDedup::Replace {
            Vec::new()
        } else {
            self.repair_key_columns(stream)?
        };
        let cursor = stream.descriptor.cursor_field.clone();
        let columns = &stream.columns;
        let cursor_kind = cursor.as_ref().and_then(|field| {
            columns
                .iter()
                .find(|column| &column.name == field)
                .map(|column| column.kind)
        });
        if !self.contexts.contains_key(&stream_key) {
            return Err(CommitError::InvalidPreparedOutput);
        }
        let output = ExternalCommittedOutput {
            stream: stream_key.clone(),
            identity,
            target: ExternalTableRef {
                project: crate::DESTINATION_TYPE.into(),
                dataset: database,
                table: target.clone(),
            },
            mode: WriteMode::Append,
            source_mode,
            records: staged,
            evolution: None,
        };
        let next = |generation: u64, bytes: &[u8], counts| {
            let progress = clyote_core::commit::RepairProgress {
                repair_id: window.repair_id.to_owned(),
                done_through: window.done_through,
                windows: window.windows,
                counts,
            };
            clyote_core::commit::external_repair_window_pointer(
                generation,
                bytes,
                expected,
                &output,
                &progress,
                now(),
            )
        };
        // The counts are not known before the rows move: only a refusal is read here.
        self.check_pointer(&pipeline_id, expected, |generation, bytes| {
            next(generation, bytes, window.counts)
        })?;
        self.prepare_tables(&BTreeMap::new(), REPAIR_STATEMENT)?;
        let mut counts = window.counts;
        counts.rows_written = 0;
        let landed = self.commit_unit(index, &pipeline_id, expected, |db, generation, bytes| {
            if staged > 0 {
                let inserted = match window.dedup {
                    // An `append_deduped` stream's stage carries the key and the rank a live run's
                    // does: the same statement merges the window, so the row with the greatest
                    // cursor value stays and a tie goes to the row extracted last. Rows of keys
                    // the window does not hold stay as they are.
                    RepairDedup::Replace | RepairDedup::Merge if self.keyed => {
                        db.text(
                            &sql::move_rows(&stage, &target, columns, true, true),
                            REPAIR_STATEMENT,
                        )?;
                        staged
                    }
                    RepairDedup::Replace | RepairDedup::Merge => {
                        let cursor = cursor
                            .as_deref()
                            .ok_or(CommitError::InvalidPreparedOutput)?;
                        let kind = cursor_kind.ok_or(CommitError::InvalidPreparedOutput)?;
                        db.text(
                            &sql::repair_delete_window(
                                &target,
                                cursor,
                                kind,
                                window.begin,
                                window.end,
                            )?,
                            REPAIR_STATEMENT,
                        )?;
                        db.text(
                            &sql::move_rows(&stage, &target, columns, false, false),
                            REPAIR_STATEMENT,
                        )?
                    }
                    RepairDedup::SkipExisting | RepairDedup::WhenChanged => {
                        if window.dedup == RepairDedup::WhenChanged {
                            db.text(
                                &sql::repair_delete_changed(&stage, &target, &keys),
                                REPAIR_STATEMENT,
                            )?;
                        }
                        db.text(
                            &sql::repair_insert_absent(&stage, &target, columns, &keys),
                            REPAIR_STATEMENT,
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
            next(generation, bytes, counts)
        })?;
        let Some(landed) = landed else {
            return Ok(clyote_core::execution::RepairWindowCommitted {
                generation: None,
                counts,
            });
        };
        self.staging_lost |= landed.staging_lost;
        self.restart_stage(index, landed.context);
        Ok(clyote_core::execution::RepairWindowCommitted {
            generation: Some(expected + 1),
            counts,
        })
    }

    /// Make every stream table fit the record schema, or refuse. This is DDL, which MySQL commits
    /// at once, so it runs before the publication transaction and nothing here removes data.
    ///
    /// * A table that is absent is created and marked, in its comment, with the pipeline and the
    ///   stream that own it and the key policy it was built for.
    /// * A table that exists must carry exactly that mark: another pipeline's table, one the
    ///   destination did not make, or one built for another key policy is never written.
    /// * A column the schema declares and the table lacks is added, nullable. A column whose type
    ///   differs is refused; nothing is dropped. The one exception is a widening the schema drift
    ///   policy approved (`changes`, by stream index): when [`sql::widens`] holds for the pair of
    ///   types, the column is changed to the wider type and the server converts every value.
    pub fn prepare_tables(
        &self,
        changes: &BTreeMap<usize, Vec<Change>>,
        timeout: Duration,
    ) -> Result<()> {
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        for (index, stream) in &self.streams {
            match db.table(&stream.target)? {
                None => {
                    db.text(
                        &sql::create(
                            &stream.target,
                            &stream.columns,
                            self.keyed,
                            false,
                            &stream.marker,
                        ),
                        timeout,
                    )?;
                }
                Some(marker) if marker == stream.marker => {
                    let approved = changes.get(index).map_or(&[][..], Vec::as_slice);
                    self.evolve(&mut db, stream, approved, timeout)?;
                }
                Some(marker) => {
                    // The same pipeline and stream with another key policy is a conflict the
                    // user can resolve; any other mark means the table is not ours.
                    let owner = &stream.marker[..stream.marker.len() - 65];
                    refusal::note(if marker.starts_with(owner) {
                        "key_policy_conflict"
                    } else {
                        "table_not_owned"
                    });
                    return Err(CommitError::InvalidPreparedOutput);
                }
            }
        }
        Ok(())
    }

    fn evolve(
        &self,
        db: &mut crate::control::Session,
        stream: &Stream,
        changes: &[Change],
        timeout: Duration,
    ) -> Result<()> {
        let widened = |name: &str| {
            changes
                .iter()
                .any(|change| change.class == DriftClass::Widening && change.field == name)
        };
        let existing: Vec<(String, String)> = db.query(
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?",
            (&stream.target,),
            timeout,
        )?;
        let existing: BTreeMap<_, _> = existing.into_iter().collect();
        for column in &stream.columns {
            match existing.get(&column.name) {
                // A table without a column of the output contract was not made by this build:
                // it is refused, never given the column.
                None if is_contract_column(&column.name) => {
                    refusal::note("schema_type_conflict");
                    return Err(CommitError::InvalidPreparedOutput);
                }
                None => {
                    db.text(
                        &format!(
                            "ALTER TABLE {} ADD COLUMN {} {} NULL",
                            quote(&stream.target),
                            quote(&column.name),
                            column.kind.sql()
                        ),
                        timeout,
                    )?;
                }
                Some(kind) if kind.as_str() == column.kind.sql().as_ref() => {}
                // A widening the policy approved: the column takes the wider type, and the rows
                // already in it are converted by the server. A pair that is not a lossless
                // widening of the existing column type is a conflict like any other.
                Some(kind) if widened(&column.name) && sql::widens(kind, column.kind) => {
                    db.text(&sql::modify_column(&stream.target, column), timeout)?;
                }
                Some(_) => {
                    refusal::note("schema_type_conflict");
                    return Err(CommitError::InvalidPreparedOutput);
                }
            }
        }
        Ok(())
    }

    /// The first stream that brought no row while its table holds rows: what
    /// `reject_empty_overwrite` protects. A table that is missing or has no row is not one.
    pub fn emptied_stream(&self) -> Result<Option<&str>> {
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        for stream in self.streams.values().filter(|stream| stream.rows == 0) {
            if db.table(&stream.target)?.is_none() {
                continue;
            }
            let held: Vec<(i64,)> = db.query(
                &format!("SELECT 1 FROM {} LIMIT 1", quote(&stream.target)),
                (),
                IO,
            )?;
            if !held.is_empty() {
                return Ok(Some(&stream.descriptor.stream_key));
            }
        }
        Ok(None)
    }

    /// Move the staged rows into the tables, inside the publication transaction. An overwrite first
    /// deletes every row of the table: `DELETE` is transactional in InnoDB, so a reader sees the old
    /// rows or the new rows, never neither and never both.
    pub fn move_rows(&self, mode: WriteMode, timeout: Duration) -> Result<()> {
        let mut db = self.db.lock().map_err(|_| STORAGE)?;
        for stream in self.streams.values() {
            self.move_stream(&mut db, stream, mode, timeout)?;
        }
        Ok(())
    }

    /// Move one stream's staged rows into its table, inside the caller's transaction.
    fn move_stream(
        &self,
        db: &mut Session,
        stream: &Stream,
        mode: WriteMode,
        timeout: Duration,
    ) -> Result<()> {
        if overwrites(mode) {
            db.text(&format!("DELETE FROM {}", quote(&stream.target)), timeout)?;
        }
        db.text(
            &sql::move_rows(
                &stream.stage,
                &stream.target,
                &stream.columns,
                self.keyed,
                !overwrites(mode),
            ),
            timeout,
        )?;
        Ok(())
    }
}

/// The pointer's generation and bytes, read under its row's lock: a commit the server is still
/// finishing for a lost connection holds that lock, so this waits for it. An error when the
/// pointer could not be read.
fn read_pointer_row(db: &mut Session, path: &str) -> Result<Option<(u64, Vec<u8>)>> {
    db.text("START TRANSACTION", IO)?;
    let held: Result<Vec<(u64, Vec<u8>)>> = db.query(
        &format!("SELECT generation, bytes FROM {OBJECTS} WHERE path = ? FOR UPDATE"),
        (path,),
        IO,
    );
    let _ = db.text("ROLLBACK", IO);
    Ok(held?.pop())
}

/// A contract cell as the JSON value its column's kind takes.
fn cell_value(cell: clyote_core::output_contract::Cell) -> Value {
    use clyote_core::output_contract::Cell;
    match cell {
        Cell::Text(text) => Value::String(text),
        Cell::Timestamp(at) => Value::String(at.to_rfc3339()),
        Cell::Integer(number) => number.map_or(Value::Null, Value::from),
        Cell::Json(text) => serde_json::from_str(&text).unwrap_or(Value::Null),
    }
}

fn key(record: &Value, stream: &Stream) -> Option<Vec<u8>> {
    let mut parts = Vec::new();
    for path in &stream.descriptor.primary_key_paths {
        let (first, rest) = path.split_first()?;
        let root = record.get(first)?;
        let decoded;
        let root = if stream.encoded.contains(first) && !root.is_null() {
            decoded = serde_json::from_str(root.as_str()?).ok()?;
            &decoded
        } else {
            root
        };
        let value = rest
            .iter()
            .try_fold(root, |value, segment| value.get(segment))?;
        if value.is_null() {
            return None;
        }
        parts.push(value.clone());
    }
    let bytes = serde_json::to_vec(&parts).ok()?;
    (bytes.len() <= 2048).then_some(bytes)
}

impl RecordSink for Sink {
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
        self.staging_lost
    }

    fn discard_uncommitted(
        &mut self,
        stream_index: usize,
    ) -> std::result::Result<bool, ExecutionError> {
        if self.window_commits.is_none() {
            return Ok(false);
        }
        let stream = self
            .streams
            .get_mut(&stream_index)
            .ok_or(ExecutionError::Sink)?;
        // Whatever the count says: a page that failed may have left some of its rows. They are
        // deleted one by one, as at a commit, so this has the time of a commit.
        self.db
            .lock()
            .map_err(|_| ExecutionError::Sink)?
            .text(
                &format!("DELETE FROM {}", quote(&stream.stage)),
                REPAIR_STATEMENT,
            )
            .map_err(|_| ExecutionError::Sink)?;
        stream.rows = 0;
        Ok(true)
    }

    fn checkpoint(
        &mut self,
        stream_index: usize,
        checkpoint: &CursorCheckpoint,
        expected_generation: Option<u64>,
    ) -> std::result::Result<Option<u64>, ExecutionError> {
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
    ) -> std::result::Result<Option<u64>, ExecutionError> {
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
    ) -> std::result::Result<clyote_core::execution::RepairWindowCommitted, ExecutionError> {
        self.commit_repair(stream_index, window, expected_generation, now)
            .map_err(|error| match error {
                CommitError::FencedOwner => ExecutionError::Lease,
                _ => {
                    refusal::note("database_commit_failed");
                    ExecutionError::CheckpointCommit
                }
            })
    }

    fn partition_states_evicted(&mut self, _stream_index: usize, count: usize) {
        self.partition_states_evicted = self.partition_states_evicted.saturating_add(count);
    }

    fn page(&mut self, index: usize, records: &[Value]) -> std::result::Result<(), ExecutionError> {
        let stream = self.streams.get_mut(&index).ok_or(ExecutionError::Sink)?;
        // A repair that compares keys refuses a record without one, with its position.
        if self.require_keys && !self.keyed {
            for (offset, record) in records.iter().enumerate() {
                if let Some(path) = clyote_core::dedup::missing_primary_key_path(
                    record,
                    &stream.descriptor.primary_key_paths,
                ) {
                    return Err(refusal::note_mapping(
                        "primary_key_missing",
                        clyote_core::dedup::primary_key_missing_error(
                            index,
                            (stream.rows as usize).saturating_add(offset),
                            path,
                        ),
                    ));
                }
            }
        }
        if let Some(allows_null) = stream.required_cursor
            && let Some(cursor) = &stream.cursor
        {
            for (offset, record) in records.iter().enumerate() {
                let value = record.get(&cursor.field);
                let valid = value.is_some()
                    && match clyote_core::dedup::cursor_value(cursor.kind, value) {
                        Ok(Some(_)) => true,
                        Ok(None) => allows_null,
                        Err(_) => false,
                    };
                if !valid {
                    return Err(refusal::note_mapping(
                        "cursor_value_missing",
                        clyote_core::dedup::required_cursor_error(
                            index,
                            (stream.rows as usize).saturating_add(offset),
                            &cursor.field,
                        ),
                    ));
                }
            }
        }
        let context = self
            .contexts
            .get(&stream.descriptor.stream_key)
            .cloned()
            .ok_or(ExecutionError::Sink)?;
        let offset = usize::try_from(context.record_offset).map_err(|_| ExecutionError::Sink)?;
        let mut db = self.db.lock().map_err(|_| ExecutionError::Sink)?;
        let mut batch = Vec::new();
        let mut count = 0;
        let mut bytes = 0;
        let execute = |db: &mut crate::control::Session, batch, count| {
            db.exec(
                &sql::insert_batch(&stream.stage, &stream.columns, self.keyed, count),
                Params::Positional(batch),
                IO,
            )
            .map_err(|_| ExecutionError::Sink)
        };
        for (offset_in_page, record) in records.iter().enumerate() {
            let Some(object) = record.as_object() else {
                refusal::note("value_refused");
                return Err(ExecutionError::Sink);
            };
            // The payload is the whole record, and the control columns come from the contract.
            let canonical = clyote_core::output_contract::canonical_json(record).map_err(|_| {
                refusal::note("value_refused");
                ExecutionError::Sink
            })?;
            let record_index = (stream.rows as usize)
                .checked_add(offset)
                .and_then(|position| position.checked_add(offset_in_page))
                .ok_or(ExecutionError::Sink)?;
            let control = clyote_core::output_contract::ControlValues::derive(
                &clyote_core::output_contract::RowInput {
                    context: Some(&context),
                    stream_index: index,
                    record_index,
                    canonical: &canonical,
                    content_identity: false,
                    extracted_at: context.extracted_at,
                    changes: &[],
                },
            )
            .map_err(|error| refusal::note_mapping("metadata_invalid", error))?;
            let mut generated = control
                .cells()
                .into_iter()
                .map(|(column, cell)| (column.name, cell_value(cell)))
                .collect::<BTreeMap<_, _>>();
            generated.insert(sql::PAYLOAD, Value::String(control.payload.clone()));
            let mut row = Vec::new();
            for column in &stream.columns {
                let generated_value = generated.get(column.name.as_str());
                let value = generated_value
                    .unwrap_or_else(|| object.get(&column.name).unwrap_or(&Value::Null));
                let decoded;
                let value = if generated_value.is_none()
                    && stream.encoded.contains(&column.name)
                    && !value.is_null()
                {
                    decoded = serde_json::from_str(value.as_str().ok_or_else(|| {
                        refusal::note("value_refused");
                        ExecutionError::Sink
                    })?)
                    .map_err(|_| {
                        refusal::note("value_refused");
                        ExecutionError::Sink
                    })?;
                    &decoded
                } else {
                    value
                };
                row.push(column.kind.parameter(value).map_err(|_| {
                    refusal::note("value_refused");
                    ExecutionError::Sink
                })?);
            }
            if self.keyed {
                let position = (stream.rows as usize).saturating_add(offset_in_page);
                let key = key(record, stream).ok_or_else(|| {
                    let path = clyote_core::dedup::missing_primary_key_path(
                        record,
                        &stream.descriptor.primary_key_paths,
                    );
                    path.map_or_else(
                        || {
                            refusal::note("value_refused");
                            ExecutionError::Sink
                        },
                        |path| {
                            refusal::note_mapping(
                                "primary_key_missing",
                                clyote_core::dedup::primary_key_missing_error(
                                    index, position, path,
                                ),
                            )
                        },
                    )
                })?;
                let rank = stream
                    .cursor
                    .as_ref()
                    .map(|cursor| {
                        clyote_core::dedup::cursor_value(cursor.kind, record.get(&cursor.field))
                    })
                    .transpose()?
                    .flatten();
                row.push(Parameter::Bytes(key));
                row.push(rank.map_or(Parameter::NULL, Parameter::Int));
            }
            let size = row
                .iter()
                .map(|value| match value {
                    Parameter::Bytes(bytes) => bytes.len().saturating_add(32),
                    _ => 32,
                })
                .sum::<usize>();
            if size > self.batch_bytes || self.batch_records == 0 {
                return Err(ExecutionError::Budget);
            }
            if count > 0 && (count >= self.batch_records || bytes > self.batch_bytes - size) {
                execute(&mut db, std::mem::take(&mut batch), count)?;
                count = 0;
                bytes = 0;
            }
            batch.extend(row);
            count += 1;
            bytes += size;
        }
        if count > 0 {
            execute(&mut db, batch, count)?;
        }
        stream.rows = stream.rows.saturating_add(records.len() as u64);
        Ok(())
    }
}

impl DestinationRecordSink for Sink {
    type Input = Self;

    fn finish_selected(
        self,
        _: &BTreeMap<usize, clyote_core::commit::CursorCheckpoint>,
    ) -> std::result::Result<Self, ExecutionError> {
        Ok(self)
    }
}

/// Whether `name` is the payload or a control column of the output contract.
fn is_contract_column(name: &str) -> bool {
    name == sql::PAYLOAD
        || clyote_core::output_contract::CONTROL_COLUMNS
            .iter()
            .any(|column| column.name == name)
}
