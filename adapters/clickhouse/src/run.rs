//! ClickHouse run orchestration.

use crate::client::ClickHouseClient;
use crate::config::destination_config;
use crate::control::{
    ClickHouseControlStore, CursorRecord, EarlierRuns, Lease, PriorPublication, STATUS_SUCCEEDED,
    StreamEnd, TerminalRecord, prior_publication,
};
use crate::publish::{PublishedStream, Publisher, StreamRows};
use crate::sink::{contract_columns, encode_clickhouse_row};
use crate::types::{ClickHouseColumn, map_json_schema_type};
use clyote_core::commit::{
    ExternalCommittedOutput, ExternalTableRef, ManifestCounts, ManifestInputs, RunFailure,
    RunManifest, SourceSyncMode, TerminalStatus, WriteMode,
};
use clyote_core::destinations::{
    DestinationRuntime, DynSecrets, Prepared, RunInvocation, RunOutputs, RunResult,
};
use clyote_core::execution::{
    BufferedRows, DestinationBufferMetrics, ExecutionError, LeaseSupervisor, Mode, RecordSink,
};
use clyote_core::output_contract::RunLoad;
use clyote_core::sources::SourceRunContext;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::time::Duration;

/// The columns of one stream's table.
struct StreamLayout {
    /// The columns of the stream's schema, then the contract columns.
    columns: Vec<ClickHouseColumn>,
    /// How many of them the schema declares.
    declared: usize,
}

impl StreamLayout {
    fn of(schema: &Value, use_json_type: bool) -> Result<Self, &'static str> {
        let mut columns = Vec::new();
        if let Some(props) = schema.get("properties").and_then(Value::as_object) {
            for (name, prop_schema) in props {
                let ty = map_json_schema_type(prop_schema, use_json_type)
                    .map_err(|_| "destination_invalid")?;
                columns.push(ClickHouseColumn {
                    name: name.clone(),
                    ty,
                });
            }
        }
        let declared = columns.len();
        columns.extend(contract_columns(use_json_type));
        Ok(Self { columns, declared })
    }

    fn data_columns(&self) -> Vec<String> {
        self.columns[..self.declared]
            .iter()
            .map(|column| column.name.clone())
            .collect()
    }
}

struct ClickHouseBufferSink {
    load: RunLoad,
    /// The generation of each stream, read from the control table before the source is read.
    generations: BTreeMap<usize, i64>,
    stream_keys: BTreeMap<usize, String>,
    data_columns: BTreeMap<usize, Vec<String>>,
    rows_by_stream: BTreeMap<usize, Vec<Value>>,
    held: BufferedRows,
}

impl RecordSink for ClickHouseBufferSink {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let stream_key = self
            .stream_keys
            .get(&stream)
            .cloned()
            .unwrap_or_else(|| format!("[null,\"stream_{stream}\"]"));
        let generation = *self.generations.get(&stream).ok_or(ExecutionError::Sink)?;
        let context = self.load.context(&stream_key, generation);
        let data_columns = self.data_columns.get(&stream).ok_or(ExecutionError::Sink)?;
        let bucket = self.rows_by_stream.entry(stream).or_default();
        for record in records {
            let ordinal = bucket.len();
            let (row, _) = encode_clickhouse_row(record, data_columns, &context, stream, ordinal)?;
            self.held.hold(&row);
            bucket.push(row);
        }
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.held.metrics()
    }

    fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
        self.page(stream, &records)
    }
}

/// Hands the source the occurrence counts of the records at the committed cursor, so a record the
/// previous run published at the cursor instant is not published again, and what the runs before
/// left for the order of its tables. It holds no lease: the lease of this destination is the claim
/// in the control table, which the run renews itself.
struct CommittedBoundary {
    boundaries: BTreeMap<usize, BTreeMap<String, u32>>,
    earlier_runs: EarlierRuns,
}

impl LeaseSupervisor for CommittedBoundary {
    fn take_cursor_boundary(&mut self, index: usize) -> BTreeMap<String, u32> {
        self.boundaries.remove(&index).unwrap_or_default()
    }

    fn stream_turns(
        &mut self,
        streams: &[&str],
        _: chrono::DateTime<chrono::Utc>,
    ) -> clyote_core::execution::StreamTurns {
        self.earlier_runs.turns(streams)
    }

    fn before_effect(&mut self, _: chrono::DateTime<chrono::Utc>) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn bound_timeout(
        &self,
        _: chrono::DateTime<chrono::Utc>,
        timeout: Duration,
    ) -> Result<Duration, ExecutionError> {
        Ok(timeout)
    }

    fn record_secret_versions(
        &mut self,
        _: &BTreeMap<String, String>,
        _: chrono::DateTime<chrono::Utc>,
    ) -> Result<(), ExecutionError> {
        Ok(())
    }
}

pub struct ClickHouseRuntime;

impl ClickHouseRuntime {
    /// The run, before a failure is noted under its step; see [`DestinationRuntime::run`].
    /// `committed` is set once the rows this attempt read are published: the states a streaming
    /// source settles its batch against.
    fn run_unnoted(
        invocation: RunInvocation<'_>,
        committed: &mut Option<BTreeMap<usize, Value>>,
    ) -> RunResult {
        let RunInvocation {
            loaded,
            run_id,
            attempt_id,
            owner,
            deadline_seconds,
            limits,
            http,
            secrets,
            clock,
            cancellation,
            ..
        } = invocation;
        let config = destination_config(loaded)
            .cloned()
            .ok_or(RunFailure::Execution("destination_invalid"))?;
        let write_mode = WriteMode::parse(&config.write_mode)
            .ok_or(RunFailure::Execution("destination_invalid"))?;

        let started_at = clock.now();
        let selected = loaded.plan.selected_stream_descriptors();
        let stream_keys: BTreeMap<usize, String> = selected
            .iter()
            .map(|s| (s.source_index, s.stream_key.clone()))
            .collect();

        // Each stream's table holds the columns of its own schema.
        let mut layouts = BTreeMap::new();
        for stream in &selected {
            let of_stream = config.for_stream(&stream.stream_key);
            let layout = StreamLayout::of(&of_stream.schema, config.use_json_type)
                .map_err(RunFailure::Execution)?;
            layouts.insert(stream.source_index, (layout, of_stream.output_identity()));
        }

        // An incremental stream appends: a replacement would drop the rows an earlier run kept.
        let incremental = selected
            .iter()
            .any(|stream| stream.source_mode == SourceSyncMode::Incremental);
        if incremental && write_mode != WriteMode::Append {
            return Err(RunFailure::Execution("destination_invalid"));
        }

        let mut dyn_secrets = DynSecrets(secrets);
        let client = ClickHouseClient::from_secrets(
            &config.url,
            &config.database,
            &config.user_secret,
            &config.password_secret,
            &mut dyn_secrets,
        )
        .map_err(RunFailure::Execution)?
        .allow_insecure_loopback(config.allow_insecure_loopback);

        let control = ClickHouseControlStore::new(&config.database, &config.table_prefix);
        control
            .ensure_tables(&client, http)
            .map_err(RunFailure::Execution)?;

        // One run of a pipeline at a time, as far as the server allows; see
        // `ClickHouseControlStore::acquire_lease`. The claim outlasts the run deadline.
        let lease = Lease {
            pipeline_id: loaded.pipeline_id.clone(),
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            owner: owner.to_owned(),
            ttl_ms: deadline_seconds.saturating_add(60).saturating_mul(1000),
        };
        control
            .acquire_lease(&client, http, &lease)
            .map_err(RunFailure::Execution)?;

        // The values of each stream whose year the server does not hold, by column.
        let mut unheld_dates = BTreeMap::new();
        // What the published rows leave for the next run.
        let mut terminal = TerminalRecord::default();
        let mut partition_states_evicted = 0;
        // Whether the key of this run already had its result, so this attempt reads nothing.
        let mut stored = false;
        let outcome = (|| -> Result<Vec<PublishedStream>, RunFailure> {
            // A source that reads tables asks which of its streams with a cursor waited.
            let by_cursor = selected
                .iter()
                .filter(|stream| stream.source_mode == SourceSyncMode::Incremental)
                .count();
            let (recorded, earlier_runs) =
                if by_cursor > 1 && loaded.plan.source_adapter_plan().is_some() {
                    control.recorded_runs(&client, http, &lease)
                } else {
                    control
                        .terminal_record(&client, http, &loaded.pipeline_id, run_id)
                        .map(|recorded| (recorded, EarlierRuns::default()))
                }
                .map_err(RunFailure::Execution)?;
            if let Some(recorded) = recorded {
                // A run that already recorded its success published every stream: nothing is
                // read again, and the streams it published are read from its markers.
                let markers = control
                    .publication_markers(&client, http, &loaded.pipeline_id, run_id)
                    .map_err(RunFailure::Execution)?;
                terminal = recorded;
                stored = true;
                // Nothing was read, so there is no batch to answer or to give up.
                *committed = Some(BTreeMap::new());
                return selected
                    .iter()
                    .map(
                        |stream| match prior_publication(&markers, &stream.stream_key) {
                            PriorPublication::Published(marker) => Ok(PublishedStream {
                                stream_key: stream.stream_key.clone(),
                                target_table: marker.target_table,
                                records: marker.rows,
                                end: marker.end,
                                earlier: true,
                                left_staging: None,
                            }),
                            _ => Err(RunFailure::Execution("control_state_invalid")),
                        },
                    )
                    .collect();
            }
            // The load begins here: the generation of each stream comes from the control table,
            // and the load instant is read once, after the control state is read and before the
            // first record is encoded.
            let mut generations = BTreeMap::new();
            for stream in &selected {
                let generation = control
                    .stream_generation(
                        &client,
                        http,
                        &loaded.pipeline_id,
                        run_id,
                        &stream.stream_key,
                    )
                    .map_err(RunFailure::Execution)?;
                generations.insert(stream.source_index, generation);
            }
            // The committed cursor of every incremental stream is read from the markers of the
            // control table before the source is read.
            let mut committed_cursor_states = BTreeMap::new();
            let mut boundaries = BTreeMap::new();
            // The cursors the markers hold now, so the marker of a changed cursor keeps the one it
            // replaces in its `previous` slot.
            let mut stored_cursors = BTreeMap::new();
            for stream in selected
                .iter()
                .filter(|stream| stream.source_mode == SourceSyncMode::Incremental)
            {
                let Some(record) = control
                    .committed_cursor(
                        &client,
                        http,
                        &loaded.pipeline_id,
                        run_id,
                        &stream.stream_key,
                    )
                    .map_err(RunFailure::Execution)?
                else {
                    continue;
                };
                stored_cursors.insert(stream.source_index, record.checkpoint.clone());
                // A cursor whose meaning changed is continued from when its value still reads,
                // and otherwise the stream starts again from its configured start. The control
                // table only gains markers, so the earlier cursor stays recorded there.
                let Some(checkpoint) = loaded
                    .plan
                    .adopt_committed_checkpoint(
                        stream.source_index,
                        &stream.stream_key,
                        record.checkpoint,
                    )
                    .map_err(RunFailure::from)?
                else {
                    continue;
                };
                committed_cursor_states.insert(stream.source_index, checkpoint.value);
                boundaries.insert(stream.source_index, checkpoint.boundary_records);
            }
            let mut supervisor = CommittedBoundary {
                boundaries,
                earlier_runs,
            };
            let mut buffer = ClickHouseBufferSink {
                load: RunLoad::new(
                    &loaded.pipeline_id,
                    run_id,
                    attempt_id,
                    started_at,
                    clock.now(),
                ),
                generations,
                stream_keys: stream_keys.clone(),
                data_columns: layouts
                    .iter()
                    .map(|(index, (layout, _))| (*index, layout.data_columns()))
                    .collect(),
                rows_by_stream: BTreeMap::new(),
                held: BufferedRows::for_run(limits, loaded.plan.resources().memory_bytes),
            };
            let context = SourceRunContext {
                config: loaded.plan.source_config(),
                secret_references: loaded.plan.secret_references(),
                selected_streams: selected.clone(),
                adapter_plan: loaded.plan.source_adapter_plan(),
                committed_cursor_states,
                limits,
                mode: Mode::Extract,
                allow_incremental: incremental,
                pins: &loaded.resolver_secret_pins,
                http,
                secrets: &mut dyn_secrets,
                clock,
                sink: clyote_core::protect::SourceSink::new(&mut buffer, loaded.plan.protection()),
                lease_supervisor: incremental
                    .then_some(&mut supervisor as &mut dyn LeaseSupervisor),
                cancellation: Some(cancellation),
            };
            let outcome = loaded
                .plan
                .execute_selected_checked(loaded.plan.source_type(), context)
                .map_err(|error| {
                    RunFailure::Execution(match error.primary_error() {
                        ExecutionError::QualityCheckFailed => {
                            clyote_core::quality::CODE_CHECK_FAILED
                        }
                        // A source that refused its table, column or limits says what to do.
                        ExecutionError::SourceRefused(refusal) => {
                            clyote_core::sources::failure::note_failure(
                                "source", "extract", &error,
                            );
                            refusal.code
                        }
                        _ => "source_execution_failed",
                    })
                })?;
            partition_states_evicted = outcome.report.partition_states_evicted;
            // The cursor each stream proposes, with the generation of this run. It is written
            // with the stream's marker and takes effect only when that stream is published.
            let checkpoints = loaded
                .plan
                .selected_cursor_checkpoints(&outcome)
                .map_err(|_| RunFailure::Execution("source_execution_failed"))?;

            let primary_keys: Vec<Vec<String>> = selected
                .iter()
                .map(|stream| {
                    stream
                        .primary_key_paths
                        .iter()
                        .filter_map(|path| path.first().cloned())
                        .collect()
                })
                .collect();
            // The dates and times of the declared columns are written once every row is read
            // and before the first is staged; the contract columns were as each row was encoded.
            let mut clamps = BTreeMap::new();
            for (stream, primary_key) in selected.iter().zip(&primary_keys) {
                let Some(rows) = buffer.rows_by_stream.get_mut(&stream.source_index) else {
                    continue;
                };
                let mut keys: Vec<&str> = primary_key.iter().map(String::as_str).collect();
                keys.extend(stream.cursor_field.as_deref());
                let Some((layout, _)) = layouts.get(&stream.source_index) else {
                    continue;
                };
                let unheld = crate::dates::prepare_dates(
                    &client,
                    http,
                    &layout.columns[..layout.declared],
                    &keys,
                    rows,
                    &mut clamps,
                )
                .map_err(RunFailure::Execution)?;
                unheld_dates.insert(stream.source_index, unheld);
            }
            let streams: Vec<StreamRows<'_>> = selected
                .iter()
                .zip(&primary_keys)
                .map(|(stream, primary_key)| StreamRows {
                    columns: layouts
                        .get(&stream.source_index)
                        .map_or(&[], |(layout, _)| layout.columns.as_slice()),
                    stream_key: &stream.stream_key,
                    primary_key,
                    rows: buffer
                        .rows_by_stream
                        .get(&stream.source_index)
                        .map_or(&[], Vec::as_slice),
                    cursor: checkpoints
                        .get(&stream.source_index)
                        .zip(buffer.generations.get(&stream.source_index))
                        .map(|(checkpoint, generation)| CursorRecord {
                            generation: *generation,
                            checkpoint: clyote_core::commit::carry_previous_cursor(
                                stored_cursors.get(&stream.source_index),
                                checkpoint.clone(),
                            ),
                        }),
                    end: if outcome.report.stream_left(stream.source_index) {
                        Some(StreamEnd::Left)
                    } else {
                        outcome
                            .report
                            .stream_ended(stream.source_index)
                            .then_some(StreamEnd::Ended)
                    },
                })
                .collect();
            let publisher = Publisher {
                client: &client,
                control: &control,
                write_mode,
                pipeline_id: &loaded.pipeline_id,
                run_id,
                attempt_id,
                version: clock.now().timestamp_millis().max(0) as u64,
                lease: Some(&lease),
            };
            let published = publisher
                .publish(http, &streams)
                .map_err(RunFailure::Execution)?;
            // The rows are visible and their cursors stored, even if the final record fails. Not
            // the rows put aside for a stream that an earlier attempt published: a batch of them
            // is in no table, so nothing is confirmed and the senders give their batches again.
            if !published.iter().any(|stream| stream.earlier) {
                *committed = Some(outcome.next_cursor_states);
            }
            terminal = TerminalRecord::of(&published);
            let payload = serde_json::to_string(&terminal)
                .map_err(|_| RunFailure::Execution("json_serialize_failed"))?;
            control
                .record_terminal(
                    &client,
                    http,
                    &loaded.pipeline_id,
                    run_id,
                    STATUS_SUCCEEDED,
                    &payload,
                )
                .map_err(RunFailure::Execution)?;
            // Whether the run moved anything, noted for `clyote run` to report: the cursor each
            // stream began from against the one this run proposed, and the rows it published.
            let prior: BTreeMap<usize, &clyote_core::commit::CursorCheckpoint> = stored_cursors
                .iter()
                .map(|(index, checkpoint)| (*index, checkpoint))
                .collect();
            clyote_core::run_progress::note(loaded.plan.assess_progress(
                published.iter().map(|stream| stream.records).sum::<u64>(),
                &prior,
                &checkpoints,
                clock.now(),
            ));
            Ok(published)
        })();
        // A transport failure leaves the outcome of the last statement unknown: the claim then
        // stays until it ends, instead of letting another run start under a statement that may
        // still be executing.
        let mut end_claim = || {
            if stored {
                control.withdraw_lease(&client, http, &lease)
            } else {
                control.release_lease(&client, http, &lease)
            }
        };
        if !matches!(outcome, Err(RunFailure::Execution("http_transport_failed")))
            && let Err(code) = end_claim()
        {
            // A claim that is not released ends with its own deadline; the run is not failed for
            // it, and the warning keeps it from being silent.
            crate::refusal::warn_release_failed(code);
        }
        let published = outcome?;
        let mut external_outputs = Vec::new();
        let mut total_records = 0u64;
        let mut publication_warnings = Vec::new();
        for (stream, output) in selected.iter().zip(published) {
            total_records += output.records;
            let table = format!("{}.{}", config.database, output.target_table);
            for (column, unheld) in unheld_dates.get(&stream.source_index).into_iter().flatten() {
                let warning = crate::dates::unheld_warning(&table, column, unheld);
                // In the run's result, and in the log of a run that no person watches.
                clyote_core::sources::warnings::note(warning.clone());
                publication_warnings.push(warning);
            }
            if let Some(table) = output.left_staging {
                publication_warnings.push(format!(
                    "The rows are published, and the ClickHouse staging table {}.{table} was not dropped. Drop it by hand: no later run uses that name.",
                    config.database
                ));
            }
            let identity = layouts
                .get(&stream.source_index)
                .map(|(_, identity)| identity.clone())
                .ok_or(RunFailure::Execution("destination_invalid"))?;
            external_outputs.push(ExternalCommittedOutput {
                stream: output.stream_key,
                identity,
                target: ExternalTableRef {
                    project: String::new(),
                    dataset: config.database.clone(),
                    table: output.target_table,
                },
                mode: write_mode,
                source_mode: stream.source_mode,
                records: output.records,
                evolution: None,
            });
        }

        let finished_at = clock.now();
        let output_tables = external_outputs.len();
        let manifest = RunManifest {
            source_schema_observations: BTreeMap::new(),
            schema_version: 1,
            pipeline_id: loaded.pipeline_id.clone(),
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            status: TerminalStatus::Succeeded,
            created_at: started_at,
            finished_at,
            configuration: ManifestInputs {
                schema_version: 1,
                source_sha256: loaded.report.source_sha256.clone(),
                pipeline_sha256: loaded.report.pipeline_sha256.clone(),
                destination_sha256: loaded.report.destination_sha256.clone(),
                source_type: Some(loaded.source_type.clone()),
                destination_type: crate::DESTINATION_TYPE.to_owned(),
                selected_streams: selected.len(),
                selected_stream_names: selected.iter().map(|s| s.stream_key.clone()).collect(),
                ..ManifestInputs::default()
            },
            counts: ManifestCounts {
                records: total_records,
                output_objects: 0,
                output_tables,
            },
            outputs: Vec::new(),
            external_outputs,
            cursor_boundaries: BTreeMap::new(),
            safe_error_code: None,
            http_error: None,
            execution_failure: None,
            step_failure: None,
            transport_kind: Some("clickhouse".to_owned()),
            destination_buffer_peak_bytes: None,
            memory_estimate: None,
            continuation: BTreeMap::new(),
            ended_by_expiry: false,
            windows_remaining: terminal.windows_remaining,
            partition_states_evicted,
            checkpoint_outputs: Vec::new(),
            dedup_deltas: false,
            ended_streams: terminal.ended_streams,
            run_progress: None,
            idle: None,
            publication_warnings,
            partition_retries: BTreeMap::new(),
            repair_stop: None,
            table_folders: Default::default(),
        };
        Ok((manifest, false))
    }
}

impl DestinationRuntime for ClickHouseRuntime {
    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
        let loaded = invocation.loaded;
        let mut committed = None;
        let result = Self::run_unnoted(invocation, &mut committed);
        // Settled here, so once on every way out: with the published states, or with none, and
        // then the sender of a batch is told to send it again.
        loaded.plan.settle_streams(committed.as_ref());
        if let Err(failure) = &result {
            crate::refusal::note_failure(failure);
        }
        result
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|o| {
                    format!(
                        "Wrote {} rows to ClickHouse table {}.{}",
                        o.records, o.target.dataset, o.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows = manifest
            .external_outputs
            .iter()
            .map(|o| {
                json!({
                    "stream": o.stream,
                    "database": o.target.dataset,
                    "table": o.target.table,
                    "records": o.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("clickhouse_outputs", Value::Array(rows))],
        }
    }
}
