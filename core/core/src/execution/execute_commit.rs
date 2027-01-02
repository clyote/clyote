//! The built-in commit-protocol entry point: preflight the committed views,
//! run every selected stream under one fenced lease, then commit them
//! atomically.
mod by_object;
mod drift;
mod preflight;
mod protect_drift;

pub(super) use super::execute_commit_entry::view_runs;
use super::execute_commit_entry::{RunDeduplicationProgress, remaining_run_work};
use super::execute_publish::{SelectedClaim, claim_selected_run};
use super::{
    CancellationPort, Clock, CompletingRecordSink, DeduplicationInput, DestinationBufferMetrics,
    DestinationRunControl, ExecutionError, ExecutionOutcome, ExecutionPlan, HttpPort,
    LeaseSupervisor, Limits, Mode, SecretPort,
};
use crate::sources::SourceRunContext;
use by_object::{
    SelectedStream, WholeMergeLimits, by_object_only, object_merges, outgrows_the_merge,
};
pub(super) use preflight::StreamCommitPreflight;
use std::collections::BTreeMap;

/// The most merged JSON a deduplicating run holds per stream, and so the most committed view it
/// reads. A merge in memory is bounded by the process cap ([`crate::dedup::MAX_DEDUP_BYTES`]); a
/// merge that spills to local files holds a quarter of its buffer and writes the rest to files
/// whose own cap bounds them, so only the response quota (`total_bytes`) bounds it.
fn dedup_merge_cap(total_bytes: usize, spills: bool) -> usize {
    if spills {
        total_bytes
    } else {
        total_bytes.min(crate::dedup::MAX_DEDUP_BYTES)
    }
}

/// The most committed bytes a deduplicating run reads: the merge cap, narrowed to the room the
/// sink's buffer still has. A sink that reports no limit keeps the cap, and so does a sink that
/// spills its merge to local files (`spills`): it holds one object at a time, so its buffer room
/// does not bound the view.
fn dedup_read_cap(total_bytes: usize, metrics: DestinationBufferMetrics, spills: bool) -> usize {
    let quota = dedup_merge_cap(total_bytes, spills);
    match metrics.limit_bytes {
        _ if spills => quota,
        0 => quota,
        limit => quota.min(limit.saturating_sub(metrics.buffered_bytes)),
    }
}

pub struct CommittedExecution {
    pub outcome: ExecutionOutcome,
    pub commit: crate::commit::CommitReceipt,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommittedExecutionError {
    Execution(ExecutionError),
    Commit(crate::commit::CommitError),
}

impl ExecutionPlan {
    /// Adds the stream's name to the failure noted for a record the mapper refused, so the run's
    /// terminal event says which stream, field and record stopped it (never the value).
    fn note_record_location(&self, error: &ExecutionError) {
        if let ExecutionError::Mapping(mapping) = error.primary_error()
            && let Some(stream) = self
                .selected_stream_descriptors()
                .into_iter()
                .find(|stream| stream.source_index == mapping.stream_index())
        {
            crate::sources::failure::note_record(&stream.stream_key, error);
        }
    }

    /// Run every selected stream to completion before atomically publishing any of them.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_and_commit_selected_streams<S: CompletingRecordSink>(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        pipeline_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: S,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
    ) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
        self.execute_and_commit_selected_streams_with_destination_pins(
            store,
            pipeline_id,
            run_id,
            attempt_id,
            owner,
            lease_policy,
            cancellation,
            http,
            secrets,
            clock,
            sink,
            limits,
            pins,
            &[],
        )
    }

    /// Run and commit, then tell the streaming sessions what became of their open batches: the
    /// batch is acknowledged to its sender only when the run's commit carried its position.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_and_commit<S: CompletingRecordSink>(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        pipeline_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        sink: S,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        destination_pins: &[super::DestinationSecretPin],
        allow_idle: bool,
        observed: Option<crate::commit::VersionedObject>,
    ) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
        let result = self.execute_and_commit_unsettled(
            store,
            pipeline_id,
            run_id,
            attempt_id,
            owner,
            lease_policy,
            cancellation,
            http,
            secrets,
            clock,
            sink,
            limits,
            pins,
            destination_pins,
            allow_idle,
            observed,
        );
        self.settle_streams(
            result
                .as_ref()
                .ok()
                .map(|committed| &committed.outcome.next_cursor_states),
        );
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_and_commit_unsettled<S: CompletingRecordSink>(
        &self,
        store: &mut impl crate::commit::CommitControlPort,
        pipeline_id: &str,
        run_id: String,
        attempt_id: String,
        owner: &str,
        lease_policy: crate::commit::LeasePolicy,
        cancellation: &impl CancellationPort,
        http: &mut impl HttpPort,
        secrets: &mut impl SecretPort,
        clock: &mut impl Clock,
        mut sink: S,
        limits: &Limits,
        pins: &BTreeMap<String, String>,
        destination_pins: &[super::DestinationSecretPin],
        allow_idle: bool,
        observed: Option<crate::commit::VersionedObject>,
    ) -> std::result::Result<CommittedExecution, CommittedExecutionError> {
        let mut destination_pins =
            super::destination_secret::pin_map(destination_pins, self.secrets.as_map(), pins)
                .map_err(CommittedExecutionError::Execution)?;
        let selected_source_type = self
            .manifest_inputs
            .source_type
            .as_deref()
            .unwrap_or(crate::sources::SourceType::API.as_str());
        if !crate::sources::supports(selected_source_type) {
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Configuration,
            ));
        }
        lease_policy
            .validate()
            .map_err(CommittedExecutionError::Commit)?;
        // A plan that continues interrupted full refreshes needs a selection and a sink that can:
        // refused before the lease is claimed or any request is sent.
        if self.continuation_scope_violation().is_some()
            || (self.resumes_full_refresh() && !sink.confirms_pages())
        {
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Configuration,
            ));
        }
        // A repair reads one stream into a sink that commits through the control store, or not at
        // all: refused before the lease is claimed or any request is sent.
        if self.repair.is_some()
            && !self.repair_scope_holds(sink.wants_checkpoints() || sink.repair_merges_window())
        {
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Configuration,
            ));
        }
        let destination = self
            .destination
            .as_ref()
            .ok_or(CommittedExecutionError::Commit(
                crate::commit::CommitError::InvalidPreparedOutput,
            ))?;
        let (protection, key_version) = self
            .source_protection(pins, &mut *secrets, limits.elapsed)
            .map_err(CommittedExecutionError::Execution)?;
        // The API source reads the key again and records its version with its other secrets: hold
        // it to the version whose check this run compares. No other source records it.
        let mut source_pins = pins.clone();
        if let Some(version) = key_version {
            let recorded = if selected_source_type == crate::sources::SourceType::API.as_str() {
                &mut source_pins
            } else {
                &mut destination_pins
            };
            recorded.insert(crate::protect::KEY_PIN.to_owned(), version);
        }
        // Reserve the destination before claiming the run or issuing source requests. Keep the
        // same budget for the runner, and hold a fallback permit when the sink cannot retain it.
        let (run_memory, _destination_reservation) = self
            .admit_destination_memory(&mut sink, Some(cancellation))
            .inspect_err(|error| {
                crate::sources::failure::note_failure("sink", "memory_admission", error);
            })
            .map_err(CommittedExecutionError::Execution)?;
        let mut manifest_inputs = self.manifest_inputs.clone();
        manifest_inputs.selected_stream_names = self.selected_stream_keys.clone();
        #[cfg(feature = "otel")]
        let claim_span = crate::telemetry::Phase::start("clyote.claim");
        let claimed = match &self.repair {
            Some(resolution) => super::execute_repair::claim_repair(
                resolution,
                store,
                pipeline_id,
                &attempt_id,
                owner,
                lease_policy,
                clock,
                manifest_inputs,
                Some(&run_id),
            )
            .map(|(claim, hold)| (claim, hold.run_id.clone(), Some(hold))),
            None => claim_selected_run(
                store,
                pipeline_id,
                &run_id,
                &attempt_id,
                owner,
                lease_policy,
                cancellation,
                clock,
                manifest_inputs,
                &destination_pins,
                observed,
            )
            .map(|claim| (claim, run_id, None)),
        };
        #[cfg(feature = "otel")]
        claim_span.finish(claimed.is_err());
        let (claim, run_id, repair_hold) = claimed?;
        let SelectedClaim {
            work_budget,
            run_started_elapsed,
            claimed_at,
            lease_deadline,
            lease_generation,
            fence,
        } = claim;
        let mut execution_limits = limits.clone();
        execution_limits.elapsed = execution_limits.elapsed.min(work_budget);
        // The declarative runner asks the run's control for a record's context when it maps the
        // record, so its reservation can wait for the first record: a run that reads none
        // reserves nothing and can be idle. A sink that maps its own rows, and a native adapter
        // whose pages this module maps, take their contexts before the source is read.
        let defer_record_metadata = !sink.wants_record_contexts()
            && self.source_type() == crate::sources::SourceType::API.as_str();
        let super::preparation::PreparedExecution {
            preflights,
            pointer_generation: lease_generation,
            contexts,
            deferred_metadata,
            protection_updates,
            earlier_runs,
        } = self.prepare_selected_streams(
            store,
            pipeline_id,
            &run_id,
            &attempt_id,
            owner,
            fence,
            lease_generation,
            clock,
            limits,
            lease_policy.renewal_timeout,
            sink.wants_record_contexts(),
            sink.reserves_record_metadata(),
            defer_record_metadata,
            &protection,
        )?;
        sink.set_record_contexts(contexts.clone());
        let elapsed_before_execution = clock.elapsed().saturating_sub(run_started_elapsed);
        let remaining_work = work_budget
            .checked_sub(elapsed_before_execution)
            .filter(|remaining| !remaining.is_zero());
        let Some(remaining_work) = remaining_work else {
            crate::commit::finish_failed_run(
                store,
                pipeline_id,
                &run_id,
                &attempt_id,
                owner,
                fence,
                clock.now(),
                crate::commit::TerminalStatus::Failed,
                Some("execution_failed"),
                lease_policy.renewal_timeout,
            )
            .map_err(CommittedExecutionError::Commit)?;
            return Err(CommittedExecutionError::Execution(ExecutionError::Deadline));
        };
        execution_limits.elapsed = execution_limits.elapsed.min(remaining_work);
        // `read_from` replaces what the pointer says was read; the commit moves it as always.
        let cursor_states = self.resume_from.clone().unwrap_or_else(|| {
            preflights
                .iter()
                .filter_map(|(index, _, _, checkpoint, _, _)| {
                    checkpoint
                        .as_ref()
                        .map(|value| (*index, value.value.clone()))
                })
                .collect()
        });
        let (
            execution_result,
            mut committed_generation,
            mut lease_started_at,
            mut lease_expires_at,
            checkpoints_published,
        ) = {
            let mut supervisor = DestinationRunControl {
                store,
                pipeline_id,
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner,
                fence,
                generation: lease_generation,
                claimed_at,
                started_at: claimed_at,
                lease_deadline,
                policy: lease_policy,
                cross_renewal_point: false,
                destination_pins,
                cursor_boundary: preflights
                    .iter()
                    .filter_map(|(index, _, _, checkpoint, _, _)| {
                        Some((*index, checkpoint.as_ref()?.boundary_records.clone()))
                    })
                    .collect(),
                http_validators: preflights
                    .iter()
                    .filter_map(|(index, _, _, checkpoint, _, _)| {
                        Some((*index, checkpoint.as_ref()?.http_validators.clone()?))
                    })
                    .collect(),
                checkpoints_published: false,
                repair: repair_hold.clone(),
                deferred_metadata,
                protection_at_first_commit: if self.selected.len() == 1 {
                    protection_updates.clone()
                } else {
                    Vec::new()
                },
                protection_owed: false,
                earlier_runs,
            };
            supervisor
                .record_secret_versions(&BTreeMap::new(), clock.now())
                .map_err(CommittedExecutionError::Execution)?;
            let mut source_sink =
                super::native_metadata::NativeMetadataSink::new(self, &mut sink, contexts)
                    .with_admitted_memory(run_memory);
            #[cfg(feature = "otel")]
            let extract_span = crate::telemetry::Phase::start("clyote.extract");
            let mut result = self.execute_selected_checked(
                selected_source_type,
                SourceRunContext {
                    config: &self.config,
                    secret_references: self.secrets.as_map(),
                    selected_streams: self.selected_stream_descriptors(),
                    adapter_plan: self.source_adapter_plan(),
                    committed_cursor_states: cursor_states,
                    limits: &execution_limits,
                    mode: self
                        .sample_pages
                        .map_or(Mode::Extract, |pages| Mode::Sample { pages }),
                    allow_incremental: self.sample_pages.is_none(),
                    pins: &source_pins,
                    http,
                    secrets,
                    clock,
                    sink: crate::protect::SourceSink::new(&mut source_sink, &protection),
                    lease_supervisor: Some(&mut supervisor),
                    cancellation: Some(cancellation),
                },
            );
            if let Ok(outcome) = &mut result {
                source_sink.report_nulled(&mut outcome.report);
            }
            if let Err(error) = &result {
                crate::sources::failure::note_failure("source", "extract", error);
                self.note_record_location(error);
            }
            #[cfg(feature = "otel")]
            extract_span.finish(result.is_err());
            if result.is_ok() {
                if cancellation.is_cancelled() {
                    result = Err(ExecutionError::Cancelled);
                } else if let Err(error) = supervisor.before_effect(clock.now()) {
                    result = Err(error);
                }
            }
            supervisor.record_owed_protection(clock.now());
            // A failure a retry would repeat ends the generation: the next attempt starts over.
            if result
                .as_ref()
                .err()
                .is_some_and(|error| !error.allows_continuation())
            {
                let holder = crate::commit::Holder {
                    pipeline_id,
                    run_id: &run_id,
                    attempt_id: &attempt_id,
                    owner,
                    fence,
                };
                self.close_continuations(
                    &mut supervisor,
                    &holder,
                    &|| clock.now(),
                    lease_policy.renewal_timeout,
                    &protection,
                );
            }
            (
                result,
                supervisor.generation(),
                supervisor.started_at,
                supervisor.lease_deadline,
                supervisor.checkpoints_published,
            )
        };
        let mut outcome = match execution_result {
            Ok(outcome) => outcome,
            Err(error) => {
                let checkpoint_failure = match error.primary_error() {
                    ExecutionError::CheckpointOutcomeUnknown => {
                        Some(crate::commit::CommitError::OutcomeUnknown)
                    }
                    ExecutionError::CheckpointWriteNotApplied => {
                        Some(crate::commit::CommitError::PointerWriteNotApplied)
                    }
                    _ => None,
                };
                if let Some(error) = checkpoint_failure {
                    return Err(CommittedExecutionError::Commit(error));
                }
                if matches!(error.primary_error(), ExecutionError::QualityCheckFailed) {
                    let holder = (pipeline_id, run_id.as_str(), attempt_id.as_str());
                    self.record_quality(store, holder, "stopped", lease_policy.renewal_timeout);
                }
                if let ExecutionError::SourceRefused(refusal) = error.primary_error() {
                    crate::commit::finish_source_refusal(
                        store,
                        crate::commit::Holder {
                            pipeline_id,
                            run_id: &run_id,
                            attempt_id: &attempt_id,
                            owner,
                            fence,
                        },
                        clock.now(),
                        refusal.code,
                        lease_policy.renewal_timeout,
                    )
                    .map_err(CommittedExecutionError::Commit)?;
                    return Err(CommittedExecutionError::Execution(error));
                }
                let (status, safe_code) = match error.primary_error() {
                    ExecutionError::Cancelled => {
                        (crate::commit::TerminalStatus::Cancelled, "cancelled")
                    }
                    ExecutionError::CheckpointCommit => {
                        (crate::commit::TerminalStatus::Failed, "commit_failed")
                    }
                    ExecutionError::QualityCheckFailed => (
                        crate::commit::TerminalStatus::Failed,
                        crate::quality::CODE_CHECK_FAILED,
                    ),
                    ExecutionError::Protect(fault) => {
                        (crate::commit::TerminalStatus::Failed, fault.code)
                    }
                    ExecutionError::OutputRowsInvalid => (
                        crate::commit::TerminalStatus::Failed,
                        crate::execution::CODE_OUTPUT_ROWS_INVALID,
                    ),
                    ExecutionError::Mapping(mapping)
                        if mapping.code() == crate::schema_drift::CODE_UNDECLARED =>
                    {
                        (
                            crate::commit::TerminalStatus::Failed,
                            crate::schema_drift::CODE_UNDECLARED,
                        )
                    }
                    ExecutionError::Mapping(mapping)
                        if mapping.run_code().is_some()
                            && error.source_http_diagnostic().is_none() =>
                    {
                        (
                            crate::commit::TerminalStatus::Failed,
                            mapping.run_code().unwrap_or("execution_failed"),
                        )
                    }
                    _ => (crate::commit::TerminalStatus::Failed, "execution_failed"),
                };
                crate::commit::finish_failed_run_with_diagnostic(
                    store,
                    pipeline_id,
                    &run_id,
                    &attempt_id,
                    owner,
                    fence,
                    clock.now(),
                    status,
                    Some(safe_code),
                    lease_policy.renewal_timeout,
                    error.source_http_diagnostic().cloned(),
                    None,
                )
                .map_err(CommittedExecutionError::Commit)?;
                return Err(CommittedExecutionError::Execution(error));
            }
        };
        // A sample says which streams the source had more of. It is one commit: nothing of it is
        // left for a next run.
        if self.sample_pages.is_some() {
            let cut = self
                .selected
                .iter()
                .zip(&self.selected_stream_keys)
                .filter(|(index, _)| {
                    outcome.report.incomplete_streams.contains(*index)
                        || outcome.report.more_pages_by_stream.contains_key(*index)
                        || self.reads_a_cut_parent(**index, &outcome.report.cut_parents)
                })
                .map(|(_, key)| key.clone())
                .collect();
            crate::run_progress::note_cut(cut);
            outcome.report.windows_remaining = false;
        }
        self.record_nulls(
            store,
            (pipeline_id, &run_id, &attempt_id),
            &outcome.report,
            lease_policy.renewal_timeout,
        );
        if let Some(hold) = &repair_hold {
            let report = outcome.report.repair.get_or_insert_with(Default::default);
            report.repair_id = hold.repair_id.clone();
            report.run_id = hold.run_id.clone();
        }
        #[cfg(feature = "otel")]
        let finish_span = crate::telemetry::Phase::start("clyote.sink.finish");
        let finished = if outcome.report.discard_checkpoint_tail {
            let buffer_metrics = sink.destination_buffer_metrics();
            drop(sink);
            Ok(super::SinkCompletion {
                objects: Vec::new(),
                buffer_metrics,
                incremental: BTreeMap::new(),
            })
        } else if repair_hold.is_none()
            && self.destination_write_modes.iter().any(|mode| {
                matches!(
                    mode,
                    crate::commit::WriteMode::AppendDeduped
                        | crate::commit::WriteMode::OverwriteDeduped
                )
            })
        {
            let deduplicated_streams = self
                .selected_stream_descriptors()
                .into_iter()
                .zip(&self.destination_write_modes)
                .filter_map(|(stream, mode)| {
                    matches!(
                        mode,
                        crate::commit::WriteMode::AppendDeduped
                            | crate::commit::WriteMode::OverwriteDeduped
                    )
                    .then_some(stream)
                })
                .collect::<Vec<_>>();
            let keys = crate::dedup::deduplication_keys(&deduplicated_streams, |index| {
                (destination.schema_of(index), self.mapper_of(index))
            });
            // Committed-view reads can outlast a renewal interval, so the run
            // lease stays supervised: renew when due before every read, bound
            // each read by the renewal deadline, and publish against the
            // generation the latest renewal produced.
            let mut supervisor = DestinationRunControl {
                store: &mut *store,
                pipeline_id,
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner,
                fence,
                generation: committed_generation,
                claimed_at,
                started_at: lease_started_at,
                lease_deadline: lease_expires_at,
                policy: lease_policy,
                cross_renewal_point: false,
                destination_pins: BTreeMap::new(),
                cursor_boundary: Default::default(),
                http_validators: Default::default(),
                checkpoints_published: false,
                repair: None,
                deferred_metadata: BTreeMap::new(),
                protection_at_first_commit: Vec::new(),
                protection_owed: false,
                earlier_runs: Default::default(),
            };
            let spills = sink.spills_deduplication();
            let dedup_bytes = dedup_read_cap(
                limits.total_bytes,
                sink.destination_buffer_metrics(),
                spills,
            );
            let max_dedup_bytes = dedup_merge_cap(limits.total_bytes, spills);
            let dedup_items = preflights
                .iter()
                .zip(&self.destination_write_modes)
                .filter(|((_, source_mode, _, _, _, _), mode)| {
                    *source_mode == crate::commit::SourceSyncMode::Incremental
                        && **mode == crate::commit::WriteMode::AppendDeduped
                })
                .map(|(item, _)| item)
                .collect::<Vec<_>>();
            let incremental_streams = if destination.incremental_merge
                && !spills
                && destination.compact_every_runs == 1
                && !crate::destinations::skips_previous_reads(&self.manifest_inputs)
            {
                dedup_items
                    .iter()
                    .filter(|(stream_index, _, _, _, _, appends_delta)| {
                        !*appends_delta && self.date_partitioning_of(*stream_index).is_none()
                    })
                    .map(|(stream_index, _, _, _, _, _)| *stream_index)
                    .collect::<std::collections::BTreeSet<_>>()
            } else {
                std::collections::BTreeSet::new()
            };
            let merge_supported =
                incremental_streams.is_empty() || sink.merge_incrementally(&incremental_streams);
            let descriptors = self.selected_stream_descriptors();
            let selected = preflights
                .iter()
                .zip(&descriptors)
                .enumerate()
                .map(|(position, (preflight, descriptor))| SelectedStream {
                    name: &self.selected_stream_keys[position],
                    mode: self.destination_write_modes[position],
                    key_paths: &descriptor.primary_key_paths,
                    schema: destination.schema_of(preflight.0),
                    date_partitioned: self.date_partitioning_of(preflight.0).is_some(),
                })
                .collect::<Vec<_>>();
            let committed_objects = merge_supported
                .then_some(())
                .ok_or(ExecutionError::Unsupported)
                .and_then(|()| {
                    object_merges(
                        &mut supervisor,
                        pipeline_id,
                        &selected,
                        &preflights,
                        |stream_index| sink.rows_for_object_merge(stream_index),
                        &WholeMergeLimits {
                            max_records: limits.records,
                            read_bytes: dedup_bytes,
                        },
                        |supervisor| {
                            let remaining_work =
                                remaining_run_work(clock, run_started_elapsed, work_budget)?;
                            crate::commit::CommitControlPort::supervise_lease(
                                supervisor,
                                clock.now(),
                                lease_policy.renewal_timeout.min(remaining_work),
                            )
                            .map_err(|_| ExecutionError::Lease)
                        },
                    )
                })
                .and_then(|by_object| {
                    // A view merged only by object is not read here. Refuse the others before any
                    // of their objects is read when they cannot fit: the declared sizes of every
                    // stream add up, as the reads' running total does.
                    let declared_bytes = dedup_items
                        .iter()
                        .filter(|item| by_object.get(&item.0).is_none_or(|by| by.whole_first))
                        .flat_map(|item| &item.4.objects)
                        .try_fold(0_usize, |total, reference| {
                            total.checked_add(usize::try_from(reference.bytes).ok()?)
                        });
                    declared_bytes
                        .filter(|total| *total <= dedup_bytes)
                        .ok_or(ExecutionError::Budget)
                        .map(|_| by_object)
                })
                .and_then(|by_object| {
                    dedup_items.into_iter().try_fold(
                        (BTreeMap::<usize, Vec<Vec<u8>>>::new(), by_object, 0_usize),
                        |(mut objects, mut by_object, total_bytes), item| {
                            let (stream_index, _, _, _, view, _) = item;
                            if by_object
                                .get(stream_index)
                                .is_some_and(|by| !by.whole_first)
                            {
                                return Ok((objects, by_object, total_bytes));
                            }
                            let bytes_before = total_bytes;
                            let mut total_bytes = total_bytes;
                            for reference in &view.objects {
                                if cancellation.is_cancelled() {
                                    return Err(ExecutionError::Cancelled);
                                }
                                let remaining_work =
                                    remaining_run_work(clock, run_started_elapsed, work_budget)?;
                                let expected_bytes = usize::try_from(reference.bytes)
                                    .map_err(|_| ExecutionError::Budget)?;
                                let next_total = total_bytes
                                    .checked_add(expected_bytes)
                                    .filter(|bytes| *bytes <= dedup_bytes)
                                    .ok_or(ExecutionError::Budget)?;
                                let remaining = dedup_bytes - total_bytes;
                                let timeout = crate::commit::CommitControlPort::supervise_lease(
                                    &mut supervisor,
                                    clock.now(),
                                    lease_policy.renewal_timeout.min(remaining_work),
                                )
                                .map_err(|_| ExecutionError::Lease)?;
                                if cancellation.is_cancelled() {
                                    return Err(ExecutionError::Cancelled);
                                }
                                let remaining_work =
                                    remaining_run_work(clock, run_started_elapsed, work_budget)?;
                                let bytes = crate::commit::CommitControlPort::read_output(
                                    &mut supervisor,
                                    reference,
                                    remaining,
                                    timeout.min(remaining_work),
                                )
                                .map_err(|_| ExecutionError::Sink)?;
                                total_bytes = next_total;
                                if spills {
                                    // A spilling sink decodes the object to its files and drops
                                    // it, so only one committed object is held at a time.
                                    let mut progress = RunDeduplicationProgress {
                                        supervisor: &mut supervisor,
                                        clock: &*clock,
                                        cancellation,
                                        run_started_elapsed,
                                        work_budget,
                                        renewal_timeout: lease_policy.renewal_timeout,
                                    };
                                    let spilled = sink.spill_committed_object(
                                        *stream_index,
                                        bytes,
                                        limits.records,
                                        max_dedup_bytes,
                                        &mut progress,
                                    );
                                    if let Err(error) = spilled {
                                        // A view the spill cannot hold is merged by object: what
                                        // was spilled of it is dropped, and it counts no more.
                                        let fallback = by_object
                                            .get_mut(stream_index)
                                            .filter(|_| outgrows_the_merge(&error))
                                            .filter(|_| {
                                                sink.discard_spilled_committed(*stream_index)
                                            });
                                        let Some(by) = fallback else {
                                            return Err(error);
                                        };
                                        by.whole_first = false;
                                        total_bytes = bytes_before;
                                        break;
                                    }
                                } else {
                                    objects.entry(*stream_index).or_default().push(bytes);
                                }
                            }
                            Ok((objects, by_object, total_bytes))
                        },
                    )
                })
                .map(|(objects, by_object, _)| (objects, by_object))
                .map_err(|error| (Some(crate::execution::FailureStep::CommittedRead), error));
            let inputs = keys
                .map_err(|error| (None, error))
                .and_then(|(primary_keys, cursors)| {
                    committed_objects.map(|(committed_objects, by_object)| DeduplicationInput {
                        committed_objects,
                        primary_keys,
                        cursors,
                        max_records: limits.records,
                        max_bytes: max_dedup_bytes,
                        by_object,
                    })
                });
            let finished = inputs.and_then(|input| {
                let mut progress = RunDeduplicationProgress {
                    supervisor: &mut supervisor,
                    clock: &*clock,
                    cancellation,
                    run_started_elapsed,
                    work_budget,
                    renewal_timeout: lease_policy.renewal_timeout,
                };
                let by_object_only = by_object_only(&input.by_object);
                sink.finish_deduplicated_supervised_with_metrics(input, &mut progress)
                    .and_then(|completion| {
                        // A stream whose committed rows the sink was not given, and that it does
                        // not say it merged, would be replaced by the run's rows alone.
                        by_object_only
                            .iter()
                            .all(|index| completion.incremental.contains_key(index))
                            .then_some(completion)
                            .ok_or(ExecutionError::Sink)
                    })
                    .map_err(|error| (Some(crate::execution::FailureStep::DedupFinish), error))
            });
            // Deduplication may renew the lease while reading and compacting
            // committed output. Publish against the generation after all of
            // that supervised work has finished.
            committed_generation = supervisor.generation();
            lease_started_at = supervisor.started_at;
            lease_expires_at = supervisor.lease_deadline;
            finished
        } else {
            // No committed view is read here, but a sink may still run long work that depends on
            // the run lease (the stage of a derived run publishes each output while this lease
            // is held), so the lease is supervised in every write mode.
            let mut supervisor = DestinationRunControl {
                store: &mut *store,
                pipeline_id,
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner,
                fence,
                generation: committed_generation,
                claimed_at,
                started_at: lease_started_at,
                lease_deadline: lease_expires_at,
                policy: lease_policy,
                cross_renewal_point: false,
                destination_pins: BTreeMap::new(),
                cursor_boundary: Default::default(),
                http_validators: Default::default(),
                checkpoints_published: false,
                repair: None,
                deferred_metadata: BTreeMap::new(),
                protection_at_first_commit: Vec::new(),
                protection_owed: false,
                earlier_runs: Default::default(),
            };
            let finished = {
                let mut progress = RunDeduplicationProgress {
                    supervisor: &mut supervisor,
                    clock: &*clock,
                    cancellation,
                    run_started_elapsed,
                    work_budget,
                    renewal_timeout: lease_policy.renewal_timeout,
                };
                sink.finish_supervised_with_metrics(&mut progress)
                    .map_err(|error| (None, error))
            };
            committed_generation = supervisor.generation();
            lease_started_at = supervisor.started_at;
            lease_expires_at = supervisor.lease_deadline;
            finished
        };
        #[cfg(feature = "otel")]
        finish_span.finish(finished.is_err());
        let (objects, incremental) = match finished {
            Ok(completion) => {
                outcome.report.destination_buffer_peak_bytes =
                    completion.buffer_metrics.peak_buffered_bytes;
                (completion.objects, completion.incremental)
            }
            Err((failed_step, error)) => {
                crate::sources::failure::note_failure(
                    "sink",
                    failed_step.map_or("finish", crate::execution::FailureStep::as_str),
                    &error,
                );
                self.note_record_location(&error);
                let (status, safe_code) = match error.primary_error() {
                    ExecutionError::Cancelled => {
                        (crate::commit::TerminalStatus::Cancelled, "cancelled")
                    }
                    ExecutionError::CheckpointCommit => {
                        (crate::commit::TerminalStatus::Failed, "commit_failed")
                    }
                    // A stage produces its outputs while the input run finishes.
                    ExecutionError::Protect(fault) => {
                        (crate::commit::TerminalStatus::Failed, fault.code)
                    }
                    ExecutionError::OutputRowsInvalid => (
                        crate::commit::TerminalStatus::Failed,
                        crate::execution::CODE_OUTPUT_ROWS_INVALID,
                    ),
                    ExecutionError::Mapping(mapping)
                        if mapping.run_code().is_some()
                            && error.source_http_diagnostic().is_none() =>
                    {
                        (
                            crate::commit::TerminalStatus::Failed,
                            mapping.run_code().unwrap_or("execution_failed"),
                        )
                    }
                    _ => (crate::commit::TerminalStatus::Failed, "execution_failed"),
                };
                // The step names a failure only when the run ends as `execution_failed`.
                let execution_failure = failed_step
                    .filter(|_| safe_code == "execution_failed")
                    .map(|step| crate::execution::ExecutionFailure {
                        step,
                        kind: error.failure_kind(),
                    });
                if !error.allows_continuation() {
                    let holder = crate::commit::Holder {
                        pipeline_id,
                        run_id: &run_id,
                        attempt_id: &attempt_id,
                        owner,
                        fence,
                    };
                    self.close_continuations(
                        &mut *store,
                        &holder,
                        &|| clock.now(),
                        lease_policy.renewal_timeout,
                        &protection,
                    );
                }
                let recorded = crate::commit::finish_failed_run_with_diagnostic(
                    store,
                    pipeline_id,
                    &run_id,
                    &attempt_id,
                    owner,
                    fence,
                    clock.now(),
                    status,
                    Some(safe_code),
                    lease_policy.renewal_timeout,
                    error.source_http_diagnostic().cloned(),
                    execution_failure,
                );
                // The lease of a run ends with its time limit. Work already in flight can pass
                // both: nobody took the lease, so the run still ends for its time limit, and the
                // next run recovers the attempt.
                match recorded {
                    Err(crate::commit::CommitError::LeaseExpired)
                        if matches!(error.primary_error(), ExecutionError::Deadline) => {}
                    recorded => {
                        recorded.map_err(CommittedExecutionError::Commit)?;
                    }
                }
                return Err(CommittedExecutionError::Execution(error));
            }
        };
        if cancellation.is_cancelled() {
            crate::commit::finish_failed_run(
                store,
                pipeline_id,
                &run_id,
                &attempt_id,
                owner,
                fence,
                clock.now(),
                crate::commit::TerminalStatus::Cancelled,
                Some("cancelled"),
                lease_policy.renewal_timeout,
            )
            .map_err(CommittedExecutionError::Commit)?;
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Cancelled,
            ));
        }
        // A new value requires the source's actual kind under the common cursor
        // contract. Empty reads retain the already validated prior checkpoint;
        // they neither invent initial state nor discard its kind/identity.
        // A repair never moves the live cursor: it commits no checkpoint of its own.
        // Nor does a sample: it stores no cursor.
        let observed_checkpoints = if repair_hold.is_some() || self.sample_pages.is_some() {
            BTreeMap::new()
        } else {
            match self.selected_cursor_checkpoints(&outcome) {
                Ok(checkpoints) => checkpoints,
                Err(error) => {
                    // A run left open holds its lease, and the next one is refused until it ends.
                    let _ = crate::commit::finish_failed_run(
                        store,
                        pipeline_id,
                        &run_id,
                        &attempt_id,
                        owner,
                        fence,
                        clock.now(),
                        crate::commit::TerminalStatus::Failed,
                        Some("execution_failed"),
                        lease_policy.renewal_timeout,
                    );
                    return Err(CommittedExecutionError::Execution(error));
                }
            }
        };
        // Whether the run moved anything: judged here, where the checkpoint each stream began from
        // and the one the run observed are both at hand, and noted for `clyote run` to report.
        // The commit stores the same assessment in the run record.
        let run_progress = if repair_hold.is_none() && self.sample_pages.is_none() {
            let prior: BTreeMap<usize, &crate::commit::CursorCheckpoint> = preflights
                .iter()
                .filter_map(|(index, _, _, checkpoint, _, _)| {
                    checkpoint.as_ref().map(|checkpoint| (*index, checkpoint))
                })
                .collect();
            let progress = self.assess_progress(
                u64::try_from(outcome.report.records).unwrap_or(u64::MAX),
                &prior,
                &observed_checkpoints,
                clock.now(),
            );
            crate::run_progress::note(progress.clone());
            Some(progress)
        } else {
            // A repair or a sample says nothing about the live cursors, and a stale note is not
            // its own.
            let _ = crate::run_progress::take();
            None
        };
        let descriptors = self.selected_stream_descriptors();
        let mut prepared = Vec::with_capacity(preflights.len());
        for (position, (stream_index, source_mode, _, prior_checkpoint, previous, appends_delta)) in
            preflights.iter().enumerate()
        {
            let kept_objects = if let Some(replaced) = incremental.get(stream_index) {
                if replaced
                    .iter()
                    .any(|&index| index >= previous.objects.len())
                {
                    let _ = crate::commit::finish_failed_run(
                        store,
                        pipeline_id,
                        &run_id,
                        &attempt_id,
                        owner,
                        fence,
                        clock.now(),
                        crate::commit::TerminalStatus::Failed,
                        Some("commit_failed"),
                        lease_policy.renewal_timeout,
                    );
                    return Err(CommittedExecutionError::Commit(
                        crate::commit::CommitError::InvalidPreparedOutput,
                    ));
                }
                let replaced: std::collections::BTreeSet<usize> =
                    replaced.iter().copied().collect();
                previous
                    .objects
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| !replaced.contains(index))
                    .map(|(_, reference)| reference.clone())
                    .collect()
            } else {
                Vec::new()
            };
            let cursor_checkpoint = if repair_hold.is_some() {
                None
            } else if *source_mode == crate::commit::SourceSyncMode::Incremental {
                observed_checkpoints
                    .get(stream_index)
                    .cloned()
                    .or_else(|| prior_checkpoint.clone())
            } else {
                None
            };
            // What earlier attempts confirmed comes first, in page order, then this attempt's own.
            let stream_objects = outcome
                .carried_objects
                .get(stream_index)
                .into_iter()
                .flatten()
                .chain(objects.iter().filter(|object| {
                    preflights.len() == 1
                        || Self::output_object_is_for_stream(
                            &object.path,
                            pipeline_id,
                            &run_id,
                            &attempt_id,
                            &super::stream_dir(&destination.stream_dirs, *stream_index),
                        )
                }))
                .cloned()
                .collect::<Vec<_>>();
            crate::dedup::note_by_object_written(
                &self.selected_stream_keys[position],
                stream_objects.len() as u64,
            );
            prepared.push(crate::commit::PreparedStream {
                source_schema_observation: outcome
                    .report
                    .source_schema_observations
                    .get(stream_index)
                    .copied(),
                pipeline_id: pipeline_id.to_owned(),
                run_id: run_id.clone(),
                attempt_id: attempt_id.clone(),
                stream: self.selected_stream_keys[position].clone(),
                identity: self
                    .output_identity_of(*stream_index)
                    .cloned()
                    .ok_or(ExecutionError::Configuration)
                    .map_err(CommittedExecutionError::Execution)?,
                // A repair's windows were committed one by one, each with its merged view; its
                // closing commit adds nothing and so is an append.
                mode: if *appends_delta || repair_hold.is_some() {
                    crate::commit::WriteMode::Append
                } else {
                    self.destination_write_modes[position]
                },
                source_mode: *source_mode,
                cursor_checkpoint,
                // Source-state preflight happens before credentials are pinned. Recording
                // resolved secret versions may advance the same pointer under our lease, so
                // publication must compare against the latest fenced generation.
                expected_pointer_generation: Some(committed_generation),
                objects: stream_objects,
                evolves_from: None,
                // Only a run of one checkpointed stream leaves windows.
                windows_remaining: outcome.report.windows_remaining,
                partition_states_evicted: outcome
                    .report
                    .partition_states_evicted_by_stream
                    .get(stream_index)
                    .copied()
                    .unwrap_or(0),
                dedup_delta: *appends_delta,
                kept_objects,
                // Pages an earlier attempt staged were not merged with this attempt's rows.
                deduplicated_by: (self.destination_write_modes[position]
                    == crate::commit::WriteMode::AppendDeduped
                    && !*appends_delta
                    && repair_hold.is_none()
                    && !outcome.carried_objects.contains_key(stream_index))
                .then(|| {
                    crate::dedup::key_rule_digest(
                        &descriptors[position].primary_key_paths,
                        destination.schema_of(*stream_index),
                    )
                }),
            });
        }
        if prepared
            .iter()
            .map(|stream| stream.objects.len())
            .sum::<usize>()
            != objects.len()
                + outcome
                    .carried_objects
                    .values()
                    .map(Vec::len)
                    .sum::<usize>()
        {
            let _ = crate::commit::finish_failed_run(
                store,
                pipeline_id,
                &run_id,
                &attempt_id,
                owner,
                fence,
                clock.now(),
                crate::commit::TerminalStatus::Failed,
                Some("commit_failed"),
                lease_policy.renewal_timeout,
            );
            return Err(CommittedExecutionError::Commit(
                crate::commit::CommitError::InvalidPreparedOutput,
            ));
        }
        if cancellation.is_cancelled() {
            crate::commit::finish_failed_run(
                store,
                pipeline_id,
                &run_id,
                &attempt_id,
                owner,
                fence,
                clock.now(),
                crate::commit::TerminalStatus::Cancelled,
                Some("cancelled"),
                lease_policy.renewal_timeout,
            )
            .map_err(CommittedExecutionError::Commit)?;
            return Err(CommittedExecutionError::Execution(
                ExecutionError::Cancelled,
            ));
        }
        // It protects rows that exist: a stream that brought none is refused only when the
        // committed view of it holds some.
        let empties = |stream: &crate::commit::PreparedStream| {
            matches!(
                stream.mode,
                crate::commit::WriteMode::Overwrite | crate::commit::WriteMode::OverwriteDeduped
            ) && !stream.objects.iter().any(|object| object.records > 0)
        };
        let emptied = if destination.reject_empty_overwrite && prepared.iter().any(&empties) {
            let pointer = crate::commit::read_pointer_snapshot(
                &mut *store,
                pipeline_id,
                lease_policy.renewal_timeout,
            )
            .map_err(CommittedExecutionError::Commit)?;
            prepared
                .iter()
                .filter(|stream| empties(stream))
                .find(|stream| {
                    pointer
                        .as_ref()
                        .and_then(|pointer| pointer.streams.get(&stream.stream))
                        .is_some_and(|view| {
                            view.objects.iter().any(|object| object.records > 0)
                                || !view.segments.is_empty()
                        })
                })
                .map(|stream| stream.stream.clone())
        } else {
            None
        };
        if let Some(stream) = emptied {
            crate::destinations::note_empty_overwrite(&stream, "its files", true);
            let holder = crate::commit::Holder {
                pipeline_id,
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner,
                fence,
            };
            self.close_continuations(
                &mut *store,
                &holder,
                &|| clock.now(),
                lease_policy.renewal_timeout,
                &protection,
            );
            crate::commit::finish_failed_run(
                store,
                pipeline_id,
                &run_id,
                &attempt_id,
                owner,
                fence,
                clock.now(),
                crate::commit::TerminalStatus::Failed,
                Some("empty_overwrite_rejected"),
                lease_policy.renewal_timeout,
            )
            .map_err(CommittedExecutionError::Commit)?;
            return Err(CommittedExecutionError::Execution(
                ExecutionError::EmptyOverwriteRejected,
            ));
        }
        // Verifying a large staged output can outlast the lease, so the commit renews it as
        // the run did: against the generation and deadline of the latest renewal.
        let freshness_checkpoints = self.freshness_observer.as_ref().map(|_| {
            self.selected
                .iter()
                .copied()
                .zip(&prepared)
                .filter_map(|(index, stream)| {
                    stream
                        .cursor_checkpoint
                        .clone()
                        .map(|checkpoint| (index, checkpoint))
                })
                .collect::<BTreeMap<_, _>>()
        });
        #[cfg(feature = "otel")]
        let commit_span = crate::telemetry::Phase::start("clyote.commit");
        let commit_result = {
            let mut control = DestinationRunControl {
                store: &mut *store,
                pipeline_id,
                run_id: &run_id,
                attempt_id: &attempt_id,
                owner,
                fence,
                generation: committed_generation,
                claimed_at,
                started_at: lease_started_at,
                lease_deadline: lease_expires_at,
                policy: lease_policy,
                cross_renewal_point: true,
                destination_pins: BTreeMap::new(),
                cursor_boundary: Default::default(),
                http_validators: Default::default(),
                checkpoints_published: false,
                repair: None,
                deferred_metadata: BTreeMap::new(),
                protection_at_first_commit: Vec::new(),
                protection_owed: false,
                earlier_runs: Default::default(),
            };
            let buffer_peak = (outcome.report.destination_buffer_peak_bytes > 0)
                .then_some(outcome.report.destination_buffer_peak_bytes as u64);
            crate::commit::commit_selected_streams_with_progress(
                &mut control,
                prepared,
                owner,
                fence,
                &|| clock.now(),
                lease_policy.renewal_timeout,
                || cancellation.is_cancelled(),
                buffer_peak,
                Some(outcome.report.memory),
                outcome.continuation.streams.clone(),
                run_progress,
                outcome.report.ended_streams(&descriptors),
                // A sample with no rows still commits, so that each of its tables is there.
                allow_idle
                    && !checkpoints_published
                    && !self.keep_idle_record
                    && self.sample_pages.is_none(),
            )
        };
        #[cfg(feature = "otel")]
        match &commit_result {
            Ok(_) => commit_span.finish(false),
            Err(error) => commit_span.fail(crate::commit::safe_commit_error(error)),
        }
        let commit = match commit_result {
            Ok(commit) => commit,
            Err(crate::commit::CommitError::Cancelled) => {
                crate::commit::finish_failed_run(
                    store,
                    pipeline_id,
                    &run_id,
                    &attempt_id,
                    owner,
                    fence,
                    clock.now(),
                    crate::commit::TerminalStatus::Cancelled,
                    Some("cancelled"),
                    lease_policy.renewal_timeout,
                )
                .map_err(CommittedExecutionError::Commit)?;
                return Err(CommittedExecutionError::Execution(
                    ExecutionError::Cancelled,
                ));
            }
            Err(error) => {
                crate::sources::failure::note_commit_failure("commit", "publish", &error);
                if error == crate::commit::CommitError::OutcomeUnknown {
                    return Err(CommittedExecutionError::Commit(error));
                }
                // Unless the lease was lost or the pointer moved, the pages it carried may be
                // what the commit refused: the next attempt starts over.
                if !matches!(
                    error,
                    crate::commit::CommitError::LeaseExpired
                        | crate::commit::CommitError::FencedOwner
                        | crate::commit::CommitError::ConcurrentModification
                ) {
                    let holder = crate::commit::Holder {
                        pipeline_id,
                        run_id: &run_id,
                        attempt_id: &attempt_id,
                        owner,
                        fence,
                    };
                    self.close_continuations(
                        &mut *store,
                        &holder,
                        &|| clock.now(),
                        lease_policy.renewal_timeout,
                        &protection,
                    );
                }
                let finished = crate::commit::finish_failed_run(
                    store,
                    pipeline_id,
                    &run_id,
                    &attempt_id,
                    owner,
                    fence,
                    clock.now(),
                    crate::commit::TerminalStatus::Failed,
                    Some("commit_failed"),
                    lease_policy.renewal_timeout,
                );
                // A failed CAS response can leave the request in flight. The failed-run
                // pointer write must advance the fence before we can rule out publication.
                if error == crate::commit::CommitError::PointerWriteNotApplied && finished.is_err()
                {
                    return Err(CommittedExecutionError::Commit(
                        crate::commit::CommitError::OutcomeUnknown,
                    ));
                }
                return Err(CommittedExecutionError::Commit(error));
            }
        };
        if let Some(checkpoints) = freshness_checkpoints {
            self.record_freshness(pipeline_id, &checkpoints, clock);
        }
        if commit.idle.is_none() {
            self.record_protections(
                store,
                pipeline_id,
                &protection_updates,
                lease_policy.renewal_timeout,
            );
            let holder = (pipeline_id, run_id.as_str(), attempt_id.as_str());
            self.record_quality(store, holder, "committed", lease_policy.renewal_timeout);
        } else {
            // An idle run committed nothing, so it says nothing of the tables it read.
            for stream in &self.selected_stream_keys {
                crate::dedup::forget_by_object(stream);
            }
        }
        let prior_requests = outcome.report.requests;
        let prior_bytes = outcome.report.response_bytes;
        super::runner::run_async_cleanups(
            std::mem::take(&mut outcome.async_cleanup_requests),
            http,
            &self.insecure_http_hosts,
            clock,
            limits,
            run_started_elapsed,
            prior_requests,
            prior_bytes,
            &mut outcome.async_cleanup_retry_delay,
            self.budget.as_ref(),
            outcome.async_cleanup_budget_state.as_mut(),
            Some(&mut outcome.report),
        );
        Ok(CommittedExecution { outcome, commit })
    }

    pub(super) fn output_object_is_for_stream(
        path: &str,
        pipeline_id: &str,
        run_id: &str,
        attempt_id: &str,
        stream_dir: &str,
    ) -> bool {
        let parts = path.split('/').collect::<Vec<_>>();
        parts.windows(5).enumerate().any(|(index, window)| {
            window == ["staging", pipeline_id, run_id, attempt_id, stream_dir]
                && parts.len() > index + 5
        })
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/execute_commit/tests.rs"]
mod tests;
