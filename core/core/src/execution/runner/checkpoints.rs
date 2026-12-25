//! Window checkpoints for incremental streams and children of incremental parents.
use super::super as execution;
use super::Runner;
use super::parent_rows::ParentRows;
use super::partitions::{PartitionProduct, RouterStorage, RouterValues, parent_slice};
use super::read_window::{Window, WindowRead};
use super::window_partial::{
    WindowCarry, WindowPartitions, slice_partition_key, window_progress_after,
};
use execution::cursor::{CursorKind, Partition, parse_cursor_datetime, partition_state_key};
use execution::window_progress::{PrefixDigest, WindowProgress};
use execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, Mode, RecordSink, Result, Stream,
};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether this stream commits a checkpoint after each datetime window: an unpartitioned
    /// stream with a stepped datetime cursor, extracted into a sink that takes checkpoints.
    pub(super) fn checkpoints(&self, stream: &Stream, partition: &Map<String, Value>) -> bool {
        stream
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.kind == CursorKind::Datetime && cursor.step.is_some())
            && matches!(self.mode, Mode::Extract)
            && stream.partition.is_none()
            && partition.is_empty()
            && self.sink.wants_checkpoints()
    }

    /// Commit a checkpoint once an interval is completely read.
    ///
    /// It is safe only when no record carried a cursor beyond the end of this interval: a
    /// source that ignores the end bound would otherwise move the cursor past intervals not
    /// yet read, and a crash would skip them. In that case this checkpoint is skipped and the
    /// run continues. When the window's request carried its end bound, the window's end is the
    /// checkpoint, records or not, as a slice's end is committed; it also becomes the run's
    /// cursor candidate, so the final commit never moves the cursor back below it. Without an
    /// end bound the checkpoint is the greatest cursor read.
    pub(super) fn checkpoint_interval(
        &mut self,
        index: usize,
        stream: &Stream,
        partition: &Map<String, Value>,
        interval: &Map<String, Value>,
    ) -> Result<()> {
        crate::sources::failure::set_step("checkpoint");
        if !self.checkpoints(stream, partition) {
            return Ok(());
        }
        let (Some(cursor), Some(end)) = (stream.cursor.as_ref(), interval.get("end_time")) else {
            return Ok(());
        };
        let seen = self.cursor_candidates.get(&index).cloned();
        // A checkpoint is optional: a value that cannot be compared is not safe.
        if let Some(seen) = &seen {
            match (
                parse_cursor_datetime(cursor, seen),
                parse_cursor_datetime(cursor, end),
            ) {
                (Ok(seen), Ok(end)) if seen <= end => {}
                _ => return Ok(()),
            }
        }
        let candidate = match (seen, cursor.end_option.is_some()) {
            (_, true) => end.clone(),
            (Some(seen), false) => seen,
            (None, false) => return Ok(()),
        };
        // An empty overlap has no page candidate. Do not let its window end move the
        // published cursor behind the state this run started from.
        if let Some(committed) = self.cursor_states.get(&index) {
            match (
                parse_cursor_datetime(cursor, committed),
                parse_cursor_datetime(cursor, &candidate),
            ) {
                (Ok(committed), Ok(candidate)) if committed <= candidate => {}
                _ => return Ok(()),
            }
        }
        if self.window_commit_due(index) {
            self.publish_checkpoint(index, candidate)?;
        } else {
            // A later window reads the boundary records again, as after a commit.
            let records = self.checkpoint_boundary_at(index, Some(&candidate));
            self.keep_finished(index, &candidate, &records);
            self.restart_boundary(index, &candidate, records);
        }
        if cursor.end_option.is_some() {
            self.cursor_candidates.insert(index, end.clone());
        }
        Ok(())
    }

    /// Start counting again at `value`, where `records` are the ones already written.
    fn restart_boundary(&mut self, index: usize, value: &Value, records: BTreeMap<String, u32>) {
        if let Some((_, boundary)) = self.cursor_boundary.as_mut().filter(|(i, _)| *i == index)
            && let Some(ref cursor) = self
                .plan
                .execution_stream(index, &self.cursor_states, self.now)
                .cursor
            && let Some(timestamp) = execution::cursor_boundary::boundary_point(cursor, value)
        {
            *boundary = execution::cursor_boundary::CursorBoundary::restore(timestamp, records);
        }
    }

    /// Start counting the records at the cursor boundary of `index`, the stream about to be
    /// read, or stop counting when the stream has no boundary.
    ///
    /// An incremental `append` stream with one datetime cursor value asks its source again
    /// for the committed cursor value, so the records at that value come back on every run.
    /// The committed checkpoint holds how many times each of them was published, by the digest
    /// of the record: that many are skipped, and every other record is written. A record that
    /// shares the cursor value but was not published before has another digest, or exceeds its
    /// digest's count, and is kept.
    pub(super) fn restore_boundary(&mut self, index: usize) {
        self.cursor_boundary = None;
        let plan = self.plan;
        let Some(position) = plan.selected.iter().position(|item| *item == index) else {
            return;
        };
        // A repair writes every row of its windows: no record is skipped for sharing the live
        // cursor's value.
        if plan.repair.is_some() {
            return;
        }
        if !matches!(self.mode, Mode::Extract)
            || plan.selected_destination_write_modes().get(position)
                != Some(&crate::commit::WriteMode::Append)
            || plan.selected_modes.get(position) != Some(&execution::SyncMode::Incremental)
            || plan.partitioned_cursor_state(index)
        {
            return;
        }
        let stream = plan.execution_stream(index, &self.cursor_states, self.now);
        let Some(cursor) = stream.cursor.as_ref().filter(|cursor| {
            matches!(cursor.kind, CursorKind::Datetime | CursorKind::Incrementing)
        }) else {
            return;
        };
        let committed = self
            .cursor_states
            .get(&index)
            .and_then(|value| execution::cursor_boundary::boundary_point(cursor, value));
        let boundary = match committed {
            Some(timestamp) => execution::cursor_boundary::CursorBoundary::restore(
                timestamp,
                self.lease_supervisor
                    .as_deref_mut()
                    .map_or_else(BTreeMap::new, |supervisor| {
                        supervisor.take_cursor_boundary(index)
                    }),
            ),
            None => Default::default(),
        };
        self.cursor_boundary = Some((index, boundary));
    }

    pub(super) fn checkpoint_boundary_at(
        &self,
        index: usize,
        candidate: Option<&Value>,
    ) -> BTreeMap<String, u32> {
        let Some((_, boundary)) = self.cursor_boundary.as_ref().filter(|(i, _)| *i == index) else {
            return BTreeMap::new();
        };
        let stream = self
            .plan
            .execution_stream(index, &self.cursor_states, self.now);
        candidate
            .zip(stream.cursor.as_ref())
            .and_then(|(value, cursor)| execution::cursor_boundary::boundary_point(cursor, value))
            .map_or_else(BTreeMap::new, |timestamp| boundary.records_at(timestamp))
    }

    /// Hand the sink the run's cumulative schema observations, and the plan the run's validation
    /// numbers: the `valid_records` check reads them before the commit unit ends, and the run's
    /// result, event and metrics read them after it.
    pub(super) fn publish_schema_observations(&mut self) {
        self.sink
            .source_schema_observations(&self.report.source_schema_observations);
        let validations = self.report.schema_validations();
        self.sink.schema_validations(&validations);
        self.plan.schema_validation().publish(validations);
    }

    /// End the commit unit of `index` as far as undeclared fields go (`schema_drift.undeclared`):
    /// report the names the unit's records carried, or refuse the unit before it is committed.
    pub(super) fn settle_undeclared(&mut self, index: usize) -> Result<()> {
        match self.report.undeclared_fields.remove(&index) {
            Some(fields) => self.plan.settle_undeclared_unit(index, &fields),
            None => Ok(()),
        }
    }

    /// Publish staged output and its cursor through the sink or the destination control store.
    /// True when the control store owns publication and can discard an unfinished tail.
    pub(super) fn publish_checkpoint(&mut self, index: usize, candidate: Value) -> Result<bool> {
        let records = self.checkpoint_boundary_at(index, Some(&candidate));
        self.commit_cursor(index, candidate, records, true)
    }

    /// [`publish_checkpoint`](Self::publish_checkpoint) with `records` as the ones already
    /// published at `candidate`. With `read_again`, a request that starts there follows, and
    /// they are skipped; a commit between two pages of one request has none.
    pub(super) fn commit_cursor(
        &mut self,
        index: usize,
        candidate: Value,
        records: BTreeMap<String, u32>,
        read_again: bool,
    ) -> Result<bool> {
        self.before_effect()?;
        self.work_remaining()?;
        self.settle_undeclared(index)?;
        let started = self.clock.elapsed();
        let checkpoint = self.checkpoint_of(index, candidate, records)?;
        self.publish_schema_observations();
        let objects = self
            .sink
            .take_checkpoint_objects(index)
            .map_err(|_| ExecutionError::Sink)?;
        let control_publishes = objects.is_some();
        let generation = match objects {
            // The sink staged objects; the run's control store publishes them.
            Some(objects) => self.publish_objects(index, &checkpoint, objects, true)?,
            None => self.commit_in_sink(index, &checkpoint)?,
        };
        if !read_again {
            self.abort_at_page_commit("page_commit_sent", index);
        }
        if let (Some(generation), Some(supervisor)) =
            (generation, self.lease_supervisor.as_deref_mut())
        {
            supervisor.adopt_pointer_generation(generation, self.report.records > 0);
        }
        // A commit takes every row read before it, so any row of the run is committed now.
        if generation.is_some() && self.report.records > 0 {
            crate::run_progress::note_committed_rows();
        }
        if generation.is_some() {
            self.keep_committed(
                index,
                &checkpoint.value,
                &checkpoint.boundary_records,
                read_again,
                control_publishes,
            );
        }
        if generation.is_some() && read_again {
            self.restart_boundary(index, &checkpoint.value, checkpoint.boundary_records);
        }
        if control_publishes && generation.is_some() {
            self.publish_view_after_checkpoint(index);
        }
        self.note_committed(index, started);
        self.stop_without_staging()?;
        Ok(control_publishes)
    }

    /// The commit landed and the connection that held the staged rows went with it: the run
    /// stops at this commit, before it asks the source for more.
    pub(super) fn stop_without_staging(&self) -> Result<()> {
        if self.sink.has_lost_staging() {
            return Err(ExecutionError::Sink);
        }
        Ok(())
    }

    /// Commit `value` as the cursor of stream `index` and judge nothing of the rows being read:
    /// no quality check, undeclared field or time limit stops it. Where the control store
    /// publishes (`control`) the rows stay with the sink for the next commit. A sink that commits
    /// its own takes them with the cursor, and they are judged at the next commit.
    pub(super) fn put_cursor_back(
        &mut self,
        index: usize,
        value: Value,
        records: BTreeMap<String, u32>,
        control: bool,
    ) -> Result<()> {
        if let Some(supervisor) = self.lease_supervisor.as_deref_mut() {
            supervisor.before_effect(self.clock.now())?;
        }
        let started = self.clock.elapsed();
        let checkpoint = self.checkpoint_of(index, value, records)?;
        self.publish_schema_observations();
        let generation = if control {
            self.publish_objects(index, &checkpoint, Vec::new(), false)?
        } else {
            self.commit_in_sink(index, &checkpoint)?
        };
        if let (Some(generation), Some(supervisor)) =
            (generation, self.lease_supervisor.as_deref_mut())
        {
            supervisor.adopt_pointer_generation(generation, self.report.records > 0);
        }
        if !control {
            self.note_committed(index, started);
        }
        Ok(())
    }

    /// The checkpoint that says stream `index` is committed up to `candidate`.
    fn checkpoint_of(
        &self,
        index: usize,
        candidate: Value,
        records: BTreeMap<String, u32>,
    ) -> Result<crate::commit::CursorCheckpoint> {
        let mut outcome = crate::execution::ExecutionOutcome::new();
        outcome.cursor_boundary.insert(index, records);
        outcome.next_cursor_states.insert(index, candidate);
        // Only datetime and incrementing cursors commit during a run.
        let incrementing = self
            .plan
            .execution_stream(index, &self.cursor_states, self.now)
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.kind == CursorKind::Incrementing);
        outcome.cursor_state_kinds.insert(
            index,
            if incrementing {
                crate::commit::CursorStateKind::Incrementing
            } else {
                crate::commit::CursorStateKind::Datetime
            },
        );
        self.plan
            .selected_cursor_checkpoints(&outcome)?
            .remove(&index)
            .ok_or(ExecutionError::Configuration)
    }

    /// Publish `objects` and `checkpoint` through the run's control store. With `timed`, only
    /// within the work time the run has left.
    fn publish_objects(
        &mut self,
        index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
        objects: Vec<crate::commit::ObjectRef>,
        timed: bool,
    ) -> Result<Option<u64>> {
        let position = self.plan.selected.iter().position(|item| *item == index);
        let (Some(key), Some(identity)) = (
            position.and_then(|position| self.plan.selected_stream_keys.get(position)),
            self.plan.output_identity_of(index).cloned(),
        ) else {
            return Err(ExecutionError::Configuration);
        };
        let supervisor = self
            .lease_supervisor
            .as_deref_mut()
            .ok_or(ExecutionError::Configuration)?;
        let (clock, cancellation) = (&*self.clock, self.cancellation);
        let (budget, start) = (self.limits.elapsed, self.start);
        // The checkpoint stops when the run is cancelled or out of work time.
        let work_left = || {
            if !timed {
                return Some(budget);
            }
            if cancellation.is_some_and(CancellationPort::is_cancelled) {
                return None;
            }
            budget
                .checked_sub(clock.elapsed().saturating_sub(start))
                .filter(|left| !left.is_zero())
        };
        let committed = supervisor.commit_checkpoint_with_observation(
            key,
            &identity,
            objects,
            checkpoint,
            self.report.source_schema_observations.get(&index).copied(),
            &|| clock.now(),
            &work_left,
        );
        match committed {
            Err(ExecutionError::Cancelled)
                if !cancellation.is_some_and(CancellationPort::is_cancelled) =>
            {
                Err(ExecutionError::Deadline)
            }
            result => result,
        }
    }

    /// Commit the rows the sink holds and `checkpoint` in the sink's own transaction.
    fn commit_in_sink(
        &mut self,
        index: usize,
        checkpoint: &crate::commit::CursorCheckpoint,
    ) -> Result<Option<u64>> {
        let expected = self
            .lease_supervisor
            .as_deref()
            .and_then(|supervisor| supervisor.pointer_generation());
        self.sink
            .checkpoint(index, checkpoint, expected)
            .map_err(|error| match error {
                ExecutionError::Lease
                | ExecutionError::CheckpointCommit
                | ExecutionError::CheckpointOutcomeUnknown
                | ExecutionError::CheckpointAppendIdentityMismatch => error,
                _ => ExecutionError::Sink,
            })
    }

    /// The control store committed objects for `index`: tell the sink, and let it publish the
    /// committed view (the raw folder of a flat-parts destination) within what is left of the run.
    /// Best effort: a later run finishes a publication this one could not.
    pub(super) fn publish_view_after_checkpoint(&mut self, index: usize) {
        self.sink.checkpoint_published(index);
        if !self
            .cancellation
            .is_some_and(CancellationPort::is_cancelled)
            && let Ok(work_left) = self.work_remaining()
            && let Some(supervisor) = self.lease_supervisor.as_deref_mut()
        {
            supervisor.with_checkpoint_control(
                self.clock.now(),
                work_left,
                &mut |control, budget| self.sink.publish_checkpoint_view(index, control, budget),
            );
        }
    }

    /// End a checkpointed stream whose run holds no more windows: its cursor is the end of the
    /// last window read, and the run reports that windows remain. Every window up to it was
    /// read in full (a request carried its end bound, or none and so read past it), and that
    /// end is past the committed cursor (`cursor_intervals` refuses a run that would only
    /// re-read). A record dated later (a source that ignores the end bound) does not move the
    /// cursor over the windows left, and a stream without an end bound still moves on.
    pub(super) fn end_before_windows_left(
        &mut self,
        index: usize,
        stream: &Stream,
        last_end: Option<Value>,
    ) -> Result<()> {
        let (Some(cursor), Some(end)) = (stream.cursor.as_ref(), last_end) else {
            return Err(ExecutionError::Budget);
        };
        let end_at = parse_cursor_datetime(cursor, &end).map_err(|_| ExecutionError::Budget)?;
        // Never behind the committed cursor: the next run would read the same windows again,
        // and end there again.
        let end = match self.cursor_states.get(&index) {
            Some(committed)
                if parse_cursor_datetime(cursor, committed)
                    .is_ok_and(|committed| end_at < committed) =>
            {
                committed.clone()
            }
            _ => end,
        };
        self.cursor_candidates.insert(index, end);
        self.leave_windows(index);
        Ok(())
    }

    /// Stream `index` ends with windows left for a later run.
    pub(super) fn leave_windows(&mut self, index: usize) {
        self.report.windows_remaining = true;
        self.report.streams_left.insert(index);
        self.sink.windows_remaining(index);
    }

    pub(super) fn read_child_checkpoints(
        &mut self,
        index: usize,
        child: &Stream,
        parent_index: usize,
    ) -> Result<ParentRows> {
        let parent = self.prepare_stream(parent_index)?;
        let cursor = parent
            .cursor
            .as_ref()
            .ok_or(ExecutionError::Configuration)?;
        let parent_key = self.parent_state_key_of(parent_index);
        let prior = self.cursor_states.get(&index).and_then(Value::as_object);
        let mut floor = prior.and_then(|states| states.get(&parent_key)).cloned();
        let partition = Map::new();
        let state = floor
            .iter()
            .cloned()
            .map(|value| (cursor.field.clone(), value))
            .collect();
        let (intervals, more_windows) =
            self.cursor_intervals(&parent, &partition, &state, true, None)?;
        let client_window = (cursor.client_side || cursor.data_feed)
            .then(|| self.client_side_window(cursor, &partition, &state, None))
            .transpose()?;
        let projection = self.plan.parent_projection(parent_index);
        let window = Window {
            stream: &parent,
            index: parent_index,
            partition: &partition,
            state: &state,
            parent: true,
            auxiliary: false,
            schema_sample: false,
            client_window,
            repair: None,
            projection: projection.as_ref(),
        };
        let mut owed = self.open_owed_ledger(index, false, false)?;
        if owed.is_none() {
            self.finish_owed(index, child, None, true)?;
        }
        let mut collected = self.empty_rows();
        let mut committed = None;
        let mut progressed = false;
        let mut retried_owed = false;
        // The partitions of a window an earlier run committed: only the window read from the same
        // cursor up to the same end can skip them, so they are used once, by the first window.
        let mut carried = self.committed_window_progress(index);
        // The run stopped before the windows it holds closed, with what it read committed.
        let mut stopped = false;
        let total_windows = intervals.len();
        for (position, interval) in intervals.into_iter().enumerate() {
            // A run that used its soft share of the deadline, or that has no request, page or
            // record left, opens no new window once one is committed.
            if progressed && self.window_must_stop() {
                if self.plan.soft_stop < 1.0 && self.soft_stop_reached() {
                    self.report
                        .soft_stops
                        .insert(index, total_windows.saturating_sub(position));
                }
                stopped = true;
                break;
            }
            let result = (|| {
                let end = interval
                    .get("end_time")
                    .cloned()
                    .ok_or(ExecutionError::Configuration)?;
                let (product, next_floor, carry) = self.child_window_partitions(
                    &window,
                    child,
                    interval,
                    floor.as_ref(),
                    owed.as_ref(),
                    carried.take().as_ref(),
                )?;
                let _derived = self
                    .usage
                    .memory()
                    .reserve_or_fail(product.retained_bytes())?;
                let mut resolved = (0..product.len())
                    .map(|ordinal| partition_state_key(&product.partition(ordinal)))
                    .collect::<Result<BTreeSet<_>>>()?;
                if let Some(states) = self
                    .cursor_candidates
                    .get(&index)
                    .or_else(|| self.cursor_states.get(&index))
                    .and_then(Value::as_object)
                {
                    resolved.extend(states.keys().cloned());
                }
                self.resolved_partition_keys.insert(index, resolved);
                // A run that must stop between two partitions commits the ones it read in full.
                if let WindowPartitions::Stopped { done } =
                    self.read_window_partitions(child, index, &product, &mut owed, &mut collected)?
                {
                    let progress =
                        window_progress_after(&carry, (floor.as_ref(), &end), &product, done)?;
                    self.checkpoint_partial_window(index, child, &parent_key, &progress)?;
                    self.sink.window_committed_partially(
                        index,
                        progress.count,
                        product.len().saturating_sub(done),
                    );
                    return Ok(true);
                }
                let Some(next_floor) = next_floor else {
                    return Ok(false);
                };
                progressed |= floor.as_ref() != Some(&next_floor);
                floor = Some(next_floor.clone());
                let checkpoint =
                    self.checkpoint_child(index, child, &parent_key, next_floor, owed.as_mut())?;
                if checkpoint.is_some() && progressed {
                    committed = checkpoint.map(|candidate| {
                        self.child_checkpoint_snapshot(index, candidate, owed.as_ref())
                    });
                }

                // Publish the first parent window before trying previously owed partitions. In a
                // long backfill the retry pass gets a chance even if later windows exhaust the run.
                if !retried_owed {
                    let requests_before = self.usage.requests();
                    self.read_due_partitions(child, index, owed.as_mut(), &mut collected)?;
                    retried_owed = true;
                    if self.usage.requests() != requests_before
                        && let Some(floor) = floor.as_ref()
                        && let Some(candidate) = self.checkpoint_child(
                            index,
                            child,
                            &parent_key,
                            floor.clone(),
                            owed.as_mut(),
                        )?
                        && progressed
                    {
                        committed =
                            Some(self.child_checkpoint_snapshot(index, candidate, owed.as_ref()));
                    }
                }
                Ok(false)
            })();
            match result {
                Ok(false) => {}
                Ok(true) => {
                    stopped = true;
                    break;
                }
                Err(error) if is_backfill_limit(&error) && committed.is_some() => {
                    let (candidate, report, cleanups) =
                        committed.ok_or(ExecutionError::Configuration)?;
                    self.async_cleanup_requests.truncate(cleanups);
                    self.stop_child_backfill(index, child, candidate, report)?;
                    return Ok(collected);
                }
                Err(error) => return Err(error),
            }
        }
        if stopped || more_windows {
            if !stopped && !progressed {
                return Err(ExecutionError::CheckpointNoProgress);
            }
            self.leave_windows(index);
        }
        // A run that stopped has no request to spend on the owed partitions' retry pass.
        if !stopped && !retried_owed {
            self.read_due_partitions(child, index, owed.as_mut(), &mut collected)?;
        }
        if owed.is_some() {
            self.finish_owed(index, child, owed, true)?;
        }
        Ok(collected)
    }

    fn checkpoint_child(
        &mut self,
        index: usize,
        child: &Stream,
        parent_key: &str,
        floor: Value,
        owed: Option<&mut crate::partition_retry::OwedLedger>,
    ) -> Result<Option<Value>> {
        let mut states = self
            .cursor_candidates
            .get(&index)
            .or_else(|| self.cursor_states.get(&index))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        states.insert(parent_key.to_owned(), floor);
        // The window is closed: whatever progress an earlier run kept of it is done with.
        states.remove(&self.window_state_key_of(index));
        self.cursor_candidates.insert(index, Value::Object(states));
        // Bound the partition state with both reserved entries protected.
        let stored = owed
            .map(crate::partition_retry::OwedLedger::snapshot)
            .transpose()?
            .flatten();
        self.set_owed(index, child, stored)?;
        let candidate = self.cursor_candidates[&index].clone();
        Ok(self
            .publish_checkpoint(index, candidate.clone())?
            .then_some(candidate))
    }

    fn child_checkpoint_snapshot(
        &self,
        index: usize,
        candidate: Value,
        owed: Option<&crate::partition_retry::OwedLedger>,
    ) -> (Value, super::ExecutionReport, usize) {
        let mut report = self.report.clone();
        if let Some(ledger) = owed
            && !ledger.report().is_empty()
        {
            report
                .partition_retries
                .insert(index, ledger.report().clone());
        }
        (candidate, report, self.async_cleanup_requests.len())
    }

    fn stop_child_backfill(
        &mut self,
        index: usize,
        child: &Stream,
        candidate: Value,
        published: super::ExecutionReport,
    ) -> Result<()> {
        // The quality checks do not judge the rows left out.
        self.sink.discard_uncommitted(index)?;
        self.cursor_candidates.insert(index, candidate);
        let mut published = self.report_as_committed(published);
        published.discard_checkpoint_tail = true;
        let retries = published.partition_retries.remove(&index);
        self.report = published;
        if let Some(retries) = retries {
            self.note_owed_report(index, child, retries);
        }
        self.leave_windows(index);
        Ok(())
    }

    /// `published`, the report as of a commit, for a run that ends there with windows left:
    /// what the run spent after the commit stays counted.
    pub(super) fn report_as_committed(
        &self,
        mut published: super::ExecutionReport,
    ) -> super::ExecutionReport {
        published.requests = self.report.requests;
        published.pages = self.report.pages;
        published.partitions = self.report.partitions;
        published.retries = self.report.retries;
        published.credentials_rested = self.report.credentials_rested;
        published.credentials_removed = self.report.credentials_removed.clone();
        published.response_bytes = self.report.response_bytes;
        published.windows_remaining = true;
        published
    }

    fn child_window_partitions(
        &mut self,
        window: &Window<'_>,
        child: &Stream,
        interval: Map<String, Value>,
        floor: Option<&Value>,
        owed: Option<&crate::partition_retry::OwedLedger>,
        progress: Option<&WindowProgress>,
    ) -> Result<(PartitionProduct, Option<Value>, WindowCarry)> {
        let cursor = window
            .stream
            .cursor
            .as_ref()
            .ok_or(ExecutionError::Configuration)?;
        let end = interval
            .get("end_time")
            .ok_or(ExecutionError::Configuration)?
            .clone();
        let upper = parse_cursor_datetime(cursor, &end)?;
        let mut intervals = VecDeque::from([(interval, 0)]);
        let mut rows = self.empty_rows();
        while let Some((mut interval, depth)) = intervals.pop_front() {
            if !matches!(
                self.read_window(window, &mut interval, depth, &mut intervals, &mut rows)?,
                WindowRead::Read { ignored: false, .. }
            ) {
                return Err(ExecutionError::Response);
            }
        }
        let Some(Partition::Parent {
            key, field, extras, ..
        }) = &child.partition
        else {
            return Err(ExecutionError::Configuration);
        };
        let paths = extras.first().map_or(&[][..], Vec::as_slice);
        let mut seen = BTreeSet::new();
        let mut values = Vec::new();
        let mut checkpoint = floor.cloned();
        let mut greatest = floor
            .map(|value| parse_cursor_datetime(cursor, value))
            .transpose()?;
        for row in rows.rows() {
            let value = row.get(&cursor.field).ok_or(ExecutionError::Response)?;
            let at = parse_cursor_datetime(cursor, value)?;
            // A response outside the window cannot prove that intermediate windows were read.
            if at > upper {
                return Err(ExecutionError::Response);
            }
            if greatest.is_none_or(|best| at > best) {
                greatest = Some(at);
                checkpoint = Some(value.clone());
            }
            let slice = parent_slice(row, key, paths)?;
            if seen.insert(slice.0.to_string()) {
                if let Some(ledger) = owed {
                    let partition = Map::from_iter([(field.clone(), slice.0.clone())]);
                    if ledger.was_read(&partition_state_key(&partition)?) {
                        continue;
                    }
                }
                values.push(slice);
            }
        }
        // An earlier run committed the first partitions of this window: skip them when this is the
        // same window and its first partitions are the ones that run committed. Anything else
        // (a parent row that came or went) reads the window in full again.
        let mut carry = WindowCarry::default();
        if let Some(progress) = progress.filter(|progress| progress.is_of(floor, &end))
            && progress.count <= values.len()
        {
            let mut digest = PrefixDigest::default();
            for slice in &values[..progress.count] {
                digest.push(&slice_partition_key(field, slice)?);
            }
            if digest.finish() == progress.digest {
                values.drain(..progress.count);
                carry = WindowCarry {
                    count: progress.count,
                    digest,
                };
            }
        }
        if window.stream.requests_interval_end() && greatest.is_none_or(|best| best < upper) {
            checkpoint = Some(end);
        }
        Ok((
            PartitionProduct::new(vec![RouterValues {
                field: field.clone(),
                values: RouterStorage::Materialized(values),
            }]),
            checkpoint,
            carry,
        ))
    }
}

pub(super) fn is_backfill_limit(error: &ExecutionError) -> bool {
    matches!(
        error.primary_error(),
        ExecutionError::Deadline
            | ExecutionError::Budget
            | ExecutionError::BudgetGroupWaitExceeded
            | ExecutionError::WaitExceedsBudget
            | ExecutionError::WaitExceedsMaximum
    )
}

impl execution::ExecutionPlan {
    /// The stream key of the selected stream at source index `index`, or empty.
    fn stream_key_at(&self, index: usize) -> &str {
        self.selected
            .iter()
            .position(|item| *item == index)
            .and_then(|position| self.selected_stream_keys.get(position))
            .map_or("", String::as_str)
    }

    /// Note how many values the normalization of the stream at `index` converted in this run.
    pub(super) fn note_coerced_values(&self, index: usize, count: usize) {
        crate::schema_drift::note_coerced(
            self.stream_key_at(index),
            u64::try_from(count).unwrap_or(u64::MAX),
        );
    }

    /// The decision of `schema_drift.undeclared` for one commit unit of the stream at `index`
    /// that carried `fields`: a report under `warn`, an error under `refuse` (it names the
    /// stream, the ordinal of the first record and the field, never a value), nothing under
    /// `ignore`.
    pub(super) fn settle_undeclared_unit(
        &self,
        index: usize,
        fields: &crate::schema_drift::UndeclaredFields,
    ) -> Result<()> {
        let policy = self.schema_drift_of(index).undeclared;
        if !crate::schema_drift::note_undeclared(self.stream_key_at(index), policy, fields) {
            return Ok(());
        }
        let (ordinal, field) = fields.first().unwrap_or((0, ""));
        Err(ExecutionError::Mapping(crate::mapping::MappingError::new(
            crate::schema_drift::CODE_UNDECLARED,
            index,
            ordinal,
            format!("/{}", crate::mapping::json_pointer_escape(field)),
        )))
    }
}
