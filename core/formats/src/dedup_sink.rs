//! The deduplicating GCS sink: a run's records are buffered, then merged with the
//! stream's committed view under the run's lease supervision and staged once.
use super::dedup_by_object::{self, RunRows, Winner, Winners};
use super::dedup_spill::{
    DedupSpill, PENDING_ROW_OVERHEAD, RowFile, SpillSession, SpillState, does_not_fit,
};
use super::retained::RetainedMeter;
use super::{
    BatchLimits, ConfiguredRecordSink, DEFAULT_BUFFER_LIMIT, MAX_BUFFER_LIMIT, StagedObject, dedup,
};
use clyote_core::dedup::CursorColumn;
use clyote_core::execution::retained_value_bytes;
use clyote_core::execution::{
    ByObjectStream, DeduplicationProgress, DestinationBufferMetrics, DestinationConfig,
    DestinationFormat, ExecutionError, ObjectPort, RecordSink, SinkCompletion,
};
use clyote_core::sources::failure::note_refused_line;
use serde_json::Value;
use std::{
    borrow::Cow,
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
    time::Duration,
};

#[derive(Clone)]
struct SharedDeduplicationProgress<'a>(Rc<RefCell<&'a mut dyn DeduplicationProgress>>);

impl DeduplicationProgress for SharedDeduplicationProgress<'_> {
    fn checkpoint(&mut self) -> Result<(), ExecutionError> {
        self.0.borrow_mut().checkpoint()
    }

    fn bound_write_timeout(&mut self, requested: Duration) -> Result<Duration, ExecutionError> {
        self.0.borrow_mut().bound_write_timeout(requested)
    }

    fn read_committed(
        &mut self,
        object: &clyote_core::commit::ObjectRef,
        max_bytes: usize,
    ) -> Result<Vec<u8>, ExecutionError> {
        self.0.borrow_mut().read_committed(object, max_bytes)
    }
}

struct SupervisedObjectPort<'a, O> {
    inner: O,
    progress: SharedDeduplicationProgress<'a>,
}

impl<O: ObjectPort> ObjectPort for SupervisedObjectPort<'_, O> {
    fn marker(
        &mut self,
        path: &str,
        op: clyote_core::raw_names::MarkerOp<'_>,
        timeout: Duration,
    ) -> Result<Option<Vec<u8>>, ExecutionError> {
        self.inner.marker(path, op, timeout)
    }

    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        let timeout = self.progress.bound_write_timeout(timeout)?;
        self.inner.put(path, data, timeout)
    }
}

/// The sink's own object port, lent for one repair window, so the window's writer does not take it.
struct BorrowedObjectPort<'a, O>(&'a mut O);

impl<O: ObjectPort> ObjectPort for BorrowedObjectPort<'_, O> {
    fn put(&mut self, path: &str, data: Vec<u8>, timeout: Duration) -> Result<u64, ExecutionError> {
        self.0.put(path, data, timeout)
    }

    fn file_sinks(&self) -> Option<std::sync::Arc<dyn clyote_core::execution::FileSinkProvider>> {
        self.0.file_sinks()
    }
}

const MAX_DEDUP_BUFFER_RECORDS: usize = 1_000_000;
const MAX_DEDUP_BUFFER_BYTES: usize = clyote_core::dedup::MAX_DEDUP_BYTES;

/// Buffers a run's mapped records, then merges each stream with its committed view and
/// stages the deduplicated result.
///
/// Everything it retains (records, decoded committed rows, winner entries) is charged as an
/// estimated heap size against the buffer limit, 64 MiB unless
/// [`ConfiguredRecordSink::with_buffer_limit`] says otherwise. The charge that would pass the
/// limit fails the run with a budget error and retains nothing more, so no record is dropped
/// silently and no partial result is staged. The limit bounds the deduplication structures;
/// the output writer applies the same limit to its own buffers, and the metrics report the
/// peak of both together.
///
/// Without a spill directory this is an explicitly bounded, in-memory mode: the run's records
/// and the committed view are held, at most [`MAX_DEDUP_BUFFER_BYTES`] of JSON each. With one
/// ([`ConfiguredRecordSink::with_dedup_spill`], which a run gives by default) the merge is an
/// external sort over local files: it keeps the same buffer limit, produces the same rows in the
/// same order, and holds no table, so the bytes of the rows are bounded by the spill directory's
/// own cap and not by what memory could hold.
pub struct DeduplicatingRecordSink<O: ObjectPort> {
    object_store: O,
    destination: DestinationConfig,
    pipeline_id: String,
    run_id: String,
    attempt_id: String,
    limits: BatchLimits,
    records: BTreeMap<usize, Vec<Value>>,
    record_count: usize,
    encoded_bytes: usize,
    retained: RetainedMeter,
    selected: Option<BTreeSet<usize>>,
    reservation: Option<clyote_core::execution::MemoryPermit>,
    /// Iceberg field IDs for the merged output, for `table: iceberg`. Boxed to keep the sink small.
    iceberg_field_ids: Option<Box<IcebergIds>>,
    /// The opt-in spill merge, when a spill directory is configured.
    spill: Option<Box<SpillState>>,
    /// Streams the core asked to merge incrementally. Empty merges every stream whole.
    incremental: BTreeSet<usize>,
    primary_keys: BTreeMap<usize, Vec<Vec<String>>>,
    ordinals: BTreeMap<usize, usize>,
    /// The repair windows this sink has merged, which keep the objects of each under a directory of
    /// their own.
    merged_windows: usize,
}

/// The Iceberg field IDs of the merged output: one table's, or each stream's own table's by source index.
#[derive(Clone)]
enum IcebergIds {
    Single(crate::iceberg::IcebergFieldIds),
    ByStream(BTreeMap<usize, crate::iceberg::IcebergFieldIds>),
}

impl<O: ObjectPort> DeduplicatingRecordSink<O> {
    /// Write Iceberg field IDs into the merged output.
    pub(crate) fn use_iceberg_field_ids(&mut self, ids: crate::iceberg::IcebergFieldIds) {
        self.iceberg_field_ids = Some(Box::new(IcebergIds::Single(ids)));
    }

    /// Write each stream's own Iceberg field IDs into its merged output.
    pub(crate) fn use_iceberg_field_ids_by_stream(
        &mut self,
        ids: BTreeMap<usize, crate::iceberg::IcebergFieldIds>,
    ) {
        self.iceberg_field_ids = Some(Box::new(IcebergIds::ByStream(ids)));
    }

    pub(crate) fn new(
        object_store: O,
        destination: &DestinationConfig,
        pipeline_id: String,
        run_id: String,
        attempt_id: String,
        limits: BatchLimits,
    ) -> Self {
        Self {
            object_store,
            destination: destination.clone(),
            pipeline_id,
            run_id,
            attempt_id,
            limits,
            records: BTreeMap::new(),
            record_count: 0,
            encoded_bytes: 0,
            retained: RetainedMeter::new(DEFAULT_BUFFER_LIMIT),
            selected: None,
            reservation: None,
            iceberg_field_ids: None,
            spill: None,
            incremental: BTreeSet::new(),
            primary_keys: BTreeMap::new(),
            ordinals: BTreeMap::new(),
            merged_windows: 0,
        }
    }

    pub(crate) fn set_primary_keys(&mut self, primary_keys: BTreeMap<usize, Vec<Vec<String>>>) {
        self.primary_keys = primary_keys;
    }

    /// Merge these streams incrementally: the committed objects that hold no changed key stay in the
    /// view by reference, and each other stream merges whole as before.
    pub(crate) fn set_incremental(&mut self, streams: &BTreeSet<usize>) {
        self.incremental = streams.clone();
    }

    /// Merge through spill files under `config` instead of in memory. The run's subdirectory is
    /// created now, so an unusable directory fails before any record is read.
    pub(crate) fn use_dedup_spill(&mut self, config: &DedupSpill) -> Result<(), ExecutionError> {
        if self.record_count > 0 || self.spill.is_some() {
            return Err(ExecutionError::Configuration);
        }
        let identity = format!("{}\n{}\n{}", self.pipeline_id, self.run_id, self.attempt_id);
        self.spill = Some(Box::new(SpillState::new(SpillSession::create(
            config, &identity,
        )?)));
        Ok(())
    }

    pub(crate) fn spills(&self) -> bool {
        self.spill.is_some()
    }

    /// The run's rows of `stream_index` this sink took.
    pub(crate) fn run_rows(&self, stream_index: usize) -> usize {
        self.ordinals.get(&stream_index).copied().unwrap_or(0)
    }

    /// Drop what was spilled of the committed view of `stream_index`, merged by object instead.
    /// `false` when the sink does not spill, or has lost rows of the run it could not write.
    pub(crate) fn discard_spilled_committed(&mut self, stream_index: usize) -> bool {
        self.spill
            .as_mut()
            .is_some_and(|spill| spill.discard_committed(stream_index))
    }

    /// Decode one committed object of `stream_index` to the spill files (spill mode only).
    pub(crate) fn spill_committed_object(
        &mut self,
        stream_index: usize,
        object: Vec<u8>,
        max_records: usize,
        max_bytes: usize,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<(), ExecutionError> {
        let spill = self.spill.as_mut().ok_or(ExecutionError::Unsupported)?;
        spill.spill_committed(
            self.destination.format,
            self.destination.schema_of(stream_index),
            stream_index,
            object,
            max_records,
            max_bytes,
            progress,
            &mut self.retained,
        )
    }

    pub(crate) fn set_buffer_limit(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        if self.record_count > 0 || bytes == 0 || bytes > MAX_BUFFER_LIMIT {
            return Err(ExecutionError::Configuration);
        }
        self.retained.set_limit(bytes);
        Ok(())
    }

    /// Change the remaining shared budget after the regular writer has admitted
    /// its own buffers. Existing deduplication records must still fit.
    pub(crate) fn set_working_limit(&mut self, bytes: usize) -> Result<(), ExecutionError> {
        if let Some(spill) = &mut self.spill
            && bytes < self.retained.used()
        {
            spill.flush_pending(&mut self.retained)?;
        }
        if bytes < self.retained.used() {
            return Err(ExecutionError::Budget);
        }
        self.retained.set_limit(bytes);
        Ok(())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.record_count == 0
    }

    pub(crate) fn set_selected(&mut self, selected: &BTreeSet<usize>) {
        self.selected = Some(selected.clone());
    }

    /// Transfer the buffered records to the one object port after the regular
    /// streams have staged, without cloning records or opening another client.
    pub(crate) fn with_object_store<P: ObjectPort>(
        self,
        object_store: P,
    ) -> DeduplicatingRecordSink<P> {
        DeduplicatingRecordSink {
            object_store,
            destination: self.destination,
            pipeline_id: self.pipeline_id,
            run_id: self.run_id,
            attempt_id: self.attempt_id,
            limits: self.limits,
            records: self.records,
            record_count: self.record_count,
            encoded_bytes: self.encoded_bytes,
            retained: self.retained,
            selected: self.selected,
            reservation: self.reservation,
            iceberg_field_ids: self.iceberg_field_ids,
            spill: self.spill,
            incremental: self.incremental,
            primary_keys: self.primary_keys,
            ordinals: self.ordinals,
            merged_windows: self.merged_windows,
        }
    }
}

impl<O: ObjectPort> RecordSink for DeduplicatingRecordSink<O> {
    fn file_sinks(&self) -> Option<std::sync::Arc<dyn clyote_core::execution::FileSinkProvider>> {
        self.object_store.file_sinks()
    }

    fn retain_destination_reservation(
        &mut self,
        permit: clyote_core::execution::MemoryPermit,
    ) -> Option<clyote_core::execution::MemoryPermit> {
        self.reservation.replace(permit)
    }
    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.retained.metrics()
    }

    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.buffer_page(stream_index, Cow::Borrowed(records))
    }

    fn owned_page(
        &mut self,
        stream_index: usize,
        records: Vec<Value>,
    ) -> Result<(), ExecutionError> {
        self.buffer_page(stream_index, Cow::Owned(records))
    }
}

impl<O: ObjectPort> DeduplicatingRecordSink<O> {
    pub(super) fn buffer_page(
        &mut self,
        stream_index: usize,
        records: Cow<'_, [Value]>,
    ) -> Result<(), ExecutionError> {
        if self
            .selected
            .as_ref()
            .is_some_and(|selected| !selected.contains(&stream_index))
        {
            return Err(ExecutionError::Configuration);
        }
        if let Some(paths) = self
            .primary_keys
            .get(&stream_index)
            .filter(|paths| !paths.is_empty())
        {
            let first = self.ordinals.get(&stream_index).copied().unwrap_or(0);
            for (offset, record) in records.iter().enumerate() {
                if let Some(path) = clyote_core::dedup::missing_primary_key_path(record, paths) {
                    return Err(ExecutionError::Mapping(
                        clyote_core::dedup::primary_key_missing_error(
                            stream_index,
                            first.saturating_add(offset),
                            path,
                        ),
                    ));
                }
            }
        }
        let count = records.len();
        match records {
            Cow::Borrowed(records) => {
                self.buffer_records(stream_index, records.iter().map(Cow::Borrowed))?;
            }
            Cow::Owned(records) => {
                self.buffer_records(stream_index, records.into_iter().map(Cow::Owned))?;
            }
        }
        let ordinal = self.ordinals.entry(stream_index).or_default();
        *ordinal = ordinal.saturating_add(count);
        Ok(())
    }

    fn buffer_records<'a>(
        &mut self,
        stream_index: usize,
        records: impl Iterator<Item = Cow<'a, Value>>,
    ) -> Result<(), ExecutionError> {
        for record in records {
            self.record_count = self.record_count.saturating_add(1);
            let json = serde_json::to_vec(record.as_ref()).map_err(|_| ExecutionError::Sink)?;
            self.encoded_bytes = self.encoded_bytes.saturating_add(json.len());
            // The byte ceiling is what an in-memory merge may hold. A spilling sink holds a
            // quarter of its buffer and writes the rest to its files, whose cap bounds them.
            if self.record_count > MAX_DEDUP_BUFFER_RECORDS
                || (self.spill.is_none() && self.encoded_bytes > MAX_DEDUP_BUFFER_BYTES)
            {
                return Err(ExecutionError::Budget);
            }
            let Some(spill) = &mut self.spill else {
                self.retained
                    .charge(retained_value_bytes(record.as_ref()))
                    .map_err(|error| match error {
                        ExecutionError::Budget => ExecutionError::DedupBufferExceeded,
                        other => other,
                    })?;
                self.records
                    .entry(stream_index)
                    .or_default()
                    .push(record.into_owned());
                continue;
            };
            // Spill mode holds the row's JSON, and writes the held rows to the stream files once
            // they would pass a quarter of the limit.
            let cost = json.len() + PENDING_ROW_OVERHEAD;
            let threshold = (self.retained.metrics().limit_bytes / 4).max(1);
            if spill.pending_bytes() > 0 && self.retained.used().saturating_add(cost) > threshold {
                spill.flush_pending(&mut self.retained)?;
            }
            self.retained.charge(cost)?;
            spill.hold(stream_index, json, cost);
        }
        Ok(())
    }

    pub(crate) fn finish(
        self,
        input: clyote_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<SinkCompletion, ExecutionError> {
        self.finish_counting(input, progress)
            .map(|(completion, _)| completion)
    }

    /// [`Self::finish`], and how many staged rows are the tables' and not the run's, in the views
    /// that can be merged by object.
    pub(crate) fn finish_counting(
        mut self,
        mut input: clyote_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<(SinkCompletion, u64), ExecutionError> {
        if input.max_records == 0
            || input.max_records > MAX_DEDUP_BUFFER_RECORDS
            || input.max_bytes == 0
            || (self.spill.is_none() && input.max_bytes > MAX_DEDUP_BUFFER_BYTES)
        {
            return Err(ExecutionError::Budget);
        }
        if self.spill.is_some() {
            return self.finish_spilled(input, progress);
        }
        let mut stream_indexes = self.records.keys().copied().collect::<BTreeSet<_>>();
        stream_indexes.extend(input.committed_objects.keys().copied());
        stream_indexes.extend(input.primary_keys.keys().copied());
        // One run record budget covers every stream's merged (deduplicated)
        // view, see `counted_rows`; each stream's pre-dedup input keeps the full per-stream cap.
        let format = self.destination.format;
        let iceberg_field_ids = self.iceberg_field_ids.clone();
        let progress = SharedDeduplicationProgress(Rc::new(RefCell::new(progress)));
        let writer = ConfiguredRecordSink::new_regular(
            SupervisedObjectPort {
                inner: self.object_store,
                progress: progress.clone(),
            },
            &self.destination,
            self.pipeline_id,
            self.run_id,
            self.attempt_id,
            self.limits,
        )?
        .with_buffer_limit(self.retained.metrics().limit_bytes)?;
        let mut writer = match iceberg_field_ids.map(|ids| *ids) {
            None => writer,
            Some(IcebergIds::Single(ids)) => writer.with_iceberg_field_ids(Some(ids))?,
            Some(IcebergIds::ByStream(ids)) => writer.with_iceberg_field_ids_by_stream(ids)?,
        };
        let chunk_limit = (self.retained.metrics().limit_bytes / 4).max(1);
        let mut remaining_records = input.max_records;
        let mut incremental = BTreeMap::new();
        let mut copied_rows = 0_u64;
        for stream_index in stream_indexes {
            let primary_key = input
                .primary_keys
                .get(&stream_index)
                .ok_or(ExecutionError::Configuration)?;
            let cursor = input.cursors.get(&stream_index);
            // Move this stream's inputs into the merge. Cloning either vector
            // doubles the largest buffers exactly while compaction is at peak.
            let committed = input
                .committed_objects
                .remove(&stream_index)
                .unwrap_or_default();
            let mut new_records = self.records.remove(&stream_index).unwrap_or_default();
            let by_object = input.by_object.remove(&stream_index);
            let run_rows = new_records.len();
            // The incremental merge keeps files. One written before `table: iceberg` cannot be
            // kept, so the whole table is written again.
            let keeps = self.incremental.contains(&stream_index)
                && match written_field_ids(
                    self.iceberg_field_ids.as_deref(),
                    stream_index,
                    self.destination.schema_of(stream_index),
                )? {
                    Some(field_ids) => all_hold_field_ids(&committed, &field_ids)?,
                    None => true,
                };
            let whole = if by_object.as_ref().is_none_or(|by| by.whole_first) {
                let before = self.retained.used();
                let held = new_records.len();
                match merge_whole(
                    format,
                    self.destination.schema_of(stream_index),
                    keeps,
                    &committed,
                    &mut new_records,
                    primary_key,
                    cursor,
                    input.max_records,
                    input.max_bytes,
                    &mut progress.clone(),
                    &mut self.retained,
                    by_object.is_some(),
                ) {
                    Ok(merged) => Some(merged),
                    // Nothing is staged and the run's rows are whole: merge by object.
                    Err(error)
                        if by_object.is_some()
                            && does_not_fit(&error)
                            && new_records.len() == held =>
                    {
                        let leaked = self.retained.used().saturating_sub(before);
                        self.retained.release(leaked);
                        None
                    }
                    Err(error) => return Err(in_stream(stream_index)(error)),
                }
            } else {
                None
            };
            drop(committed);
            if let Some(merged) = whole {
                let counted = counted_rows(merged.rows.len(), run_rows, by_object.is_some());
                remaining_records = remaining_records
                    .checked_sub(counted)
                    .ok_or(ExecutionError::Budget)?;
                copied_rows = copied_rows.saturating_add((merged.rows.len() - counted) as u64);
                if !merged.rows.is_empty() {
                    writer.page(stream_index, &merged.rows)?;
                    // The winners stay live while the writer fills its own buffers.
                    self.retained
                        .observe_extra(writer.destination_buffer_metrics().peak_buffered_bytes);
                }
                drop(merged.rows);
                self.retained.release(merged.retained_bytes);
                if let Some(replaced) = merged.replaced {
                    incremental.insert(stream_index, replaced);
                }
                continue;
            }
            let by = by_object.ok_or(ExecutionError::Configuration)?;
            let schema = self.destination.schema_of(stream_index);
            let mut rule = rule(format, schema, primary_key, cursor);
            rule.field_ids =
                written_field_ids(self.iceberg_field_ids.as_deref(), stream_index, schema)?;
            if !by.proven && (!new_records.is_empty() || by.schema_changed) {
                dedup_by_object::require_one_row_per_key(
                    &rule,
                    &by,
                    new_records.len(),
                    &mut self.retained,
                    &mut progress.clone(),
                )
                .map_err(in_stream(stream_index))?;
            }
            let winners = dedup::deduplicate_current(
                schema,
                new_records,
                primary_key,
                cursor,
                input.max_records,
                input.max_bytes,
                &mut progress.clone(),
                &mut self.retained,
            )
            .map_err(|error| of_the_run(&by, error))
            .map_err(in_stream(stream_index))?;
            let held = winners.retained_bytes;
            let winners = Winners::in_memory(&rule, winners.rows, &mut self.retained)
                .map_err(|error| of_the_run(&by, error))?;
            let mut chunk = Chunk::new(chunk_limit);
            let merged = dedup_by_object::merge(
                &rule,
                &by,
                winners,
                &mut self.retained,
                &mut progress.clone(),
                &mut |meter, row| chunk.push(&mut writer, stream_index, meter, row),
            )
            .map_err(in_stream(stream_index))?;
            chunk.flush(&mut writer, stream_index, &mut self.retained)?;
            self.retained
                .release(held.saturating_sub(merged.moved_bytes));
            remaining_records = remaining_records
                .checked_sub(merged.run_rows)
                .ok_or(ExecutionError::Budget)?;
            copied_rows = copied_rows.saturating_add(merged.copied_rows);
            incremental.insert(stream_index, merged.replaced);
        }
        let output = writer.finish()?;
        Ok((
            completion(&self.retained, output, incremental)?,
            copied_rows,
        ))
    }

    /// Merge the rows buffered for `stream_index` (one repair window) into the committed view
    /// `input` carries, by the same rule and the same merge as [`Self::finish`], and write the merged
    /// view as new objects. The sink keeps nothing of the stream afterwards, so the next window
    /// buffers again from empty. The merge is in memory: a view that does not fit the dedup buffer
    /// fails with a budget error, and nothing is staged.
    ///
    /// The objects of each window stage under a directory of their own, so two windows of one run
    /// never write the same name.
    pub(crate) fn merge_window(
        &mut self,
        stream_index: usize,
        mut input: clyote_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<Vec<StagedObject>, ExecutionError> {
        if self.spill.is_some()
            || input.max_records == 0
            || input.max_records > MAX_DEDUP_BUFFER_RECORDS
            || input.max_bytes == 0
            || input.max_bytes > MAX_DEDUP_BUFFER_BYTES
        {
            return Err(ExecutionError::Budget);
        }
        let primary_key = input
            .primary_keys
            .get(&stream_index)
            .ok_or(ExecutionError::Configuration)?;
        let committed = input
            .committed_objects
            .remove(&stream_index)
            .unwrap_or_default();
        let mut new_records = self.records.remove(&stream_index).unwrap_or_default();
        // The window's rows leave the buffer: the next window counts from what is left.
        self.record_count = self.record_count.saturating_sub(new_records.len());
        if self.records.values().all(Vec::is_empty) {
            self.encoded_bytes = 0;
        }
        if new_records.is_empty() {
            return Ok(Vec::new());
        }
        self.merged_windows += 1;
        let mut destination = self.destination.clone();
        let directory = clyote_core::execution::stream_dir(&destination.stream_dirs, stream_index);
        destination.stream_dirs.insert(
            stream_index,
            format!("{directory}/merge-{:05}", self.merged_windows),
        );
        let format = destination.format;
        let iceberg_field_ids = self.iceberg_field_ids.clone();
        let progress = SharedDeduplicationProgress(Rc::new(RefCell::new(progress)));
        let writer = ConfiguredRecordSink::new_regular(
            SupervisedObjectPort {
                inner: BorrowedObjectPort(&mut self.object_store),
                progress: progress.clone(),
            },
            &destination,
            self.pipeline_id.clone(),
            self.run_id.clone(),
            self.attempt_id.clone(),
            self.limits,
        )?
        .with_buffer_limit(self.retained.metrics().limit_bytes)?;
        let mut writer = match iceberg_field_ids.map(|ids| *ids) {
            None => writer,
            Some(IcebergIds::Single(ids)) => writer.with_iceberg_field_ids(Some(ids))?,
            Some(IcebergIds::ByStream(ids)) => writer.with_iceberg_field_ids_by_stream(ids)?,
        };
        let deduplicated = dedup::merge_output_records_with_progress(
            format,
            destination.schema_of(stream_index),
            &committed,
            &mut new_records,
            primary_key,
            input.cursors.get(&stream_index),
            input.max_records,
            input.max_bytes,
            &mut progress.clone(),
            &mut self.retained,
            false,
        )
        .map_err(in_stream(stream_index))?;
        drop(committed);
        if !deduplicated.rows.is_empty() {
            writer.page(stream_index, &deduplicated.rows)?;
            // The winners stay live while the writer fills its own buffers.
            self.retained
                .observe_extra(writer.destination_buffer_metrics().peak_buffered_bytes);
        }
        drop(deduplicated.rows);
        self.retained.release(deduplicated.retained_bytes);
        Ok(writer.finish()?.objects)
    }

    /// [`DeduplicatingRecordSink::finish`] through the spill files: the same streams, quotas and
    /// winners, written in the same key order, with the merge held to the sink's limit.
    fn finish_spilled(
        mut self,
        mut input: clyote_core::execution::DeduplicationInput,
        progress: &mut dyn DeduplicationProgress,
    ) -> Result<(SinkCompletion, u64), ExecutionError> {
        let mut spill = self.spill.take().ok_or(ExecutionError::Configuration)?;
        // A caller that read the committed view itself hands it over here; spill it in order.
        for (stream_index, objects) in std::mem::take(&mut input.committed_objects) {
            for object in objects {
                spill.spill_committed(
                    self.destination.format,
                    self.destination.schema_of(stream_index),
                    stream_index,
                    object,
                    input.max_records,
                    input.max_bytes,
                    progress,
                    &mut self.retained,
                )?;
            }
        }
        let mut stream_indexes = spill.stream_indexes();
        stream_indexes.extend(input.primary_keys.keys().copied());
        let iceberg_field_ids = self.iceberg_field_ids.clone();
        let progress = SharedDeduplicationProgress(Rc::new(RefCell::new(progress)));
        let writer = ConfiguredRecordSink::new_regular(
            SupervisedObjectPort {
                inner: self.object_store,
                progress: progress.clone(),
            },
            &self.destination,
            self.pipeline_id,
            self.run_id,
            self.attempt_id,
            self.limits,
        )?
        .with_buffer_limit(self.retained.metrics().limit_bytes)?;
        let mut writer = match iceberg_field_ids.map(|ids| *ids) {
            None => writer,
            Some(IcebergIds::Single(ids)) => writer.with_iceberg_field_ids(Some(ids))?,
            Some(IcebergIds::ByStream(ids)) => writer.with_iceberg_field_ids_by_stream(ids)?,
        };
        // Winners reach the writer in chunks of at most a quarter of the limit.
        let chunk_limit = (self.retained.metrics().limit_bytes / 4).max(1);
        let format = self.destination.format;
        let mut remaining_records = input.max_records;
        let mut incremental = BTreeMap::new();
        let mut copied_rows = 0_u64;
        for stream_index in stream_indexes {
            let primary_key = input
                .primary_keys
                .get(&stream_index)
                .ok_or(ExecutionError::Configuration)?;
            let cursor = input.cursors.get(&stream_index);
            let schema = self.destination.schema_of(stream_index);
            let mut rule = rule(format, schema, primary_key, cursor);
            rule.field_ids =
                written_field_ids(self.iceberg_field_ids.as_deref(), stream_index, schema)?;
            let by_object = input.by_object.remove(&stream_index);
            if by_object.as_ref().is_none_or(|by| by.whole_first) {
                let mut chunk = Chunk::new(chunk_limit);
                let fallback = by_object.is_some() && spill.has_committed(stream_index);
                let winners = spill.deduplicate_stream(
                    stream_index,
                    primary_key,
                    &rule.columns,
                    cursor,
                    input.max_records,
                    &mut self.retained,
                    &mut progress.clone(),
                    fallback,
                    &mut |meter, _, row| chunk.push(&mut writer, stream_index, meter, row),
                );
                match winners {
                    Ok(winners) => {
                        chunk.flush(&mut writer, stream_index, &mut self.retained)?;
                        let run_rows = self.ordinals.get(&stream_index).copied().unwrap_or(0);
                        let counted = counted_rows(winners, run_rows, by_object.is_some());
                        remaining_records = remaining_records
                            .checked_sub(counted)
                            .ok_or(ExecutionError::Budget)?;
                        copied_rows = copied_rows.saturating_add((winners - counted) as u64);
                        continue;
                    }
                    // Nothing is staged: merge by object, with the run's rows still on disk.
                    Err(error) if fallback && !chunk.paged && does_not_fit(&error) => {}
                    Err(error) => return Err(in_stream(stream_index)(error)),
                }
            }
            let by = by_object.ok_or(ExecutionError::Configuration)?;
            if !spill.discard_committed(stream_index) {
                return Err(ExecutionError::DedupSpillUnusable);
            }
            let run_rows = self.ordinals.get(&stream_index).copied().unwrap_or(0);
            if !by.proven && (run_rows > 0 || by.schema_changed) {
                dedup_by_object::require_one_row_per_key(
                    &rule,
                    &by,
                    run_rows,
                    &mut self.retained,
                    &mut progress.clone(),
                )
                .map_err(in_stream(stream_index))?;
            }
            // The winners go to a file of their own, to be read back by the index.
            let mut file = None::<RowFile>;
            let mut index = Vec::new();
            spill
                .deduplicate_stream(
                    stream_index,
                    primary_key,
                    &rule.columns,
                    cursor,
                    input.max_records,
                    &mut self.retained,
                    &mut progress.clone(),
                    false,
                    &mut |meter, session, row| {
                        if file.is_none() {
                            file = Some(RowFile::create(session)?);
                        }
                        let file = file.as_mut().ok_or(ExecutionError::Sink)?;
                        let json = serde_json::to_vec(&row).map_err(|_| ExecutionError::Sink)?;
                        let place = file.push(session, &json)?;
                        index.push(Winner::new(&rule, &row, place, meter)?);
                        Ok(())
                    },
                )
                .map_err(|error| of_the_run(&by, error))
                .map_err(in_stream(stream_index))?;
            let (rows, winners_file) = match file {
                Some(file) => {
                    let (rows, file) = file.into_placed()?;
                    (RunRows::Spilled(rows), Some(file))
                }
                None => (RunRows::Memory(Vec::new()), None),
            };
            let mut chunk = Chunk::new(chunk_limit);
            let merged = dedup_by_object::merge(
                &rule,
                &by,
                Winners::new(rows, index),
                &mut self.retained,
                &mut progress.clone(),
                &mut |meter, row| chunk.push(&mut writer, stream_index, meter, row),
            )
            .map_err(in_stream(stream_index))?;
            chunk.flush(&mut writer, stream_index, &mut self.retained)?;
            // The merge is over, so the next stream has this room of the spill directory.
            if let Some(file) = winners_file {
                spill.remove_file(file);
            }
            remaining_records = remaining_records
                .checked_sub(merged.run_rows)
                .ok_or(ExecutionError::Budget)?;
            copied_rows = copied_rows.saturating_add(merged.copied_rows);
            incremental.insert(stream_index, merged.replaced);
        }
        let output = writer.finish()?;
        // Remove the spill files before the result is handed on.
        drop(spill);
        Ok((
            completion(&self.retained, output, incremental)?,
            copied_rows,
        ))
    }
}

/// What a whole merge takes from the run's record budget. For a view that could also be merged
/// by object the rows are the table's, so only the run's count, as they do by object.
fn counted_rows(merged: usize, run_rows: usize, by_object: bool) -> usize {
    if by_object {
        merged.min(run_rows)
    } else {
        merged
    }
}

/// Rows on their way to the writer, held up to a quarter of the buffer.
struct Chunk {
    rows: Vec<Value>,
    bytes: usize,
    limit: usize,
    /// Whether the writer has been given rows.
    paged: bool,
}

impl Chunk {
    fn new(limit: usize) -> Self {
        Self {
            rows: Vec::new(),
            bytes: 0,
            limit,
            paged: false,
        }
    }

    fn push<O: ObjectPort>(
        &mut self,
        writer: &mut ConfiguredRecordSink<O>,
        stream_index: usize,
        meter: &mut RetainedMeter,
        row: Value,
    ) -> Result<(), ExecutionError> {
        let retained = retained_value_bytes(&row);
        if !self.rows.is_empty() && self.bytes.saturating_add(retained) > self.limit {
            self.flush(writer, stream_index, meter)?;
        }
        meter.charge(retained)?;
        self.bytes += retained;
        self.rows.push(row);
        Ok(())
    }

    fn flush<O: ObjectPort>(
        &mut self,
        writer: &mut ConfiguredRecordSink<O>,
        stream_index: usize,
        meter: &mut RetainedMeter,
    ) -> Result<(), ExecutionError> {
        if !self.rows.is_empty() {
            self.paged = true;
            writer.page(stream_index, &self.rows)?;
            // The chunk stays live while the writer fills its own buffers.
            meter.observe_extra(writer.destination_buffer_metrics().peak_buffered_bytes);
        }
        self.rows.clear();
        meter.release(std::mem::take(&mut self.bytes));
        Ok(())
    }
}

/// A stream merged whole in memory: the rows to stage and, for an incremental merge, the
/// committed objects they replace.
struct WholeMerge {
    rows: Vec<Value>,
    retained_bytes: usize,
    replaced: Option<Vec<usize>>,
}

/// The whole merge of one stream in memory. A refusal that reached none of `new_records` leaves
/// them there, and with `keeps_rows` so does one for room that came later.
#[allow(clippy::too_many_arguments)]
fn merge_whole(
    format: DestinationFormat,
    schema: &Value,
    incremental: bool,
    committed: &[Vec<u8>],
    new_records: &mut Vec<Value>,
    primary_key: &[Vec<String>],
    cursor: Option<&CursorColumn>,
    max_records: usize,
    max_bytes: usize,
    progress: &mut dyn DeduplicationProgress,
    meter: &mut RetainedMeter,
    keeps_rows: bool,
) -> Result<WholeMerge, ExecutionError> {
    if incremental {
        let before = meter.used();
        match dedup::merge_incremental_with_progress(
            format,
            schema,
            committed,
            new_records,
            primary_key,
            cursor,
            max_records,
            max_bytes,
            progress,
            meter,
            keeps_rows,
        )? {
            dedup::IncrementalOutcome::Merged(merged) => {
                return Ok(WholeMerge {
                    rows: merged.rows,
                    retained_bytes: merged.retained_bytes,
                    replaced: Some(merged.replaced),
                });
            }
            dedup::IncrementalOutcome::Whole(records) => {
                // The attempt charged the committed objects it decoded; they are merged again
                // below, so its charges go back first. The run's own rows stay charged.
                let leaked = meter.used().saturating_sub(before);
                meter.release(leaked);
                *new_records = records;
            }
        }
    }
    let deduplicated = dedup::merge_output_records_with_progress(
        format,
        schema,
        committed,
        new_records,
        primary_key,
        cursor,
        max_records,
        max_bytes,
        progress,
        meter,
        keeps_rows,
    )?;
    Ok(WholeMerge {
        rows: deduplicated.rows,
        retained_bytes: deduplicated.retained_bytes,
        replaced: None,
    })
}

/// How the merge by object reads, keys and ranks the rows of one stream.
fn rule<'a>(
    format: DestinationFormat,
    schema: &'a Value,
    primary_key: &'a [Vec<String>],
    cursor: Option<&'a CursorColumn>,
) -> dedup_by_object::Rule<'a> {
    dedup_by_object::Rule {
        format,
        schema,
        primary_key,
        columns: dedup::KeyColumns::of(schema),
        cursor,
        digest: dedup_by_object::key_digest,
        field_ids: None,
    }
}

/// Whether every committed file has the IDs a table gives its columns.
fn all_hold_field_ids(
    committed: &[Vec<u8>],
    field_ids: &BTreeMap<String, i64>,
) -> Result<bool, ExecutionError> {
    for bytes in committed {
        if !dedup_by_object::holds_field_ids(bytes, field_ids)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The field ID each column of a stream takes in the files this sink writes, `None` for a stream
/// that is written without IDs.
fn written_field_ids(
    ids: Option<&IcebergIds>,
    stream_index: usize,
    schema: &Value,
) -> Result<Option<BTreeMap<String, i64>>, ExecutionError> {
    let Some(mut ids) = (match ids {
        None => None,
        Some(IcebergIds::Single(ids)) => Some(ids.clone()),
        Some(IcebergIds::ByStream(ids)) => ids.get(&stream_index).cloned(),
    }) else {
        return Ok(None);
    };
    let columns = super::parquet_columns(schema)?.schema;
    Ok(Some(
        columns
            .fields()
            .iter()
            .map(|field| (field.name().clone(), ids.assign(field.name())))
            .collect(),
    ))
}

/// In a merge by object only the run's rows are held, so a refusal of room is about them.
fn of_the_run(stream: &ByObjectStream, error: ExecutionError) -> ExecutionError {
    if does_not_fit(&error) {
        note_refused_line(format!(
            "{}: {}: the rows of this run do not fit its limits. The rows the table already \
             holds do not count.",
            error.code(),
            stream.name,
        ));
    }
    error
}

/// A rank knows no stream, so the merge of one stream names it in a refusal.
fn in_stream(stream_index: usize) -> impl Fn(ExecutionError) -> ExecutionError {
    move |error| match error {
        ExecutionError::Mapping(error) => ExecutionError::Mapping(error.in_stream(stream_index)),
        other => other,
    }
}

/// The staged objects and the buffer metrics of a finished merge: the meter's peak, or the
/// writer's when that is higher.
fn completion(
    retained: &RetainedMeter,
    output: super::CompleteOutput,
    incremental: BTreeMap<usize, Vec<usize>>,
) -> Result<SinkCompletion, ExecutionError> {
    let mut buffer_metrics = retained.metrics();
    buffer_metrics.peak_buffered_bytes = buffer_metrics
        .peak_buffered_bytes
        .max(output.buffer_metrics.peak_buffered_bytes);
    buffer_metrics.buffered_bytes = retained.used();
    Ok(SinkCompletion {
        objects: output
            .objects
            .into_iter()
            .map(StagedObject::object_ref)
            .collect(),
        buffer_metrics,
        incremental,
    })
}
