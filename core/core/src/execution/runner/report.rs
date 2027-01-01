//! Run observations and bounded partition-state eviction reporting.
use crate::execution::{NulledValues, SchemaValidation, SourceSchemaObservation};
use std::collections::{BTreeMap, BTreeSet};

pub const PARTITION_STATE_EVICTION_WARNING: &str = "Partition cursor states exceeded the size bound and were evicted. These partitions may be read again from the start; append can contain duplicates. Use append_deduped with stable primary keys when repeated records must be collapsed.";

/// Records of one stream whose cursor value was dated after the cursor's ceiling (the earlier of
/// the window end and the run's clock): what `incremental.beyond` did with them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CursorBeyondCeiling {
    /// The closed name of what the stream does with such a record: `clamp`, `drop` or `fail`.
    pub action: &'static str,
    /// How many records were dated after the ceiling.
    pub records: usize,
    /// The ceiling.
    pub ceiling: chrono::DateTime<chrono::Utc>,
    /// The latest date any of those records carried.
    pub observed_max: chrono::DateTime<chrono::Utc>,
}

impl CursorBeyondCeiling {
    /// Add what another call saw for the same stream: the counts add, the ceiling is the latest
    /// one and the observed date the furthest.
    pub fn merge(&mut self, other: Self) {
        self.records = self.records.saturating_add(other.records);
        self.ceiling = self.ceiling.max(other.ceiling);
        self.observed_max = self.observed_max.max(other.observed_max);
    }
}

/// What the cursor values of one stream's records showed, when something is to be said of them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CursorValues {
    /// Records with no readable cursor value: missing, null, empty, or in a form
    /// `incremental.read_formats` does not name. They are written and do not move the cursor.
    pub unreadable: usize,
    /// Records whose value was read, the ones a client-side filter then removed included.
    pub readable: usize,
    /// Of the unreadable ones, those with a value in a form the cursor does not read.
    pub other_form: usize,
    /// A record's time is finer than `incremental.granularity`, the gap between two windows.
    pub finer_than_granularity: bool,
    /// A record's time is finer than the format the cursor is sent in, under `append`.
    pub finer_than_format: bool,
}

impl CursorValues {
    /// Add what another read saw of the same stream.
    pub fn merge(&mut self, other: Self) {
        self.unreadable = self.unreadable.saturating_add(other.unreadable);
        self.readable = self.readable.saturating_add(other.readable);
        self.other_form = self.other_form.saturating_add(other.other_form);
        self.finer_than_granularity |= other.finer_than_granularity;
        self.finer_than_format |= other.finer_than_format;
    }
}

/// Per-partition cursor entries one run evicted to keep the state within
/// [`crate::commit::MAX_CURSOR_STATE_BYTES`], by why each went.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct PartitionEvictions {
    /// Entries of partitions this run did not resolve (gone from the parent). Dropping one
    /// loses a cursor the stream may still need: the partition is read again from the start date.
    pub unresolved: usize,
    /// Entries of resolved partitions with the oldest cursor, dropped after the unresolved ones
    /// were not enough.
    pub oldest: usize,
    /// The size in bytes of the state that was kept, when anything was evicted; 0 otherwise.
    pub state_bytes: usize,
}

impl PartitionEvictions {
    /// Every entry evicted, whatever the reason.
    pub fn total(&self) -> usize {
        self.unresolved.saturating_add(self.oldest)
    }

    /// Add what another call evicted for the same stream. The size kept is the latest non-zero one.
    pub fn merge(&mut self, other: Self) {
        self.unresolved = self.unresolved.saturating_add(other.unresolved);
        self.oldest = self.oldest.saturating_add(other.oldest);
        if other.total() > 0 {
            self.state_bytes = other.state_bytes;
        }
    }
}

/// The first and last day of the date windows a sample read.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct DatesRead {
    pub from: String,
    pub to: String,
}

/// What one run of a repair did: the windows it committed and the rows it counted, which are the
/// run's own share of the entry's totals.
#[derive(Clone, Default, Debug, PartialEq, Eq, serde::Serialize)]
pub struct RepairRunReport {
    /// The repair's ID in the commit pointer.
    pub repair_id: String,
    /// The run's ID.
    pub run_id: String,
    /// Windows this run read to their end, committed or carried to the run's last commit.
    pub windows: u64,
    pub counts: crate::commit::RepairCounts,
    /// Every window that ends at or before this instant is committed. `None` until the first
    /// window is.
    pub done_through: Option<chrono::DateTime<chrono::Utc>>,
    /// Why the run ended before the end of the range, when it did and did not fail.
    pub stopped: Option<RepairStop>,
}

/// Why a repair run ended without reading every window of its range and without failing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RepairStop {
    /// The run's window limit (`--max-partitions`) was reached.
    WindowLimit,
    /// The run's deadline (`--deadline-seconds`) was reached between two windows.
    Deadline,
    /// A live run asked for the pipeline.
    Yield,
}

#[derive(Clone, Default, Debug, serde::Serialize)]
pub struct ExecutionReport {
    pub requests: usize,
    pub pages: usize,
    pub records: usize,
    pub response_bytes: usize,
    /// Peak retained Avro/Parquet buffer estimate, including consuming completion.
    pub destination_buffer_peak_bytes: usize,
    pub partitions: usize,
    pub retries: usize,
    /// Times a credential of a token pool was rate limited and rested until its reset.
    #[serde(skip_serializing_if = "is_zero")]
    pub credentials_rested: usize,
    /// The config keys of the token pool credentials an authentication failure took out of the
    /// run. A key, never a value.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub credentials_removed: Vec<String>,
    /// Number of per-partition cursor entries evicted to respect the state bound.
    pub partition_states_evicted: usize,
    /// Safe source indexes only; raw partition identifiers are never reported.
    pub partition_states_evicted_by_stream: BTreeMap<usize, usize>,
    /// The same evictions by reason, for the event and the counter; not part of the report's
    /// serialized form.
    #[serde(skip)]
    pub partition_evictions_by_stream: BTreeMap<usize, PartitionEvictions>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_state_warning: Option<&'static str>,
    /// What each stream's records dated after the cursor's ceiling met, by source index; for the
    /// event and the counter, not part of the report's serialized form.
    #[serde(skip)]
    pub cursor_beyond_by_stream: BTreeMap<usize, CursorBeyondCeiling>,
    /// What each stream's cursor values showed, by source index; for the warnings of the run,
    /// not part of the report's serialized form.
    #[serde(skip)]
    pub cursor_values_by_stream: BTreeMap<usize, CursorValues>,
    /// Responses a `response_filter` of `IGNORE` dropped at the first page of a read (a partition
    /// or a window skipped with no record), all streams together. A response ignored after
    /// pagination started fails the read and is not counted here (see
    /// [`crate::execution::RecordSink::response_ignored`]).
    #[serde(skip_serializing_if = "is_zero")]
    pub ignored_responses: usize,
    /// The same responses by source index, then by the class of their status (`4xx`), for the
    /// event and the counter. Safe source indexes only; no partition key or value is kept.
    #[serde(skip)]
    pub ignored_responses_by_stream: BTreeMap<usize, BTreeMap<&'static str, usize>>,
    /// The status of the response the last `IGNORE` rule dropped, until the read takes it. `None`
    /// when that response is one the run counts elsewhere (a `304` to a conditional request).
    #[serde(skip)]
    pub(crate) last_ignored_status: Option<u16>,
    /// Streams whose read ended although their response said there is more, by source index, with
    /// what said so and how the read ended.
    #[serde(skip)]
    pub(crate) more_pages_by_stream: BTreeMap<usize, (String, crate::more_pages::Ended)>,
    pub incomplete_sampling: bool,
    /// The streams of a sample whose source had more to give, by source index. Not part of the
    /// report's serialized form.
    #[serde(skip)]
    pub incomplete_streams: BTreeSet<usize>,
    /// The parent streams of a sample that were not read to their end to find partitions: no
    /// child of one is complete.
    #[serde(skip)]
    pub(crate) cut_parents: BTreeSet<usize>,
    /// The streams a sample read pages of, by source index; the parents read to find partitions
    /// are not among them. The result of `sample` names them: the HTTP runner fills this, and
    /// the command adds the streams of any other source that handed it a page.
    #[serde(skip)]
    pub sampled_streams: BTreeSet<usize>,
    /// The dates a sample read of each stream it reads in date windows, by source index.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub dates_read: BTreeMap<usize, DatesRead>,
    /// A checkpointed stream read the windows its run could hold and left the rest for the
    /// next run, which continues from this run's cursor.
    pub windows_remaining: bool,
    /// The streams that stopped opening request windows at the run's soft stop
    /// (`limits.soft_stop`), by source index, with the windows each left for the next run. Not
    /// part of the report's serialized form: `windows_remaining` says the same to a reader.
    #[serde(skip)]
    pub(crate) soft_stops: BTreeMap<usize, usize>,
    /// The streams behind [`Self::windows_remaining`], by source index.
    #[serde(skip)]
    pub(crate) streams_left: BTreeSet<usize>,
    /// The streams whose table a database source read to its end, by source index.
    #[serde(skip)]
    pub(crate) streams_ended: BTreeSet<usize>,
    /// What a repair run did. Absent for every other run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub repair: Option<RepairRunReport>,
    /// The object sink still holds part of a window that stopped at a run limit.
    #[serde(skip)]
    pub(crate) discard_checkpoint_tail: bool,
    pub checked_streams: usize,
    pub schemas_validated: usize,
    /// Safe source indexes; source values are never included.
    pub source_schema_observations: BTreeMap<usize, SourceSchemaObservation>,
    /// The values the mapper wrote as null, by source index: counters and declared field names
    /// only. Not persisted; see [`Self::schema_validations`].
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub nulled_values: BTreeMap<usize, NulledValues>,
    /// How many values the stream's normalization (`schema_normalization: default`) converted to
    /// the declared type, by source index. A count, never a value.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub coerced_values: BTreeMap<usize, usize>,
    /// The fields the records of the commit unit each stream is reading carried that its schema
    /// does not declare, by source index. Names only; taken when the unit ends. Never serialized.
    #[serde(skip)]
    pub(crate) undeclared_fields: BTreeMap<usize, crate::schema_drift::UndeclaredFields>,
    /// Async provider jobs deleted after successful read extraction or
    /// destination publication.
    pub async_jobs_deleted: usize,
    /// Best-effort async provider cleanup failures after the owning operation.
    pub async_job_delete_failures: usize,
    /// Runtime branch chosen for each selected StateSwitchStream.
    pub state_delegations: BTreeMap<usize, String>,
    /// What each stream's files did, by source index: files by status and the bytes stored.
    /// Absent unless a stream landed files.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub files: BTreeMap<usize, crate::execution::FileStreamReport>,
    /// What each stream's `partition_retry` did, by source index. Counts only.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub partition_retries: BTreeMap<usize, crate::partition_retry::PartitionRetryReport>,
    /// What the partition being read gave so far, for `partition_retry`. Never serialized.
    #[serde(skip)]
    pub(crate) partition_watch: Option<crate::partition_retry::PartitionWatch>,
    /// The streams whose read ended on a `304 Not Modified`, by name: the source had nothing new
    /// since the last commit, and the run read no record of them.
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    pub not_modified: BTreeSet<String>,
    /// The validators of the `200` response each conditional stream read, by source index. The
    /// commit stores them with the stream's cursor. Never serialized.
    #[serde(skip)]
    pub(crate) http_validators: BTreeMap<usize, crate::commit::HttpValidators>,
    /// What the run's shared memory budget saw: estimated retained bytes, never RSS. Serialized
    /// as `memory_estimate` so a reader cannot take it for the process or cgroup figure, which
    /// have their own names (`process_peak_rss_kib`, the cgroup's `memory.peak`).
    #[serde(rename = "memory_estimate")]
    pub memory: crate::execution::MemoryMetrics,
}

fn is_zero(count: &usize) -> bool {
    *count == 0
}

/// The class of an HTTP status as a closed label: `1xx` to `5xx`, or `other` for a code outside
/// that range. The label of the event and the counter of an ignored response.
pub(in crate::execution) fn status_class(status: u16) -> &'static str {
    match status {
        100..=199 => "1xx",
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        500..=599 => "5xx",
        _ => "other",
    }
}

impl ExecutionReport {
    /// Note that the stream at source index `stream` ends with work left for the next run.
    pub(crate) fn leave_stream(&mut self, stream: usize) {
        self.windows_remaining = true;
        self.streams_left.insert(stream);
    }

    /// Whether the stream at source index `stream` ended with work left for the next run.
    #[must_use]
    pub fn stream_left(&self, stream: usize) -> bool {
        self.streams_left.contains(&stream) || self.soft_stops.contains_key(&stream)
    }

    /// Whether the run read the table of the stream at source index `stream` to its end.
    #[must_use]
    pub fn stream_ended(&self, stream: usize) -> bool {
        self.streams_ended.contains(&stream)
    }

    /// The streams of `selected` whose table the run read to its end, by stream key, when it left
    /// work in another: what a destination stores as
    /// [`ended_streams`](crate::commit::RunManifest::ended_streams).
    #[must_use]
    pub fn ended_streams(
        &self,
        selected: &[crate::sources::SelectedStreamDescriptor],
    ) -> Vec<String> {
        if !self.windows_remaining {
            return Vec::new();
        }
        selected
            .iter()
            .filter(|stream| self.stream_ended(stream.source_index))
            .map(|stream| stream.stream_key.clone())
            .collect()
    }

    /// Note that a sample left rows of the stream at source index `stream` unread.
    pub fn note_incomplete_sample(&mut self, stream: usize) {
        self.incomplete_sampling = true;
        self.incomplete_streams.insert(stream);
    }

    /// Note that a sample read the parent stream `stream` to find partitions and left some of
    /// its rows unread.
    pub(in crate::execution) fn note_cut_parent(&mut self, stream: usize) {
        self.incomplete_sampling = true;
        self.cut_parents.insert(stream);
    }

    /// Widen the dates read of `stream` to hold `from` and `to`.
    pub(in crate::execution) fn note_dates_read(
        &mut self,
        stream: usize,
        from: String,
        to: String,
    ) {
        let dates = self.dates_read.entry(stream).or_insert_with(|| DatesRead {
            from: from.clone(),
            to: to.clone(),
        });
        if from < dates.from {
            dates.from = from;
        }
        if to > dates.to {
            dates.to = to;
        }
    }

    /// Add what one worker's report holds to the run's report: the one merge of a worker that
    /// read a whole stream, a window or a partition. The worker is taken apart field by field, so
    /// a new field does not compile until someone decides how it is merged.
    pub(in crate::execution) fn merge_worker(&mut self, worker: Self) {
        let Self {
            requests,
            pages,
            records,
            response_bytes,
            // The destination fills it for the run; a worker writes to a buffer.
            destination_buffer_peak_bytes: _,
            partitions,
            retries,
            credentials_rested,
            credentials_removed,
            // The three below are recomputed from the evictions by stream.
            partition_states_evicted: _,
            partition_states_evicted_by_stream: _,
            partition_evictions_by_stream,
            partition_state_warning: _,
            cursor_beyond_by_stream,
            cursor_values_by_stream,
            ignored_responses,
            ignored_responses_by_stream,
            // Read and cleared by the worker's own read of the response.
            last_ignored_status: _,
            more_pages_by_stream,
            incomplete_sampling,
            incomplete_streams,
            cut_parents,
            sampled_streams,
            dates_read,
            // A worker takes no checkpoints: only its sample sets this.
            windows_remaining,
            soft_stops,
            streams_left,
            streams_ended,
            // A repair reads its windows in turn, on the run itself.
            repair: _,
            // Set only by a checkpointed child stream, which no worker reads.
            discard_checkpoint_tail: _,
            checked_streams,
            schemas_validated,
            source_schema_observations,
            nulled_values,
            coerced_values,
            undeclared_fields,
            // Counted after the commit, by the run.
            async_jobs_deleted: _,
            async_job_delete_failures: _,
            // Set by the run before any worker starts.
            state_delegations: _,
            files,
            // A stream that retries partitions is never read by workers.
            partition_retries: _,
            partition_watch: _,
            not_modified,
            http_validators,
            // The memory budget is shared; the run reads it once at its end.
            memory: _,
        } = worker;
        self.requests += requests;
        self.pages += pages;
        self.records += records;
        self.response_bytes += response_bytes;
        self.partitions += partitions;
        self.retries += retries;
        self.credentials_rested += credentials_rested;
        for label in credentials_removed {
            if !self.credentials_removed.contains(&label) {
                self.credentials_removed.push(label);
            }
        }
        for (stream, evictions) in partition_evictions_by_stream {
            self.record_partition_evictions(stream, evictions);
        }
        for (stream, beyond) in cursor_beyond_by_stream {
            self.record_cursor_beyond(stream, beyond);
        }
        for (stream, values) in cursor_values_by_stream {
            self.cursor_values_by_stream
                .entry(stream)
                .or_default()
                .merge(values);
        }
        self.ignored_responses = self.ignored_responses.saturating_add(ignored_responses);
        for (stream, classes) in ignored_responses_by_stream {
            let mine = self.ignored_responses_by_stream.entry(stream).or_default();
            for (class, count) in classes {
                let total = mine.entry(class).or_default();
                *total = total.saturating_add(count);
            }
        }
        for (stream, evidence) in more_pages_by_stream {
            self.more_pages_by_stream.entry(stream).or_insert(evidence);
        }
        self.incomplete_sampling |= incomplete_sampling;
        self.incomplete_streams.extend(incomplete_streams);
        self.cut_parents.extend(cut_parents);
        self.sampled_streams.extend(sampled_streams);
        for (stream, dates) in dates_read {
            self.note_dates_read(stream, dates.from, dates.to);
        }
        self.windows_remaining |= windows_remaining;
        self.streams_left.extend(streams_left);
        self.streams_ended.extend(streams_ended);
        for (stream, windows_left) in soft_stops {
            self.soft_stops.insert(stream, windows_left);
            self.windows_remaining = true;
        }
        self.checked_streams += checked_streams;
        self.schemas_validated += schemas_validated;
        for (stream, observation) in source_schema_observations {
            self.source_schema_observations
                .entry(stream)
                .or_default()
                .merge(observation);
        }
        self.merge_nulled_values(&nulled_values);
        for (stream, count) in coerced_values {
            let total = self.coerced_values.entry(stream).or_default();
            *total = total.saturating_add(count);
        }
        for (stream, fields) in undeclared_fields {
            self.undeclared_fields
                .entry(stream)
                .or_default()
                .merge(fields);
        }
        for (stream, stored) in &files {
            self.files.entry(*stream).or_default().merge(stored);
        }
        self.not_modified.extend(not_modified);
        self.http_validators.extend(http_validators);
    }

    /// Count one response an `IGNORE` rule dropped at the first page of a read of `stream`. The
    /// class is that of [`status_class`].
    pub(in crate::execution) fn record_ignored_response(
        &mut self,
        stream: usize,
        class: &'static str,
    ) {
        self.ignored_responses = self.ignored_responses.saturating_add(1);
        let total = self
            .ignored_responses_by_stream
            .entry(stream)
            .or_default()
            .entry(class)
            .or_default();
        *total = total.saturating_add(1);
    }

    pub(in crate::execution) fn record_cursor_beyond(
        &mut self,
        stream: usize,
        beyond: CursorBeyondCeiling,
    ) {
        if beyond.records == 0 {
            return;
        }
        match self.cursor_beyond_by_stream.entry(stream) {
            std::collections::btree_map::Entry::Occupied(mut seen) => seen.get_mut().merge(beyond),
            std::collections::btree_map::Entry::Vacant(slot) => {
                slot.insert(beyond);
            }
        }
    }

    pub(in crate::execution) fn merge_nulled_values(
        &mut self,
        nulled: &BTreeMap<usize, NulledValues>,
    ) {
        for (stream, values) in nulled {
            self.nulled_values.entry(*stream).or_default().merge(values);
        }
    }

    /// What the run validated of each stream so far: its source observation and the values the
    /// mapper wrote as null.
    #[must_use]
    pub fn schema_validations(&self) -> BTreeMap<usize, SchemaValidation> {
        self.source_schema_observations
            .keys()
            .chain(self.nulled_values.keys())
            .map(|stream| {
                (
                    *stream,
                    SchemaValidation::of(
                        self.source_schema_observations.get(stream).copied(),
                        self.nulled_values.get(stream),
                    ),
                )
            })
            .collect()
    }

    pub(in crate::execution) fn record_partition_evictions(
        &mut self,
        stream: usize,
        evictions: PartitionEvictions,
    ) {
        let count = evictions.total();
        if count == 0 {
            return;
        }
        self.partition_states_evicted = self.partition_states_evicted.saturating_add(count);
        self.partition_state_warning = Some(PARTITION_STATE_EVICTION_WARNING);
        let total = self
            .partition_states_evicted_by_stream
            .entry(stream)
            .or_default();
        *total = total.saturating_add(count);
        self.partition_evictions_by_stream
            .entry(stream)
            .or_default()
            .merge(evictions);
    }
}
