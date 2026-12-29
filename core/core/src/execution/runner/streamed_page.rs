//! Reading one page without holding it: the response body is decoded as it arrives and its
//! records leave in batches of a fixed size, so memory follows the batch, not the page.
//!
//! A page qualifies only when nothing that judges it needs the whole response, and its records
//! can be read without it:
//!
//! * its decoder reads records incrementally and its extractor yields the decoded items; or
//! * its body is one ordinary JSON document and its extractor is a static path (no wildcard,
//!   no combination), so the records are what the path addresses and the rest of the document
//!   is only validated (see `strict_json::select`);
//! * and no retry rule, record template, filter, transformation or pipeline mapping reads the
//!   response document, the last record or the page size, and the transport reads lazily;
//! * and the paginator reads no part of the response, or only object keys of it that the
//!   selection does not address (see `paginator_allows_streaming`). Those keys are captured as
//!   the body is read, into the sparse document the paginator is evaluated over.
//!
//! Every other page keeps the buffered path (the response decoded whole, under a budget that
//! refuses it as soon as its tree outgrows it). A response-dependent expression that reads an
//! index, the whole document or a path the records come from therefore buffers; the records are
//! not projected out of the document because those reads cannot be bounded to fixed keys.
//!
//! A body that fits the plan's body prefetch (`ExecutionPlan::set_body_prefetch_bytes`) and the memory budget is read whole before the first record
//! is decoded, so a slow consumer (a file landing, a slow destination write) never leaves the
//! connection idle mid-body: a server that drops an idle connection would otherwise fail a page
//! that was already partly delivered, which requires replaying the delivered prefix. A transport failure
//! while the body is read ahead happens before any delivery and is retried as a request that got
//! no answer. A larger body, or one the budget cannot hold, is still decoded as it arrives.
//!
//! Records of a page reach the sink before the page ends. That is the same contract a window
//! has always had (its pages are staged before its checkpoint): nothing is published for a
//! page that does not complete, because a failed page fails the run and a checkpoint is cut
//! only after the whole window was read. On a transport retry, the replacement response must
//! match the prefix already delivered before any more records can reach the sink.
use super::super as execution;
use super::Runner;
use super::read_window::{Batch, Judge, PageEnd, PageView, Window, column_schema};
use super::reset::SplitCursor;
use super::stream::StreamedResponse;
use crate::digest::BodyDigest;
use crate::expression::Context;
use execution::decode::{Buffered, STREAM_BUFFER_BYTES, StreamLimits};
use execution::limits::retained_value_bytes;
use execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, MemoryPermit, RecordSink, Result,
};
use serde_json::{Map, Value};
use std::{cell::Cell, io::Read, time::Duration};

const CONTROL_POLL: Duration = Duration::from_millis(10);
/// The size of one read while the body is read ahead.
const PREFETCH_CHUNK: usize = 64 * 1024;

/// Read up to `cap` bytes of `body` into memory, stopping early at its end. A read that fails
/// leaves the failure to the body's meter (`transport_failed`, `over_limit` or `cancelled`),
/// which the caller maps as it does for a failure while decoding.
fn read_ahead(body: &mut impl Read, cap: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    let mut chunk = vec![0u8; PREFETCH_CHUNK.min(cap.max(1))];
    while bytes.len() < cap {
        let wanted = chunk.len().min(cap - bytes.len());
        match body.read(&mut chunk[..wanted]) {
            Ok(0) => break,
            Ok(read) => bytes.extend_from_slice(&chunk[..read]),
            Err(_) => return Err(ExecutionError::Response),
        }
    }
    Ok(bytes)
}

/// The prefix covered by successful sink deliveries. The pending batch and its cursor
/// changes can be discarded after a transport failure.
#[derive(Default)]
pub(super) struct PageReplay {
    pub(super) records: usize,
    pub(super) transport_failed: bool,
    hash: BodyDigest,
    split: SplitCursor,
    record_limit: usize,
    cursor: Option<Value>,
    page_records: usize,
    headers: Option<Value>,
}

impl PageReplay {
    pub(super) fn new(record_limit: usize) -> Self {
        Self {
            record_limit,
            ..Self::default()
        }
    }
}

/// What a streamed page left behind for the code that decides whether another follows.
pub(super) struct StreamedPage {
    /// What the record selector yielded (kept records and those a split reset dropped).
    pub(super) page_records: usize,
    /// The extractor's last record, kept only when the paginator or a data feed reads it.
    pub(super) last_record: Value,
    /// How many records the extractor yielded, as count-based paginators see the page.
    pub(super) response_record_count: usize,
    /// How many items the page held before an expander fanned them out, as count-based
    /// paginators measure it.
    pub(super) response_item_count: usize,
    pub(super) headers: std::collections::BTreeMap<String, String>,
    /// The response keys the paginator reads, as captured while the body was read: a sparse
    /// document (see `ProbeSink`). `Null` when the paginator reads no response key.
    pub(super) response_probe: Value,
}

/// Whether the stream's paginator lets its page be read as it arrives. A paginator that reads no
/// part of `response` does. One that reads only object keys of it does when the decoder selects
/// the records out of the document and the selection is disjoint from those keys: the keys are
/// then captured beside the records, never out of them. Any other read (an index, the whole
/// document, a template the keys cannot be read from) needs the whole response.
fn paginator_allows_streaming(stream: &execution::plan::Stream) -> bool {
    let Some(pagination) = stream.pagination.as_ref() else {
        return true;
    };
    let Some(probes) = pagination.response_probe_paths() else {
        return false;
    };
    probes.is_empty()
        || (stream.decoder.selects()
            && stream
                .extraction
                .selection()
                .is_some_and(|selection| probes.disjoint_from(selection)))
}

/// What the body reader saw, so a decode failure can be told from a transport one.
#[derive(Default)]
struct BodyMeter {
    read: Cell<usize>,
    transport_failed: Cell<bool>,
    over_limit: Cell<bool>,
    cancelled: Cell<bool>,
}

/// The response body, counted against its grant, stopped when the run is cancelled.
struct MeteredBody<'a> {
    inner: Box<dyn Read + Send>,
    meter: &'a BodyMeter,
    max_bytes: usize,
    cancellation: Option<&'a dyn CancellationPort>,
}

impl Read for MeteredBody<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self
            .cancellation
            .is_some_and(CancellationPort::is_cancelled)
        {
            self.meter.cancelled.set(true);
            return Err(std::io::Error::other("run cancelled"));
        }
        let read = self.inner.read(buf).inspect_err(|_| {
            self.meter.transport_failed.set(true);
        })?;
        let total = self.meter.read.get().saturating_add(read);
        self.meter.read.set(total);
        if total > self.max_bytes {
            self.meter.over_limit.set(true);
            return Err(std::io::Error::other("response exceeds its limit"));
        }
        Ok(read)
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether this window's pages can be read incrementally (see the module notes).
    pub(super) fn streams_pages(&self, window: &Window<'_>) -> bool {
        let Window { stream, .. } = *window;
        self.http.streams_bodies()
            && stream
                .cursor
                .as_ref()
                .is_none_or(|cursor| cursor.kind != super::super::cursor::CursorKind::SyncToken)
            && ((stream.decoder.incremental() && stream.extraction.reads_items())
                || (stream.decoder.selects() && stream.extraction.selection().is_some()))
            && stream.async_retriever.is_none()
            && !stream.json_rpc
            && stream
                .property_chunks()
                .is_none_or(|(chunks, _)| chunks.len() <= 1)
            && stream.rules.iter().all(|rule| !rule.reads_body())
            && stream
                .record_filter
                .as_ref()
                .is_none_or(|filter| !filter.may_read_whole_page())
            && stream
                .transformations
                .iter()
                .all(|transformation| !transformation.reads_whole_page())
            && paginator_allows_streaming(stream)
    }

    /// Get the memory one page's working set needs, holding nothing else yet.
    ///
    /// * A worker of an ordered pool waits for room and leaves some for the worker the delivery
    ///   is blocked on, which is admitted at once (see the memory module notes).
    /// * A run on a budget shared with other runs waits for them to release memory.
    /// * A run on its own budget has nobody to wait for: if the page does not fit next to what
    ///   the run already holds (destination buffers, derived partitions), it fails.
    ///
    /// Run control is polled between waits.
    fn admit_page(&mut self, bytes: usize) -> Result<MemoryPermit> {
        let memory = std::sync::Arc::clone(self.usage.memory());
        if self.parallel_worker {
            let leave = self.plan.resources.head_reserve();
            if !memory.can_ever_fit(bytes, leave) {
                memory.note_rejection();
                return Err(ExecutionError::Budget);
            }
            loop {
                self.before_effect()?;
                self.remaining()?;
                if self.sink.delivery_head() {
                    return memory.acquire_forced(bytes);
                }
                if let Some(permit) = memory.try_acquire_leaving(bytes, leave) {
                    return Ok(permit);
                }
                memory.pause(CONTROL_POLL);
            }
        }
        if self.plan.shared_memory.is_none() {
            return memory.reserve_or_fail(bytes);
        }
        if !memory.can_ever_fit(bytes, 0) {
            memory.note_rejection();
            return Err(ExecutionError::Budget);
        }
        loop {
            self.before_effect()?;
            self.remaining()?;
            if let Some(permit) = memory.try_acquire(bytes) {
                return Ok(permit);
            }
            memory.pause(CONTROL_POLL);
        }
    }

    /// Read the body of an accepted response page by page of records: decode it as it
    /// arrives, judge each record, and hand the records on in batches. Returns once the body
    /// has ended and every batch was taken; any failure leaves the page incomplete. With
    /// `ahead`, the position this page was asked at, the next page is asked for before the last
    /// batch is written (see `prefetch`).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn read_streamed_page(
        &mut self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
        split: &mut SplitCursor,
        collected: &mut super::parent_rows::ParentRows,
        response: StreamedResponse,
        replay: &mut PageReplay,
        ahead: Option<&execution::pagination::PageState>,
    ) -> Result<StreamedPage> {
        let StreamedResponse {
            headers,
            body,
            reservation,
            max_bytes,
            diagnostic,
            ..
        } = response;
        let stream = window.stream;
        let resources = self.plan.resources;
        replay.transport_failed = false;
        let headers_value = serde_json::to_value(&headers).map_err(|_| ExecutionError::Response)?;
        // Keep the same headers for record filtering and transformation across attempts.
        let record_headers = replay.headers.clone().unwrap_or(headers_value);
        // The reader's own buffer and one batch are this page's working set, waited for. A
        // record that makes the batch larger, or a fan-out in progress, can use the one shared
        // forced allowance without waiting; exhaustion fails the page instead of deadlocking.
        let working = resources.batch_bytes.saturating_add(STREAM_BUFFER_BYTES);
        let mut permit = self.admit_page(working)?;
        // What the decoder holds while it fans one item out or hands it on, apart from the batch.
        let mut item_permit = self.usage.memory().acquire_forced(0)?;
        let needs_last_record = stream
            .pagination
            .as_ref()
            .is_some_and(|pagination| pagination.reads_last_record())
            || stream
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.data_feed);
        let null = Value::Null;
        let view = PageView {
            json: &null,
            headers: &record_headers,
            last_record: &null,
            response_record_count: 0,
        };
        // The response keys the paginator reads, captured as the body is read. A paginator that
        // reads none captures nothing, and the page document stays `Null` as it always was.
        // A stream with no paginator, or one that counts pages of a size and reads no key, keeps
        // the envelope beside the records, where the signs of more pages are.
        let envelope = || {
            stream
                .extraction
                .selection()
                .filter(|selection| stream.decoder.selects() && !selection.is_empty())
                .map(|_| {
                    execution::response_probe::ProbeSet::envelope(crate::more_pages::SIGN_DEPTH)
                })
        };
        let probe_set = match stream.pagination.as_ref() {
            Some(pagination) => match pagination.response_probe_paths() {
                Some(paths) if paths.is_empty() && pagination.counts_by_size() => envelope(),
                // A read by tokens also looks for the signs of more pages when it ends.
                Some(paths) if pagination.reads_tokens() && envelope().is_some() => {
                    Some(paths.with_envelope(crate::more_pages::SIGN_DEPTH))
                }
                paths => paths,
            },
            None => envelope(),
        }
        .filter(|set| !set.is_empty());
        let sink = probe_set
            .as_ref()
            .map(execution::response_probe::ProbeSink::new);
        let meter = BodyMeter::default();
        let cancellation = self.cancellation;
        let mut metered = MeteredBody {
            inner: body,
            meter: &meter,
            max_bytes,
            cancellation,
        };
        let expanded = Cell::new(0usize);
        let memory = std::sync::Arc::clone(self.usage.memory());
        // The bytes read ahead are held for as long as the decoder reads them. A budget that
        // cannot spare them leaves the page to be decoded as it arrives.
        let prefetch_cap = self
            .plan
            .body_prefetch_bytes
            .min(self.limits.response_bytes);
        let prefetch_permit = (prefetch_cap > 0)
            .then(|| memory.try_acquire(prefetch_cap))
            .flatten();
        if prefetch_cap > 0 && prefetch_permit.is_none() {
            memory.note_skipped_read_ahead();
        }
        let prefetched = if prefetch_permit.is_some() {
            read_ahead(&mut metered, prefetch_cap)
        } else {
            Ok(Vec::new())
        };
        // With the whole body here, a full batch may wait for the record after it, so that the
        // batch that ends the page is still unwritten when the page is known to have ended.
        let holds_full_batch = ahead.is_some()
            && prefetch_permit.is_some()
            && matches!(&prefetched, Ok(bytes) if bytes.len() < prefetch_cap);
        let remaining_records = replay.record_limit;
        let limits = StreamLimits {
            max_records: remaining_records,
            max_bytes: self.limits.response_bytes,
            record_bytes: resources.record_bytes,
            path: stream.extraction.selection().unwrap_or(&[]),
            memory: Some(&memory),
            probes: sink.as_ref(),
        };
        let skip = replay.records;
        let expected_hash = replay.hash.clone().finalize_bytes();
        let mut hash = BodyDigest::new();
        let can_replay = stream.rules.iter().any(|rule| rule.transport);
        if can_replay && skip == 0 {
            replay.split = split.clone();
        }
        let mut state = PageState {
            cursor: replay.cursor.clone(),
            page_records: replay.page_records,
            holds_full_batch,
            ..PageState::default()
        };
        let result = prefetched.and_then(|prefetched| {
            let mut ahead = std::io::Cursor::new(prefetched).chain(&mut metered);
            let mut reader = Buffered::new(&mut ahead, STREAM_BUFFER_BYTES);
            stream
                .decoder
                .decode_each(&mut reader, &limits, &expanded, &mut |item| {
                    let mut emitted = state.emitted;
                    state.items += 1;
                    item_permit.grow_forced(retained_value_bytes(&item))?;
                    let result = stream.extraction.extract_each(
                        item,
                        &mut emitted,
                        remaining_records,
                        &mut |record| {
                            if needs_last_record {
                                state.last_record = record.clone();
                            }
                            state.emitted += 1;
                            if can_replay {
                                // Straight into the digest: a copy of the record's text would
                                // cost a wide record's size again for every record of the page.
                                crate::mapping::write_lossless_json(&record, &mut hash)
                                    .map_err(|_| ExecutionError::Response)?;
                                hash.update(b"\n");
                            }
                            if state.emitted <= skip {
                                if state.emitted == skip
                                    && hash.clone().finalize_bytes() != expected_hash
                                {
                                    return Err(ExecutionError::Response);
                                }
                                return Ok(());
                            }
                            self.add_record(
                                window,
                                interval,
                                split,
                                &view,
                                collected,
                                &mut permit,
                                &mut state,
                                record,
                            )?;
                            // A body held whole cannot fail on the way, so nothing of it is
                            // read again.
                            if can_replay
                                && !state.holds_full_batch
                                && state.flushed == state.emitted
                            {
                                replay.records = state.emitted;
                                replay.hash = hash.clone();
                                replay.split = split.clone();
                                replay.cursor = state.cursor.clone();
                                replay.page_records = state.page_records;
                            }
                            Ok(())
                        },
                    );
                    state.emitted = emitted;
                    item_permit.shrink_to(0);
                    result
                })
        });
        drop(prefetch_permit);
        let result = result.and_then(|()| {
            // The tail of the body counts toward the grant and must be well formed even when
            // the decoder had what it needed.
            let mut sink = [0u8; 4096];
            while metered
                .read(&mut sink)
                .map_err(|_| ExecutionError::Response)?
                > 0
            {}
            Ok(())
        });
        if meter.over_limit.get() {
            self.note_over_grant(max_bytes);
        }
        if expanded.get() > self.limits.response_bytes {
            self.usage.note_oversized_response();
        }
        let result = result.map_err(|error| {
            if meter.cancelled.get() {
                ExecutionError::Cancelled
            } else if meter.over_limit.get() {
                match &diagnostic {
                    Some(diagnostic) => {
                        ExecutionError::Budget.with_http_diagnostic(diagnostic.clone())
                    }
                    None => ExecutionError::Budget,
                }
            } else if meter.transport_failed.get() {
                ExecutionError::Http
            } else {
                error
            }
        });
        let used = meter.read.get();
        // The grant is settled for what the body took, success or not, so peers never wait on
        // capacity nobody will return.
        if let Some(reservation) = reservation {
            if used <= max_bytes {
                reservation.consume(used);
            } else {
                drop(reservation);
            }
        }
        self.report.response_bytes += used;
        replay.transport_failed = meter.transport_failed.get();
        if replay.transport_failed && can_replay {
            *split = replay.split.clone();
            if replay.records != 0 && replay.headers.is_none() {
                replay.headers = Some(record_headers);
            }
        }
        result?;
        if state.emitted < skip {
            return Err(ExecutionError::Response);
        }
        let response_probe = sink.map_or(Value::Null, execution::response_probe::ProbeSink::take);
        if state.holds_full_batch
            && let Some(from) = ahead
        {
            self.prefetch_page(
                window,
                interval,
                from,
                &PageEnd {
                    json: &response_probe,
                    headers: &headers,
                    last_record: &state.last_record,
                    records: state.emitted,
                    items: state.items,
                },
            );
        }
        self.flush_batch(window, collected, &mut permit, &mut state)?;
        let page_records = state.page_records;
        self.usage.memory().note_page(true);
        if stream.decoder.selects() {
            self.usage.memory().note_selected_page();
        }
        // A batch left with only filtered records was not handed on.
        let cursor_values = state
            .cursor_values
            .with_removed(state.batch.client_filtered);
        self.settle_page_cursor(window, cursor_values)?;
        // The batches are all taken: the page's cursor stands.
        if let Some(candidate) = state.cursor.take() {
            self.cursor_candidates.insert(window.index, candidate);
        }
        drop(permit);
        Ok(StreamedPage {
            page_records,
            last_record: state.last_record,
            response_record_count: state.emitted,
            response_item_count: state.items,
            headers,
            response_probe,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn add_record(
        &mut self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
        split: &mut SplitCursor,
        view: &PageView<'_>,
        collected: &mut super::parent_rows::ParentRows,
        permit: &mut MemoryPermit,
        state: &mut PageState,
        record: Value,
    ) -> Result<()> {
        if state.holds_full_batch && self.batch_is_full(state) {
            self.flush_batch(window, collected, permit, state)?;
        }
        let before = state.batch.records.len();
        {
            let context = Context {
                config: &self.config,
                partition: window.partition,
                interval,
                state: window.state,
                now: self.now,
            };
            let judge = Judge {
                stream: window.stream,
                columns: column_schema(self.plan, window),
                client_window: window.client_window,
                repair: window.repair,
                context: &context,
                view: *view,
                provenance: self
                    .partition_requires_provenance(window)
                    .then_some((self.usage.memory(), self.plan.resources.record_bytes)),
                // A parent's rows are held in memory to build requests and never written.
                protect: if window.parent {
                    crate::protect::Guard::NONE
                } else {
                    self.protection.guard(window.index)
                },
            };
            judge.judge(split, &mut state.batch, record)?;
        }
        if state.batch.records.len() > before {
            let kept = state.batch.records.last().map_or(0, retained_value_bytes);
            let original = state
                .batch
                .originals
                .values
                .last()
                .map_or(0, retained_value_bytes);
            if kept > self.plan.resources.record_bytes {
                // The original has its own permit and is checked independently by Judge.
                self.usage.memory().note_rejection();
                return Err(ExecutionError::Budget);
            }
            state.batch_bytes = state
                .batch_bytes
                .saturating_add(kept)
                .saturating_add(original);
            state.batch_output_bytes = state.batch_output_bytes.saturating_add(kept);
            if state.batch_output_bytes > permit.bytes() {
                permit.grow_forced(state.batch_output_bytes - permit.bytes())?;
            }
        }
        if !state.holds_full_batch && self.batch_is_full(state) {
            self.flush_batch(window, collected, permit, state)?;
        }
        Ok(())
    }

    fn batch_is_full(&self, state: &PageState) -> bool {
        state.batch.records.len() >= self.plan.resources.batch_records
            || state.batch_bytes >= self.plan.resources.batch_bytes
    }

    /// Hand the batch on and release what it held.
    fn flush_batch(
        &mut self,
        window: &Window<'_>,
        collected: &mut super::parent_rows::ParentRows,
        permit: &mut MemoryPermit,
        state: &mut PageState,
    ) -> Result<()> {
        if state.batch.records.is_empty()
            && state.batch.dropped_after_reset == 0
            && state.batch.outside_range == 0
        {
            return Ok(());
        }
        let batch = std::mem::take(&mut state.batch);
        let delivered = self.deliver_batch(window, batch, state.cursor.as_ref(), collected)?;
        state.flushed = state.emitted;
        state.page_records += delivered.page_records;
        state.cursor_values.add(delivered.cursor_values);
        if delivered.cursor_candidate.is_some() {
            state.cursor = delivered.cursor_candidate;
        }
        state.batch_bytes = 0;
        state.batch_output_bytes = 0;
        permit.shrink_to(
            self.plan
                .resources
                .batch_bytes
                .saturating_add(STREAM_BUFFER_BYTES),
        );
        Ok(())
    }
}

#[derive(Default)]
struct PageState {
    /// The last full batch of the page waits for the page's end.
    holds_full_batch: bool,
    /// Extracted records covered by the most recent successful flush.
    flushed: usize,
    batch: Batch,
    batch_bytes: usize,
    batch_output_bytes: usize,
    /// What the extractor yielded so far.
    emitted: usize,
    /// The items the decoder handed the extractor so far, before an expander.
    items: usize,
    page_records: usize,
    last_record: Value,
    /// The stream's cursor after the batches taken so far.
    cursor: Option<Value>,
    /// What the cursor values of the batches taken so far were.
    cursor_values: super::cursor_values::PageCursor,
}
