//! What a page leads to once it was read or refused: a smaller page, a restart, a split, or the
//! next page.
use super::super::report::status_class;
use super::*;
use crate::more_pages::Ended;

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// The API refused the page as too big (`REDUCE_PAGE_SIZE`): wait, then ask for the same
    /// position again with a smaller page, as the stream's `page_size_reduction` says. Nothing
    /// of the refused page was read, so no record is repeated or skipped; when no reduction or
    /// retry is left, or the wait does not fit the run's time, the page fails.
    pub(super) fn reduce_page(
        &mut self,
        stream: &Stream,
        page_state: &mut PageState,
        diagnostic: execution::SourceHttpDiagnostic,
    ) -> Result<()> {
        let pagination = stream
            .pagination
            .as_ref()
            .ok_or(ExecutionError::Configuration)?;
        match pagination.reduce_page_size(page_state) {
            Reduction::Exhausted => Err(ExecutionError::SourceHttp(diagnostic.exhausted())),
            Reduction::Reissue { wait } => {
                if wait >= self.work_remaining()? {
                    return Err(ExecutionError::Deadline);
                }
                // Like a retry's wait: in slices that observe cancellation and renew the lease.
                self.sleep_within_run(wait)?;
                self.before_effect()
            }
        }
    }

    /// A page request that did not yield a page: an ignored response ends the window, a reset
    /// restarts its pagination, a split queues its two halves. Anything else fails the run.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn page_request_failed(
        &mut self,
        error: ExecutionError,
        index: usize,
        stream: &Stream,
        interval: &mut Map<String, Value>,
        split_depth: usize,
        intervals: &mut VecDeque<(Map<String, Value>, usize)>,
        page_state: &mut PageState,
        split: &mut SplitCursor,
        reset_attempts: &mut usize,
        auxiliary: bool,
    ) -> Result<PageFlow> {
        match error {
            // Treat a first response as empty under the manifest policy. Once pagination
            // has started, an ignored response leaves the window incomplete.
            ExecutionError::ResponseIgnored
                if page_state.is_followup() || split.floor.is_some() =>
            {
                // The read fails, so the report is not delivered: the sink hears of it at once.
                if let Some(status) = self.report.last_ignored_status.take() {
                    self.sink
                        .response_ignored(index, status_class(status), false, 1);
                }
                Err(ExecutionError::IncompletePagination)
            }
            // A replacing repair deletes what a partition does not give again, so of the
            // ignored answers only the ones that say there is no data may leave it empty.
            ExecutionError::ResponseIgnored
                if !auxiliary
                    && self.replaces_partitions()
                    && !matches!(self.report.last_ignored_status, Some(404 | 410)) =>
            {
                if let Some(status) = self.report.last_ignored_status.take() {
                    self.sink
                        .response_ignored(index, status_class(status), false, 1);
                }
                Err(ExecutionError::RepairReplaceIgnored)
            }
            ExecutionError::ResponseIgnored => {
                if let Some(status) = self.report.last_ignored_status.take() {
                    self.report
                        .record_ignored_response(index, status_class(status));
                }
                self.note_partition_ignored();
                Ok(PageFlow::Ignored)
            }
            ExecutionError::PaginationResetRequested => {
                restart_pagination(stream, interval, page_state, split, reset_attempts, false)?;
                Ok(PageFlow::Reread)
            }
            ExecutionError::RequestWindowSplitRequested => {
                let no_progress = || {
                    ExecutionError::RequestWindowSplitNoProgress(
                        stream
                            .window_split
                            .as_ref()
                            .and_then(|policy| policy.failure_message.clone()),
                    )
                };
                let Some((first, second)) = split_request_window(stream, interval)? else {
                    return Err(no_progress());
                };
                if split_depth >= 10 {
                    return Err(no_progress());
                }
                intervals.push_front((second, split_depth + 1));
                intervals.push_front((first, split_depth + 1));
                Ok(PageFlow::Split)
            }
            error => Err(error),
        }
    }

    /// What follows a page whose records were all handed on: stop a check or a schema sample,
    /// stop a data feed that reached its cursor, and otherwise ask the paginator for the next
    /// page. A reset at the record limit restarts pagination only when that page follows.
    /// `Reread` means another page follows, `Done` that the window is over, `Stop` that the read
    /// has what it needs.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn after_page(
        &mut self,
        window: &Window<'_>,
        interval: &mut Map<String, Value>,
        page_state: &mut PageState,
        split: &mut SplitCursor,
        reset_attempts: &mut usize,
        records_since_reset: &mut usize,
        collected: &super::super::parent_rows::ParentRows,
        page: &PageEnd<'_>,
    ) -> Result<PageFlow> {
        let Window {
            stream,
            partition,
            state,
            parent,
            schema_sample,
            client_window,
            ..
        } = *window;
        // The one request of a stream that does not paginate: say so if there was more. Looked at
        // before a check or a sample stops, so that they say it too.
        if stream.pagination.is_none()
            && !parent
            && stream.async_retriever.is_none()
            && !self.report.more_pages_by_stream.contains_key(&window.index)
            && let Some(evidence) = crate::more_pages::evidence(
                page.headers,
                page.json,
                page.items,
                stream.extraction.field_path(),
            )
        {
            self.report
                .more_pages_by_stream
                .insert(window.index, (evidence, Ended::NotPaginated));
        }
        // A check or a sample stops early: keep how many pages the source says it has.
        if stream.pagination.is_some()
            && !parent
            && stream.async_retriever.is_none()
            && matches!(self.mode, Mode::Check | Mode::Sample { .. })
        {
            crate::more_pages::note_pages(
                &stream.metric_stream,
                page.json,
                page.items,
                stream.extraction.field_path(),
                self.limits.pages,
                self.limits.requests,
            );
        }
        if (matches!(self.mode, Mode::Check) && !parent) || (schema_sample && !collected.is_empty())
        {
            return Ok(PageFlow::Stop);
        }
        if !parent
            && let Some(sample_limit) = self.sample_max_records
            && self.sample_records_taken >= sample_limit
        {
            if !self.sample_truncated {
                if stream
                    .paging_reset
                    .as_ref()
                    .and_then(|reset| reset.limit)
                    .is_some_and(|limit| *records_since_reset >= limit)
                {
                    self.sample_truncated = true;
                } else if let Some(p) = &stream.pagination {
                    let context = Context {
                        config: &self.config,
                        partition,
                        interval,
                        state,
                        now: self.now,
                    };
                    let base = safe_url(&stream.url.render(&context)?)?;
                    let response = PageResponse {
                        body: page.json,
                        headers: page.headers,
                        last_record: page.last_record,
                        records: page.records,
                        items: page.items,
                        base: &base,
                    };
                    if p.next_page(page_state, &context, response, true)? {
                        self.sample_truncated = true;
                    }
                }
            }
            return Ok(PageFlow::Stop);
        }
        // A data feed lists the newest records first: only a last record strictly
        // before the lower bound proves that later pages are outside the window.
        // Records above the upper bound are filtered but do not end pagination.
        if let (Some(cursor), Some((from, _))) = (
            stream.cursor.as_ref().filter(|c| c.data_feed),
            client_window,
        ) && let Some(value) = page
            .last_record
            .get(&cursor.field)
            .filter(|value| !value.is_null())
            && let Ok(at) = parse_cursor_datetime(cursor, value)
            && at < from
        {
            return Ok(PageFlow::Done);
        }
        let Some(p) = &stream.pagination else {
            return Ok(PageFlow::Done);
        };
        let context = Context {
            config: &self.config,
            partition,
            interval,
            state,
            now: self.now,
        };
        let base = safe_url(&stream.url.render(&context)?)?;
        let response = PageResponse {
            body: page.json,
            headers: page.headers,
            last_record: page.last_record,
            // Count strategies inspect the extractor, before the record filter and client-side
            // filtering. A full raw page must continue even when every record is dropped.
            records: page.records,
            items: page.items,
            base: &base,
        };
        // At the reset boundary, ask whether another page exists without validating a token
        // the next request will discard.
        let reset_at_limit = stream
            .paging_reset
            .as_ref()
            .and_then(|reset| reset.limit)
            .is_some_and(|limit| *records_since_reset >= limit);
        // Asked before the page is counted, with the size its request asked for.
        let short = p.ends_short(page_state, page.items);
        if !p.next_page(page_state, &context, response, !reset_at_limit)? {
            if !parent && !self.report.more_pages_by_stream.contains_key(&window.index) {
                let read = page_state.items_read();
                let records = stream.extraction.field_path();
                let found = if short {
                    crate::more_pages::short_page_evidence(page.headers, page.json, read, records)
                        .map(|evidence| (evidence, Ended::ShortPage))
                } else if p.ended_without_token(page_state) {
                    crate::more_pages::token_end_evidence(
                        page.headers,
                        page.json,
                        page.items,
                        read,
                        records,
                    )
                    .map(|evidence| (evidence, Ended::NoToken))
                } else {
                    None
                };
                if let Some(found) = found {
                    self.report.more_pages_by_stream.insert(window.index, found);
                }
            }
            return Ok(PageFlow::Done);
        }
        if reset_at_limit {
            restart_pagination(
                stream,
                interval,
                page_state,
                split,
                reset_attempts,
                *records_since_reset > 0,
            )?;
            *records_since_reset = 0;
        }
        Ok(PageFlow::Reread)
    }
}
