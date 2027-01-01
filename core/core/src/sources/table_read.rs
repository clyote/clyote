//! The rows a database source reads: cut into pages, held to the limits of the run, and, for a
//! stream read by its cursor, committed in parts.
//!
//! A run that extracts a stream by its cursor and meets a limit ends the stream at the last safe
//! point instead of failing. A safe point lies only between two values of the cursor: the rows
//! come in the order of the cursor, so the first row of a greater value shows that every row of
//! the value before it was read. The rows of a value not known to be complete never reach the
//! sink, because no sink can give them back. The run then commits the rows and the cursor of the
//! safe point together, as any run does, and says that work remains; the next run, or the next of
//! a `--max-runs` chain, reads the rest:
//!
//! - An integer cursor commits the last complete value, and the next statement asks for greater
//!   ones.
//! - A date or time commits the first value that was *not* read, and the next statement takes that
//!   value again (`>=`), so it reads all of it and nothing before it. Both times are cut to the
//!   microseconds a cursor keeps, and values that differ only below that are one value here, so
//!   the committed instant is after every delivered row and not after any other.
//!
//! A stream ends early only when it, or a stream read before it, moved forward, so a chain always
//! ends. One value that no run can hold is refused with [`VALUE_OVER_LIMIT_CODE`].
//!
//! The rows of an unfinished value are held in memory up to a page of bytes. When a value is
//! larger, the source goes on reading only to measure it, and then reads the same statement again
//! ([`Step::Again`]), this time knowing where to stop.

use std::collections::VecDeque;
use std::time::Duration;

use chrono::{SecondsFormat, SubsecRound};
use serde_json::{Value, json};

use super::{CursorKind, CursorValue, SelectedStreamDescriptor, SourceRunContext, TableSample};
use crate::commit::{CursorStateKind, SourceSyncMode};
use crate::execution::{
    BudgetLimit, BudgetRefusal, DateCursor, ExecutionError, ExecutionOutcome, Limits, Mode,
    RecordSink, RowNulls, SourceRefusal, check_cursor_nulls, parse_cursor_time,
};

/// The rows of one value of the cursor do not fit in a run.
pub const VALUE_OVER_LIMIT_CODE: &str = "CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT";
/// A table read whole, or one row of it, does not fit in a run.
pub const READ_OVER_LIMIT_CODE: &str = "CLY-SOURCE-READ-OVER-LIMIT";

/// The rows of one page.
const PAGE_ROWS: usize = 512;
/// The most rows of an unfinished value held in memory.
const HELD_ROWS: usize = 16 * PAGE_ROWS;

/// What the source does after it handed a row over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use]
pub enum Step {
    /// Read the next row.
    More,
    /// Leave the rest of the rows: the stream is at its end for this run.
    Done,
    /// Run the same statement again from its first row, and hand its rows over once more.
    Again,
}

/// The stream a source is about to read.
pub struct TableStream<'a> {
    pub index: usize,
    /// The table as messages name it.
    pub table: &'a str,
    /// The cursor of a stream read by it; `None` for a table read whole.
    pub cursor: Option<TableCursor<'a>>,
}

/// The cursor column and the position the last run committed.
pub struct TableCursor<'a> {
    pub field: &'a str,
    pub kind: CursorKind,
    pub committed: Option<CursorValue>,
}

/// What a run took of its limits. The rows of the open page are counted, and the page itself is
/// not yet.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Used {
    records: usize,
    bytes: usize,
    pages: usize,
    open_rows: usize,
    open_bytes: usize,
}

/// One page of rows, and what the source replaced by null in them.
#[derive(Default)]
struct Page {
    rows: Vec<Value>,
    nulls: Vec<(usize, RowNulls)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    /// No safe point is looked for: a table read whole, a sample, or rows out of order.
    Whole,
    /// The rows of the last value wait until a greater one shows that it is complete.
    Hold,
    /// Rows are only counted. `after` is the last value whose rows the sink gets without the
    /// second reading, `from` the use at its end, and `left` the value that began after it.
    Measure {
        after: Option<CursorValue>,
        from: Used,
        left: Option<CursorValue>,
    },
    /// The statement runs again: the rows up to `after` were handed over, and the ones up to
    /// `through` are known to fit.
    Deliver {
        after: Option<CursorValue>,
        through: CursorValue,
        /// The first value after `after` when the rows were measured.
        left: Option<CursorValue>,
    },
}

/// The read of one stream.
struct Reading {
    index: usize,
    table: String,
    field: Option<String>,
    committed: Option<CursorValue>,
    /// The read by a date or time; `None` for an integer cursor.
    dates: Option<DateCursor>,
    sample: TableSample,
    phase: Phase,
    /// The rows the statement asks for at most.
    row_limit: Option<usize>,
    /// The rows this statement gave.
    seen: usize,
    /// The use when the stream began.
    began: Used,
    /// The use at the last safe point.
    safe: Used,
    /// The value of the last row, and the one before it: the last complete one.
    value: Option<CursorValue>,
    complete: Option<CursorValue>,
    /// The greatest value met, which is `value` unless the rows come out of order.
    highest: Option<CursorValue>,
    /// The stream ended at a safe point, before its last row.
    early: bool,
    /// The first value such a stream did not deliver, when it met one.
    left: Option<CursorValue>,
    /// The time from which the stream ends at the next safe point.
    ends_at: Option<Duration>,
    timed: bool,
    queue: VecDeque<Page>,
    /// The rows of `queue` the sink may have.
    ready: usize,
}

/// The database read of one run: what its streams share.
pub struct TableRead {
    in_parts: bool,
    limits: Limits,
    page_limit: usize,
    page_rows: usize,
    page_bytes: usize,
    /// The most bytes of one row.
    row_bytes: usize,
    used: Used,
    /// A stream read by its cursor delivered rows, so this run has something to commit.
    moved: bool,
    /// The requests the source made, when it counts them.
    requests: usize,
    /// Whether the requests left are enough to read the statement again.
    repeats: bool,
    reading: Option<Reading>,
}

impl TableRead {
    /// The read of the run `context` describes.
    #[must_use]
    pub fn new(context: &SourceRunContext<'_>) -> Self {
        Self {
            in_parts: matches!(context.mode, Mode::Extract),
            limits: context.limits.clone(),
            page_limit: TableSample::run_pages(context.mode, context.limits),
            page_bytes: context
                .limits
                .response_bytes
                .min(context.limits.total_bytes)
                .max(1),
            page_rows: PAGE_ROWS,
            row_bytes: context.limits.response_bytes,
            used: Used::default(),
            moved: false,
            requests: 0,
            repeats: true,
            reading: None,
        }
    }

    /// The same for a service that cuts the rows into answers itself, of at most `rows` each: an
    /// answer is a page, and [`Self::answer_end`] ends it. A sample keeps the pages of a sample.
    #[must_use]
    pub fn by_answers(context: &SourceRunContext<'_>, rows: usize) -> Self {
        let mut read = Self::new(context);
        read.row_bytes = usize::MAX;
        read.page_bytes = usize::MAX;
        if !matches!(context.mode, Mode::Sample { .. }) {
            read.page_rows = rows.max(1);
        }
        read
    }

    /// The streams in the order to read them: first the tables read whole, which need their room
    /// in this run, then the ones that can go on in the next.
    #[must_use]
    pub fn order(streams: &[SelectedStreamDescriptor]) -> Vec<SelectedStreamDescriptor> {
        let mut ordered = streams.to_vec();
        ordered.sort_by_key(|stream| stream.source_mode == SourceSyncMode::Incremental);
        ordered
    }

    /// Begin a stream.
    pub fn open(&mut self, context: &mut SourceRunContext<'_>, stream: TableStream<'_>) {
        let sample = TableSample::of(context.mode, context.limits);
        let in_parts = self.in_parts && stream.cursor.is_some();
        let mut waiting = 0;
        let mut dates = None;
        let mut committed = None;
        if let Some(cursor) = &stream.cursor {
            committed.clone_from(&cursor.committed);
            if cursor.kind == CursorKind::Datetime {
                let from = match &cursor.committed {
                    Some(CursorValue::Datetime(from)) => Some(*from),
                    _ => None,
                };
                let delivered = context
                    .lease_supervisor
                    .as_deref_mut()
                    .map(|lease| lease.take_cursor_boundary(stream.index))
                    .unwrap_or_default();
                waiting = delivered.values().map(|count| *count as usize).sum();
                dates = Some(context.sink.date_cursor(stream.index, from, delivered));
            }
        }
        let row_limit = if in_parts {
            // The rows the run has room for, the ones it will drop because the last run delivered
            // them, and one more: the row that shows where the run ends.
            let by_pages = self
                .page_limit
                .saturating_sub(self.used.pages)
                .saturating_mul(self.page_rows);
            let room = self.limits.records.saturating_sub(self.used.records);
            Some(room.min(by_pages).saturating_add(waiting).saturating_add(1))
        } else {
            sample.row_limit()
        };
        let soft = context.sink.soft_stop();
        self.reading = Some(Reading {
            index: stream.index,
            table: stream.table.to_owned(),
            field: stream.cursor.as_ref().map(|cursor| cursor.field.to_owned()),
            committed,
            dates,
            sample,
            phase: if in_parts { Phase::Hold } else { Phase::Whole },
            row_limit,
            seen: 0,
            began: self.used,
            safe: self.used,
            value: None,
            complete: None,
            highest: None,
            early: false,
            left: None,
            ends_at: (in_parts && soft < 1.0).then(|| self.limits.elapsed.mul_f64(soft)),
            timed: false,
            queue: VecDeque::new(),
            ready: 0,
        });
    }

    /// The most rows the statement of the stream asks for, when it has a bound.
    #[must_use]
    pub fn row_limit(&self) -> Option<usize> {
        self.reading.as_ref().and_then(|reading| reading.row_limit)
    }

    /// Whether a sample has the pages it asked for, so that a further row is left unread.
    pub fn sampled(&self, outcome: &mut ExecutionOutcome) -> bool {
        self.reading.as_ref().is_some_and(|reading| {
            let full = reading.sample.full();
            if full {
                outcome.report.note_incomplete_sample(reading.index);
            }
            full
        })
    }

    /// One row. `bytes` is its size as JSON text, and `nulls` what the source replaced in it.
    ///
    /// # Errors
    /// The row or its cursor is unusable, the run was cancelled or passed its deadline, or a limit
    /// was reached where the stream cannot end.
    pub fn row(
        &mut self,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
        record: Value,
        bytes: usize,
        nulls: RowNulls,
    ) -> Result<Step, ExecutionError> {
        // After any error the stream is not open, so nothing of it can be committed.
        let mut reading = self.reading.take().ok_or(ExecutionError::Configuration)?;
        if context
            .cancellation
            .is_some_and(|signal| signal.is_cancelled())
        {
            return Err(ExecutionError::Cancelled);
        }
        if bytes > self.row_bytes {
            return Err(self.row_refused(&reading, context));
        }
        let step = self.take(&mut reading, context, outcome, record, bytes, nulls)?;
        self.reading = Some(reading);
        Ok(step)
    }

    fn take(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
        record: Value,
        bytes: usize,
        nulls: RowNulls,
    ) -> Result<Step, ExecutionError> {
        if reading.seen == 0
            && !self.moved
            && let Some(ends_at) = reading.ends_at.as_mut()
        {
            // A server that took most of the time to give its first row leaves half of the rest to
            // this stream, so that a run does not end after one row.
            let now = context.clock.elapsed();
            let half = now.saturating_add(self.limits.elapsed.saturating_sub(now) / 2);
            *ends_at = (*ends_at).max(half);
        }
        reading.seen += 1;
        if reading.field.is_some() {
            let at = reading.at(&record)?;
            if let Phase::Deliver { after, through, .. } = &reading.phase {
                if after.as_ref().is_some_and(|after| at <= *after) {
                    // No page is handed over, so nothing else asks whether the run may go on.
                    if reading.seen.is_multiple_of(PAGE_ROWS) {
                        check_control(context)?;
                    }
                    return Ok(Step::More);
                }
                if at > *through {
                    reading.complete = Some(through.clone());
                    reading.value = Some(at);
                    reading.safe = self.used;
                    return self.end_early(reading, context, outcome);
                }
            }
            let new = match &mut reading.dates {
                Some(dates) => match &at {
                    CursorValue::Datetime(at) => dates.admit(*at, &record)?,
                    CursorValue::Integer(_) => return Err(ExecutionError::Response),
                },
                None => true,
            };
            if let Some(step) = self.reach(reading, context, outcome, &at)? {
                return Ok(step);
            }
            if !new {
                return Ok(Step::More);
            }
        }
        if let Some(limit) = self.passed(&self.used, bytes) {
            return self.at_limit(reading, context, outcome, limit);
        }
        if self.used.open_rows > 0 && self.used.open_bytes.saturating_add(bytes) > self.page_bytes {
            self.close(reading);
            self.flush(reading, context, outcome)?;
            if reading.sample.full() {
                outcome.report.note_incomplete_sample(reading.index);
                return Ok(Step::Done);
            }
        }
        self.used.records += 1;
        self.used.bytes = self.used.bytes.saturating_add(bytes);
        self.used.open_rows += 1;
        self.used.open_bytes = self.used.open_bytes.saturating_add(bytes);
        if matches!(reading.phase, Phase::Measure { .. }) {
            // Nothing is handed over, so nothing else asks whether the run may go on.
            if self.used.records.is_multiple_of(PAGE_ROWS) {
                check_control(context)?;
            }
        } else {
            if reading.queue.is_empty() {
                reading.queue.push_back(Page::default());
            }
            let page = reading.queue.back_mut().ok_or(ExecutionError::Response)?;
            if !nulls.is_empty() {
                page.nulls.push((page.rows.len(), nulls));
            }
            page.rows.push(record);
            if reading.phase != Phase::Hold {
                reading.ready += 1;
            }
        }
        if self.used.open_rows == self.page_rows || self.used.open_bytes >= self.page_bytes {
            self.close(reading);
            self.flush(reading, context, outcome)?;
        }
        if reading.phase == Phase::Hold
            && (self.used.records - reading.safe.records > HELD_ROWS.max(self.page_rows)
                || self.used.bytes - reading.safe.bytes > self.limits.response_bytes)
        {
            reading.phase = Phase::Measure {
                after: reading.complete.clone(),
                from: reading.safe,
                left: reading.value.clone(),
            };
            reading.keep_ready();
        }
        Ok(Step::More)
    }

    /// The row at `at` is the next one: when its value is greater than the last, the last is
    /// complete, and the rows before this one can be committed.
    fn reach(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
        at: &CursorValue,
    ) -> Result<Option<Step>, ExecutionError> {
        let Some(last) = reading.value.replace(at.clone()) else {
            return Ok(None);
        };
        if *at == last || reading.phase == Phase::Whole {
            return Ok(None);
        }
        if *at < last {
            return self.out_of_order(reading).map(|()| None);
        }
        reading.complete = Some(last.clone());
        reading.safe = self.used;
        if reading.phase == Phase::Hold {
            reading.ready = reading.held();
            self.flush(reading, context, outcome)?;
        }
        let Some(ends_at) = reading.ends_at else {
            return Ok(None);
        };
        let now = context.clock.elapsed();
        // What was only measured has yet to be read again, which takes about as long.
        let due = match reading.phase {
            Phase::Measure { .. } => now.saturating_mul(2) >= ends_at,
            _ => now >= ends_at,
        };
        if !due || reading.safe.records == reading.began.records {
            return Ok(None);
        }
        reading.timed = true;
        match reading.phase {
            Phase::Measure { .. } => self.again(reading, context, outcome, last),
            _ => self.end_early(reading, context, outcome),
        }
        .map(Some)
    }

    /// A row came whose value is lower than the one before it, so the server orders the column in
    /// another way than Clyote does. No point of such a read is safe: it is read whole, or not.
    fn out_of_order(&mut self, reading: &mut Reading) -> Result<(), ExecutionError> {
        match reading.phase {
            Phase::Hold => {
                reading.phase = Phase::Whole;
                reading.ready = reading.held();
                Ok(())
            }
            // The rows of the last value are gone, or were left out on purpose.
            _ => Err(ExecutionError::Response),
        }
    }

    /// The limit one row more of `bytes` would pass.
    fn passed(&self, used: &Used, bytes: usize) -> Option<BudgetLimit> {
        if used.records >= self.limits.records {
            return Some(BudgetLimit::Records);
        }
        if used.bytes.saturating_add(bytes) > self.limits.total_bytes {
            return Some(BudgetLimit::TotalBytes);
        }
        let opens_page =
            used.open_rows == 0 || used.open_bytes.saturating_add(bytes) > self.page_bytes;
        let closes_page = usize::from(used.open_rows > 0);
        (opens_page && used.pages.saturating_add(closes_page) >= self.page_limit)
            .then_some(BudgetLimit::TablePages)
    }

    fn at_limit(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
        limit: BudgetLimit,
    ) -> Result<Step, ExecutionError> {
        let progress = self.moved || reading.safe.records > reading.began.records;
        match reading.phase.clone() {
            Phase::Hold if progress => self.end_early(reading, context, outcome),
            Phase::Measure { from, .. } => {
                if reading.safe != from
                    && let Some(through) = reading.complete.clone()
                {
                    return self.again(reading, context, outcome, through);
                }
                if progress {
                    reading.phase = Phase::Hold;
                    return self.end_early(reading, context, outcome);
                }
                Err(self.refuse(reading, context, limit, VALUE_OVER_LIMIT_CODE))
            }
            // The rows that fitted when they were measured no longer do: the table changed in
            // between, and the next attempt measures it again.
            Phase::Deliver { .. } => Err(ExecutionError::Budget),
            // The run had no room for the first row.
            Phase::Hold if self.used.records == reading.began.records => {
                Err(self.refuse(reading, context, limit, READ_OVER_LIMIT_CODE))
            }
            Phase::Hold => Err(self.refuse(reading, context, limit, VALUE_OVER_LIMIT_CODE)),
            Phase::Whole => Err(self.refuse(reading, context, limit, READ_OVER_LIMIT_CODE)),
        }
    }

    /// Read the statement again and deliver the measured rows up to `through`. Without the
    /// requests to do so, the stream ends where the measuring began.
    fn again(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
        through: CursorValue,
    ) -> Result<Step, ExecutionError> {
        let Phase::Measure { after, from, left } =
            std::mem::replace(&mut reading.phase, Phase::Hold)
        else {
            return Err(ExecutionError::Response);
        };
        self.used = from;
        reading.safe = from;
        reading.complete.clone_from(&after);
        if !self.repeats {
            reading.value = left;
            return self.at_limit(reading, context, outcome, BudgetLimit::Requests);
        }
        reading.phase = Phase::Deliver {
            after,
            through,
            left,
        };
        reading.seen = 0;
        reading.value = None;
        if let Some(dates) = reading.dates.as_mut() {
            dates.restart();
        }
        Ok(Step::Again)
    }

    /// End the stream at its last safe point. The value of the row just met is the first one left.
    fn end_early(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<Step, ExecutionError> {
        reading.early = true;
        reading.left.clone_from(&reading.value);
        reading.keep_ready();
        self.used = reading.safe;
        self.close(reading);
        self.flush(reading, context, outcome)?;
        Ok(Step::Done)
    }

    /// The rows of one answer of the service are handed over ([`Self::by_answers`]).
    ///
    /// # Errors
    /// The sink refused a page, or the run may not go on.
    pub fn answer_end(
        &mut self,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<(), ExecutionError> {
        if matches!(context.mode, Mode::Sample { .. }) {
            return Ok(());
        }
        let mut reading = self.reading.take().ok_or(ExecutionError::Configuration)?;
        // The open page holds the rows before the measured value until the first row of that value
        // comes again, so the second reading has the pages the first counted.
        if !matches!(reading.phase, Phase::Deliver { .. }) || self.used != reading.safe {
            self.close(&mut reading);
        }
        self.flush(&mut reading, context, outcome)?;
        self.reading = Some(reading);
        Ok(())
    }

    /// Whether the rows are only measured, and the statement will be read again.
    #[must_use]
    pub fn measures(&self) -> bool {
        self.reading
            .as_ref()
            .is_some_and(|reading| matches!(reading.phase, Phase::Measure { .. }))
    }

    /// Whether a stream is being read.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.reading.is_some()
    }

    /// The source made `requests` requests so far, and reading the statement again would take
    /// `again` more.
    pub fn requested(&mut self, requests: usize, again: usize) {
        self.requests = requests;
        self.repeats = requests.saturating_add(again) <= self.limits.requests;
    }

    /// The run has no request left for the rest of the rows: what [`Self::row`] does at a limit.
    ///
    /// # Errors
    /// The stream cannot end here.
    pub fn out_of_requests(
        &mut self,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<Step, ExecutionError> {
        let mut reading = self.reading.take().ok_or(ExecutionError::Configuration)?;
        let step = self.at_limit(&mut reading, context, outcome, BudgetLimit::Requests)?;
        self.reading = Some(reading);
        Ok(step)
    }

    /// The statement has no more rows. After [`Step::Again`] the source reads it once more, and
    /// calls this again at its end; after [`Step::Done`] it calls [`Self::finish`].
    ///
    /// # Errors
    /// The sink refused the last page, or the table changed while it was read twice.
    pub fn end(
        &mut self,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<Step, ExecutionError> {
        let mut reading = self.reading.take().ok_or(ExecutionError::Configuration)?;
        let step = self.end_of(&mut reading, context, outcome)?;
        self.reading = Some(reading);
        Ok(step)
    }

    fn end_of(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<Step, ExecutionError> {
        match reading.phase.clone() {
            Phase::Measure { .. } => {
                let through = reading.value.clone().ok_or(ExecutionError::Response)?;
                return self.again(reading, context, outcome, through);
            }
            // Rows written meanwhile took the place of the ones that were measured.
            Phase::Deliver { .. }
                if reading.row_limit.is_some_and(|limit| reading.seen >= limit) =>
            {
                return Err(ExecutionError::Budget);
            }
            // Every row after `after` was deleted since it was measured. The rows up to there are
            // with the sink, so the stream ends after them and not where the run began.
            Phase::Deliver {
                after: Some(_),
                left,
                ..
            } if reading.value.is_none() => {
                reading.value = left;
                return self.end_early(reading, context, outcome);
            }
            _ => {}
        }
        reading.ready = reading.held();
        self.close(reading);
        self.flush(reading, context, outcome)?;
        Ok(Step::Done)
    }

    /// Hand the position of the stream to the commit, and say when work remains.
    ///
    /// # Errors
    /// The stream has a position already.
    pub fn finish(
        &mut self,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<(), ExecutionError> {
        let reading = self.reading.take().ok_or(ExecutionError::Configuration)?;
        let delivered = self.used.records > reading.began.records;
        self.moved |= delivered && self.in_parts && reading.field.is_some();
        if !reading.early {
            if let Some(dates) = reading.dates {
                return dates.finish(reading.index, outcome);
            }
            if let Some(CursorValue::Integer(highest)) = reading.highest {
                outcome.set_cursor_candidate(
                    reading.index,
                    CursorStateKind::Incrementing,
                    json!(highest),
                )?;
            }
            return Ok(());
        }
        // A stream that delivered nothing keeps the position it had.
        if delivered {
            match (reading.left, reading.complete) {
                (Some(CursorValue::Datetime(left)), _) => outcome.set_cursor_candidate(
                    reading.index,
                    CursorStateKind::Datetime,
                    json!(left.to_rfc3339_opts(SecondsFormat::Micros, true)),
                )?,
                (Some(CursorValue::Integer(_)), Some(CursorValue::Integer(complete))) => outcome
                    .set_cursor_candidate(
                        reading.index,
                        CursorStateKind::Incrementing,
                        json!(complete),
                    )?,
                _ => return Err(ExecutionError::Response),
            }
        }
        outcome.report.leave_stream(reading.index);
        context.sink.windows_remaining(reading.index);
        if reading.timed {
            context.sink.soft_stopped(reading.index, 1);
        }
        Ok(())
    }

    /// The error of a row larger than a run may read. No later run gets past it either.
    pub fn too_large(&self, context: &mut SourceRunContext<'_>) -> ExecutionError {
        match &self.reading {
            Some(reading) => self.row_refused(reading, context),
            None => ExecutionError::Budget,
        }
    }

    fn row_refused(&self, reading: &Reading, context: &mut SourceRunContext<'_>) -> ExecutionError {
        let limit = if self.limits.total_bytes < self.limits.response_bytes {
            BudgetLimit::TotalBytes
        } else {
            BudgetLimit::RowBytes
        };
        self.refuse(reading, context, limit, READ_OVER_LIMIT_CODE)
    }

    /// Tell the sink which limit ended the run, and make the error that names it.
    fn refuse(
        &self,
        reading: &Reading,
        context: &mut SourceRunContext<'_>,
        limit: BudgetLimit,
        code: &'static str,
    ) -> ExecutionError {
        if !self.in_parts {
            return ExecutionError::Budget;
        }
        let ceiling = match limit {
            BudgetLimit::Records => self.limits.records,
            BudgetLimit::TablePages => self.limits.pages,
            BudgetLimit::TotalBytes => self.limits.total_bytes,
            BudgetLimit::Requests => self.limits.requests,
            _ => self.limits.response_bytes,
        };
        let memory = context.sink.admitted_run_memory();
        let metrics = memory.as_ref().map(|memory| memory.metrics());
        let refusal = BudgetRefusal {
            limit,
            ceiling: Some(ceiling),
            needed: None,
            paired: false,
            memory_limit_bytes: metrics.as_ref().map_or(0, |metrics| metrics.limit_bytes),
            memory_held_bytes: memory.as_ref().map_or(0, |memory| memory.used()),
            memory_peak_bytes: metrics.as_ref().map_or(0, |metrics| metrics.peak_bytes),
            batch_bytes: self.page_bytes.min(self.limits.response_bytes),
            record_bytes: self.limits.response_bytes,
            page_size: Some(self.page_rows),
            records: self.used.records,
            pages: self.used.pages,
            requests: self.requests,
        };
        context.sink.budget_refused(reading.index, &refusal);
        let remedy = refusal.remedy();
        let table = &reading.table;
        let detail = match &reading.field {
            Some(field) if code == VALUE_OVER_LIMIT_CODE => {
                let others = if reading.began.records > 0 {
                    " after the streams read before it"
                } else {
                    ""
                };
                format!(
                    "Table {table}, column {field}: more rows hold one value than the run has room for{others}. {remedy}."
                )
            }
            _ if reading.began.records > 0 && self.used.records == reading.began.records => {
                format!("Table {table}: the streams read before it left it no room. {remedy}.")
            }
            _ => format!("Table {table}. {remedy}."),
        };
        ExecutionError::SourceRefused(SourceRefusal { code, detail })
    }

    /// End the open page: the next row begins another.
    fn close(&mut self, reading: &mut Reading) {
        if self.used.open_rows == 0 {
            return;
        }
        self.used.pages += 1;
        self.used.open_rows = 0;
        self.used.open_bytes = 0;
        if !matches!(reading.phase, Phase::Measure { .. }) {
            reading.queue.push_back(Page::default());
        }
    }

    /// Hand the closed pages over whose rows are all safe. The last page of the queue is the open
    /// one.
    fn flush(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<(), ExecutionError> {
        while reading.queue.len() > 1
            && reading
                .queue
                .front()
                .is_some_and(|page| page.rows.len() <= reading.ready)
        {
            let Some(mut page) = reading.queue.pop_front() else {
                break;
            };
            check_control(context)?;
            let rows = page.rows.len();
            context
                .sink
                .note_replaced(&mut outcome.report, reading.index, &mut page.nulls);
            context.sink.owned_page(reading.index, page.rows)?;
            reading.ready -= rows;
            outcome.report.records += rows;
            outcome.report.pages += 1;
            reading.sample.page_sent();
        }
        Ok(())
    }
}

impl Reading {
    /// The rows of the queue.
    fn held(&self) -> usize {
        self.queue.iter().map(|page| page.rows.len()).sum()
    }

    /// Drop the rows of the queue that are not safe, and leave the last safe one in the open page.
    fn keep_ready(&mut self) {
        let mut left = self.ready;
        for page in &mut self.queue {
            let keep = left.min(page.rows.len());
            page.rows.truncate(keep);
            page.nulls.retain(|(row, _)| *row < keep);
            left -= keep;
        }
        while self.queue.len() > 1 && self.queue.back().is_some_and(|page| page.rows.is_empty()) {
            self.queue.pop_back();
        }
    }

    /// The value of the cursor in `record`, which lies past the committed one.
    fn at(&mut self, record: &Value) -> Result<CursorValue, ExecutionError> {
        let field = self.field.as_deref().ok_or(ExecutionError::Configuration)?;
        let value = record.get(field).ok_or(ExecutionError::Response)?;
        // A row written since the count of NULL rows, or a date the server keeps and no calendar
        // has.
        if value.is_null() {
            check_cursor_nulls(1, &self.table, field)?;
        }
        if self.dates.is_some() {
            return value
                .as_str()
                .and_then(parse_cursor_time)
                .map(|at| CursorValue::Datetime(at.trunc_subsecs(6)))
                .ok_or(ExecutionError::Response);
        }
        let value = CursorValue::Integer(value.as_i64().ok_or(ExecutionError::Response)?);
        if self
            .committed
            .as_ref()
            .is_some_and(|committed| !value.follows(committed))
        {
            return Err(ExecutionError::Response);
        }
        if self.highest.as_ref().is_none_or(|highest| value > *highest) {
            self.highest = Some(value.clone());
        }
        Ok(value)
    }
}

/// Whether the run may go on: it is not cancelled, has time left and holds its lease.
fn check_control(context: &mut SourceRunContext<'_>) -> Result<(), ExecutionError> {
    if context
        .cancellation
        .is_some_and(|signal| signal.is_cancelled())
    {
        return Err(ExecutionError::Cancelled);
    }
    if context.clock.elapsed() >= context.limits.elapsed {
        return Err(ExecutionError::Deadline);
    }
    if let Some(lease) = context.lease_supervisor.as_deref_mut() {
        lease.before_effect(context.clock.now())?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/sources/table_read/tests.rs"]
mod tests;
