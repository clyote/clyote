//! The rows a database source reads: cut into pages, held to the limits of the run, and, for a
//! stream read by its cursor, committed in parts.
//!
//! A run that extracts a stream by its cursor and meets a limit ends the stream at the last safe
//! point instead of failing. A safe point lies only between two values of the cursor: the rows
//! come in the order of the cursor, so the first row of a greater value shows that every row of
//! the value before it was read. The rows of a value not known to be complete are kept from the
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
//! A stream ends early only when it, or a stream read before it, moved forward. The next run begins
//! with the stream that waited the longest ([`TableRead::order`]), so none waits for ever while runs
//! fail only for a value that no run can hold, which is refused with [`VALUE_OVER_LIMIT_CODE`]. A
//! `--max-runs` chain leaves a stream that reached its end out of its later runs, so it always
//! comes to the streams after it, and ends.
//!
//! The rows of an unfinished value are held in memory up to a number of rows and of bytes. What
//! happens to a larger value depends on what the run would lose:
//!
//! - While nothing of the run is safe yet, its rows go straight to the sink. A limit then fails
//!   the run, which commits nothing, and would have committed nothing either way.
//! - So they do when the source knows how many rows its statement gave, and the rest of them fits
//!   in the run with a clear margin. Their size and the time they take are guesses from the rows
//!   before them, and a wrong one fails the run.
//! - Otherwise the source goes on reading only to measure the value, and then reads it again
//!   ([`Step::Again`]), this time knowing where to stop. A server runs the statement again. A
//!   service that keeps the result gives its answers again from the one where the value began.

use std::collections::VecDeque;
use std::time::Duration;

use chrono::{SecondsFormat, SubsecRound};
use serde_json::{Value, json};

use super::{CursorKind, CursorValue, SelectedStreamDescriptor, SourceRunContext, TableSample};
use crate::commit::{CursorStateKind, SourceSyncMode};
use crate::execution::{
    BudgetLimit, BudgetRefusal, DateCursor, ExecutionError, ExecutionOutcome, Limits, Mode,
    RecordSink, RowNulls, SourceRefusal, StreamTurns, check_cursor_nulls, parse_cursor_time,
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
    /// Run the same statement again from its first row, and hand its rows over once more. A
    /// service goes back to the answer [`TableRead::answer_again`] names instead.
    Again,
}

/// One answer of a service that cuts the rows of a statement into answers itself.
#[derive(Clone, Copy, Debug)]
pub struct TableAnswer {
    /// The requests the run made so far, this answer's among them.
    pub requests: usize,
    pub rows: usize,
    pub last: bool,
    /// The rows of all the answers of the statement, when the service says it.
    pub total: Option<usize>,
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
    /// The rows of the last value go to the sink as they come, so the stream cannot end before a
    /// greater one.
    Pass,
    /// Rows are only counted.
    Measure(Measured),
    /// The rows come again: the ones up to `after` were handed over, and the ones up to `through`
    /// are known to fit. With `goes_on`, the reading goes on after them.
    Deliver {
        after: Option<CursorValue>,
        through: CursorValue,
        left: Option<CursorValue>,
        goes_on: bool,
    },
}

/// Where the measuring of a value began.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Measured {
    /// The last value whose rows the sink gets without a second reading, the use at its end, and
    /// the rows the statement gave up to there.
    after: Option<CursorValue>,
    from: Used,
    seen: usize,
    /// The value that began after it.
    left: Option<CursorValue>,
}

/// Where an answer of a service began.
#[derive(Clone, Copy, Debug)]
struct Began {
    /// The rows the statement gave before it.
    seen: usize,
    rows: usize,
    /// The requests the run had made when it came.
    requests: usize,
    at: Duration,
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
    /// The rows this statement gave, and the ones it has in all, when the source knows.
    seen: usize,
    total: Option<usize>,
    /// When the stream began, and when its first row came.
    opened_at: Duration,
    first_at: Duration,
    /// The time the sink had taken when the stream began.
    wrote: Duration,
    /// The answers of a service so far, and the fewest rows of one that is not the last.
    answers: Vec<Began>,
    answer_rows: Option<usize>,
    /// The use when the stream began.
    began: Used,
    /// The use at the last safe point, and the rows the statement gave up to there.
    safe: Used,
    safe_seen: usize,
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
    /// The most rows of an unfinished value held in memory.
    held_rows: usize,
    /// The rows the sink has, and the time it took for them.
    written: usize,
    writing: Duration,
    /// The requests the source made, when it counts them.
    requests: usize,
    /// The answer a service gives again, and whether the present one is its last.
    again_from: usize,
    last_answer: bool,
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
            held_rows: HELD_ROWS,
            written: 0,
            writing: Duration::ZERO,
            requests: 0,
            again_from: 0,
            last_answer: false,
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
    ///
    /// Of these, the one that waited the longest in the runs before comes first
    /// ([`LeaseSupervisor::stream_turns`](crate::execution::LeaseSupervisor::stream_turns)), and
    /// the order of the file decides the rest. The first one read moves, reaches its end or fails
    /// the run. A failed run moves the start by one stream, so that one with a value that fits no
    /// run does not stop the others. The later runs of a chain keep the order of its first
    /// ([`Chain`](super::turns::Chain)). Only the order of the reading changes, never the plan of
    /// the run, so a run started again with its key may take another one.
    #[must_use]
    pub fn order(context: &mut SourceRunContext<'_>) -> Vec<SelectedStreamDescriptor> {
        let (mut by_cursor, mut ordered): (Vec<_>, Vec<_>) = context
            .selected_streams
            .iter()
            .cloned()
            .partition(|stream| stream.source_mode == SourceSyncMode::Incremental);
        let in_turn = matches!(context.mode, Mode::Extract) && by_cursor.len() > 1;
        if let Some(kept) = super::turns::kept().filter(|_| in_turn) {
            by_cursor
                .sort_by_key(|stream| kept.iter().position(|kept| *kept == stream.source_index));
        } else if in_turn && let Some(lease) = context.lease_supervisor.as_deref_mut() {
            let keys: Vec<&str> = by_cursor
                .iter()
                .map(|stream| stream.stream_key.as_str())
                .collect();
            let turns = lease.stream_turns(&keys, context.clock.now());
            take_turns(&mut by_cursor, &turns);
            super::turns::note_order(by_cursor.iter().map(|stream| stream.source_index).collect());
        }
        ordered.append(&mut by_cursor);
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
        let now = context.clock.elapsed();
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
            total: None,
            opened_at: now,
            first_at: now,
            wrote: self.writing,
            answers: Vec::new(),
            answer_rows: None,
            began: self.used,
            safe: self.used,
            safe_seen: 0,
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

    /// The statement gave `rows` rows, which the source has before it hands the first one over.
    pub fn gave(&mut self, rows: usize) {
        if let Some(reading) = self.reading.as_mut() {
            reading.total = Some(rows);
        }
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
        if reading.seen == 0 {
            reading.first_at = context.clock.elapsed();
            if !self.moved
                && let Some(ends_at) = reading.ends_at.as_mut()
            {
                // A server that took most of the time to give its first row leaves half of the
                // rest to this stream, so that a run does not end after one row.
                let now = reading.first_at;
                let half = now.saturating_add(self.limits.elapsed.saturating_sub(now) / 2);
                *ends_at = (*ends_at).max(half);
            }
        }
        reading.seen += 1;
        if reading.seen.is_multiple_of(PAGE_ROWS) {
            // Rows that are counted or left out reach no sink, so nothing else asks whether the
            // run may go on.
            check_control(context)?;
            if let Some(step) = self.measured_for_long(reading, context, outcome)? {
                return Ok(step);
            }
        }
        if reading.field.is_some() {
            let at = reading.at(&record)?;
            if let Phase::Deliver {
                after,
                through,
                goes_on,
                ..
            } = &reading.phase
            {
                if after.as_ref().is_some_and(|after| at <= *after) {
                    return Ok(Step::More);
                }
                if at > *through {
                    if !goes_on {
                        // The last value that came again, and not `through`: its rows can be gone.
                        if let Some(last) = reading.value.replace(at) {
                            reading.complete = Some(last);
                        }
                        reading.safe = self.used;
                        return self.end_early(reading, context, outcome);
                    }
                    reading.phase = Phase::Hold;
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
        if !matches!(reading.phase, Phase::Measure(_)) {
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
            && (self.used.records - reading.safe.records > self.held_rows.max(self.page_rows)
                || self.used.bytes - reading.safe.bytes > self.limits.response_bytes)
        {
            if !self.progress(reading) || self.rest_fits(reading, context) {
                reading.phase = Phase::Pass;
                reading.ready = reading.held();
                self.flush(reading, context, outcome)?;
            } else {
                reading.phase = Phase::Measure(Measured {
                    after: reading.complete.clone(),
                    from: reading.safe,
                    seen: reading.safe_seen,
                    left: reading.value.clone(),
                });
                reading.keep_ready();
            }
        }
        Ok(Step::More)
    }

    /// Whether the run would lose something by failing now: a part that can be committed.
    fn progress(&self, reading: &Reading) -> bool {
        self.moved || reading.safe.records > reading.began.records
    }

    /// Whether the rows the statement has yet to give surely fit in what is left of the run, so
    /// that they need not be counted first. Their number is known, and what follows from it is
    /// used as it is. Their size and the time they take are guesses, and the run fails when one is
    /// wrong: those must fit in half of what is left. In doubt the rows are counted, which costs a
    /// second reading.
    fn rest_fits(&self, reading: &Reading, context: &SourceRunContext<'_>) -> bool {
        let Some(rest) = reading
            .total
            .and_then(|total| total.checked_sub(reading.seen))
        else {
            return false;
        };
        let fits = |need: f64, left: usize| need * 2.0 <= left as f64;
        // As large as the rows of the stream so far, or as those of the last value when they are
        // larger.
        let row_bytes = |since: &Used| {
            let rows = self.used.records.saturating_sub(since.records).max(1);
            self.used.bytes.saturating_sub(since.bytes) as f64 / rows as f64
        };
        let bytes = row_bytes(&reading.began).max(row_bytes(&reading.safe)) * rest as f64;
        let pages_left = self.page_limit.saturating_sub(self.used.pages);
        let pages_fit = match reading.answers.last() {
            // The pages are the answers: the present one, and the ones after it.
            Some(answer) => {
                let rows = reading.answer_rows.unwrap_or(self.page_rows).max(1);
                let given = reading.seen.saturating_sub(answer.seen);
                let answers = rest
                    .saturating_sub(answer.rows.saturating_sub(given))
                    .div_ceil(rows);
                // Some requests of a service bring no rows.
                let first = reading.answers.first().map_or(0, |first| first.requests);
                let made = self.requests.saturating_sub(first);
                let brought = (reading.answers.len() - 1).max(1);
                let requests = answers.saturating_mul(made.div_ceil(brought).max(1));
                let requests_left = self.limits.requests.saturating_sub(self.requests);
                if rows >= self.page_rows && made <= brought {
                    // Every answer was full, and every request brought one.
                    answers < pages_left && requests <= requests_left
                } else {
                    fits(answers as f64 + 1.0, pages_left) && fits(requests as f64, requests_left)
                }
            }
            None => {
                let by_rows = self
                    .used
                    .open_rows
                    .saturating_add(rest)
                    .div_ceil(self.page_rows);
                // The pages that end before they have all their rows, because of their bytes.
                let by_bytes =
                    ((self.used.open_bytes as f64 + bytes) / self.page_bytes as f64).floor();
                by_rows <= pages_left && fits(by_bytes, pages_left - by_rows)
            }
        };
        let now = context.clock.elapsed();
        let held = self.used.records.saturating_sub(reading.safe.records);
        let write = self.time_to_write(held.saturating_add(rest));
        let since = now.saturating_sub(reading.first_at);
        let read = since.saturating_sub(self.writing.saturating_sub(reading.wrote));
        let read = read.as_secs_f64() * rest as f64 / reading.seen.max(1) as f64;
        let ends_at = reading.ends_at.unwrap_or(self.limits.elapsed);
        self.used.records.saturating_add(rest) <= self.limits.records
            && fits(
                bytes,
                self.limits.total_bytes.saturating_sub(self.used.bytes),
            )
            && pages_fit
            && (read + write) * 2.0 <= ends_at.saturating_sub(now).as_secs_f64()
    }

    /// The seconds the sink takes for `rows` rows, as long as for the ones it has. Before it has
    /// any nothing is known and this is 0: then less than a page came before the present value,
    /// so the value has nearly all the time that a run of its own would give it.
    fn time_to_write(&self, rows: usize) -> f64 {
        self.writing.as_secs_f64() * rows as f64 / self.written.max(1) as f64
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
        reading.safe_seen = reading.seen - 1;
        match reading.phase {
            Phase::Hold | Phase::Pass => {
                reading.phase = Phase::Hold;
                reading.ready = reading.held();
                self.flush(reading, context, outcome)?;
            }
            // A service gives the value again at once, so no more than it comes twice.
            Phase::Measure(_) if !reading.answers.is_empty() => {
                return self.again(reading, context, outcome, last, true).map(Some);
            }
            Phase::Measure(_) => return Ok(None),
            Phase::Whole | Phase::Deliver { .. } => {}
        }
        if reading.safe.records == reading.began.records {
            return Ok(None);
        }
        let Some(ends_at) = reading.ends_at else {
            return Ok(None);
        };
        if context.clock.elapsed() < ends_at {
            return Ok(None);
        }
        reading.timed = true;
        self.end_early(reading, context, outcome).map(Some)
    }

    /// When a value is measured and the time left is what the second reading takes, the measuring
    /// ends: at the last value it completed, or where it began.
    fn measured_for_long(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<Option<Step>, ExecutionError> {
        let Phase::Measure(measured) = &reading.phase else {
            return Ok(None);
        };
        let from = measured.from;
        if self.time_to_repeat(reading, context.clock.elapsed()) {
            return Ok(None);
        }
        reading.timed = true;
        match reading.complete.clone() {
            Some(through) if reading.safe != from => {
                self.again(reading, context, outcome, through, false)
            }
            _ => self.leave(reading, context, outcome),
        }
        .map(Some)
    }

    /// A row came whose value is lower than the one before it, so the server orders the column in
    /// another way than Clyote does. No point of such a read is safe: it is read whole, or not.
    fn out_of_order(&mut self, reading: &mut Reading) -> Result<(), ExecutionError> {
        match reading.phase {
            Phase::Hold | Phase::Pass => {
                reading.phase = Phase::Whole;
                reading.ready = reading.held();
                Ok(())
            }
            // The rows of the last value were counted only, or left out on purpose.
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
        match reading.phase.clone() {
            Phase::Hold if self.progress(reading) => self.end_early(reading, context, outcome),
            Phase::Measure(measured) => match reading.complete.clone() {
                Some(through) if reading.safe != measured.from => {
                    self.again(reading, context, outcome, through, false)
                }
                _ => self.leave(reading, context, outcome),
            },
            // The rows that fitted when they were measured no longer do: the table changed in
            // between, and the next attempt measures it again.
            Phase::Deliver { .. } => Err(ExecutionError::Budget),
            // The run had no room for the first row.
            Phase::Hold if self.used.records == reading.began.records => {
                Err(self.refuse(reading, context, limit, READ_OVER_LIMIT_CODE))
            }
            Phase::Hold | Phase::Pass => {
                Err(self.refuse(reading, context, limit, VALUE_OVER_LIMIT_CODE))
            }
            Phase::Whole => Err(self.refuse(reading, context, limit, READ_OVER_LIMIT_CODE)),
        }
    }

    /// Give the measured rows up to `through` again, this time to the sink. Without the requests
    /// or the time to do so, the stream ends where the measuring began.
    fn again(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
        through: CursorValue,
        goes_on: bool,
    ) -> Result<Step, ExecutionError> {
        let Phase::Measure(measured) = reading.phase.clone() else {
            return Err(ExecutionError::Response);
        };
        let in_time = self.time_to_repeat(reading, context.clock.elapsed());
        if !in_time {
            reading.timed = true;
        }
        if !in_time || self.requests_to_repeat(reading, measured.seen) > self.limits.requests {
            return self.leave(reading, context, outcome);
        }
        self.again_from = reading.answer_of(measured.seen);
        reading.seen = reading
            .answers
            .get(self.again_from)
            .map_or(0, |answer| answer.seen);
        reading.answers.truncate(self.again_from);
        self.used = measured.from;
        reading.safe = measured.from;
        reading.safe_seen = measured.seen;
        reading.complete.clone_from(&measured.after);
        // A value that was only counted is not passed: its rows can be gone in the second reading.
        reading.highest.clone_from(&measured.after);
        reading.value = None;
        reading.phase = Phase::Deliver {
            after: measured.after,
            through,
            left: measured.left,
            goes_on,
        };
        if let Some(dates) = reading.dates.as_mut() {
            dates.restart();
        }
        Ok(Step::Again)
    }

    /// Whether the time is there to read the measured rows again and to write them: as long as
    /// they took until `now`, and for the writing as long again, or what the rows written so far
    /// took when that is more. A run that began the second reading can no longer end before them.
    fn time_to_repeat(&self, reading: &Reading, now: Duration) -> bool {
        let Phase::Measure(measured) = &reading.phase else {
            return true;
        };
        let ends_at = reading.ends_at.unwrap_or(self.limits.elapsed);
        let took = reading.took(now).as_secs_f64();
        let rows = self.used.records.saturating_sub(measured.from.records);
        let write = self.time_to_write(rows).max(took);
        now.as_secs_f64() + took + write < ends_at.as_secs_f64()
    }

    /// The requests of the run after a service gives its answers again from the one that holds
    /// row `seen` up to the present one.
    fn requests_to_repeat(&self, reading: &Reading, seen: usize) -> usize {
        // An answer without rows is a request too, so the requests are counted and not the answers.
        let answer = reading.answers.get(reading.answer_of(seen));
        self.requests.saturating_add(answer.map_or(0, |answer| {
            self.requests.saturating_sub(answer.requests) + 1
        }))
    }

    /// End the stream where the measuring began. Measuring begins only when the run has something
    /// to commit there.
    fn leave(
        &mut self,
        reading: &mut Reading,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<Step, ExecutionError> {
        let Phase::Measure(measured) = std::mem::replace(&mut reading.phase, Phase::Hold) else {
            return Err(ExecutionError::Response);
        };
        reading.safe = measured.from;
        reading.safe_seen = measured.seen;
        reading.complete = measured.after;
        reading.value = measured.left;
        self.end_early(reading, context, outcome)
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

    /// The rows of one answer of the service come next ([`Self::by_answers`]).
    pub fn answer(&mut self, context: &SourceRunContext<'_>, answer: TableAnswer) {
        self.requests = answer.requests;
        self.last_answer = answer.last;
        if let Some(reading) = self.reading.as_mut() {
            reading.total = answer.total;
            reading.answers.push(Began {
                seen: reading.seen,
                rows: answer.rows,
                requests: answer.requests,
                at: context.clock.elapsed(),
            });
            if !answer.last {
                let rows = reading.answer_rows.unwrap_or(answer.rows);
                reading.answer_rows = Some(rows.min(answer.rows));
            }
        }
    }

    /// The answer the service gives again after [`Step::Again`], counted from 0 in the order of
    /// [`Self::answer`].
    #[must_use]
    pub fn answer_again(&self) -> usize {
        self.again_from
    }

    /// The rows of the answer are handed over. After the last one this is [`Self::end`].
    ///
    /// # Errors
    /// The sink refused a page, or the run may not go on.
    pub fn answer_end(
        &mut self,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
    ) -> Result<Step, ExecutionError> {
        if !matches!(context.mode, Mode::Sample { .. }) {
            let mut reading = self.reading.take().ok_or(ExecutionError::Configuration)?;
            self.close(&mut reading);
            self.flush(&mut reading, context, outcome)?;
            if let Phase::Measure(measured) = &reading.phase
                && !self.last_answer
                // The next answer, and then the measured ones and that one again.
                && self.requests_to_repeat(&reading, measured.seen).saturating_add(2)
                    > self.limits.requests
            {
                let step = self.leave(&mut reading, context, outcome)?;
                self.reading = Some(reading);
                return Ok(step);
            }
            self.reading = Some(reading);
        }
        if self.last_answer {
            return self.end(context, outcome);
        }
        Ok(Step::More)
    }

    /// Whether a stream is being read.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.reading.is_some()
    }

    /// The run made `requests` requests and has none left for the rest of the rows: what
    /// [`Self::row`] does at a limit.
    ///
    /// # Errors
    /// The stream cannot end here.
    pub fn out_of_requests(
        &mut self,
        context: &mut SourceRunContext<'_>,
        outcome: &mut ExecutionOutcome,
        requests: usize,
    ) -> Result<Step, ExecutionError> {
        self.requests = requests;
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
            Phase::Measure(_) => {
                let through = reading.value.clone().ok_or(ExecutionError::Response)?;
                return self.again(reading, context, outcome, through, false);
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
        if self.in_parts && !reading.early {
            outcome.report.streams_ended.insert(reading.index);
        }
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
                let others = if reading.safe.records > reading.began.records {
                    " after the rows read before it"
                } else if reading.began.records > 0 {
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
        if !matches!(reading.phase, Phase::Measure(_)) {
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
            let began = check_control(context)?;
            let rows = page.rows.len();
            context
                .sink
                .note_replaced(&mut outcome.report, reading.index, &mut page.nulls);
            context.sink.owned_page(reading.index, page.rows)?;
            self.writing += context.clock.elapsed().saturating_sub(began);
            self.written += rows;
            reading.ready -= rows;
            outcome.report.records += rows;
            outcome.report.pages += 1;
            reading.sample.page_sent();
        }
        Ok(())
    }
}

impl Reading {
    /// The answer of a service that holds row `seen`, counted from 0: the last that began before
    /// it or with it.
    fn answer_of(&self, seen: usize) -> usize {
        self.answers
            .partition_point(|answer| answer.seen <= seen)
            .saturating_sub(1)
    }

    /// How long it took until `now` to read what a second reading reads: the statement, or the
    /// answers of a service since the measured value began.
    fn took(&self, now: Duration) -> Duration {
        let began = match &self.phase {
            Phase::Measure(measured) => self.answers.get(self.answer_of(measured.seen)),
            _ => None,
        };
        now.saturating_sub(began.map_or(self.opened_at, |answer| answer.at))
    }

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

/// Put `streams`, which are in the order of the file, in the order of their turns, and note it when
/// that changes which one is first.
fn take_turns(streams: &mut [SelectedStreamDescriptor], turns: &StreamTurns) {
    let first = streams[0].source_index;
    let waited = |index: usize| turns.waited.get(index).copied().unwrap_or(0);
    let mut ranked: Vec<(usize, SelectedStreamDescriptor)> = streams
        .iter()
        .cloned()
        .enumerate()
        .map(|(index, stream)| (waited(index), stream))
        .collect();
    // A stable sort: streams that waited as long keep the order of the file.
    ranked.sort_by_key(|(waited, _)| std::cmp::Reverse(*waited));
    let start = turns.failed % ranked.len();
    ranked.rotate_left(start);
    let (waited_runs, begins_with) = &ranked[0];
    if begins_with.source_index != first {
        super::turns::note(super::turns::Turn {
            stream: crate::commit::stream_label(&begins_with.stream_key),
            waited_runs: *waited_runs,
            failed_runs: turns.failed,
        });
    }
    for (place, (_, stream)) in streams.iter_mut().zip(ranked) {
        *place = stream;
    }
}

/// Whether the run may go on: it is not cancelled, has time left and holds its lease. Gives the
/// time it is.
fn check_control(context: &mut SourceRunContext<'_>) -> Result<Duration, ExecutionError> {
    if context
        .cancellation
        .is_some_and(|signal| signal.is_cancelled())
    {
        return Err(ExecutionError::Cancelled);
    }
    let now = context.clock.elapsed();
    if now >= context.limits.elapsed {
        return Err(ExecutionError::Deadline);
    }
    if let Some(lease) = context.lease_supervisor.as_deref_mut() {
        lease.before_effect(context.clock.now())?;
    }
    Ok(now)
}

#[cfg(test)]
#[path = "../../tests/unit/sources/table_read/tests.rs"]
mod tests;
