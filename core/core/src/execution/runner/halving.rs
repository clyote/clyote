//! A datetime window too large for the run. When one window alone has used a quarter of the run's
//! requests, pages or records and is not at its end, the run goes back to the stream's last
//! commit and reads on in shorter windows: half as long, or half the time between the lowest and
//! the highest cursor value read, when that is less. So one shrink is enough for records spread
//! evenly, whichever order the source lists them in. After a window that used less than a
//! sixteenth of each limit the step doubles again, up to the manifest's.
//!
//! A burst, many records close together, gives a short span and a step shorter than the time
//! around it needs: the windows there use little and the step doubles back. A burst that the
//! shortest window cannot hold is read on, and the limit ends the stream as it ends any window.
//!
//! It ends: a step shrinks only after a quarter of a limit went into one window, and nothing
//! spent is given back, so that happens three times at most before the limit itself.

use std::collections::VecDeque;

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Map, Value};

use super::Runner;
use super::read_window::Window;
use super::safe_point::Committed;
use super::window::windows_between;
use crate::execution::cursor::{
    Cursor, CursorKind, CursorStep, coarser_than_a_second, parse_cursor_datetime,
};
use crate::execution::{Clock, ExecutionError, HttpPort, Mode, RecordSink, Result};

/// The windows of one stream, so that they can be cut again with another step.
pub(super) struct Steps {
    /// The run before the stream's first request.
    start: Committed,
    /// The start of the first window the run planned and the end of the last one.
    first: Value,
    last: Value,
    /// The plan left windows after `last` to a later run.
    more: bool,
    /// The step in force, once a window was too large.
    shorter: Option<TimeDelta>,
}

/// The windows left after a step changed.
pub(super) struct Cut {
    pub(super) intervals: VecDeque<(Map<String, Value>, usize)>,
    pub(super) more_windows: bool,
    pub(super) last_end: Option<Value>,
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// The windows of stream `index` as planned, from `first` to `last`, with `more` after them.
    pub(super) fn open_steps(&self, index: usize, first: Value, last: Value, more: bool) -> Steps {
        Steps {
            start: self.run_as_it_is(index),
            first,
            last,
            more,
            shorter: None,
        }
    }

    /// The requests, pages and records used before `interval` is read, when the run may read it
    /// again in shorter windows: one stream whose request sends the window's start and end, read
    /// window by window, and a window longer than the shortest step.
    pub(super) fn halvable(
        &self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
    ) -> Option<[usize; 3]> {
        let cursor = window.stream.cursor.as_ref()?;
        (matches!(self.mode, Mode::Extract)
            && self.plan.selected.len() == 1
            && self.plan.repair.is_none()
            && window.repair.is_none()
            && !self.parallel_worker
            && !window.parent
            && !window.auxiliary
            && !window.schema_sample
            && window.partition.is_empty()
            && cursor.kind == CursorKind::Datetime
            && !cursor.data_feed
            && cursor.end_option.is_some()
            && window.stream.repair_requests_interval_start()
            && self.checkpoints(window.stream, window.partition)
            && shorter_step(cursor, interval, None).is_some())
        .then(|| self.used())
    }

    /// Whether a quarter of a limit was used since `began`.
    pub(super) fn took_a_quarter(&self, began: [usize; 3]) -> bool {
        self.used()
            .into_iter()
            .zip(began)
            .zip(self.count_limits())
            .any(|((used, then), limit)| used > then && (used - then).saturating_mul(4) >= limit)
    }

    /// Whether less than a sixteenth of every limit was used since `began`.
    fn took_little(&self, began: [usize; 3]) -> bool {
        self.used()
            .into_iter()
            .zip(began)
            .zip(self.count_limits())
            .all(|((used, then), limit)| used.saturating_sub(then).saturating_mul(16) < limit)
    }

    /// Drop what was read of the window's stream since its last commit, to read `interval` again
    /// in shorter windows. False when the run cannot: the window is then read on.
    pub(super) fn drop_to_halve(
        &mut self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
    ) -> Result<bool> {
        let index = window.index;
        if !self.can_go_back(index)
            || self.usage.partitions() >= self.limits.partitions
            || !self.cut_passes_the_cursor(window, interval)?
            || !self.sink.discard_uncommitted(index)?
        {
            return Ok(false);
        }
        self.ask_to_halve(index);
        Ok(true)
    }

    /// Whether the shorter windows the run can still read end past the committed cursor. Ones
    /// that do not would end the stream behind it.
    fn cut_passes_the_cursor(
        &self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
    ) -> Result<bool> {
        let Some(cursor) = window.stream.cursor.as_ref() else {
            return Ok(false);
        };
        let Some(committed) = window.state.get(&cursor.field) else {
            return Ok(true);
        };
        let committed = parse_cursor_datetime(cursor, committed)?;
        let from = match self.last_commit(window.index) {
            Some((value, true)) => after(cursor, value)?,
            Some((value, false)) => parse_cursor_datetime(cursor, value)?,
            // Where the first window of the run starts.
            None => {
                self.client_side_window(cursor, window.partition, window.state, None)?
                    .0
            }
        };
        let Some(step) = shorter_step(cursor, interval, self.span_read(window.index)) else {
            return Ok(false);
        };
        let left = self
            .limits
            .partitions
            .saturating_sub(self.usage.partitions());
        let next = i32::try_from(left)
            .ok()
            .and_then(|left| step.checked_mul(left))
            .and_then(|span| from.checked_add_signed(span));
        // Further than a date can say is past any cursor.
        let apart = unit(cursor).unwrap_or(cursor.granularity);
        Ok(next.is_none_or(|next| {
            next.checked_sub_signed(apart)
                .is_some_and(|end| end > committed)
        }))
    }

    /// The windows left after [`drop_to_halve`](Self::drop_to_halve) dropped `interval`: from
    /// where the run went back to, in a shorter step.
    pub(super) fn shorten(
        &mut self,
        steps: &mut Steps,
        cursor: &Cursor,
        index: usize,
        interval: &Map<String, Value>,
    ) -> Result<Cut> {
        let step = shorter_step(cursor, interval, self.span_read(index))
            .ok_or(ExecutionError::Configuration)?;
        steps.shorter = Some(step);
        let from = match self.go_back_to_last_commit(index, &steps.start) {
            // The next request starts after a window's end, and at a value between two pages.
            Some((value, true)) => after(cursor, &value)?,
            Some((value, false)) => parse_cursor_datetime(cursor, &value)?,
            None => parse_cursor_datetime(cursor, &steps.first)?,
        };
        self.cut(steps, cursor, from, step)
    }

    /// The windows left in a step twice as long, after `interval` used little of the run since
    /// `began`. `None` when the step stays.
    pub(super) fn lengthen(
        &self,
        steps: &mut Steps,
        cursor: &Cursor,
        interval: &Map<String, Value>,
        began: [usize; 3],
    ) -> Result<Option<Cut>> {
        let longest = match cursor.step {
            Some(CursorStep::Fixed(step)) => step,
            Some(CursorStep::Months(months)) => TimeDelta::days(31 * i64::from(months)),
            None => return Ok(None),
        };
        let Some(step) = steps.shorter.filter(|step| *step < longest) else {
            return Ok(None);
        };
        if !self.took_little(began) || self.usage.partitions() >= self.limits.partitions {
            return Ok(None);
        }
        let step = step
            .checked_add(&step)
            .map_or(longest, |twice| twice.min(longest));
        steps.shorter = Some(step);
        let end = interval
            .get("end_time")
            .ok_or(ExecutionError::Configuration)?;
        self.cut(steps, cursor, after(cursor, end)?, step).map(Some)
    }

    /// The windows of `step` from `from` to the end of those planned, as many as the run can
    /// still read.
    fn cut(
        &self,
        steps: &Steps,
        cursor: &Cursor,
        from: DateTime<Utc>,
        step: TimeDelta,
    ) -> Result<Cut> {
        let (windows, cut_short) = windows_between(
            cursor,
            from,
            parse_cursor_datetime(cursor, &steps.last)?,
            step,
            self.limits
                .partitions
                .saturating_sub(self.usage.partitions()),
        )?;
        let last_end = if cut_short {
            windows
                .last()
                .and_then(|window| window.get("end_time"))
                .cloned()
        } else {
            Some(steps.last.clone())
        };
        Ok(Cut {
            intervals: windows.into_iter().map(|window| (window, 0)).collect(),
            more_windows: steps.more || cut_short,
            last_end,
        })
    }
}

/// How far apart two windows are: one value of a format coarser than a second, and never less
/// than the granularity. `None` for a format of months or years.
fn unit(cursor: &Cursor) -> Option<TimeDelta> {
    let written = match coarser_than_a_second(&cursor.format) {
        None => TimeDelta::zero(),
        Some("minute") => TimeDelta::minutes(1),
        Some("hour") => TimeDelta::hours(1),
        Some("day") => TimeDelta::days(1),
        Some(_) => return None,
    };
    Some(written.max(cursor.granularity))
}

/// The instant one unit after `value`, where the window after it starts.
fn after(cursor: &Cursor, value: &Value) -> Result<DateTime<Utc>> {
    parse_cursor_datetime(cursor, value)?
        .checked_add_signed(unit(cursor).unwrap_or(cursor.granularity))
        .ok_or(ExecutionError::Configuration)
}

/// Half the length of `interval`, or half the time `read` between its lowest and highest cursor
/// value when that is less; in whole units of what the request can say, and no shorter than a
/// day, or the manifest's own step when that is shorter. `None` when it cannot be shorter.
fn shorter_step(
    cursor: &Cursor,
    interval: &Map<String, Value>,
    read: Option<(DateTime<Utc>, DateTime<Utc>)>,
) -> Option<TimeDelta> {
    if cursor.granularity_months != 0 {
        return None;
    }
    let day = TimeDelta::days(1);
    let floor = match cursor.step? {
        CursorStep::Fixed(step) => step.min(day),
        CursorStep::Months(_) => day,
    };
    let apart = unit(cursor)?;
    let at = |key: &str| parse_cursor_datetime(cursor, interval.get(key)?).ok();
    let length = at("end_time")?
        .signed_duration_since(at("start_time")?)
        .checked_add(&apart)?;
    if length <= floor {
        return None;
    }
    let half = read
        .map(|(low, high)| high.signed_duration_since(low) / 2)
        .filter(|half| *half > TimeDelta::zero())
        .map_or(length / 2, |half| half.min(length / 2));
    // A step is whole seconds at least.
    let unit_micros = apart
        .max(TimeDelta::seconds(1))
        .num_microseconds()
        .filter(|micros| *micros > 0)?;
    let units = half.max(floor).num_microseconds()? / unit_micros;
    let step = TimeDelta::microseconds(units.max(1).checked_mul(unit_micros)?);
    (step < length).then_some(step)
}
