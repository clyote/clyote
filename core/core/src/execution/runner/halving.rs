//! A datetime window too large for the run. When one window alone has used a quarter of the run's
//! requests, pages or records and is not at its end, the run goes back to the stream's last
//! commit, halves the step and reads the older half first.
//!
//! It ends: a step is halved only after a quarter of a limit went into one window, and nothing
//! spent is given back, so that happens three times at most before the limit itself. From there a
//! window is read as any other, and the limit ends the stream at its last commit.

use std::collections::VecDeque;

use chrono::TimeDelta;
use serde_json::{Map, Value};

use super::Runner;
use super::read_window::Window;
use super::safe_point::Committed;
use super::window::windows_between;
use crate::execution::cursor::{
    Cursor, CursorKind, CursorStep, coarser_than_a_second, parse_cursor_datetime,
};
use crate::execution::{Clock, ExecutionError, HttpPort, Mode, RecordSink, Result};

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// The requests, pages and records used before `interval` is read, when the run may read it
    /// again in halves: one stream whose request sends the window's start and end, read window by
    /// window, and a window longer than the shortest step.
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
            && halved_step(cursor, interval).is_some())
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

    /// Drop what was read of stream `index` since its last commit, to read the window in halves.
    /// False when the run cannot: the window is then read on.
    pub(super) fn drop_to_halve(&mut self, index: usize) -> Result<bool> {
        if !self.can_go_back(index)
            || self.usage.partitions() >= self.limits.partitions
            || !self.sink.discard_uncommitted(index)?
        {
            return Ok(false);
        }
        self.ask_to_halve(index);
        Ok(true)
    }

    /// The windows left after [`drop_to_halve`](Self::drop_to_halve), in steps half as long as
    /// `interval`: from where the run went back to, or from `first` when the stream had not
    /// committed, to `end`. The flag says the run cannot read them all.
    pub(super) fn halved_windows(
        &mut self,
        cursor: &Cursor,
        index: usize,
        interval: &Map<String, Value>,
        start: &Committed,
        first: &Value,
        end: &Value,
    ) -> Result<(VecDeque<(Map<String, Value>, usize)>, bool)> {
        let step = halved_step(cursor, interval).ok_or(ExecutionError::Configuration)?;
        let from = match self.go_back_to_last_commit(index, start) {
            // The next request starts after a window's end, and at a value between two pages.
            Some((value, true)) => parse_cursor_datetime(cursor, &value)?
                .checked_add_signed(cursor.granularity)
                .ok_or(ExecutionError::Configuration)?,
            Some((value, false)) => parse_cursor_datetime(cursor, &value)?,
            None => parse_cursor_datetime(cursor, first)?,
        };
        let (windows, more) = windows_between(
            cursor,
            from,
            parse_cursor_datetime(cursor, end)?,
            step,
            self.limits
                .partitions
                .saturating_sub(self.usage.partitions()),
        )?;
        Ok((
            windows.into_iter().map(|window| (window, 0)).collect(),
            more,
        ))
    }
}

/// Half the length of `interval`, in whole units of what the request can say, and no shorter than
/// a day, or the manifest's own step when that is shorter. `None` when it cannot be shorter.
fn halved_step(cursor: &Cursor, interval: &Map<String, Value>) -> Option<TimeDelta> {
    if cursor.granularity_months != 0 {
        return None;
    }
    let day = TimeDelta::days(1);
    let floor = match cursor.step? {
        CursorStep::Fixed(step) => step.min(day),
        CursorStep::Months(_) => day,
    };
    let unit = match coarser_than_a_second(&cursor.format) {
        None => TimeDelta::seconds(1),
        Some("minute") => TimeDelta::minutes(1),
        Some("hour") => TimeDelta::hours(1),
        Some("day") => day,
        Some(_) => return None,
    }
    .max(cursor.granularity);
    let at = |key: &str| parse_cursor_datetime(cursor, interval.get(key)?).ok();
    let length = at("end_time")?
        .signed_duration_since(at("start_time")?)
        .checked_add(&cursor.granularity)?;
    if length <= floor {
        return None;
    }
    let unit_micros = unit.num_microseconds().filter(|micros| *micros > 0)?;
    let units = (length / 2).max(floor).num_microseconds()? / unit_micros;
    let step = TimeDelta::microseconds(units.max(1).checked_mul(unit_micros)?);
    (step < length).then_some(step)
}
