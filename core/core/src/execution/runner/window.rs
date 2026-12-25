//! The request windows of a stream's datetime cursor, and the window a client-side
//! incremental stream keeps records from.
use super::super as execution;
use super::super::ports::MAX_PARTITIONS;
use super::Runner;
use crate::expression::Context;
use chrono::{DateTime, Utc};
use execution::cursor::{Cursor, CursorKind, CursorStep, parse_cursor_datetime};
use execution::{Clock, ExecutionError, HttpPort, RecordSink, Result, Stream};
use serde_json::{Map, Value};

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// For a parent stream read by a repair, the clock its cursor's start is resolved at; `None`
    /// for every other read. Such a parent is listed from that start up to the present, and its
    /// `end` is not used: a row of the period was loaded at the period's first instant or later,
    /// so its parent was in the list that began that long before, and may have changed since.
    pub(super) fn repair_listing(&self, parent: bool, auxiliary: bool) -> Option<DateTime<Utc>> {
        self.plan
            .repair
            .as_ref()
            .filter(|_| parent && !auxiliary)
            .map(|repair| repair.from.min(self.now))
    }

    /// The inclusive client-side/data-feed window: the committed cursor minus lookback,
    /// floored at the configured start, through the configured end or the run clock.
    pub(super) fn client_side_window(
        &self,
        cursor: &Cursor,
        partition: &Map<String, Value>,
        state: &Map<String, Value>,
        listing: Option<DateTime<Utc>>,
    ) -> Result<(DateTime<Utc>, DateTime<Utc>)> {
        let empty = Map::new();
        let context = Context {
            config: &self.config,
            partition,
            interval: &empty,
            state,
            now: self.now,
        };
        let configured_start = cursor.start.resolve(&Context {
            now: listing.unwrap_or(self.now),
            ..context
        })?;
        let end = match (&cursor.end, listing) {
            (Some(end), None) => end.resolve(&context)?,
            _ => self.now,
        };
        let committed = state
            .get(&cursor.field)
            .map(|value| parse_cursor_datetime(cursor, value))
            .transpose()?;
        let start = lookback_start(cursor, configured_start, committed)?;
        Ok((start, end))
    }

    /// The request windows from the committed cursor (or the start date) to the end, and
    /// whether more windows remain past those returned. A stream that commits a checkpoint
    /// after each window (`checkpointed`) gets as many as the run's partition limit leaves and
    /// reads them, so the next run continues from its last checkpoint; any other stream fails
    /// before its first request when its windows exceed that limit, as it could commit none of
    /// them.
    pub(super) fn cursor_intervals(
        &self,
        stream: &Stream,
        partition: &Map<String, Value>,
        state: &Map<String, Value>,
        checkpointed: bool,
        listing: Option<DateTime<Utc>>,
    ) -> Result<(Vec<Map<String, Value>>, bool)> {
        let mut intervals = vec![Map::new()];
        let Some(cursor) = &stream.cursor else {
            return Ok((intervals, false));
        };
        if cursor.kind == CursorKind::SyncToken {
            if let Some(token) = state.get("token") {
                intervals[0].insert("token".to_owned(), token.clone());
            }
            return Ok((intervals, false));
        }
        if cursor.kind != CursorKind::Datetime {
            return Ok((intervals, false));
        }
        let used = self.usage.partitions();
        let allowed = self.limits.partitions.saturating_sub(used);
        // Windows past the limit, counted and not kept: the refusal says how many are needed.
        let mut over = 0usize;
        let mut more = false;
        let empty = Map::new();
        let context = Context {
            config: &self.config,
            partition,
            interval: &empty,
            state,
            now: self.now,
        };
        let configured_start = cursor.start.resolve(&Context {
            now: listing.unwrap_or(self.now),
            ..context
        })?;
        let configured_end = match (&cursor.end, listing) {
            (Some(end), None) => end.resolve(&context)?,
            _ => self.now,
        };
        let end = configured_end.min(self.now);
        // The committed cursor itself, before the lookback: a window ending at or before it was
        // read already.
        let committed = state
            .get(&cursor.field)
            .map(|value| parse_cursor_datetime(cursor, value))
            .transpose()?;
        // An end date behind the effective start describes an empty range. Clamping the
        // start to the end would create an inclusive request before the saved cursor.
        let mut begin = lookback_start(cursor, configured_start, committed)?;
        intervals.clear();
        while begin < end || (begin == end && !cursor.compare_strictly) {
            let full = intervals.len() >= allowed;
            if full {
                if checkpointed {
                    more = true;
                    break;
                }
                over += 1;
                // One past the most the setting takes says enough.
                if used + intervals.len() + over > MAX_PARTITIONS {
                    break;
                }
            }
            // Each window ends one granularity before the next begins,
            // and the next begins at `begin + step`, whatever the granularity is made of.
            let next = if let Some(step) = cursor.step {
                Some(
                    match step {
                        CursorStep::Fixed(step) => begin.checked_add_signed(step),
                        CursorStep::Months(months) => {
                            begin.checked_add_months(chrono::Months::new(months))
                        }
                    }
                    .ok_or(ExecutionError::Configuration)?,
                )
            } else {
                None
            };
            if !full {
                let upper = match next {
                    Some(next) => next
                        .checked_sub_months(chrono::Months::new(cursor.granularity_months))
                        .and_then(|at| at.checked_sub_signed(cursor.granularity))
                        .ok_or(ExecutionError::Configuration)?
                        .min(end),
                    None => end,
                };
                intervals.push(Map::from_iter([
                    (
                        "start_time".into(),
                        execution::cursor::write_cursor_datetime(cursor, begin).into(),
                    ),
                    (
                        "end_time".into(),
                        execution::cursor::write_cursor_datetime(cursor, upper).into(),
                    ),
                ]));
            }
            match next {
                Some(next) => begin = next,
                None => break,
            }
        }
        if over > 0 {
            return Err(self
                .usage
                .note_fan_out_refusal(used + intervals.len() + over));
        }
        // A client-side filter or a data feed over windows that change nothing in the request
        // would fetch the same data once per window.
        if (cursor.client_side || cursor.data_feed)
            && cursor.step.is_some()
            && cursor.start_option.is_none()
            && cursor.end_option.is_none()
            && intervals.len() > 1
        {
            return Err(ExecutionError::Unsupported);
        }
        // Compare the end that will actually be sent and saved, not its unformatted value:
        // a coarse output format can round an apparently later upper bound back behind state.
        if more && let Some(committed) = committed {
            let progressed = intervals
                .last()
                .and_then(|interval| interval.get("end_time"))
                .and_then(|end| parse_cursor_datetime(cursor, end).ok())
                .is_some_and(|end| end > committed);
            if !progressed {
                return Err(ExecutionError::CheckpointNoProgress);
            }
        }
        Ok((intervals, more))
    }
}

/// The windows of `step` from `begin` to `end`, both asked for, each ending one granularity
/// before the next begins and none longer than the cursor's own step. At most `most`; the flag
/// says that more were left.
pub(super) fn windows_between(
    cursor: &Cursor,
    mut begin: DateTime<Utc>,
    end: DateTime<Utc>,
    step: chrono::Duration,
    most: usize,
) -> Result<(Vec<Map<String, Value>>, bool)> {
    let mut windows = Vec::new();
    let mut more = false;
    while begin < end || (begin == end && !cursor.compare_strictly) {
        if windows.len() >= most {
            more = true;
            break;
        }
        let longest = match cursor.step {
            Some(CursorStep::Fixed(longest)) => begin.checked_add_signed(longest),
            Some(CursorStep::Months(months)) => {
                begin.checked_add_months(chrono::Months::new(months))
            }
            None => None,
        };
        let next = begin
            .checked_add_signed(step)
            .ok_or(ExecutionError::Configuration)?;
        let next = longest.map_or(next, |longest| next.min(longest));
        let upper = next
            .checked_sub_signed(cursor.granularity)
            .ok_or(ExecutionError::Configuration)?
            .min(end);
        windows.push((begin, upper));
        begin = next;
    }
    // A source that refuses an empty window gets the end with the window before it.
    if !more && let Some((_, upper)) = windows.last_mut() {
        *upper = end;
    }
    let windows = windows
        .into_iter()
        .map(|(begin, upper)| {
            Map::from_iter([
                (
                    "start_time".into(),
                    execution::cursor::write_cursor_datetime(cursor, begin).into(),
                ),
                (
                    "end_time".into(),
                    execution::cursor::write_cursor_datetime(cursor, upper).into(),
                ),
            ])
        })
        .collect();
    Ok((windows, more))
}

/// One lower-bound calculation for request windows and local filtering. Calendar months
/// precede the fixed span, as in ISO 8601 date arithmetic. This never mutates state.
fn lookback_start(
    cursor: &Cursor,
    configured_start: DateTime<Utc>,
    committed: Option<DateTime<Utc>>,
) -> Result<DateTime<Utc>> {
    let Some(committed) = committed else {
        return Ok(configured_start);
    };
    let start = committed
        .checked_sub_months(chrono::Months::new(cursor.lookback_months))
        .and_then(|value| value.checked_sub_signed(cursor.lookback))
        .ok_or(ExecutionError::Configuration)?;
    Ok(configured_start.max(start))
}
