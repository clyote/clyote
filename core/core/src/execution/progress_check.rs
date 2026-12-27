//! The progress assessment of a run (see [`crate::run_progress`]): what the commit path knows of
//! each selected stream, read against the plan's cursors.
use super::cursor::{Cursor, CursorKind, CursorStep, parse_cursor_datetime};
use super::plan::{ExecutionPlan, SyncMode};
use crate::commit::CursorCheckpoint;
use crate::run_progress::{Reason, RunProgress, StreamFacts, assess};
use chrono::{DateTime, Duration, Months, Timelike, Utc};
use serde_json::Value;
use std::collections::BTreeMap;

/// The longest a calendar-month step is taken to span when deciding whether a cursor lags: a
/// cursor within this much of the run's clock is caught up, so the estimate errs towards silence.
const MONTH_DAYS: i64 = 31;

impl ExecutionPlan {
    /// Assess a run that wrote `records` records before it publishes: each selected stream's
    /// cursor against the checkpoint it began from (`prior`, by source index) and the one the
    /// run observed (`observed`), and, for a stream that moved nothing, whether it was caught up.
    /// The commit path of the core calls it; so does a destination that runs its own commit.
    pub fn assess_progress(
        &self,
        records: u64,
        prior: &BTreeMap<usize, &CursorCheckpoint>,
        observed: &BTreeMap<usize, CursorCheckpoint>,
        now: DateTime<Utc>,
    ) -> RunProgress {
        let facts: Vec<StreamFacts> = self
            .selected
            .iter()
            .zip(&self.selected_modes)
            .zip(&self.selected_stream_keys)
            .map(|((index, mode), key)| {
                let before = prior.get(index).map(|checkpoint| &checkpoint.value);
                let after = observed.get(index).map(|checkpoint| &checkpoint.value);
                StreamFacts {
                    name: crate::commit::stream_label(key),
                    incremental: *mode == SyncMode::Incremental,
                    cursor_advanced: after.is_some_and(|after| before != Some(after)),
                    reason: self.no_progress_reason(*index, before, now),
                }
            })
            .collect();
        crate::run_progress::note_since(
            self.selected
                .iter()
                .zip(&self.selected_modes)
                .zip(&self.selected_stream_keys)
                .filter(|((_, mode), _)| **mode == SyncMode::Incremental)
                .filter_map(|((index, _), key)| {
                    let since = self.read_since(*index, &prior.get(index)?.value)?;
                    Some((crate::commit::stream_label(key), since))
                })
                .collect(),
        );
        assess(records, &facts)
    }

    /// Where incremental stream `index` began to read, given its committed cursor `before`: for a
    /// time, the earliest the state holds less the lookback; else the one value the state holds.
    /// `None` where the state holds nothing a person reads, such as a token or several values.
    fn read_since(&self, index: usize, before: &Value) -> Option<String> {
        let cursor = self
            .streams
            .get(index)
            .and_then(|stream| stream.cursor.as_ref());
        match cursor {
            Some(cursor) if cursor.kind == CursorKind::SyncToken => None,
            Some(cursor) if cursor.kind == CursorKind::Datetime => {
                let from = earliest_cursor_time(cursor, before)?
                    .checked_sub_months(Months::new(cursor.lookback_months))?
                    .checked_sub_signed(cursor.lookback)?;
                Some(
                    if from.num_seconds_from_midnight() == 0 {
                        from.format("%Y-%m-%d")
                    } else {
                        from.format("%Y-%m-%d %H:%M:%S UTC")
                    }
                    .to_string(),
                )
            }
            _ => single_value(before),
        }
    }

    /// Why stream `index` may have moved nothing: its stepped cursor lags the run's clock by more
    /// than a step (`before` is the committed cursor), or a parent it reads has a stepped cursor.
    /// Anything else is a stream that read to the present and found nothing new.
    fn no_progress_reason(
        &self,
        index: usize,
        before: Option<&Value>,
        now: DateTime<Utc>,
    ) -> Reason {
        let Some(stream) = self.streams.get(index) else {
            return Reason::CaughtUp;
        };
        if let Some(cursor) = stream.cursor.as_ref()
            && let Some(step) = step_span(cursor)
            && lags(cursor, before, step, now)
        {
            return Reason::SteppedWindow;
        }
        let stepped_parent = stream.partition.as_ref().is_some_and(|partition| {
            partition.parent_indices().into_iter().any(|parent| {
                self.streams
                    .get(parent)
                    .and_then(|stream| stream.cursor.as_ref())
                    .is_some_and(|cursor| cursor.step.is_some())
            })
        });
        if stepped_parent {
            return Reason::ParentWindow;
        }
        Reason::CaughtUp
    }
}

/// The span of a datetime cursor's step, or `None` for a cursor that reads no windows.
fn step_span(cursor: &Cursor) -> Option<Duration> {
    if cursor.kind != CursorKind::Datetime {
        return None;
    }
    match cursor.step? {
        CursorStep::Fixed(span) => Some(span),
        CursorStep::Months(months) => Some(Duration::days(MONTH_DAYS * i64::from(months))),
    }
}

/// Whether the committed cursor `before` lags `now` by more than one `step`: a window is still
/// to be read. A stream with no committed cursor, or one that does not read as a datetime, has
/// not caught up either.
fn lags(cursor: &Cursor, before: Option<&Value>, step: Duration, now: DateTime<Utc>) -> bool {
    match before.and_then(|value| latest_cursor_time(cursor, value)) {
        Some(at) => now.signed_duration_since(at) > step,
        None => true,
    }
}

/// The latest datetime a cursor state holds: a state is an object keyed by the cursor field, or
/// for a partitioned stream one such object for each partition. `None` when none of them reads.
fn latest_cursor_time(cursor: &Cursor, value: &Value) -> Option<DateTime<Utc>> {
    match value {
        Value::Object(fields) => fields
            .values()
            .filter_map(|value| latest_cursor_time(cursor, value))
            .max(),
        value => parse_cursor_datetime(cursor, value).ok(),
    }
}

/// The earliest datetime a cursor state holds, as [`latest_cursor_time`] reads it.
fn earliest_cursor_time(cursor: &Cursor, value: &Value) -> Option<DateTime<Utc>> {
    match value {
        Value::Object(fields) => fields
            .values()
            .filter_map(|value| earliest_cursor_time(cursor, value))
            .min(),
        value => parse_cursor_datetime(cursor, value).ok(),
    }
}

/// The one value a cursor state holds, when it holds one.
fn single_value(state: &Value) -> Option<String> {
    match state {
        Value::Object(fields) => {
            let mut values = fields.values();
            match (values.next(), values.next()) {
                (Some(only), None) => single_value(only),
                _ => None,
            }
        }
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/progress_check/tests.rs"]
mod tests;
