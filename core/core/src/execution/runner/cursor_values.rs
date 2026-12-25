//! What the cursor values of the records read say: how many cannot be read, and whether they are
//! finer than the window's granularity or than the format the cursor is sent in. Counts and field
//! names only, never a value.
use super::super as execution;
use super::read_window::Window;
use super::{CursorValues, Runner};
use crate::cursor_notes::{CursorNote, CursorNoteKind};
use chrono::{DateTime, Datelike, NaiveTime, Utc};
use execution::cursor::{
    Cursor, CursorKind, FormatUnit, format_unit, integer_cursor_value, parse_cursor_datetime,
    parse_one, write_cursor_datetime,
};
use execution::{Clock, ExecutionError, HttpPort, Mode, RecordSink, Result, SyncMode};
use serde_json::Value;
use std::collections::BTreeMap;

impl execution::ExecutionPlan {
    /// What the declarations already show, before any run: a format the stream reads holds a
    /// finer time than the one it sends, under `append`, or than the granularity between windows;
    /// or `oldest_first` under pages that a change at the source moves.
    #[must_use]
    pub fn cursor_format_warnings(&self) -> Vec<CursorNote> {
        let mut found = Vec::new();
        for (position, &index) in self.selected.iter().enumerate() {
            if self.selected_modes.get(position) != Some(&SyncMode::Incremental) {
                continue;
            }
            let Some(stream) = self.streams.get(index) else {
                continue;
            };
            let Some(cursor) = stream.cursor.as_ref() else {
                continue;
            };
            let mut note = |kind| {
                found.push(CursorNote {
                    stream: stream.metric_stream.to_string(),
                    field: cursor.field.clone(),
                    kind,
                });
            };
            if cursor.oldest_first
                && stream
                    .pagination
                    .as_ref()
                    .is_some_and(|pagination| pagination.counts_position())
            {
                note(CursorNoteKind::CountedPages);
            }
            if cursor.kind != CursorKind::Datetime {
                continue;
            }
            let read: Vec<FormatUnit> = cursor
                .input_formats
                .iter()
                .filter_map(|format| format_unit(format))
                .collect();
            let granularity = if cursor.granularity_months > 0 {
                Some(FormatUnit::Months(cursor.granularity_months))
            } else {
                cursor
                    .granularity
                    .num_microseconds()
                    .filter(|unit| *unit > 0)
                    .map(FormatUnit::Micros)
            };
            if cursor.step.is_some()
                && stream.repair_requests_interval_end()
                && let Some(granularity) = granularity
                && read.iter().any(|unit| unit.finer_than(granularity))
            {
                note(CursorNoteKind::FinerThanGranularity);
            }
            if self.selected_destination_write_modes().get(position)
                == Some(&crate::commit::WriteMode::Append)
                && !cursor.client_side
                && !cursor.data_feed
                && stream.repair_requests_interval_start()
                && let Some(unit) = execution::cursor::coarser_than_a_second(&cursor.format)
                && let Some(sent) = format_unit(&cursor.format)
                && read.iter().any(|read| read.finer_than(sent))
            {
                note(CursorNoteKind::CoarserFormat { unit });
            }
        }
        found
    }

    /// Refuse a read of stream `index` that met values in another form and not one it could read:
    /// the saved cursor would never move again. Values that are all missing or null are only
    /// counted: that is a normal record.
    pub(super) fn require_readable_cursor(&self, index: usize, seen: &CursorValues) -> Result<()> {
        if seen.readable == 0 && seen.other_form > 0 {
            return Err(unreadable(&self.streams[index]));
        }
        Ok(())
    }

    /// Note for the caller what the cursor values of stream `index` showed in the whole run.
    pub(super) fn note_cursor_values(
        &self,
        index: usize,
        seen: &CursorValues,
        cursor_states: &BTreeMap<usize, Value>,
        now: DateTime<Utc>,
    ) {
        let stream = self.execution_stream(index, cursor_states, now);
        let Some(cursor) = stream.cursor.as_ref() else {
            return;
        };
        let note = |kind| {
            crate::cursor_notes::note(CursorNote {
                stream: stream.metric_stream.to_string(),
                field: cursor.field.clone(),
                kind,
            });
        };
        if cursor.oldest_first
            && self.selects_incremental(index)
            && stream
                .pagination
                .as_ref()
                .is_some_and(|pagination| pagination.counts_position())
        {
            note(CursorNoteKind::CountedPages);
        }
        if seen.unreadable > 0 {
            note(CursorNoteKind::Unreadable {
                records: seen.unreadable,
            });
        }
        if seen.finer_than_granularity {
            note(CursorNoteKind::FinerThanGranularity);
        }
        if seen.finer_than_format
            && let Some(unit) = execution::cursor::coarser_than_a_second(&cursor.format)
        {
            note(CursorNoteKind::CoarserFormat { unit });
        }
    }
}

fn unreadable(stream: &execution::Stream) -> ExecutionError {
    ExecutionError::CursorUnreadable {
        stream: stream.metric_stream.to_string(),
        field: stream
            .cursor
            .as_ref()
            .map(|cursor| cursor.field.clone())
            .unwrap_or_default(),
    }
}

/// The cursor values of one response page, judged once the whole page is read.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct PageCursor {
    /// Records whose value was read, and the ones removed after it was read.
    readable: usize,
    /// Records with a value in a form the cursor does not read.
    other_form: usize,
}

impl PageCursor {
    pub(super) fn with_removed(mut self, read: usize) -> Self {
        self.readable += read;
        self
    }

    pub(super) fn add(&mut self, other: Self) {
        self.readable += other.readable;
        self.other_form += other.other_form;
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Count a whole page for the stream, and refuse it when it holds two or more values in another
    /// form and not one that can be read: the source changed the form, or the cursor names it
    /// wrong. One such record alone says nothing of the others (a page of a detail stream is one
    /// record), so the end of the read judges it: [`execution::ExecutionPlan::require_readable_cursor`].
    pub(super) fn settle_page_cursor(
        &mut self,
        window: &Window<'_>,
        page: PageCursor,
    ) -> Result<()> {
        if page.readable > 0 || page.other_form > 0 {
            self.report
                .cursor_values_by_stream
                .entry(window.index)
                .or_default()
                .merge(CursorValues {
                    readable: page.readable,
                    other_form: page.other_form,
                    ..CursorValues::default()
                });
        }
        if page.readable == 0 && page.other_form > 1 {
            return Err(unreadable(window.stream));
        }
        Ok(())
    }

    /// Read the cursor value of each record of a batch where the cursor moves from the records,
    /// and count in the report what is to be said of them.
    pub(super) fn observe_cursor_values(
        &mut self,
        window: &Window<'_>,
        records: &[Value],
    ) -> Result<PageCursor> {
        let mut page = PageCursor::default();
        if window.parent
            || window.repair.is_some()
            || !matches!(self.mode, Mode::Extract | Mode::Read)
        {
            return Ok(page);
        }
        let Some(position) = self.plan.selected.iter().position(|i| *i == window.index) else {
            return Ok(page);
        };
        if self.plan.selected_modes[position] != SyncMode::Incremental {
            return Ok(page);
        }
        let stream = window.stream;
        let Some(cursor) = stream
            .cursor
            .as_ref()
            .filter(|cursor| cursor.kind != CursorKind::SyncToken)
        else {
            return Ok(page);
        };
        // Records can fall between two windows only when a request says where its window ends.
        let windowed = cursor.step.is_some() && stream.repair_requests_interval_end();
        // An append writes again what a request starting at a coarser date reads again.
        let repeats = matches!(self.mode, Mode::Extract)
            && self.plan.selected_destination_write_modes().get(position)
                == Some(&crate::commit::WriteMode::Append)
            && !cursor.client_side
            && !cursor.data_feed
            && stream.repair_requests_interval_start()
            && execution::cursor::coarser_than_a_second(&cursor.format).is_some();
        let mut seen = CursorValues::default();
        let mut span: Option<(DateTime<Utc>, DateTime<Utc>)> = None;
        for record in records {
            let value = record
                .get(&cursor.field)
                .filter(|value| !value.is_null() && value.as_str() != Some(""));
            let Some(value) = value else {
                seen.unreadable += 1;
                continue;
            };
            let at = match cursor.kind {
                CursorKind::Datetime => parse_cursor_datetime(cursor, value).ok().map(Some),
                _ => integer_cursor_value(value).ok().map(|_| None),
            };
            let Some(at) = at else {
                seen.unreadable += 1;
                page.other_form += 1;
                continue;
            };
            page.readable += 1;
            if let Some(at) = at {
                let (low, high) = span.unwrap_or((at, at));
                span = Some((low.min(at), high.max(at)));
                seen.finer_than_granularity |= windowed && !on_granularity(cursor, at);
                seen.finer_than_format |= repeats && !sent_whole(cursor, at);
            }
        }
        if let Some(span) = span {
            self.note_span(window.index, span);
        }
        if seen != CursorValues::default() {
            self.report
                .cursor_values_by_stream
                .entry(window.index)
                .or_default()
                .merge(seen);
        }
        Ok(page)
    }
}

/// Whether `at` is a whole number of the cursor's granularity, so that no record dated like it
/// falls between the end of one window and the start of the next. A granularity of a day or more
/// asks for midnight; of months, for the first of the month.
fn on_granularity(cursor: &Cursor, at: DateTime<Utc>) -> bool {
    if cursor.granularity_months > 0 {
        return at.time() == NaiveTime::MIN
            && at.day() == 1
            && at
                .month0()
                .is_multiple_of(cursor.granularity_months.min(12));
    }
    match cursor.granularity.num_microseconds() {
        Some(unit) if unit >= 86_400_000_000 => at.time() == NaiveTime::MIN,
        Some(unit) if unit > 0 => at.timestamp_micros().rem_euclid(unit) == 0,
        _ => true,
    }
}

/// Whether the format the cursor is sent in holds `at` whole.
fn sent_whole(cursor: &Cursor, at: DateTime<Utc>) -> bool {
    parse_one(
        &cursor.format,
        &Value::String(write_cursor_datetime(cursor, at)),
    ) == Some(at)
}
