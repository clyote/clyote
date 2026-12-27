//! The date windows of a sample: an empty one does not take the place of a page with records, and
//! the report says which dates were read.
use super::super as execution;
use super::Runner;
use execution::cursor::parse_cursor_datetime;
use execution::{Clock, HttpPort, Mode, RecordSink, Stream};
use serde_json::{Map, Value};

/// What a sample had of a stream before it read a window of it.
#[derive(Clone, Copy)]
pub(super) struct BeforeWindow {
    pages: usize,
    records: usize,
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// `None` when the run is no sample.
    pub(super) fn before_sample_window(&self, index: usize) -> Option<BeforeWindow> {
        matches!(self.mode, Mode::Sample { .. }).then(|| BeforeWindow {
            pages: self.usage.sample_pages_used(index),
            records: self.report.records,
        })
    }

    /// A window of the sample was read to its end.
    pub(super) fn sample_window_read(
        &mut self,
        stream: &Stream,
        index: usize,
        interval: &Map<String, Value>,
        before: BeforeWindow,
    ) {
        if !self.note_dates_read(stream, index, interval) {
            return;
        }
        // Half of the run's limits stay for the streams that have rows, and half of its time:
        // a sample that stops here shows what it has, one that runs out of time shows nothing.
        let room = self.usage.pages() < self.limits.pages / 2
            && self.usage.requests() < self.limits.requests / 2
            && self.clock.elapsed().saturating_sub(self.start) < self.limits.elapsed / 2
            && self.http.may_pass_sample_window(&stream.metric_stream);
        let found = self.report.records > before.records;
        if self
            .usage
            .settle_sample_window(index, before.pages, found, room)
        {
            self.http.sample_window_passed(&stream.metric_stream);
        }
    }

    /// The sample of the stream ended at this window; `left` says that others follow it.
    pub(super) fn sample_stopped(
        &mut self,
        stream: &Stream,
        index: usize,
        interval: &Map<String, Value>,
        before: BeforeWindow,
        left: bool,
    ) {
        let read = self.usage.sample_pages_used(index) > before.pages;
        let dated = if read {
            self.note_dates_read(stream, index, interval)
        } else {
            dates_of(stream, interval).is_some()
        };
        if dated && (left || !read) {
            self.report.windows_remaining = true;
            self.report.incomplete_streams.insert(index);
        }
    }

    /// `false` when the window has no dates.
    fn note_dates_read(
        &mut self,
        stream: &Stream,
        index: usize,
        interval: &Map<String, Value>,
    ) -> bool {
        let Some((from, to)) = dates_of(stream, interval) else {
            return false;
        };
        self.report.note_dates_read(index, from, to);
        true
    }
}

/// The first and last day of a date window.
fn dates_of(stream: &Stream, interval: &Map<String, Value>) -> Option<(String, String)> {
    let cursor = stream.cursor.as_ref()?;
    let day = |key: &str| {
        let at = parse_cursor_datetime(cursor, interval.get(key)?).ok()?;
        Some(at.format("%Y-%m-%d").to_string())
    };
    Some((day("start_time")?, day("end_time")?))
}
