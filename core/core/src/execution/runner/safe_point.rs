//! Where a run may commit while it reads, and what each stream has not committed yet.
//!
//! A window is one place. A stream marked `oldest_first` has another: between two pages, once the
//! first records of the next page are newer than every record read, so no record up to the
//! greatest one is left to read. A record older than one already read ends that for the stream.

use std::time::Duration;

use super::Runner;
use super::commit_due::{CommitDue, DUE_AFTER_FILES, DUE_AFTER_TABLES, json_bytes};
use super::read_window::Window;
use crate::cursor_notes::{CursorNote, CursorNoteKind};
use crate::execution::cursor::{Cursor, CursorKind, integer_cursor_value};
use crate::execution::cursor_boundary::{BoundaryPoint, boundary_point};
use crate::execution::{Clock, HttpPort, Mode, RecordSink, Result, SyncMode};
use serde_json::{Map, Value};

/// What the run knows of one stream's commits while it reads.
pub(in crate::execution) struct StreamCommits {
    due: CommitDue,
    /// The window being read, when a commit may end between two of its pages.
    pages: Option<Pages>,
    /// A record came out of order: no more commits between pages in this run.
    unsorted: bool,
}

/// One window of a stream that lists the oldest records first.
struct Pages {
    /// Where the window began: the cursor a commit goes back to if the order does not hold.
    from: Value,
    /// The end of the window, when the request names one.
    until: Option<BoundaryPoint>,
    /// A commit between two pages moved the cursor past `from`.
    moved: bool,
    /// The next records are the first of a page that follows a complete one.
    turned: bool,
    /// The greatest cursor value read in this window.
    greatest: Option<BoundaryPoint>,
}

impl StreamCommits {
    fn starting(now: Duration) -> Self {
        Self {
            due: CommitDue::starting(now),
            pages: None,
            unsorted: false,
        }
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether the run may commit between two pages of `window`. Quality checks judge each
    /// commit, so with them the pipeline has to say `often`.
    fn commits_between_pages(&self, window: &Window<'_>) -> bool {
        (self.plan.quality.is_empty() || self.plan.commit_pace.often)
            && matches!(self.mode, Mode::Extract)
            && !window.parent
            && !window.auxiliary
            && !window.schema_sample
            && window.repair.is_none()
            && self.plan.repair.is_none()
            && !self.parallel_worker
            && window.stream.partition.is_none()
            && window.partition.is_empty()
            && window
                .stream
                .cursor
                .as_ref()
                .is_some_and(|cursor| cursor.oldest_first && cursor.kind != CursorKind::SyncToken)
            && self
                .plan
                .selected
                .iter()
                .position(|index| *index == window.index)
                .is_some_and(|position| {
                    self.plan.selected_modes.get(position) == Some(&SyncMode::Incremental)
                })
            && self.sink.wants_checkpoints()
    }

    /// A window is about to be read from its first page.
    pub(super) fn begin_window(&mut self, window: &Window<'_>, interval: &Map<String, Value>) {
        let index = window.index;
        let pages = window
            .stream
            .cursor
            .as_ref()
            .filter(|_| self.commits_between_pages(window))
            .and_then(|cursor| {
                let from = self
                    .cursor_candidates
                    .get(&index)
                    .or_else(|| self.cursor_states.get(&index))
                    .cloned()
                    .or_else(|| interval.get("start_time").cloned())
                    .or_else(|| configured_start(cursor))?;
                let until = interval
                    .get("end_time")
                    .filter(|_| cursor.end_option.is_some())
                    .and_then(|end| boundary_point(cursor, end));
                if let Some(point) = boundary_point(cursor, &from)
                    && let Some((_, boundary)) =
                        self.cursor_boundary.as_mut().filter(|(i, _)| *i == index)
                {
                    boundary.hold(point);
                }
                Some(Pages {
                    from,
                    until,
                    moved: false,
                    turned: false,
                    greatest: None,
                })
            });
        if pages.is_none() && !self.commits.contains_key(&index) {
            return;
        }
        let now = self.clock.elapsed();
        let commits = self
            .commits
            .entry(index)
            .or_insert_with(|| StreamCommits::starting(now));
        commits.pages = pages.filter(|_| !commits.unsorted);
    }

    /// A page of stream `index` is complete and another one follows.
    pub(super) fn page_complete(&mut self, index: usize) {
        if let Some(pages) = self
            .commits
            .get_mut(&index)
            .and_then(|commits| commits.pages.as_mut())
        {
            pages.turned = true;
        }
    }

    /// Judge the order of records about to be written, and commit the ones before them when they
    /// are the first of a page and all newer than every record read.
    pub(super) fn page_safe_point(&mut self, window: &Window<'_>, records: &[Value]) -> Result<()> {
        let index = window.index;
        let Some(cursor) = window.stream.cursor.as_ref() else {
            return Ok(());
        };
        let Some(pages) = self
            .commits
            .get_mut(&index)
            .and_then(|commits| commits.pages.as_mut())
            .filter(|_| !records.is_empty())
        else {
            return Ok(());
        };
        // Only here: a commit never ends inside a page.
        let turned = std::mem::take(&mut pages.turned);
        let before = pages.greatest;
        let mut lowest: Option<BoundaryPoint> = None;
        let mut lower = false;
        // A record without a readable value takes no part in the order.
        for point in records.iter().filter_map(|record| {
            record
                .get(&cursor.field)
                .and_then(|value| boundary_point(cursor, value))
        }) {
            lower |= pages.greatest.is_some_and(|greatest| point < greatest);
            pages.greatest = pages.greatest.max(Some(point));
            lowest = Some(lowest.map_or(point, |lowest| lowest.min(point)));
        }
        if lower {
            return self.stop_page_commits(window, cursor);
        }
        match (before, lowest) {
            // An equal value may still be followed by more of its kind: wait.
            (Some(before), Some(lowest)) if turned && lowest > before => {
                self.commit_between_pages(index, cursor, lowest)
            }
            _ => Ok(()),
        }
    }

    /// Commit every row written, the cursor at the greatest value read, when a commit is due.
    /// `next` is the lowest value of the page that follows.
    fn commit_between_pages(
        &mut self,
        index: usize,
        cursor: &Cursor,
        next: BoundaryPoint,
    ) -> Result<()> {
        let Some(candidate) = self.cursor_candidates.get(&index).cloned() else {
            return Ok(());
        };
        let Some(at) = boundary_point(cursor, &candidate) else {
            return Ok(());
        };
        let committed = self
            .cursor_states
            .get(&index)
            .and_then(|value| boundary_point(cursor, value));
        let now = self.clock.elapsed();
        let every = self.commit_every();
        let Some(commits) = self.commits.get(&index) else {
            return Ok(());
        };
        let past_the_window = commits
            .pages
            .as_ref()
            .and_then(|pages| pages.until)
            .is_some_and(|until| at > until);
        // The cursor never goes behind the one the run began from, and never past the end of
        // the window a source ignored.
        if next <= at
            || committed.is_some_and(|committed| at < committed)
            || past_the_window
            || !commits.due.is_due(now, every)
        {
            return Ok(());
        }
        let records = self.checkpoint_boundary_at(index, Some(&candidate));
        self.commit_cursor(index, candidate, records, false)?;
        if let Some(pages) = self
            .commits
            .get_mut(&index)
            .and_then(|commits| commits.pages.as_mut())
        {
            pages.moved = true;
        }
        Ok(())
    }

    /// The source did not list the oldest records first. Say so once, make no more commits
    /// between pages, and put back a cursor such a commit moved, so a crash from here on skips
    /// nothing.
    fn stop_page_commits(&mut self, window: &Window<'_>, cursor: &Cursor) -> Result<()> {
        let index = window.index;
        let Some(commits) = self.commits.get_mut(&index) else {
            return Ok(());
        };
        commits.unsorted = true;
        let pages = commits.pages.take();
        crate::cursor_notes::note(CursorNote {
            stream: window.stream.metric_stream.to_string(),
            field: cursor.field.clone(),
            kind: CursorNoteKind::NotSorted,
        });
        let Some(pages) = pages.filter(|pages| pages.moved) else {
            return Ok(());
        };
        let records = self
            .cursor_boundary
            .as_ref()
            .filter(|(i, _)| *i == index)
            .map(|(_, boundary)| boundary.records_held())
            .unwrap_or_default();
        self.commit_cursor(index, pages.from, records, false)
            .map(drop)
    }

    /// Count the rows of stream `index` about to reach the sink towards its next commit.
    pub(super) fn count_uncommitted(&mut self, index: usize, records: &[Value]) {
        let between_pages = self
            .commits
            .get(&index)
            .is_some_and(|commits| commits.pages.is_some());
        if records.is_empty()
            || !(self.plan.commit_pace.when_due || between_pages)
            || !matches!(self.mode, Mode::Extract)
            || !self.sink.wants_checkpoints()
        {
            return;
        }
        let now = self.clock.elapsed();
        self.commits
            .entry(index)
            .or_insert_with(|| StreamCommits::starting(now))
            .due
            .wrote(json_bytes(records));
    }

    /// Whether the window of stream `index` that just ended is committed now.
    pub(super) fn window_commit_due(&self, index: usize) -> bool {
        !self.plan.commit_pace.when_due
            || self.commits.get(&index).is_some_and(|commits| {
                commits
                    .due
                    .is_due(self.clock.elapsed(), self.commit_every())
            })
    }

    /// A commit of stream `index` that began at `started` has ended.
    pub(super) fn note_committed(&mut self, index: usize, started: Duration) {
        let ended = self.clock.elapsed();
        if let Some(commits) = self.commits.get_mut(&index) {
            commits.due.committed(started, ended);
        }
    }

    /// The longest rows wait for a commit where they are written.
    fn commit_every(&self) -> Duration {
        if self.plan.destination().is_some() {
            DUE_AFTER_FILES
        } else {
            DUE_AFTER_TABLES
        }
    }
}

/// The value a run with no committed cursor starts an incrementing cursor from, written as the
/// state that sends it again.
fn configured_start(cursor: &Cursor) -> Option<Value> {
    let start = cursor.start_value.as_ref()?;
    if cursor.start_offset == 0 {
        return Some(start.clone());
    }
    let before = integer_cursor_value(start).ok()? - cursor.start_offset;
    i64::try_from(before).ok().map(Value::from)
}
