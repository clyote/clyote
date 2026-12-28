//! Where a run may commit while it reads, and what each stream has not committed yet.
//!
//! A window is one place. A stream marked `oldest_first` has another: between two pages, once the
//! first records of the next page are newer than every record read, so no record up to the
//! greatest one is left to read. A record older than one already read ends that for the stream.
//!
//! A run near one of its limits commits at the next such place and ends the stream there. A run
//! that reaches the limit first goes back to its last commit: it succeeds, with windows left.
//! A window too large for the run goes back the same way, to be read in shorter ones (`halving`).

use std::collections::BTreeMap;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};

use super::checkpoints::is_backfill_limit;
use super::commit_due::{CommitDue, DUE_AFTER_FILES, DUE_AFTER_TABLES, json_bytes};
use super::read_window::Window;
use super::{ExecutionReport, Runner};
use crate::cursor_notes::{CursorNote, CursorNoteKind};
use crate::execution::cursor::{Cursor, CursorKind, integer_cursor_value};
use crate::execution::cursor_boundary::{BoundaryPoint, CursorBoundary, boundary_point};
use crate::execution::{Clock, ExecutionError, HttpPort, Mode, RecordSink, Result};
use crate::product::command::CLI;
use crate::product::env::{TEST_ABORT_AT, crash_point};
use serde_json::{Map, Value};

/// What the run knows of one stream's commits while it reads.
pub(in crate::execution) struct StreamCommits {
    due: CommitDue,
    /// The requests, pages and records the run had used at the last commit.
    used: [usize; 3],
    /// The commits made between two pages.
    page_commits: u32,
    /// Where a limit reached before the next commit takes the stream back to.
    kept: Option<Box<Committed>>,
    /// The window being read, when a commit may end between two of its pages.
    pages: Option<Pages>,
    /// A record came out of order: no more commits between pages in this run.
    unsorted: bool,
    /// The stream has committed in this run.
    committed: bool,
    /// The window being read is to be read again in shorter ones.
    halve: bool,
    /// The lowest and the highest datetime cursor value read in that window.
    span: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

/// The run as of one commit, or as of the stream's start.
pub(super) struct Committed {
    /// The stream's cursor candidate; `None` before the stream has one.
    cursor: Option<Value>,
    /// The cursor the records published last are counted at, and those records.
    boundary: Option<(BoundaryPoint, BTreeMap<String, u32>)>,
    /// A window's end: its request is made, and the next one starts after it.
    after_window: bool,
    report: ExecutionReport,
    cleanups: usize,
    /// The position of the next record, which its raw id is made of.
    ordinal: Option<usize>,
    /// The run's control store published the commit, not the sink.
    control: bool,
}

/// One window of a stream that lists the oldest records first.
struct Pages {
    /// Where the window began: the cursor a commit goes back to if the order does not hold.
    from: Value,
    /// The end of the window, when the request names one.
    until: Option<BoundaryPoint>,
    /// A commit between two pages moved the cursor past `from`, and whether the run's control
    /// store published it.
    moved: Option<bool>,
    /// The next records are the first of a page that follows a complete one.
    turned: bool,
    /// The greatest cursor value read in this window.
    greatest: Option<BoundaryPoint>,
}

impl StreamCommits {
    fn starting(now: Duration, used: [usize; 3]) -> Self {
        Self {
            due: CommitDue::starting(now),
            used,
            page_commits: 0,
            kept: None,
            pages: None,
            unsorted: false,
            committed: false,
            halve: false,
            span: None,
        }
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether the run may commit between two pages of `window`. Quality checks judge each
    /// commit, so with them the pipeline has to say `often`.
    fn commits_between_pages(&self, window: &Window<'_>) -> bool {
        (self.plan.quality.is_empty() || self.plan.commit_pace.often)
            && !self.plan.commit_pace.windows_only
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
            && self.plan.selects_incremental(window.index)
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
                // A window of a lookback read can end behind the committed cursor, where no
                // put-back goes.
                let from = self
                    .cursor_candidates
                    .get(&index)
                    .into_iter()
                    .chain(self.cursor_states.get(&index))
                    .max_by_key(|value| boundary_point(cursor, value))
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
                    moved: None,
                    turned: false,
                    greatest: None,
                })
            });
        if pages.is_none() && !self.commits.contains_key(&index) {
            return;
        }
        let commits = self.commits_of(index);
        commits.pages = pages.filter(|_| !commits.unsorted);
    }

    /// Whether a commit may end between two pages of the window stream `index` is reading.
    pub(super) fn holds_page_commits(&self, index: usize) -> bool {
        self.commits
            .get(&index)
            .is_some_and(|commits| commits.pages.is_some())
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
        let pages = self
            .commits
            .get(&index)
            .and_then(|commits| commits.pages.as_ref());
        let before_the_window = pages
            .and_then(|pages| boundary_point(cursor, &pages.from))
            .is_some_and(|from| at < from);
        let past_the_window = pages
            .and_then(|pages| pages.until)
            .is_some_and(|until| at > until);
        // The cursor never goes behind the one the run began from, nor behind where the window
        // began, which a put-back goes to, and never past the end of the window a source ignored.
        if next <= at
            || committed.is_some_and(|committed| at < committed)
            || before_the_window
            || past_the_window
            || !self.commit_due(index)
        {
            return Ok(());
        }
        let records = self.checkpoint_boundary_at(index, Some(&candidate));
        if let Some(commits) = self.commits.get_mut(&index) {
            commits.page_commits += 1;
        }
        self.abort_at_page_commit("page_commit_before", index);
        let control = self.commit_cursor(index, candidate, records, false)?;
        self.abort_at_page_commit("page_commit_after", index);
        if let Some(pages) = self
            .commits
            .get_mut(&index)
            .and_then(|commits| commits.pages.as_mut())
        {
            pages.moved = Some(control);
        }
        // Near a limit the stream ends here: `stop_after_a_commit` takes this as it takes the
        // limit itself.
        if self.near_a_limit() && self.can_stop_after_a_commit(index)? {
            return Err(ExecutionError::Deadline);
        }
        Ok(())
    }

    /// Stop the process dead at `point` of a commit between pages when the test variable names
    /// `point:N`, the stream's Nth. A shipped build reads no variable (see `crash_point`).
    pub(super) fn abort_at_page_commit(&self, point: &str, index: usize) {
        let Some(named) = crash_point(TEST_ABORT_AT) else {
            return;
        };
        let commit = self
            .commits
            .get(&index)
            .map_or(0, |commits| commits.page_commits);
        if named == format!("{point}:{commit}") {
            std::process::abort();
        }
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
        let Some((pages, control)) = pages.and_then(|pages| pages.moved.map(|c| (pages, c))) else {
            return Ok(());
        };
        let records = self
            .cursor_boundary
            .as_ref()
            .filter(|(i, _)| *i == index)
            .map(|(_, boundary)| boundary.records_held())
            .unwrap_or_default();
        // Rows newer than the cursor to go back to are committed: ending here would have the
        // next run write them again, so only a later commit can end the stream. Forgotten
        // before the put-back: were it to fail, no limit may end the run as a success.
        if let Some(commits) = self.commits.get_mut(&index) {
            commits.kept = None;
        }
        let remedy = put_back_remedy(&window.stream.metric_stream, cursor, &pages.from);
        self.put_cursor_back(index, pages.from, records, control)
            .map_err(|cause| ExecutionError::CursorNotPutBack {
                stream: window.stream.metric_stream.to_string(),
                remedy,
                cause: Box::new(cause),
            })?;
        self.stop_without_staging()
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
        self.commits_of(index).due.wrote(json_bytes(records));
    }

    /// Whether the window of stream `index` that just ended is committed now.
    pub(super) fn window_commit_due(&self, index: usize) -> bool {
        !self.plan.commit_pace.when_due || self.commit_due(index)
    }

    /// A commit of stream `index` that began at `started` has ended.
    pub(super) fn note_committed(&mut self, index: usize, started: Duration) {
        let (ended, used) = (self.clock.elapsed(), self.used());
        if let Some(commits) = self.commits.get_mut(&index) {
            commits.due.committed(started, ended);
            commits.used = used;
        }
    }

    /// Remember the run as of the commit just made, when a limit may end stream `index` there:
    /// the one stream of the run, and not a child, which keeps its own.
    pub(super) fn keep_committed(
        &mut self,
        index: usize,
        cursor: &Value,
        boundary: &BTreeMap<String, u32>,
        after_window: bool,
        control: bool,
    ) {
        if self.plan.selected.len() != 1
            || self.plan.repair.is_some()
            || self
                .plan
                .checkpoint_parent(&self.plan.streams[index])
                .is_some()
        {
            return;
        }
        let kept = Committed {
            cursor: Some(cursor.clone()),
            boundary: self
                .plan
                .execution_stream(index, &self.cursor_states, self.now)
                .cursor
                .as_ref()
                .and_then(|stream| boundary_point(stream, cursor))
                .map(|point| (point, boundary.clone())),
            after_window,
            report: self.report.clone(),
            cleanups: self.async_cleanup_requests.len(),
            ordinal: self.mapped_record_ordinals.get(&index).copied(),
            control,
        };
        let commits = self.commits_of(index);
        commits.committed = true;
        commits.kept = Some(Box::new(kept));
    }

    /// The run as it is, for stream `index` to go back to before its first commit.
    pub(super) fn run_as_it_is(&self, index: usize) -> Committed {
        let boundary = self
            .plan
            .execution_stream(index, &self.cursor_states, self.now)
            .cursor
            .as_ref()
            .zip(self.cursor_states.get(&index))
            .and_then(|(cursor, value)| boundary_point(cursor, value))
            .zip(self.cursor_boundary.as_ref().filter(|(i, _)| *i == index))
            .map(|(point, (_, boundary))| (point, boundary.records_at(point)));
        Committed {
            cursor: self.cursor_candidates.get(&index).cloned(),
            boundary,
            after_window: false,
            report: self.report.clone(),
            cleanups: self.async_cleanup_requests.len(),
            ordinal: self.mapped_record_ordinals.get(&index).copied(),
            control: false,
        }
    }

    /// A window of stream `index` ended and its commit waits. With nothing written since the
    /// last one, a run that reaches a limit can still end here: the empty years before an account
    /// began are not read again.
    pub(super) fn keep_finished(
        &mut self,
        index: usize,
        cursor: &Value,
        boundary: &BTreeMap<String, u32>,
    ) {
        let commits = self.commits.get(&index);
        if commits.is_some_and(|commits| commits.due.holds_rows()) {
            return;
        }
        let control = commits
            .and_then(|commits| commits.kept.as_ref())
            .is_some_and(|kept| kept.control);
        self.keep_committed(index, cursor, boundary, true, control);
    }

    /// Note the cursor values of the window about to be read, from none.
    pub(super) fn watch_span(&mut self, index: usize) {
        self.commits_of(index).span = None;
    }

    /// Records of stream `index` were read with cursor values from `low` to `high`.
    pub(super) fn note_span(&mut self, index: usize, (low, high): (DateTime<Utc>, DateTime<Utc>)) {
        if let Some(commits) = self.commits.get_mut(&index) {
            let (from, to) = commits.span.unwrap_or((low, high));
            commits.span = Some((from.min(low), to.max(high)));
        }
    }

    pub(super) fn span_read(&self, index: usize) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        self.commits.get(&index).and_then(|commits| commits.span)
    }

    /// Whether the stream still knows where to go back to: it has not committed, or the commit
    /// kept is one it can return to.
    pub(super) fn can_go_back(&self, index: usize) -> bool {
        self.commits
            .get(&index)
            .is_none_or(|commits| commits.kept.is_some() || !commits.committed)
    }

    /// The cursor of the commit the stream would go back to, and whether it ends a window.
    pub(super) fn last_commit(&self, index: usize) -> Option<(&Value, bool)> {
        let kept = self.commits.get(&index)?.kept.as_ref()?;
        kept.cursor
            .as_ref()
            .map(|cursor| (cursor, kept.after_window))
    }

    /// Ask for the window being read to be read again in shorter ones.
    pub(super) fn ask_to_halve(&mut self, index: usize) {
        let commits = self.commits_of(index);
        commits.halve = true;
        commits.due.dropped();
    }

    /// Whether that was asked, once.
    pub(super) fn halving_asked(&mut self, index: usize) -> bool {
        self.commits
            .get_mut(&index)
            .is_some_and(|commits| std::mem::take(&mut commits.halve))
    }

    /// Put the run back to the stream's last commit, or to `start` when it made none. Returns
    /// the commit's cursor, and whether it ends a window; `None` for `start`.
    pub(super) fn go_back_to_last_commit(
        &mut self,
        index: usize,
        start: &Committed,
    ) -> Option<(Value, bool)> {
        let kept = self
            .commits
            .get_mut(&index)
            .and_then(|commits| commits.kept.take());
        let remaining = self.report.windows_remaining;
        self.go_back(index, kept.as_deref().unwrap_or(start));
        // The stream reads on.
        self.report.windows_remaining = remaining;
        let from = kept
            .as_ref()
            .and_then(|kept| kept.cursor.clone().map(|value| (value, kept.after_window)));
        if let Some(commits) = self.commits.get_mut(&index) {
            commits.kept = kept;
        }
        from
    }

    /// Put the run's record of stream `index` back to `kept`: what was read after it is left out.
    /// The requests, pages and partitions spent since stay counted.
    fn go_back(&mut self, index: usize, kept: &Committed) {
        if let Some((_, boundary)) = self.cursor_boundary.as_mut().filter(|(i, _)| *i == index) {
            *boundary = kept
                .boundary
                .as_ref()
                .map_or_else(CursorBoundary::default, |(point, records)| {
                    CursorBoundary::restore(*point, records.clone())
                });
        }
        match &kept.cursor {
            Some(cursor) => self.cursor_candidates.insert(index, cursor.clone()),
            None => self.cursor_candidates.remove(&index),
        };
        self.async_cleanup_requests.truncate(kept.cleanups);
        // Rows read again take the positions of the ones left out: the pointer counts only the
        // committed ones, so a run that goes on after this one starts there.
        match kept.ordinal {
            Some(ordinal) => self.mapped_record_ordinals.insert(index, ordinal),
            None => self.mapped_record_ordinals.remove(&index),
        };
        self.report = self.report_as_committed(kept.report.clone());
    }

    /// A limit ended the read of stream `index`: with a commit in this run the stream ends there,
    /// and the run succeeds with windows remaining. What was read after the commit is left out.
    pub(super) fn stop_after_a_commit(
        &mut self,
        index: usize,
        error: ExecutionError,
    ) -> Result<()> {
        if !is_backfill_limit(&error)
            || self.never_fits(&error)
            || !self.can_stop_after_a_commit(index)?
        {
            return Err(error);
        }
        let Some(kept) = self
            .commits
            .get_mut(&index)
            .and_then(|commits| commits.kept.take())
        else {
            return Err(error);
        };
        self.go_back(index, &kept);
        // The sink of a commit the control store published still holds the rows after it.
        self.report.discard_checkpoint_tail = kept.control;
        self.leave_windows(index);
        Ok(())
    }

    /// Whether `error` is a response or a page that no run could hold, not a limit of this run.
    fn never_fits(&self, error: &ExecutionError) -> bool {
        matches!(error.primary_error(), ExecutionError::Budget)
            && (self.usage.oversized_response()
                || self.usage.memory().metrics().rejections > 0
                || self.usage.parent_refusals() > 0)
    }

    /// Note a response over its grant of `granted` bytes. One granted the whole of
    /// `limits.max_response_bytes` fits in no run; a smaller grant was what `max_total_bytes`
    /// had left.
    pub(super) fn note_over_grant(&self, granted: usize) {
        if granted >= self.limits.response_bytes {
            self.usage.note_oversized_response();
        }
    }

    /// Whether stream `index` may end at its last commit: one that moved its cursor, and a sink
    /// that can leave out what it wrote since.
    fn can_stop_after_a_commit(&mut self, index: usize) -> Result<bool> {
        let plan = self.plan;
        let Some((kept, cursor)) = self
            .commits
            .get(&index)
            .and_then(|commits| commits.kept.as_ref())
            .zip(
                plan.execution_stream(index, &self.cursor_states, self.now)
                    .cursor
                    .as_ref(),
            )
        else {
            return Ok(false);
        };
        let began = self
            .cursor_states
            .get(&index)
            .and_then(|value| boundary_point(cursor, value));
        // A commit that did not move the cursor would make the next run repeat this one.
        if kept
            .cursor
            .as_ref()
            .and_then(|value| boundary_point(cursor, value))
            .is_none_or(|at| began.is_some_and(|began| at <= began))
        {
            return Ok(false);
        }
        let control = kept.control;
        // Rows are counted when a commit waits until it is due: with none written since the
        // last one, the sink has nothing to leave out.
        let nothing_written = self.plan.commit_pace.when_due
            && self
                .commits
                .get(&index)
                .is_some_and(|commits| !commits.due.holds_rows());
        Ok(nothing_written || self.sink.discard_uncommitted(index)? || control)
    }

    /// Whether the run has used its soft share (`limits.soft_stop`) of its time, requests, pages
    /// or records.
    fn near_a_limit(&self) -> bool {
        self.plan.soft_stop < 1.0 && (self.soft_stop_reached() || self.near_a_count_limit())
    }

    /// Whether the run has used that share of its requests, pages or records.
    pub(super) fn near_a_count_limit(&self) -> bool {
        self.used()
            .into_iter()
            .zip(self.count_limits())
            .any(|(used, limit)| used as f64 >= limit as f64 * self.plan.soft_stop)
    }

    pub(super) fn used(&self) -> [usize; 3] {
        [
            self.usage.requests(),
            self.usage.pages(),
            self.usage.records(),
        ]
    }

    pub(super) fn count_limits(&self) -> [usize; 3] {
        [self.limits.requests, self.limits.pages, self.limits.records]
    }

    fn commits_of(&mut self, index: usize) -> &mut StreamCommits {
        let (now, used) = (self.clock.elapsed(), self.used());
        self.commits
            .entry(index)
            .or_insert_with(|| StreamCommits::starting(now, used))
    }

    /// Whether the rows of stream `index` are committed at this safe point. A tenth of a limit
    /// used since the last commit counts as waiting long enough: a run that reaches a limit
    /// then has a commit to end at.
    fn commit_due(&self, index: usize) -> bool {
        let Some(commits) = self.commits.get(&index) else {
            return false;
        };
        if !commits.due.holds_rows() {
            return false;
        }
        // A test that stops the process at the Nth commit between pages cannot count on how long
        // the commit before it took.
        let stops_at_one =
            crash_point(TEST_ABORT_AT).is_some_and(|point| point.starts_with("page_commit_"));
        if stops_at_one || self.near_a_limit() {
            return true;
        }
        let a_tenth = self
            .used()
            .into_iter()
            .zip(commits.used)
            .zip(self.count_limits())
            .any(|((used, then), limit)| used > then && (used - then).saturating_mul(10) >= limit);
        let every = if a_tenth {
            Duration::ZERO
        } else {
            let destination = if self.plan.destination().is_some() {
                DUE_AFTER_FILES
            } else {
                DUE_AFTER_TABLES
            };
            destination.min(self.limits.elapsed / 10)
        };
        commits.due.is_due(self.clock.elapsed(), every)
    }
}

/// The command that reads the records left behind a cursor that could not go back to `from`.
fn put_back_remedy(stream: &str, cursor: &Cursor, from: &Value) -> String {
    match boundary_point(cursor, from) {
        Some(BoundaryPoint::Time(from)) => format!(
            "{CLI} repair pipeline <pipeline>.{stream} --from {} --plan",
            from.to_rfc3339_opts(SecondsFormat::Secs, true)
        ),
        // A repair needs a datetime cursor.
        _ => format!("{CLI} reset state pipeline <pipeline>.{stream}"),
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
