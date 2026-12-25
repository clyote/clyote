//! Where a run may commit while it reads, and what each stream has not committed yet.

use std::time::Duration;

use super::Runner;
use super::commit_due::{CommitDue, DUE_AFTER_FILES, DUE_AFTER_TABLES, json_bytes};
use crate::execution::{Clock, HttpPort, Mode, RecordSink};
use serde_json::Value;

/// What the run knows of one stream's commits while it reads.
pub(in crate::execution) struct StreamCommits {
    pub(super) due: CommitDue,
}

impl StreamCommits {
    fn starting(now: Duration) -> Self {
        Self {
            due: CommitDue::starting(now),
        }
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Count the rows of stream `index` about to reach the sink towards its next commit.
    pub(super) fn count_uncommitted(&mut self, index: usize, records: &[Value]) {
        if records.is_empty()
            || !self.plan.commit_pace.when_due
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
