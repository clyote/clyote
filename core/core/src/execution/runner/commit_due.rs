//! When a commit is due while a run reads: often enough that little is lost, seldom enough that
//! committing does not become the run. No I/O: the caller says what was written, what time it is
//! and how long a commit took.

use std::time::Duration;

use serde_json::Value;

/// Rows written since the last commit that make one due: a commit then holds a full part of
/// output, not a small one more.
pub(super) const DUE_BYTES: u64 = 16 * 1024 * 1024;
/// Time after which rows of a database are committed: the most a crash makes the next run
/// read again.
pub(super) const DUE_AFTER_TABLES: Duration = Duration::from_secs(60);
/// The same for files and buckets, where every commit adds objects a reader has to open.
pub(super) const DUE_AFTER_FILES: Duration = Duration::from_secs(300);
/// A commit waits this many times what the last one took, so commits stay under a tenth of a run.
const COMMIT_SHARE: u32 = 10;

/// How `commit_granularity` paces the commits a run makes while it reads.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::execution) struct CommitPace {
    /// A commit waits until one is due; otherwise every window ends with one.
    pub(in crate::execution) when_due: bool,
    /// The pipeline says `often`: it takes commits between pages with quality checks too.
    pub(in crate::execution) often: bool,
    /// No commit between two pages: the pipeline says `window`, which is the end of a window.
    pub(in crate::execution) windows_only: bool,
}

impl CommitPace {
    /// The pace `pipeline` asks for. A pipeline with quality checks keeps a commit after every
    /// window unless it says `often`, and `window` always does.
    pub(in crate::execution) fn of(pipeline: &Value, quality_checks: bool) -> Self {
        let word = pipeline.get("commit_granularity").and_then(Value::as_str);
        let often = word == Some("often");
        Self {
            when_due: often || (word != Some("window") && !quality_checks),
            often,
            windows_only: word == Some("window"),
        }
    }
}

/// What one stream has written since its last commit.
#[derive(Clone, Copy, Debug)]
pub(super) struct CommitDue {
    bytes: u64,
    /// When the last commit ended, or the stream's rows began, on the run's clock.
    since: Duration,
    took: Duration,
}

impl CommitDue {
    pub(super) fn starting(now: Duration) -> Self {
        Self {
            bytes: 0,
            since: now,
            took: Duration::ZERO,
        }
    }

    pub(super) fn wrote(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    /// The rows written since the last commit were dropped.
    pub(super) fn dropped(&mut self) {
        self.bytes = 0;
    }

    /// Whether rows were written since the last commit.
    pub(super) fn holds_rows(&self) -> bool {
        self.bytes > 0
    }

    /// Whether a commit is due at `now`, where rows wait `every` at most. With no rows written
    /// there is none to make.
    pub(super) fn is_due(&self, now: Duration, every: Duration) -> bool {
        let waited = now.saturating_sub(self.since);
        self.holds_rows()
            && (self.bytes >= DUE_BYTES || waited >= every)
            && waited >= self.took.saturating_mul(COMMIT_SHARE)
    }

    /// A commit that began at `started` ended at `ended`.
    pub(super) fn committed(&mut self, started: Duration, ended: Duration) {
        self.bytes = 0;
        self.since = ended;
        self.took = ended.saturating_sub(started);
    }
}

/// The size of `records` written as JSON.
pub(super) fn json_bytes(records: &[Value]) -> u64 {
    struct Count(u64);
    impl std::io::Write for Count {
        fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buffer.len() as u64);
            Ok(buffer.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    // Writing into a counter fails for no value.
    let _ = serde_json::to_writer(&mut count, records);
    count.0
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/commit_due/tests.rs"]
mod tests;
