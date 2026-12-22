//! What a person is told about the time the model calls take: how far a run is and, when one of
//! the stage's rates is what it waits for, which; and before a run, the least time at that rate.
//! A program gets none of these lines.

use std::time::{Duration, Instant};

use clyote_enrich::Checkpoint;

/// The least time between two lines of a run.
const EVERY: Duration = Duration::from_secs(5);

/// The lines of one table of a run.
pub(crate) struct Progress {
    table: String,
    rows: u64,
    requests_per_minute: u32,
    tokens_per_minute: u64,
    said: Instant,
    held_by_requests: bool,
    held_by_tokens: bool,
}

impl Progress {
    /// Of `rows` rows of `table`, from `now`.
    pub(crate) fn new(
        table: &str,
        rows: u64,
        requests_per_minute: u32,
        tokens_per_minute: u64,
        now: Instant,
    ) -> Self {
        Self {
            table: table.to_owned(),
            rows,
            requests_per_minute,
            tokens_per_minute,
            said: now,
            held_by_requests: false,
            held_by_tokens: false,
        }
    }

    /// The line for `done` rows and `calls` model calls at `now`, with `at` the last checkpoint.
    /// `None` while the last line is recent, and once every row is done: the result says that.
    pub(crate) fn line(
        &mut self,
        done: u64,
        calls: u64,
        at: &Checkpoint,
        now: Instant,
    ) -> Option<String> {
        self.held_by_requests |= at.held_by_requests;
        self.held_by_tokens |= at.held_by_tokens;
        if done >= self.rows || now.duration_since(self.said) < EVERY {
            return None;
        }
        let mut line = format!(
            "  {}: {done} of {} rows, {}",
            clyote_runtime::table::clean(&self.table),
            self.rows,
            clyote_runtime::view::counted(calls, "model call")
        );
        if self.held_by_requests {
            line.push_str(&format!(
                ", held at {} calls a minute (rate.requests_per_minute)",
                self.requests_per_minute
            ));
        } else if self.held_by_tokens {
            line.push_str(&format!(
                ", held at {} tokens a minute (rate.tokens_per_minute)",
                self.tokens_per_minute
            ));
        }
        self.said = now;
        self.held_by_requests = false;
        self.held_by_tokens = false;
        Some(line)
    }
}

/// The least time the calls of each table take at `requests_per_minute`, or `None` when the rate
/// holds none of them: a table starts with a minute's calls in hand and gets the rest at the rate.
pub(crate) fn least_time(
    calls_of_tables: impl IntoIterator<Item = u64>,
    requests_per_minute: u32,
) -> Option<String> {
    let rate = u64::from(requests_per_minute.max(1));
    let seconds: u64 = calls_of_tables
        .into_iter()
        .map(|calls| calls.saturating_sub(rate).saturating_mul(60) / rate)
        .sum();
    let time = match seconds {
        0 => return None,
        1..120 => format!("{seconds} s"),
        _ => format!("{} min", seconds / 60),
    };
    Some(format!(
        "The calls take at least {time}: {rate} calls a minute (rate.requests_per_minute)."
    ))
}

#[cfg(test)]
#[path = "../tests/unit/progress.rs"]
mod tests;
