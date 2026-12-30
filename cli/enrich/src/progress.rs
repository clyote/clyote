//! What is said about the time the model calls take: how far a run is and, when one of the stage's
//! rates is what it waits for, which; before a run, the least time at that rate; and, where that is
//! over the stage's time limit, that no run of them can end. A program gets no line about how far a
//! run is.

use std::time::{Duration, Instant};

use clyote_enrich::Checkpoint;
use serde_json::{Value, json};

/// The least time between two lines of a run.
const EVERY: Duration = Duration::from_secs(5);

/// The most `limits.deadline_seconds` of a stage takes.
const MAX_DEADLINE_SECONDS: u64 = 86_400;

/// A suggested time limit is a whole number of these.
const DEADLINE_STEP: u64 = 300;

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

/// The calls of `calls_of_tables` that one run makes, table by table: the tables share
/// `max_calls_per_run`, in their order.
fn within_cap(
    calls_of_tables: impl IntoIterator<Item = u64>,
    max_calls_per_run: Option<u64>,
) -> impl Iterator<Item = u64> {
    let mut left = max_calls_per_run.unwrap_or(u64::MAX);
    calls_of_tables.into_iter().map(move |calls| {
        let made = calls.min(left);
        left -= made;
        made
    })
}

/// The least seconds the calls of one run take at `requests_per_minute`: a table starts with a
/// minute's calls in hand and gets the rest at the rate.
fn least_seconds(
    calls_of_tables: impl IntoIterator<Item = u64>,
    max_calls_per_run: Option<u64>,
    requests_per_minute: u32,
) -> u64 {
    let rate = u64::from(requests_per_minute.max(1));
    within_cap(calls_of_tables, max_calls_per_run)
        .map(|calls| calls.saturating_sub(rate).saturating_mul(60) / rate)
        .sum()
}

/// The sentence that says the least time of a run's calls, or `None` when the rate holds none of
/// them.
pub(crate) fn least_time(
    calls_of_tables: impl IntoIterator<Item = u64>,
    max_calls_per_run: Option<u64>,
    requests_per_minute: u32,
) -> Option<String> {
    let seconds = least_seconds(calls_of_tables, max_calls_per_run, requests_per_minute);
    (seconds > 0).then(|| sentence(seconds, requests_per_minute))
}

fn sentence(seconds: u64, requests_per_minute: u32) -> String {
    let time = match seconds {
        0..120 => format!("{seconds} s"),
        _ => format!("{} min", seconds / 60),
    };
    let rate = requests_per_minute.max(1);
    format!("The calls take at least {time}: {rate} calls a minute (rate.requests_per_minute).")
}

/// The calls of one run cannot all be made within the stage's time limit, so the run ends at it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Overrun {
    least_seconds: u64,
    deadline_seconds: u64,
    requests_per_minute: u32,
    /// A time limit that covers the calls with room to spare, or the most the setting takes;
    /// `None` when the calls take longer than that.
    suggested: Option<u64>,
}

impl Overrun {
    /// `None` while the least time of the calls is within `deadline_seconds`.
    pub(crate) fn of(
        calls_of_tables: impl IntoIterator<Item = u64>,
        max_calls_per_run: Option<u64>,
        requests_per_minute: u32,
        deadline_seconds: u64,
    ) -> Option<Self> {
        let least = least_seconds(calls_of_tables, max_calls_per_run, requests_per_minute);
        (least > deadline_seconds).then(|| Self {
            least_seconds: least,
            deadline_seconds,
            requests_per_minute,
            suggested: (least < MAX_DEADLINE_SECONDS).then(|| {
                // A quarter more, for the answers and the rows themselves.
                (least + least / 4)
                    .div_ceil(DEADLINE_STEP)
                    .saturating_mul(DEADLINE_STEP)
                    .min(MAX_DEADLINE_SECONDS)
            }),
        })
    }

    /// The least time of the calls, as [`least_time`] says it.
    pub(crate) fn least_time(&self) -> String {
        sentence(self.least_seconds, self.requests_per_minute)
    }

    /// What follows from it for `stage`, and what to change.
    pub(crate) fn said(&self, stage: &str) -> String {
        let key = format!("enrich.{stage}.limits.deadline_seconds");
        let change = match self.suggested {
            Some(seconds) => format!("To finish in one run, set {key} to {seconds}."),
            None => format!(
                "The setting takes at most {MAX_DEADLINE_SECONDS}: raise rate.requests_per_minute, or run again until it ends."
            ),
        };
        format!(
            "That is over the stage's time limit of {} s ({key}): the run stops at the limit and commits nothing. The answers received are kept, so running again goes on. {change}",
            self.deadline_seconds
        )
    }

    /// The same for a program: the `over_deadline` of a plan.
    pub(crate) fn json(&self, stage: &str) -> Value {
        json!({
            "least_seconds": self.least_seconds,
            "deadline_seconds": self.deadline_seconds,
            "suggested_deadline_seconds": self.suggested,
            "message": format!("{} {}", self.least_time(), self.said(stage)),
        })
    }
}

#[cfg(test)]
#[path = "../tests/unit/progress.rs"]
mod tests;
