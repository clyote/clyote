//! What is said about the time the model calls take: how far a run is and, when one of the stage's
//! rates is what it waits for, which; before a run, the least time at that rate; and, where the
//! stage's time limit does not cover that, what a run may do and what to change. A program gets no
//! line about how far a run is.
//!
//! What is said before a run is an estimate, and its words say so: an answer can spare a later call,
//! as one that leaves an operation nothing to read does.

use std::time::{Duration, Instant};

use clyote_enrich::{Checkpoint, EnrichBlock};
use clyote_runtime::derived::run::time_held_back;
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

/// What a stage lets one run do with its calls.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Pace {
    pub(crate) requests_per_minute: u32,
    /// `limits.max_calls_per_run`, which the tables share.
    pub(crate) max_calls_per_run: Option<u64>,
    /// Two where the tokens of a call are counted first, which is a request of the same rate.
    pub(crate) requests_per_call: u64,
    pub(crate) deadline_seconds: u64,
    /// The tables the run has to write, each of which holds back time of the limit.
    pub(crate) tables: usize,
}

impl Pace {
    pub(crate) fn of(block: &EnrichBlock, deadline_seconds: u64) -> Self {
        let counted = block
            .budget
            .as_ref()
            .is_some_and(|budget| budget.max_input_tokens_per_item.is_some());
        Self {
            requests_per_minute: block.rate.requests_per_minute,
            max_calls_per_run: block
                .limits
                .as_ref()
                .and_then(|limits| limits.max_calls_per_run),
            requests_per_call: if counted { 2 } else { 1 },
            deadline_seconds,
            tables: block.outputs.len(),
        }
    }

    /// The sentence that says the least time of a run's calls, or `None` when the rate holds none
    /// of them.
    pub(crate) fn least_time(self, calls_of_tables: &[u64]) -> Option<String> {
        let seconds = self.waiting(calls_of_tables).saturating_mul(60) / self.rate();
        (seconds > 0).then(|| self.sentence(seconds))
    }

    fn rate(self) -> u64 {
        u64::from(self.requests_per_minute.max(1))
    }

    /// The requests of one run that wait for the rate: a table starts with a minute's requests in
    /// hand. The tables make their calls in their order, up to the cap.
    fn waiting(self, calls_of_tables: &[u64]) -> u64 {
        let mut left = self.max_calls_per_run.unwrap_or(u64::MAX);
        calls_of_tables
            .iter()
            .map(|&calls| {
                let made = calls.min(left);
                left -= made;
                made.saturating_mul(self.requests_per_call)
                    .saturating_sub(self.rate())
            })
            .sum()
    }

    fn sentence(self, seconds: u64) -> String {
        let time = match seconds {
            0..120 => format!("{seconds} s"),
            _ => format!("{} min", seconds / 60),
        };
        let (unit, counted) = if self.requests_per_call > 1 {
            (
                "requests",
                ", two for each call, as budget.max_input_tokens_per_item counts its tokens first",
            )
        } else {
            ("calls", "")
        };
        format!(
            "The calls may take at least {time}: {} {unit} a minute (rate.requests_per_minute){counted}.",
            self.rate()
        )
    }
}

/// The least time of a run's calls, with what the run holds back to end, is over the stage's time
/// limit.
#[derive(Debug)]
pub(crate) struct Overrun {
    pace: Pace,
    least_seconds: u64,
    held_back_seconds: u64,
    /// The calls a run may make, where the window needs more.
    cap: Option<u64>,
    /// A time limit with room for the calls and the end of the run, or the most the setting takes;
    /// `None` when they take longer than that.
    suggested: Option<u64>,
}

impl Overrun {
    /// For the calls of each table of a run; `None` while the time limit covers them. A limit at or
    /// under what a run holds back covers no call.
    pub(crate) fn of(pace: Pace, calls_of_tables: &[u64]) -> Option<Self> {
        let seconds = pace.waiting(calls_of_tables).saturating_mul(60);
        let held = time_held_back(pace.tables).as_secs();
        // Rounded up, so a part of a second over the limit is over it.
        let needed = seconds.div_ceil(pace.rate()).saturating_add(held);
        let none_fit =
            pace.deadline_seconds <= held && calls_of_tables.iter().any(|&calls| calls > 0);
        (none_fit || (seconds > 0 && needed > pace.deadline_seconds)).then(|| Self {
            pace,
            least_seconds: seconds / pace.rate(),
            held_back_seconds: held,
            cap: pace
                .max_calls_per_run
                .filter(|&cap| calls_of_tables.iter().sum::<u64>() > cap),
            suggested: (needed <= MAX_DEADLINE_SECONDS).then(|| {
                // A quarter more, for the answers and the rows themselves.
                (needed + needed / 4)
                    .div_ceil(DEADLINE_STEP)
                    .saturating_mul(DEADLINE_STEP)
                    .min(MAX_DEADLINE_SECONDS)
            }),
        })
    }

    /// The least time of the calls, as [`Pace::least_time`] says it.
    pub(crate) fn least_time(&self) -> String {
        self.pace.sentence(self.least_seconds)
    }

    /// What a run of `stage` may do, and what to change.
    pub(crate) fn said(&self, stage: &str) -> String {
        let key = format!("enrich.{stage}.limits.deadline_seconds");
        if self.pace.deadline_seconds <= self.held_back_seconds {
            let room = self.suggested.map_or_else(String::new, |seconds| {
                format!("; {seconds} gives the calls room")
            });
            return format!(
                "The stage's time limit is {} s ({key}), and a run holds {} s back to end, so it cannot commit: a run with rows to ask about is refused before the first call. Set {key} to at least {}{room}.",
                self.pace.deadline_seconds,
                self.held_back_seconds,
                self.held_back_seconds.saturating_add(1)
            );
        }
        let change = match (self.suggested, self.cap) {
            (Some(seconds), None) => format!("To give it room, set {key} to {seconds}."),
            (Some(seconds), Some(cap)) => format!(
                "To give a run room for the {cap} calls of limits.max_calls_per_run, set {key} to {seconds}."
            ),
            (None, _) => format!(
                "The setting takes at most {MAX_DEADLINE_SECONDS}: raise rate.requests_per_minute, or run it more than once."
            ),
        };
        format!(
            "With the {} s a run holds back to end, that is over the stage's time limit of {} s ({key}): the run may stop at the limit and commit nothing. The answers received are kept, so running again goes on. {change}",
            self.held_back_seconds, self.pace.deadline_seconds
        )
    }

    /// The same for a program: the `over_deadline` of a plan.
    pub(crate) fn json(&self, stage: &str) -> Value {
        json!({
            "least_seconds": self.least_seconds,
            "held_back_seconds": self.held_back_seconds,
            "deadline_seconds": self.pace.deadline_seconds,
            "suggested_deadline_seconds": self.suggested,
            "message": if self.least_seconds > 0 {
                format!("{} {}", self.least_time(), self.said(stage))
            } else {
                self.said(stage)
            },
        })
    }
}

#[cfg(test)]
#[path = "../tests/unit/progress.rs"]
mod tests;
