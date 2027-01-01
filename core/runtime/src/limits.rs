//! Run limits resolved from a Pipeline's `limits` block.
//!
//! The Pipeline is the only place a run's limits live. Any field left out of `limits`
//! keeps the core default (`Limits::run_default()` for runs, `Limits::default()` for probes).
use std::time::Duration;

use clyote_core::commit::object_run_lease_policy;
use clyote_core::execution::{Limits, PipelineLimits};

/// The least time an output run of a stage needs to start: the shortest run deadline the core
/// accepts for a run (`valid_run_deadline`). The stage checks the time left against it before each
/// output.
pub(crate) const OUTPUT_RUN_MIN: Duration = Duration::from_secs(20);

/// The end of a stage's time limit that its queries and model calls cannot use: the commit tail of
/// the input run, and the least time of the output run of each of its `tables`.
pub fn time_held_back(tables: usize) -> Duration {
    // The tail is the same for every deadline.
    let tail = object_run_lease_policy(OUTPUT_RUN_MIN.as_secs())
        .map_or(Duration::ZERO, |policy| policy.reserved_commit_tail);
    let tables = u32::try_from(tables).unwrap_or(u32::MAX);
    tail.saturating_add(OUTPUT_RUN_MIN.saturating_mul(tables))
}

/// Why a run that has `tables` tables to write cannot commit what it derives within a time limit of
/// `deadline_seconds`; `None` when the limit leaves it time. The words follow "the field is".
pub fn time_limit_too_short(deadline_seconds: u64, tables: usize) -> Option<String> {
    let held = time_held_back(tables).as_secs();
    (deadline_seconds <= held).then(|| {
        format!(
            "{deadline_seconds} s, and a run holds {held} s back to end (10 s, and 20 s for each output table it has to write, {tables} here), so it cannot commit. Set it to at least {}; reading the rows and the calls need their time on top of that.",
            held.saturating_add(1)
        )
    })
}

/// The same before a run, where the tables it will have to write are not known: a run again after one
/// that ended between two tables has fewer than the stage's `tables`. The words are about a run that
/// has all of them to write.
pub fn time_limit_too_short_for_all(deadline_seconds: u64, tables: usize) -> Option<String> {
    let held = time_held_back(tables).as_secs();
    let all = match tables {
        1 => "its output table".to_owned(),
        2 => "both output tables".to_owned(),
        _ => format!("all {tables} output tables"),
    };
    (deadline_seconds <= held).then(|| {
        format!(
            "{deadline_seconds} s, and a run with {all} to write holds {held} s back to end (10 s, and 20 s for each table), so it cannot commit: with rows to ask about, it is refused before its first call. Set it to at least {}; reading the rows and the calls need their time on top of that.",
            held.saturating_add(1)
        )
    })
}

/// The nine command-line limit flags removed in favour of the Pipeline's `limits` block, paired
/// with the Pipeline key that replaces each flag.
pub const REMOVED_LIMIT_FLAGS: &[(&str, &str)] = &[
    ("--max-requests", "limits.max_requests"),
    ("--max-pages", "limits.max_pages"),
    ("--max-records", "limits.max_records"),
    ("--max-response-bytes", "limits.max_response_bytes"),
    ("--max-total-bytes", "limits.max_total_bytes"),
    ("--max-partitions", "limits.max_partitions"),
    ("--max-retries", "limits.max_retries"),
    (
        "--max-retry-delay-seconds",
        "limits.max_retry_delay_seconds",
    ),
    ("--deadline-seconds", "limits.deadline_seconds"),
];

/// The run's limits: the Pipeline's `limits` block, with [`Limits::run_default`] for any field
/// left out.
pub fn run_limits(pipeline: &PipelineLimits) -> Limits {
    resolve_limits(pipeline, Limits::run_default())
}

/// A probe command's limits (`discover`, `sample`, `check`, `read`): the Pipeline's `limits`
/// block, with [`Limits::default`] for any field left out.
pub fn probe_limits(pipeline: &PipelineLimits) -> Limits {
    resolve_limits(pipeline, Limits::default())
}

fn resolve_limits(pipeline: &PipelineLimits, default: Limits) -> Limits {
    Limits {
        requests: pipeline.requests.unwrap_or(default.requests),
        pages: pipeline.pages.unwrap_or(default.pages),
        records: pipeline.records.unwrap_or(default.records),
        response_bytes: pipeline.response_bytes.unwrap_or(default.response_bytes),
        total_bytes: pipeline.total_bytes.unwrap_or(default.total_bytes),
        partitions: pipeline.partitions.unwrap_or(default.partitions),
        retries: pipeline.retries.unwrap_or(default.retries),
        retry_delay: pipeline
            .retry_delay_seconds
            .map_or(default.retry_delay, Duration::from_secs),
        elapsed: pipeline
            .deadline_seconds
            .map_or(default.elapsed, Duration::from_secs),
    }
}

#[cfg(test)]
#[path = "../tests/unit/limits/tests.rs"]
mod tests;
