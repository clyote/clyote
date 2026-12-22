//! `extract.parallel` of a Pipeline: how many requests the run makes to the source at once and how
//! many files it writes to the destination at once, one number. It says how fast a run goes and
//! never what it writes, so it is part of no id, state, cursor definition or semantic digest: the
//! merged Pipeline does not hold it (see [`crate::documents`]).
use crate::diagnostics::{Diagnostic, diagnostic};
use serde_json::Value;

/// The key, under `extract`; a Pipeline with that block lifted holds it at the top.
pub const FIELD: &str = "parallel";

/// The most that may run at once: the cap of the concurrency of one run.
pub const MAX_PARALLEL: usize = crate::execution::concurrency::MAX_RUN_CONCURRENCY;

/// The number the Pipeline `document` asks for, its `extract` block lifted. `None` when it names
/// none, and for a value that validation refuses.
#[must_use]
pub fn of(document: &Value) -> Option<usize> {
    document.get(FIELD).and_then(count)
}

/// Whether `number` is one `parallel` and `run --parallel` take.
#[must_use]
pub fn in_range(number: usize) -> bool {
    (1..=MAX_PARALLEL).contains(&number)
}

/// A whole number from 1 to [`MAX_PARALLEL`].
fn count(value: &Value) -> Option<usize> {
    value
        .as_u64()
        .and_then(|number| usize::try_from(number).ok())
        .filter(|&number| in_range(number))
}

/// Refuses a `parallel` that is not a whole number in range.
pub(crate) fn validate(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    if pipeline
        .get(FIELD)
        .is_some_and(|value| count(value).is_none())
    {
        errors.push(diagnostic(
            "CLY-PARALLEL-INVALID",
            "pipeline",
            format!("/{FIELD}"),
            "parallel must be a whole number from 1 to 32.",
        ));
    }
}

#[cfg(test)]
#[path = "../tests/unit/parallel/tests.rs"]
mod tests;
