//! A source that keeps records of its own needs a destination with a place for them.
//!
//! A source of files records each file it read, and a stream of an API that starts a job records
//! the job. Both are read by a later attempt or run, from the control records of the destination. A
//! destination that has no place for them, or none that its document declares, would fail such a run
//! after it began, so the Pipeline is refused when it is loaded.
use std::collections::BTreeSet;

use serde_json::Value;

use crate::destinations::SourceRecords;
use crate::diagnostics::{Diagnostic, diagnostic};
use crate::{commit, destinations, sources};

const NOT_KEPT: &str = "This destination keeps no record of the files a source read or of the asynchronous jobs it started, and this stream needs one. Load the stream into another destination.";
const NEEDS_CONTROL: &str = "This stream needs a record of the files it read or of the asynchronous jobs it started, and this destination keeps one only in a control location. Set control to the store that keeps it (object store, directory or PostgreSQL).";

/// The refusals of a source family that keeps such records: one for each selected stream.
pub(super) fn family_refusals(
    source_type: &str,
    pipeline: &Value,
    (destination_type, destination): (&str, &Value),
) -> Vec<Diagnostic> {
    if !sources::needs_source_records(source_type) {
        return Vec::new();
    }
    refusals(pipeline, (destination_type, destination), |_| true)
}

/// The refusals of the streams of an API that start a job, or read a parent that does. `with_jobs`
/// holds their keys, as the compiled plan gives them.
pub(super) fn job_refusals(
    with_jobs: &BTreeSet<&str>,
    pipeline: &Value,
    (destination_type, destination): (&str, &Value),
) -> Vec<Diagnostic> {
    if with_jobs.is_empty() {
        return Vec::new();
    }
    refusals(pipeline, (destination_type, destination), |key| {
        with_jobs.contains(key)
    })
}

/// Unless this destination keeps such records: one refusal for each stream of the Pipeline that
/// `needs` names by its key, and one for the whole list when none is found there by name.
fn refusals(
    pipeline: &Value,
    (destination_type, destination): (&str, &Value),
    needs: impl Fn(&str) -> bool,
) -> Vec<Diagnostic> {
    let message = match destinations::source_records(destination_type, destination) {
        SourceRecords::Kept => return Vec::new(),
        SourceRecords::NeedControl => NEEDS_CONTROL,
        SourceRecords::NotKept => NOT_KEPT,
    };
    let refusal = |path: String| {
        diagnostic(
            "CLY-SOURCE-DESTINATION-INCOMPATIBLE",
            "pipeline",
            path,
            message,
        )
    };
    let named = pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .enumerate()
        .filter(|(_, selection)| {
            crate::document::stream_descriptor(selection).is_some_and(|stream| {
                needs(&commit::stream_key(
                    stream.namespace.as_deref(),
                    &stream.name,
                ))
            })
        })
        .map(|(index, _)| refusal(format!("/streams/{index}")))
        .collect::<Vec<_>>();
    if named.is_empty() {
        vec![refusal("/streams".to_owned())]
    } else {
        named
    }
}

#[cfg(test)]
#[path = "../../tests/unit/load/source_records/tests.rs"]
mod tests;
