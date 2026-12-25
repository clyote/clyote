//! What `validate`, `show pipeline`, `run --plan` and `sample` say of a Pipeline's `protect`:
//! the fields, what is done to each and the secret reference of the key, never a value.
use clyote_core::ValidatedConfiguration;
use clyote_core::protect::ProtectedStream;
use serde_json::{Value, json};

/// What `--plan` adds: `protect` changes what a run writes, and nothing written before it.
pub(super) const UNCHANGED_ROWS: &str = "Rows already written are not changed.";

/// The protected streams; none for most Pipelines.
pub(super) fn streams(loaded: &ValidatedConfiguration) -> Vec<ProtectedStream> {
    loaded.plan.protection().described()
}

/// The notice for a destination where a run does not see that `protect` changed.
pub(super) fn unrecorded(loaded: &ValidatedConfiguration) -> Option<String> {
    let kind = &loaded.destination_type;
    (!loaded.plan.protection().is_empty() && !clyote_core::destinations::records_protection(kind))
        .then(|| {
            format!(
                "A later change of protect is not detected at a {kind} destination: rows written before stay as they were."
            )
        })
}

/// The lines of a text report: each protected stream, the fields a run cannot reach, then the
/// notice.
pub(super) fn lines(loaded: &ValidatedConfiguration) -> Vec<String> {
    let mut lines = stream_lines(&streams(loaded));
    lines.extend(unrecorded(loaded).map(|notice| format!("Notice: {notice}")));
    lines
}

/// Each protected stream, then a warning for each with a field a run cannot reach.
pub(super) fn stream_lines(streams: &[ProtectedStream]) -> Vec<String> {
    let unreached = streams
        .iter()
        .filter_map(ProtectedStream::in_text_warning)
        .map(|warning| format!("Warning: {warning}"));
    streams
        .iter()
        .map(ProtectedStream::line)
        .chain(unreached)
        .collect()
}

/// The warnings of `validate`, one for each stream with a field its schema does not declare.
pub(super) fn warnings(loaded: &ValidatedConfiguration) -> Vec<String> {
    streams(loaded)
        .iter()
        .filter_map(ProtectedStream::warning)
        .map(|warning| format!("Warning: {warning}"))
        .collect()
}

/// Add `protected`, and `protect_notice` when there is one, to a JSON report.
pub(super) fn mark(report: &mut Value, loaded: &ValidatedConfiguration) {
    let streams = streams(loaded);
    if streams.is_empty() {
        return;
    }
    report["protected"] = json!(streams);
    if let Some(notice) = unrecorded(loaded) {
        report["protect_notice"] = json!(notice);
    }
}

/// Print on standard error what the run noted of the source's rows: the protected fields that no
/// record held.
pub(super) fn print_noted(json: bool) {
    for noted in clyote_core::schema_drift::take_refused() {
        if json {
            if let Ok(line) = serde_json::to_string(&noted) {
                eprintln!("{line}");
            }
        } else {
            eprintln!("{}: {}", noted.code, noted.message);
            eprintln!("What to do: {}", noted.action);
        }
    }
}
