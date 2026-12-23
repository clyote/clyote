//! What `show pipeline` and `run --plan` say of a stream's `where`. The condition is printed
//! here, and only here: the person wrote it in the file they are asking about.
use clyote_core::ValidatedConfiguration;
use clyote_core::sources::row_filter::{self, Filtered, RESUMED_NOTICE};
use clyote_runtime::table;
use serde_json::{Value, json};

fn streams(loaded: &ValidatedConfiguration) -> Vec<Filtered> {
    row_filter::described(&loaded.plan)
}

/// The lines of a text report: each stream that reads only some rows, then the notice of the
/// ones that resume a cursor.
pub(super) fn lines(loaded: &ValidatedConfiguration) -> Vec<String> {
    let streams = streams(loaded);
    let mut lines: Vec<String> = streams
        .iter()
        .map(|stream| {
            table::clean(&format!(
                "Stream {} reads only the rows where {}",
                stream.stream, stream.condition
            ))
        })
        .collect();
    if streams.iter().any(|stream| stream.incremental) {
        lines.push(format!("Notice: {RESUMED_NOTICE}"));
    }
    lines
}

/// Add `where`, and `where_notice` when there is one, to a JSON report.
pub(super) fn mark(report: &mut Value, loaded: &ValidatedConfiguration) {
    let streams = streams(loaded);
    if streams.is_empty() {
        return;
    }
    if streams.iter().any(|stream| stream.incremental) {
        report["where_notice"] = json!(RESUMED_NOTICE);
    }
    report["where"] = json!(streams);
}
