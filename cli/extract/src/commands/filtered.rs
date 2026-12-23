//! What `show pipeline` and `run --plan` say of a stream's `where`. The condition is printed
//! here, and only here: the person wrote it in the file they are asking about.
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::{SourceSyncMode, stream_label};
use clyote_core::sources::row_filter::{self, RESUMED_NOTICE};
use clyote_runtime::table;
use serde_json::{Value, json};

/// A selected stream that reads only some rows.
struct Filtered {
    stream: String,
    /// The condition as it is sent.
    condition: String,
    incremental: bool,
}

fn streams(loaded: &ValidatedConfiguration) -> Vec<Filtered> {
    let Some(queries) = loaded
        .plan
        .source_adapter_plan()
        .and_then(|plan| plan.get("queries"))
    else {
        return Vec::new();
    };
    loaded
        .plan
        .selected_stream_descriptors()
        .iter()
        .filter_map(|stream| {
            Some(Filtered {
                stream: stream_label(&stream.stream_key),
                condition: row_filter::condition(queries.get(stream.source_index)?)?.to_owned(),
                incremental: stream.source_mode == SourceSyncMode::Incremental,
            })
        })
        .collect()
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
    report["where"] = streams
        .iter()
        .map(|stream| json!({"stream": stream.stream, "where": stream.condition}))
        .collect();
}
