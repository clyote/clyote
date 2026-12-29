//! The load of one stream of a Pipeline, as `run --sample --stream` asks for it.
use super::{
    Identity, LoadPorts, LoadScope, ValidatedConfiguration, ValidationFailure, load_merged,
    load_source_only, narrow_to_stream, read_pipeline, selected_stream_label, written_of,
};
use serde_json::Value;
use std::path::Path;

/// [`load_pipeline_for_source`] with the selection narrowed to the one stream `stream` names, as
/// `run --sample --stream` reads it. A stream the Pipeline does not select is refused.
pub fn load_pipeline_stream_for_source(
    path: &Path,
    scope: LoadScope,
    ports: Option<LoadPorts<'_>>,
    stream: &str,
) -> Result<ValidatedConfiguration, ValidationFailure> {
    let refused = |text: String| {
        let mut refusal = crate::diagnostic(
            "CLY-PIPELINE-STREAM-INVALID",
            "pipeline",
            "/streams",
            "The Pipeline selects no stream of this name.",
        );
        refusal.message = crate::dynamic_message(text, refusal.message);
        ValidationFailure(vec![refusal])
    };
    let label = selected_stream_label(path, stream).map_err(|several| {
        refused(format!(
            "Several streams are named `{stream}`: give one of {}.",
            several.join(", ")
        ))
    })?;
    let selected_only = scope == LoadScope::Selected;
    let mut merged = read_pipeline(path, None)?;
    let selected: Vec<String> = merged
        .pipeline
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|selection| {
            let name = selection.get("name").and_then(Value::as_str)?;
            let namespace = selection.get("namespace").and_then(Value::as_str);
            Some(crate::commit::stream_key(namespace, name))
        })
        .collect();
    if !selected.contains(&crate::commit::stream_key_of_label(&label)) {
        let names: Vec<String> = selected
            .iter()
            .map(|key| crate::commit::stream_label(key))
            .collect();
        return Err(refused(format!(
            "The Pipeline selects no stream `{stream}`. It selects: {}.",
            names.join(", ")
        )));
    }
    let identity = Identity::of(&merged);
    let written = written_of(&merged);
    narrow_to_stream(&mut merged, &label)?;
    let loaded = if merged.has_destination {
        load_merged(merged, selected_only, ports)
    } else {
        load_source_only(merged, selected_only, ports)
    };
    loaded
        .map(|loaded| identity.apply(loaded))
        .map_err(|failure| written.locate(failure))
}
