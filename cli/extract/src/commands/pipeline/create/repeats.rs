//! The warning of a new Pipeline whose write mode, chosen by the command, is `append` while some
//! stream is read in full: every run adds all its rows again. `append_deduped` is no way out,
//! because a stream read in full cannot take it.
use super::super::selection::Chosen;

/// The warning for a Pipeline to `destination` that reads the `chosen` streams, when one of them
/// is read in full. `file` is the Pipeline, when its streams may each say a write mode of their
/// own if the destination takes one.
pub(super) fn warning(destination: &str, chosen: &[Chosen], file: Option<&str>) -> Option<String> {
    let per_stream = clyote_core::destinations::registered(destination).is_some_and(|found| {
        found
            .contract
            .allowed_fields()
            .contains(&"stream_overrides")
    });
    said(chosen, file.filter(|_| per_stream))
}

fn said(chosen: &[Chosen], per_stream_in: Option<&str>) -> Option<String> {
    let full: Vec<String> = chosen
        .iter()
        .filter(|item| item.mode == "full_refresh")
        .map(|item| match &item.stream.namespace {
            Some(namespace) => format!("{namespace}/{}", item.stream.name),
            None => item.stream.name.clone(),
        })
        .collect();
    if full.is_empty() {
        return None;
    }
    let way = match per_stream_in {
        Some(file) => {
            format!("set `write_mode: overwrite` on each of them under `streams` in {file}.")
        }
        None => "create a second Pipeline that names them with `--stream`, which gets write mode overwrite, and leave them out of this one.".to_owned(),
    };
    Some(format!(
        "Warning: these streams are read in full, so every run adds all their rows again: {}. To replace their rows instead, {way}",
        full.join(", ")
    ))
}

#[cfg(test)]
#[path = "../../../../tests/unit/commands/pipeline/create/repeats/tests.rs"]
mod tests;
