//! Where a diagnostic of the merged values belongs in the documents as they were written.
//!
//! The loader merges the Source's `config`, `secrets`, `budget_group` and `network` into the
//! pipeline value, and what each item of the Pipeline's `streams` says about how it is written
//! into the destination value, under `stream_schemas` and `stream_overrides` keyed by stream name.
//! The checks that follow report against those merged values. This step names the document the
//! author wrote and the path inside it, so no diagnostic of a load carries a merged name.
use super::*;
use crate::documents::{authored_pointer, pointer_segment};

/// The stream names of a Pipeline document, in the order of its `streams` list.
pub(super) struct Written {
    streams: Vec<String>,
    /// Their stream keys, which name the entries where two namespaces hold one name.
    keys: Vec<String>,
    /// For a Pipeline with blocks: the names written under `destination.secrets`. `None` for the
    /// three-document form, where each document keeps the fields it was written with.
    destination_secrets: Option<Vec<String>>,
    /// The keys the file writes under `extract`, whose pointers name it.
    under_extract: &'static [&'static str],
    /// The pointer of the stage whose own `destination` was loaded as the Pipeline's.
    stage: Option<String>,
}

impl Written {
    pub(super) fn of(pipeline: &Value) -> Self {
        let (streams, keys) = pipeline
            .get("streams")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .map(|stream| {
                let name = match stream {
                    Value::String(name) => name.as_str(),
                    other => other.get("name").and_then(Value::as_str).unwrap_or(""),
                };
                let namespace = stream.get("namespace").and_then(Value::as_str);
                let key = crate::commit::stream_key(namespace, name);
                (pointer_segment(name), pointer_segment(&key))
            })
            .unzip();
        Self {
            streams,
            keys,
            destination_secrets: None,
            under_extract: &[],
            stage: None,
        }
    }

    /// The same, for a Pipeline with blocks, which writes `secrets` under `destination`.
    pub(super) fn with_blocks(mut self, destination_secrets: Vec<String>) -> Self {
        self.destination_secrets = Some(destination_secrets);
        self
    }

    /// The same, for a file that writes `keys` under `extract`.
    pub(super) fn under_extract(mut self, keys: &'static [&'static str]) -> Self {
        self.under_extract = keys;
        self
    }

    /// The same, for a Pipeline that loads the `destination` of the stage at `stage`.
    pub(super) fn in_stage(mut self, stage: Option<String>) -> Self {
        self.stage = stage;
        self
    }

    /// `failure` with every diagnostic of a merged value moved to the document it was written in.
    pub(super) fn locate(&self, mut failure: ValidationFailure) -> ValidationFailure {
        for diagnostic in &mut failure.0 {
            self.locate_one(diagnostic);
        }
        // Before `extract`: a destination the stage writes is not one of the extraction's.
        if let Some(stage) = &self.stage {
            failure = in_stage(failure, stage);
        }
        authored(failure, self.under_extract)
    }

    fn locate_one(&self, diagnostic: &mut Diagnostic) {
        if self.destination_secrets.is_some() {
            self.locate_in_blocks(diagnostic);
            return;
        }
        let first = diagnostic
            .path
            .strip_prefix('/')
            .map_or("", |rest| rest.split('/').next().unwrap_or(""));
        match (diagnostic.document, first) {
            ("pipeline", "config" | "secrets" | "budget_group" | "network") => {
                diagnostic.document = "source";
            }
            ("destination", "stream_schemas") => {
                diagnostic.document = "pipeline";
                diagnostic.path = self.stream_path(&diagnostic.path, "/stream_schemas", "/schema");
            }
            ("destination", "stream_overrides") => {
                diagnostic.document = "pipeline";
                diagnostic.path = self.stream_path(&diagnostic.path, "/stream_overrides", "");
            }
            _ => {}
        }
    }

    /// A Pipeline with blocks is one document: a value of the source moves under `/source`, a value
    /// of the destination under `/destination/config` or `/destination/secrets`, and a field the
    /// Pipeline owns stays where it is written, under `/output` or in its item of `streams`.
    fn locate_in_blocks(&self, diagnostic: &mut Diagnostic) {
        let first = diagnostic
            .path
            .strip_prefix('/')
            .map_or("", |rest| rest.split('/').next().unwrap_or(""));
        match (diagnostic.document, first) {
            ("pipeline", "config" | "secrets" | "budget_group" | "network")
            | ("source", "config" | "secrets") => {
                // The manifest checks of the source report a value of `config` or `secrets` in
                // the source's own terms; the value is written in the Pipeline's source block.
                diagnostic.document = "pipeline";
                diagnostic.path = format!("/source{}", diagnostic.path);
            }
            ("destination", "stream_schemas") => {
                diagnostic.document = "pipeline";
                diagnostic.path = self.stream_path(&diagnostic.path, "/stream_schemas", "/schema");
            }
            ("destination", "stream_overrides") => {
                diagnostic.document = "pipeline";
                diagnostic.path = self.stream_path(&diagnostic.path, "/stream_overrides", "");
            }
            ("destination", "") => {
                diagnostic.document = "pipeline";
                diagnostic.path = "/destination".to_owned();
            }
            ("destination", "type") => {
                diagnostic.document = "pipeline";
                diagnostic.path = "/destination/manifest".to_owned();
            }
            ("destination", "record_as") => {
                diagnostic.document = "pipeline";
                diagnostic.path = "/destination/record_as".to_owned();
            }
            ("destination", field) if crate::documents::OUTPUT_FIELDS.contains(&field) => {
                diagnostic.document = "pipeline";
                diagnostic.path = format!("/output{}", diagnostic.path);
            }
            ("destination", field) => {
                let secret = self
                    .destination_secrets
                    .iter()
                    .flatten()
                    .any(|name| crate::documents::pointer_segment(name) == field);
                diagnostic.document = "pipeline";
                diagnostic.path = format!(
                    "/destination/{}{}",
                    if secret { "secrets" } else { "config" },
                    diagnostic.path
                );
            }
            _ => {}
        }
    }

    /// `/<merged>/<name>/<rest>` as `/streams/<index><field>/<rest>`, or `/streams` when the path
    /// names no stream of the list.
    fn stream_path(&self, path: &str, merged: &str, field: &str) -> String {
        let rest = path
            .strip_prefix(merged)
            .and_then(|rest| rest.strip_prefix('/'));
        let Some(rest) = rest else {
            return "/streams".to_owned();
        };
        let (name, below) = match rest.split_once('/') {
            Some((name, below)) => (name, format!("/{below}")),
            None => (rest, String::new()),
        };
        let position = |held: &[String]| held.iter().position(|stream| stream == name);
        match position(&self.streams).or_else(|| position(&self.keys)) {
            Some(index) => format!("/streams/{index}{field}{below}"),
            None => "/streams".to_owned(),
        }
    }
}

/// `failure` with each Pipeline pointer into `destination` where the stage at `stage` writes it.
pub(super) fn in_stage(mut failure: ValidationFailure, stage: &str) -> ValidationFailure {
    for diagnostic in &mut failure.0 {
        if diagnostic.document == "pipeline"
            && let Some(rest) = diagnostic.path.strip_prefix("/destination")
            && (rest.is_empty() || rest.starts_with('/'))
        {
            diagnostic.path = format!("{stage}{}", diagnostic.path);
        }
    }
    failure
}

/// `failure` with each Pipeline pointer into one of `keys`, the keys the file writes under
/// `extract`, as the author wrote it.
pub(super) fn authored(mut failure: ValidationFailure, keys: &[&str]) -> ValidationFailure {
    for diagnostic in &mut failure.0 {
        if diagnostic.document == "pipeline"
            && let Some(path) = authored_pointer(&diagnostic.path, keys)
        {
            diagnostic.path = path;
        }
    }
    failure
}

#[cfg(test)]
#[path = "../../tests/unit/load/written/tests.rs"]
mod tests;
