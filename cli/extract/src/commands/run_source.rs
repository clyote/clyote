//! `run source NAME`: the Pipeline of that name that loads the source into this machine. It is
//! `create pipeline NAME --source NAME --destination local` once, then `run pipeline NAME`. A
//! Pipeline that is there is run when it is that one, and is never written again.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clyote_core::official::PREFIX;
use clyote_core::product::command::CLI;
use clyote_runtime::pipeline_arg::{Places, Refused, shell_word};
use serde_json::Value;

use super::manifest::openapi;
use super::pipeline::create::{SourceRequest, of_run_source, with_namespace};
use super::samples::source::{SourceValues, check_address, name_of, version_of};
use super::source;

/// What `run source` runs, and what it says around the run.
pub(super) struct Made {
    /// The file of the Pipeline.
    pub(super) path: PathBuf,
    /// Said after a run that did not succeed.
    pub(super) on_failure: Option<String>,
    /// Said after one that did.
    pub(super) again: Option<String>,
}

/// The id of the source a Pipeline reads, or of the folder of its manifest when it names a file.
pub(super) fn source_of(pipeline: &Value) -> Option<String> {
    let manifest = block(pipeline, "source")?.get("manifest")?.as_str()?;
    if manifest.ends_with(".yaml") || manifest.ends_with(".yml") {
        return Path::new(manifest)
            .parent()?
            .file_name()?
            .to_str()
            .map(str::to_owned);
    }
    Some(clyote_core::official::id_of(manifest).to_owned())
}

/// `source` or `destination` of a Pipeline, wherever its version of the file keeps it.
fn block<'a>(pipeline: &'a Value, name: &str) -> Option<&'a Value> {
    pipeline
        .get("extract")
        .and_then(|extract| extract.get(name))
        .or_else(|| pipeline.get(name))
}

/// The streams a Pipeline reads, and whether it reads each in full every time.
fn streams_of(pipeline: &Value) -> (Vec<String>, bool) {
    let streams = block(pipeline, "streams")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let names = streams
        .iter()
        .filter_map(|stream| stream.get("name")?.as_str().map(str::to_owned))
        .collect();
    let in_full = streams
        .iter()
        .all(|stream| stream.get("sync_mode").and_then(Value::as_str) != Some("incremental"));
    (names, in_full)
}

/// A pipeline of this machine that reads the source `asked`: the one with its name first.
pub(super) fn reading(asked: &str) -> Option<String> {
    let id = clyote_core::official::id_of(asked).to_owned();
    let reads = |path: &Path| {
        clyote_core::read_document_value(path, "pipeline")
            .ok()
            .and_then(|document| source_of(&document))
            .is_some_and(|read| read == id)
    };
    let mut pipelines = Places::local().pipelines();
    let name = name_of(asked);
    if pipelines.remove(&name).is_some_and(|path| reads(&path)) {
        return Some(name);
    }
    pipelines
        .into_iter()
        .find(|(_, path)| reads(path))
        .map(|(name, _)| name)
}

/// Why the Pipeline there under the name is not the one `run source` runs, when it is not.
fn other(
    pipeline: &Value,
    asked: &str,
    values: &[String],
    secrets: &[String],
    streams: &[String],
) -> Option<String> {
    let id = clyote_core::official::id_of(asked);
    if source_of(pipeline).is_none_or(|read| read != id && read != name_of(asked)) {
        return Some("reads something else".to_owned());
    }
    // Another version, or the project's own manifest where the published one is asked, can be
    // another API. A plain id means either, as it did when `run source` made the Pipeline.
    let manifest = block(pipeline, "source")
        .and_then(|source| source.get("manifest"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let wanted = match version_of(asked) {
        Some(version) => {
            Some(format!("{PREFIX}{id}@{version}")).filter(|reference| reference != manifest)
        }
        None => {
            (asked.starts_with(PREFIX) && !manifest.starts_with(PREFIX)).then(|| asked.to_owned())
        }
    };
    if let Some(wanted) = wanted {
        return Some(format!("reads {manifest}, not {wanted}"));
    }
    let destination = block(pipeline, "destination")
        .and_then(|destination| destination.get("manifest"))
        .and_then(Value::as_str);
    if destination != Some("local") {
        return Some(destination.map_or_else(
            || "writes nowhere".to_owned(),
            |destination| format!("writes to {destination}"),
        ));
    }
    let written = block(pipeline, "source").map_or_else(String::new, Value::to_string);
    let config = block(pipeline, "source").and_then(|source| source.get("config"));
    let same_values = values.iter().all(|given| {
        let (Some((name, value)), Some(config)) = (given.split_once('='), config) else {
            return false;
        };
        name.split('.')
            .try_fold(config, |held, part| held.get(part))
            .is_some_and(|held| {
                held.as_str()
                    .map_or_else(|| held.to_string(), str::to_owned)
                    == value
            })
    });
    let same_secrets = secrets.iter().all(|given| {
        given.split_once('=').is_some_and(|(_, reference)| {
            let reference = reference.strip_prefix("env:").unwrap_or(reference);
            written.contains(reference)
        })
    });
    let read = block(pipeline, "streams")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let same_streams = streams.is_empty()
        || (streams.len() == read.len()
            && streams.iter().all(|request| {
                let request = with_namespace(id, request);
                read.iter().any(|stream| asks_for(&request, stream))
            }));
    (!same_values || !same_secrets || !same_streams)
        .then(|| "was made with other values or streams, which are not written over".to_owned())
}

/// Whether `request`, a `NAME` or `NAMESPACE/NAME`, then `:MODE` where one is said, asks for the
/// stream a Pipeline holds as `stream`.
fn asks_for(request: &str, stream: &Value) -> bool {
    let (name, mode) = match request.rsplit_once(':') {
        Some((name, mode @ ("full_refresh" | "incremental"))) => (name, Some(mode)),
        _ => (request, None),
    };
    let held = |key: &str| stream.get(key).and_then(Value::as_str);
    let in_namespace = name.split_once('/').is_some_and(|(namespace, bare)| {
        held("namespace") == Some(namespace) && held("name") == Some(bare)
    });
    (in_namespace || held("name") == Some(name))
        && mode.is_none_or(|mode| held("sync_mode").unwrap_or("full_refresh") == mode)
}

/// The command that makes a Pipeline of its own for what was asked, under another name.
fn separate(
    name: &str,
    asked: &str,
    values: &[String],
    secrets: &[String],
    streams: &[String],
) -> String {
    let mut command = format!(
        "{CLI} create pipeline {} --source {} --destination local",
        shell_word(&format!("{name}-2")),
        shell_word(asked)
    );
    for (flag, given) in [
        ("--source-value", values),
        ("--source-secret", secrets),
        ("--stream", streams),
    ] {
        for value in given {
            command.push_str(&format!(" {flag} {}", shell_word(value)));
        }
    }
    command
}

/// The Pipeline `run source` runs, made when there is none of the name. `Err` is the exit code of
/// a refusal, already said.
pub(super) fn pipeline_of(
    asked: &str,
    values: &SourceValues,
    streams: &[String],
    yes: bool,
    json: bool,
) -> Result<Made, ExitCode> {
    let (values, secrets) = values.given();
    check_address(asked, json)?;
    let name = pipeline_name(asked);
    let refused = |message: String| Err(Refused::Said(message).print(json));
    let reserved = crate::commands::create::is_reserved(&name);
    if openapi::is_address(asked) || reserved {
        let (why, name) = if reserved {
            (
                format!("`{name}` is a word of the commands"),
                format!("{name}-data"),
            )
        } else {
            (
                "an address has no name to give the pipeline".to_owned(),
                name,
            )
        };
        return refused(format!(
            "{why}: make it under one you choose.\n  \
             {CLI} create pipeline {} --source {} --destination local",
            shell_word(&name),
            shell_word(asked)
        ));
    }
    if let Some(path) = Places::local().pipelines().remove(&name) {
        let document = clyote_core::read_document_value(&path, "pipeline").unwrap_or_default();
        if let Some(why) = other(&document, asked, values, secrets, streams) {
            return refused(format!(
                "the pipeline `{name}` {why}.\nRun it: {CLI} run pipeline {}\nA separate one: {}",
                shell_word(&name),
                separate(&name, asked, values, secrets, streams)
            ));
        }
        if !json {
            let (read, in_full) = streams_of(&document);
            let how = if in_full {
                "reads everything again"
            } else {
                "reads from where the last run ended"
            };
            clyote_runtime::outln!("Running the pipeline `{name}`, which {how}.");
            clyote_runtime::outln!("{}", reading_line(&read));
        }
        return Ok(Made {
            path,
            on_failure: None,
            again: None,
        });
    }
    let id = clyote_core::official::id_of(asked);
    if source::source_type(id).is_some_and(|entry| entry.tables) && streams.is_empty() {
        return refused(format!(
            "a database is read by the tables you name. Name one:\n  {CLI} run source {} --stream \
             TABLE",
            shell_word(asked)
        ));
    }
    let request = SourceRequest {
        asked,
        values,
        secrets,
        streams,
        yes,
    };
    let (path, said) = of_run_source(&request, json)?;
    if !json {
        eprint!("{said}");
        let document = clyote_core::read_document_value(&path, "pipeline").unwrap_or_default();
        clyote_runtime::outln!(
            "Made the pipeline `{name}`: {} (reads {asked}, writes to this machine). `{CLI} \
             remove pipeline {}` removes it.",
            clyote_core::home::shown(&path),
            shell_word(&name)
        );
        clyote_runtime::outln!("{}", reading_line(&streams_of(&document).0));
    }
    let quoted = shell_word(&name);
    let source = shell_word(asked);
    Ok(Made {
        path,
        on_failure: Some(format!(
            "The pipeline `{name}` stays. If it stopped at a limit, read less: `{CLI} remove \
             pipeline {quoted}`, then `{CLI} run source {source} --stream NAME`, or `{CLI} create \
             pipeline {quoted} --source {source} --destination local --sync-mode incremental`."
        )),
        again: Some(format!(
            "Read everything again: {CLI} run pipeline {quoted}"
        )),
    })
}

/// The name `run source` gives the Pipeline: the source's, and of a `manifest.yaml` the name of
/// its folder, which is the name of the source.
fn pipeline_name(asked: &str) -> String {
    let path = Path::new(asked);
    let folder = path
        .file_name()
        .filter(|file| *file == "manifest.yaml" || *file == "manifest.yml")
        .and_then(|_| path.parent()?.file_name()?.to_str());
    name_of(folder.unwrap_or(asked))
}

/// `Reading 2 streams: a, b`.
fn reading_line(streams: &[String]) -> String {
    match streams {
        [one] => format!("Reading 1 stream: {one}"),
        _ => format!("Reading {} streams: {}", streams.len(), streams.join(", ")),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/run_source/tests.rs"]
mod tests;
