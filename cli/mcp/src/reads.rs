//! What a call reads besides the Pipeline it names, held to `--allow-pipeline` and to the working
//! directory.
//!
//! An input of a stage, `--stream` of a new stage and the origin of a `view` manifest name another
//! Pipeline by its id, and the commands read the Pipeline files of the bundle beside the one of
//! the call. With a list set, every Pipeline so named must be on it.

use std::path::{Path, PathBuf};

use clyote_core::transform::{Tool, stages};
use serde_json::Value;

use crate::confine::{PATH_OUTSIDE, Refusal, Workdir};
use crate::guard::{self, NOT_ALLOWED};
use crate::tools::{Server, pointer};

/// The most Pipeline files of a bundle the commands read, as they count them.
const MAX_BESIDE: usize = 1024;

const HINT: &str = "Add the file of that Pipeline with `--allow-pipeline` when the server starts, or take out what reads it.";

/// The other Pipeline files of the bundle of `pipeline`, as the commands find them: beside the
/// nearest folder named `pipelines` above it, each `pipelines/<name>.yaml` and
/// `pipelines/<name>/pipeline.yaml`.
fn beside(pipeline: &Path) -> Vec<(PathBuf, String)> {
    let Some(bundle) = std::path::absolute(pipeline).ok().and_then(|absolute| {
        absolute
            .parent()?
            .ancestors()
            .find(|folder| folder.file_name().is_some_and(|name| name == "pipelines"))?
            .parent()
            .map(Path::to_path_buf)
    }) else {
        return Vec::new();
    };
    let own = std::fs::canonicalize(pipeline).ok();
    let mut files: Vec<PathBuf> = std::fs::read_dir(bundle.join("pipelines"))
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| {
            let entry = entry.path();
            if entry.is_dir() {
                entry.join("pipeline.yaml")
            } else {
                entry
            }
        })
        .filter(|file| {
            file.extension()
                .is_some_and(|extension| extension == "yaml" || extension == "yml")
                && file.is_file()
                && std::fs::canonicalize(file).ok() != own
        })
        .collect();
    files.sort();
    files.truncate(MAX_BESIDE);
    files
        .into_iter()
        .map(|file| {
            let shown = file.strip_prefix(&bundle).unwrap_or(&file);
            let shown = shown.display().to_string();
            (file, shown)
        })
        .collect()
}

/// Refuse a Pipeline file beside `pipeline` that leads out of the working directory: the commands
/// read it with the stages of a Pipeline.
fn confined(workdir: &Workdir, pipeline: &Path, argument: &str) -> Result<(), Refusal> {
    for (file, shown) in beside(pipeline) {
        if file
            .to_str()
            .is_none_or(|text| workdir.inside(workdir.root(), text, argument).is_err())
        {
            return Err(Refusal::new(
                PATH_OUTSIDE,
                argument,
                format!(
                    "`{shown}`, a Pipeline file beside this one that is read with it, leads out of the working directory or to a file no tool takes."
                ),
            ));
        }
    }
    Ok(())
}

/// The ids a Pipeline takes in its bundle: its own, those of its stages and, for each table a
/// stage writes, `<stage>--<table>`.
fn ids(document: &Value) -> Vec<String> {
    let mut ids: Vec<String> = document["id"]
        .as_str()
        .map(str::to_owned)
        .into_iter()
        .collect();
    for entry in Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(document, tool))
    {
        ids.push(entry.id.to_owned());
        let outputs = entry.value.get("outputs").and_then(Value::as_object);
        for table in outputs.into_iter().flat_map(serde_json::Map::keys) {
            ids.push(format!("{}--{table}", entry.id));
        }
    }
    ids
}

/// Each Pipeline the document at `pipeline` names as something it reads, with where it names it.
fn named(workdir: &Workdir, pipeline: &Path, document: &Value) -> Vec<(String, String)> {
    let mut named = Vec::new();
    for tool in Tool::ALL {
        for entry in stages(document, tool) {
            // `inputs` of a transform stage is a list, `input` of an enrich stage one mapping.
            let listed = entry.value.get("inputs").and_then(Value::as_array);
            let inputs = listed.into_iter().flatten();
            for input in inputs.chain(entry.value.get("input")) {
                if let Some(id) = input.get("pipeline").and_then(Value::as_str) {
                    let place = format!("an input of the stage `{}`", entry.id);
                    named.push((id.to_owned(), place));
                }
            }
        }
    }
    let manifest = clyote_core::resolve_pipeline_blocks(pipeline, document)
        .and_then(|blocks| blocks.source_manifest_path)
        .and_then(|path| workdir.inside(workdir.root(), path.to_str()?, "").ok())
        .and_then(|path| clyote_core::read_document_value(&path, "source").ok());
    let Some(manifest) = manifest else {
        return named;
    };
    let streams = manifest.get("streams").and_then(Value::as_array);
    let origins = std::iter::once(&manifest).chain(streams.into_iter().flatten());
    for origin in origins.filter_map(|holder| holder.get("origin")) {
        if let Some(id) = origin.get("pipeline_id").and_then(Value::as_str) {
            named.push((
                id.to_owned(),
                "the origin of its `view` manifest".to_owned(),
            ));
        }
    }
    named
}

/// Whether a file that holds the id `named`, beside `pipeline`, is on the list.
fn listed(server: &Server, pipeline: &Path, named: &str) -> bool {
    beside(pipeline).into_iter().any(|(file, _)| {
        // A file outside is not read, so it holds nothing.
        let Some(resolved) = file
            .to_str()
            .and_then(|text| server.workdir.inside(server.workdir.root(), text, "").ok())
        else {
            return false;
        };
        server
            .policy
            .pipelines
            .contains(&crate::guard::as_listed(server, &resolved))
            && clyote_core::read_document_value(&resolved, "pipeline").is_ok_and(|document| {
                document["kind"] == "pipeline" && ids(&document).iter().any(|id| id == named)
            })
    })
}

/// The refusal of a read of the Pipeline `named`, at `place`.
fn unlisted(argument: &str, named: &str, place: &str) -> Refusal {
    // A text of the document is repeated only where it has the shape of an id.
    let named = if clyote_core::valid_document_id(named) {
        format!("the Pipeline `{named}`")
    } else {
        "a Pipeline by a text that is no id".to_owned()
    };
    Refusal::new(
        NOT_ALLOWED,
        argument,
        format!(
            "This reads {named}, in {place}, which is not on a list this server was started with."
        ),
    )
    .with_hint(HINT)
}

/// Check what the Pipeline at `pipeline` reads of other Pipelines: the files beside it that are
/// read stay inside the working directory, and with `--allow-pipeline` every Pipeline it names is
/// on the list. A document that does not parse is left to `clyote`, which reads it the same way.
pub(crate) fn check(server: &Server, pipeline: &Path, argument: &str) -> Result<(), Refusal> {
    let Ok(document) = clyote_core::read_document_value(pipeline, "pipeline") else {
        return Ok(());
    };
    if server.workdir.has_stages(pipeline) {
        confined(&server.workdir, pipeline, argument)?;
    }
    if server.policy.pipelines.is_empty() {
        return Ok(());
    }
    let own = ids(&document);
    for (id, place) in named(&server.workdir, pipeline, &document) {
        if !own.contains(&id) && !listed(server, pipeline, &id) {
            return Err(unlisted(argument, &id, &place));
        }
    }
    Ok(())
}

/// [`check`] for the stage a call adds: the files beside the Pipeline are read to check it, and
/// `inputs`, its `transform_input`, may name another Pipeline as `PIPELINE:STREAM[=NAME]`.
pub(crate) fn check_added(
    server: &Server,
    inputs: Option<&Value>,
    pipeline: &Path,
    argument: &str,
) -> Result<(), Refusal> {
    confined(&server.workdir, pipeline, argument)?;
    if server.policy.pipelines.is_empty() {
        return Ok(());
    }
    let own = clyote_core::read_document_value(pipeline, "pipeline")
        .map(|document| ids(&document))
        .unwrap_or_default();
    let inputs = inputs.and_then(Value::as_array);
    for (index, input) in inputs.into_iter().flatten().enumerate() {
        let Some(text) = input.as_str() else { continue };
        let place = text.split_once('=').map_or(text, |(place, _)| place);
        if let Some((id, _)) = place.split_once(':')
            && !own.iter().any(|own| own == id)
            && !listed(server, pipeline, id)
        {
            let at = format!("{}/{index}", pointer("transform_input"));
            return Err(unlisted(&at, id, "the input of the new stage"));
        }
    }
    Ok(())
}

/// The guard of a prompt that reads files: `explore_data` reads its Pipeline and the manifest of
/// its source, so it is held to what a tool that reads them is held to.
pub(crate) fn prompt(
    server: &Server,
    name: &str,
    arguments: Option<&Value>,
) -> Result<(), Refusal> {
    if name != "explore_data" {
        return Ok(());
    }
    let given = arguments.and_then(|arguments| arguments["pipeline"].as_str());
    let Some(given) = given.map(str::trim).filter(|given| !given.is_empty()) else {
        return Ok(());
    };
    // A path that leaves the working directory is refused by the prompt itself.
    let argument = pointer("pipeline");
    match server
        .workdir
        .inside(server.workdir.root(), given, &argument)
    {
        Ok(path) => guard::allowed(server, &path, &argument),
        Err(_) => Ok(()),
    }
}

/// With a list set, keep only what is said of the Pipelines on it: the `pipelines` of
/// `list pipelines`, and the `sources` and `unreadable` files of `list_updates`. `dir` is the folder of
/// the bundle, against which each path is read.
pub(crate) fn only_listed(server: &Server, dir: &Path, output: &mut Value) {
    if server.policy.pipelines.is_empty() && server.policy.locations.is_empty() {
        return;
    }
    let shown = |path: Option<&str>| {
        path.and_then(|path| server.workdir.inside(dir, path, "").ok())
            .is_some_and(|path| guard::listed(server, &path, "").is_ok())
    };
    for key in ["pipelines", "sources"] {
        if let Some(list) = output.get_mut(key).and_then(Value::as_array_mut) {
            list.retain(|entry| shown(entry["path"].as_str()));
        }
    }
    if let Some(list) = output.get_mut("unreadable").and_then(Value::as_array_mut) {
        list.retain(|path| shown(path.as_str()));
    }
}

#[cfg(test)]
#[path = "../tests/unit/reads.rs"]
mod tests;
