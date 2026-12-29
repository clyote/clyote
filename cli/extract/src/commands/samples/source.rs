//! `--source`: a source read with no Pipeline. `run --sample` keeps its rows, or only shows them,
//! in a sample of the user's own folder, and `query` and `export` are asked over that sample.
//!
//! The files are those `create pipeline` would have written, held in memory
//! ([`source_alone`]). One sample is kept for each source, and it is found again from the same text
//! with no network.

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clyote_core::candidate;
use clyote_core::official::{PREFIX, SourceName, source_name};
use clyote_core::product::command::CLI;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::PipelineName;
use clyote_runtime::result::Process;
use clyote_runtime::samples::{self as area, Key, Place, Refusal, Remembered};
use clyote_runtime::{suggest, view};

use super::{Making, take};
use crate::commands::execute::SampleArgs;
use crate::commands::manifest::openapi;
use crate::commands::parallel::usage;
use crate::commands::pipeline::create::{Alone, SourceAlone, SourceRequest, source_alone};
use crate::commands::pipeline::print_problems;
use crate::commands::project_dir;
use crate::commands::run::RunArgs;
use crate::commands::source;
use crate::commands::stages::quoted_text;
use crate::commands::telemetry::Telemetry;

/// The values of a source read with no Pipeline.
#[derive(clap::Args, Clone, Debug, Default)]
pub(crate) struct SourceValues {
    /// A non-secret value of the source, NAME=VALUE. Repeatable.
    #[arg(long = "source-value", value_name = "NAME=VALUE")]
    source_value: Vec<String>,
    /// A secret of the source, given as a reference: NAME=env:VARIABLE. Repeatable.
    #[arg(long = "source-secret", value_name = "NAME=REFERENCE")]
    source_secret: Vec<String>,
}

impl SourceValues {
    /// The values and the secrets given.
    pub(crate) fn given(&self) -> (&[String], &[String]) {
        (&self.source_value, &self.source_secret)
    }
}

/// A source named where a Pipeline could be, with its values. A command of a Pipeline has none.
#[derive(Clone, Debug, Default)]
pub(crate) struct SourceArgs {
    pub(crate) source: Option<String>,
    source_value: Vec<String>,
    source_secret: Vec<String>,
}

impl SourceArgs {
    pub(crate) fn of(source: String, values: SourceValues) -> Self {
        Self {
            source: Some(source),
            source_value: values.source_value,
            source_secret: values.source_secret,
        }
    }
}

/// The name of the Pipeline a source is read by: its id, or one made of an address or a file.
pub(crate) fn name_of(asked: &str) -> String {
    let id = clyote_core::official::id_of(asked);
    let is_id = !asked.contains("://") && !id.contains(['/', '\\', '.']);
    let text = if is_id {
        id
    } else {
        let path = asked
            .split(['?', '#'])
            .next()
            .unwrap_or_default()
            .trim_end_matches(['/', '\\']);
        let last = path.rsplit(['/', '\\']).next().unwrap_or_default();
        last.split('.').next().unwrap_or_default()
    };
    let name: String = text
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .take(40)
        .collect();
    // A manifest drafted from an address may not take the id of a source type.
    let starts = name.starts_with(|c: char| c.is_ascii_lowercase());
    if starts && (is_id || source::source_type(&name).is_none()) {
        name
    } else {
        format!("source-{name}")
    }
}

/// What the sample of `asked` is kept under, decided as `run` reads the source, with no network.
fn key_of(asked: &str, project: &Path) -> Key {
    if openapi::is_address(asked) {
        return Key::Url(asked.to_owned());
    }
    let file = project.join(asked);
    let path_like = asked.contains(['/', '\\'])
        || [".json", ".yaml", ".yml"]
            .iter()
            .any(|end| asked.ends_with(end));
    if path_like && file.is_file() {
        return Key::Url(candidate::resolved(&file).to_string_lossy().into_owned());
    }
    let id = clyote_core::official::id_of(asked);
    // A plain id the project holds means the project's file.
    let mine = project.join("manifests").join(id);
    if asked == id && source::source_type(id).is_none() && mine.join("manifest.yaml").is_file() {
        return Key::Manifest(candidate::resolved(&mine));
    }
    Key::Official(id.to_owned())
}

/// The version that `asked` names, as in `id@1.2.3`. A `@` of a path or of an address names none.
pub(crate) fn version_of(asked: &str) -> Option<String> {
    let text = asked.strip_prefix(PREFIX).unwrap_or(asked);
    match source_name(&format!("{PREFIX}{text}")) {
        SourceName::Official(named) => Some(named.version),
        _ => None,
    }
}

/// The place and the key of the sample of the source `asked`, of the project at `project`.
pub(crate) fn of_source(asked: &str, project: &Path) -> Result<(Place, Key), Refusal> {
    Ok((area::place_of(None)?, key_of(asked, project)))
}

/// The refusal of a command with `--source` that has no sample to work on.
pub(crate) fn needs_pipeline(asked: &str, json: bool) -> ExitCode {
    if let Err(code) = check_address(asked, json) {
        return code;
    }
    let refusal = Refusal::new(
        area::SOURCE_NEEDS_PIPELINE,
        format!(
            "With --source there is no Pipeline, so nothing is loaded.\n{}",
            suggest::source_steps(&name_of(asked), asked)
        ),
    );
    if json {
        return refusal.exit(json);
    }
    // The commands are the action: the one of the registry would say them a second time.
    eprintln!(
        "{}",
        view::refusal(&format!("{} {}", refusal.code, refusal.message))
    );
    ExitCode::from(EXIT_NOT_STARTED)
}

/// `query source` and `export source` without `--sample`: a source alone has a sample to read and
/// no rows of its own. Only commands that work are printed.
pub(crate) fn needs_sample(verb: &str, asked: &str, json: bool) -> ExitCode {
    if let Err(code) = check_address(asked, json) {
        return code;
    }
    let named = quoted_text(asked);
    let mut message =
        format!("`{CLI} {verb} source` reads the sample of a source, which `--sample` says.\n  ");
    let kept = current_folder(json).ok().is_some_and(|here| {
        let project = project_dir::of_source(asked, here);
        of_source(asked, &project)
            .and_then(|(place, key)| area::current(&place, &key))
            .is_ok_and(|found| found.is_some_and(|found| !found.expired))
    });
    if !kept {
        message.push_str(&format!("{CLI} run source {named} --sample\n  "));
    }
    message.push_str(&format!("{CLI} {verb} source {named} --sample"));
    if let Some(pipeline) = crate::commands::run_source::reading(asked) {
        message.push_str(&format!(
            "\nWhat the pipeline `{pipeline}` loaded:\n  {CLI} {verb} pipeline {}",
            quoted_text(&pipeline)
        ));
    }
    let refusal = Refusal::new(area::SOURCE_NEEDS_PIPELINE, message);
    if json {
        return refusal.exit(json);
    }
    // The commands are the action: the one of the registry would say them a second time.
    eprintln!(
        "{}",
        view::refusal(&format!("{} {}", refusal.code, refusal.message))
    );
    ExitCode::from(EXIT_NOT_STARTED)
}

/// What the sample of the source `asked`, of the project at `project`, was given, and the day it
/// was read: what `create pipeline` offers.
pub(crate) fn remembered(asked: &str, project: &Path) -> Option<(String, Remembered)> {
    let place = area::place_of(None).ok()?;
    let found = area::current(&place, &key_of(asked, project)).ok()??;
    if found.expired {
        return None;
    }
    let day = found.record.read_at.format("%Y-%m-%d").to_string();
    Some((day, found.record.source?))
}

/// The sample of `asked` for `query` and `export`: its folder and the path its Pipeline is held
/// at. `Err` is the exit code of the refusal, already said.
pub(crate) fn folder_of(asked: &str, json: bool) -> Result<(PathBuf, PathBuf), ExitCode> {
    check_address(asked, json)?;
    let project = project_dir::of_source(asked, current_folder(json)?);
    let place = area::place_of(None).map_err(|refusal| refusal.exit(json))?;
    let found =
        area::current(&place, &key_of(asked, &project)).map_err(|refusal| refusal.exit(json))?;
    // A sample of another version is not the one asked for.
    let wanted = version_of(asked);
    let found = found.filter(|found| {
        wanted.is_none()
            || found
                .record
                .source
                .as_ref()
                .and_then(|source| source.version.as_deref())
                == wanted.as_deref()
    });
    let old = match found {
        Some(found) if !found.expired => {
            let pipeline = found
                .folder
                .join("project/pipelines")
                .join(name_of(asked))
                .join("pipeline.yaml");
            return Ok((found.folder, pipeline));
        }
        found => found.map(|found| found.record.read_at),
    };
    let named = quoted_text(asked);
    let make = format!("Make one: `{CLI} run source {named} --sample`.");
    let message = match old {
        Some(read_at) => format!(
            "{named} has no sample to read: the last one, of {}, is too old. {make}",
            read_at.format("%Y-%m-%d")
        ),
        None => format!("{named} has no sample. {make}"),
    };
    Err(Refusal::new(area::NOT_FOUND, message).exit(json))
}

/// The project one is in or below, else the folder one is in.
fn current_folder(json: bool) -> Result<PathBuf, ExitCode> {
    if let Some(project) = clyote_runtime::pipeline_arg::project_root()
        && !project.as_os_str().is_empty()
    {
        return Ok(project);
    }
    std::env::current_dir()
        .map_err(|_| Refusal::new(area::UNSAFE, "The current folder cannot be read.").exit(json))
}

/// A credential in the address would be written down with the sample, and printed with each
/// message that repeats what was given: this comes before any of them.
pub(crate) fn check_address(asked: &str, json: bool) -> Result<(), ExitCode> {
    if asked.contains("://") && clyote_core::authoring::address_holds_credential(asked) {
        return Err(Refusal::new(
            "CLY-VALUE-INVALID",
            "The address of --source holds a credential, which a sample would write down: take it out and give it with --source-secret.",
        )
        .exit(json));
    }
    Ok(())
}

/// The files of the source, or its refusal, already said.
fn read(
    asked: &str,
    from: &SourceArgs,
    streams: &[String],
    yes: bool,
    root: PathBuf,
    project: PathBuf,
    json: bool,
) -> Result<SourceAlone, ExitCode> {
    let request = SourceRequest {
        asked,
        values: &from.source_value,
        secrets: &from.source_secret,
        streams,
        yes,
    };
    let alone = Alone {
        project,
        cache: clyote_core::home::own_folder().map(|folder| folder.join("cache")),
        root,
    };
    let found = source_alone(&request, alone).map_err(|problems| {
        print_problems(&problems, json);
        ExitCode::from(EXIT_NOT_STARTED)
    })?;
    for warning in &found.warnings {
        eprintln!("{warning}");
    }
    Ok(found)
}

/// The files of a source held in memory, at the paths `create pipeline` would have written them,
/// with no Pipeline written: what `sample`, `check` and `list streams` of a source work on.
pub(crate) struct Looked {
    /// Where the Pipeline is held. It is read while `_held` lives.
    pub(crate) pipeline: PathBuf,
    /// Whether the source reads a secret.
    pub(crate) keyed: bool,
    _held: candidate::Held,
}

/// The source `from` names, held. `Err` is the exit code of the refusal, already said.
pub(crate) fn held(
    from: &SourceArgs,
    streams: &[String],
    yes: bool,
    json: bool,
) -> Result<Looked, ExitCode> {
    let asked = from.source.clone().unwrap_or_default();
    check_address(&asked, json)?;
    let project = project_dir::of_source(&asked, current_folder(json)?);
    // A folder that is never made: the files are held in memory at its paths.
    let root = clyote_core::home::own_folder()
        .unwrap_or_else(std::env::temp_dir)
        .join(format!("look-{}", std::process::id()));
    let found = read(&asked, from, streams, yes, root, project, json)?;
    let guard = candidate::hold(
        std::iter::once((found.pipeline.clone(), found.bytes.clone())).chain(found.beside),
    );
    Ok(Looked {
        pipeline: found.pipeline,
        keyed: !found.secrets.is_empty(),
        _held: guard,
    })
}

/// The sample of a source that keeps nothing: the look at it. Nothing is written.
pub(crate) fn look(mut args: SampleArgs, json: bool) -> ExitCode {
    if args.all || args.stage.is_some() || args.input.is_some() {
        return usage(
            &mut Process,
            json,
            "a source read with no Pipeline takes no `--all-records`, `--stage` or `--input`.",
        );
    }
    let streams: Vec<String> = args.stream.iter().cloned().collect();
    let found = match held(&args.from, &streams, args.yes, json) {
        Ok(found) => found,
        Err(code) => return code,
    };
    args.execution.pipeline = Some(found.pipeline.clone());
    crate::commands::execute::sample(args, json)
}

/// `run --source`: a sample of the source, or what to do instead.
pub(crate) fn run(name: &PipelineName, mut args: RunArgs, telemetry: &Telemetry) -> ExitCode {
    let json = args.json;
    let asked = args.from.source.clone().unwrap_or_default();
    if names_a_pipeline(name, args.pipeline.as_deref()) {
        return usage(&mut Process, json, NO_NAME);
    }
    if let Some(message) = args.usage_refusal() {
        return usage(&mut Process, json, message);
    }
    if !args.sample {
        return needs_pipeline(&asked, json);
    }
    if let Err(code) = check_address(&asked, json) {
        return code;
    }
    let project = match current_folder(json) {
        Ok(project) => project_dir::of_source(&asked, project),
        Err(code) => return code,
    };
    let place = match area::place_of(None) {
        Ok(place) => place,
        Err(refusal) => return refusal.exit(json),
    };
    area::sweep(&place);
    let writing = match area::begin(&place, &key_of(&asked, &project)) {
        Ok(writing) => writing,
        Err(refusal) => return refusal.exit(json),
    };
    let store = writing.store();
    let root = writing.folder().join("project");
    let found = match read(
        &asked,
        &args.from,
        &args.stream,
        args.yes,
        root,
        project,
        json,
    ) {
        Ok(found) => found,
        Err(code) => return code,
    };
    let derived = match super::derive::derive(&found.document, &store, false) {
        Ok(derived) => derived,
        Err(message) => return Refusal::new(area::UNSAFE, message).exit(json),
    };
    if let Err(refusal) = area::only_writes_in(&derived.document, &store) {
        return refusal.exit(json);
    }
    let Ok(bytes) = serde_json::to_vec_pretty(&derived.document) else {
        return Refusal::new(
            area::UNSAFE,
            "The Pipeline of the sample cannot be written.",
        )
        .exit(json);
    };
    let _held = candidate::hold(
        std::iter::once((found.pipeline.clone(), bytes.clone()))
            .chain(found.beside.iter().cloned()),
    );
    if let Err(refusal) = writing.write_documents(&found.pipeline, &bytes, &found.beside) {
        return refusal.exit(json);
    }
    args.pipeline = Some(found.pipeline.clone());
    let named = format!("source {}", quoted_text(&asked));
    let making = Making {
        writing,
        place,
        left_out: derived.left_out,
        pipeline: None,
        source: Some(Remembered {
            asked,
            id: found.id,
            version: found.version,
            values: found.values,
            secrets: found.secrets,
            streams: found.streams,
        }),
        pin: None,
        named,
        untouched: "No destination was written to.",
        held_at: found.pipeline.clone(),
        transforms: false,
    };
    let code = take(args, telemetry, making);
    if code == EXIT_SUCCESS {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(code)
    }
}

const NO_NAME: &str = "a source is read with no Pipeline: leave the pipeline out.";

/// Whether the command also names a Pipeline, which `--source` does not go with.
pub(crate) fn names_a_pipeline(name: &PipelineName, pipeline: Option<&Path>) -> bool {
    name.name.is_some() || !name.selector.select.is_empty() || pipeline.is_some()
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/samples/source/tests.rs"]
mod tests;
