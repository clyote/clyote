//! `clyote remove`: a pipeline, a manifest or a stage, as `create` writes them, and the samples of
//! `run --sample`.
//!
//! No data and no state at a destination is read or touched. `--plan` says what would go and what
//! stays; otherwise the person is asked, or `--yes` given.
use std::{
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::Subcommand;
use clyote_core::{
    documents::read_document_value,
    official::{self, Official, SourceName},
    transform::{Tool, own_store, stages},
};
use clyote_runtime::config_location;
use clyote_runtime::consent;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{self, PipelineOption, Places, Refused, Selection, Selector};
use clyote_runtime::samples::{self as area, Key, Place};
use serde_json::{Value, json};

use super::project_dir;
use super::{
    official::{held_files, lock_project},
    pipeline::quote,
    samples, source,
    source_index::{MANIFEST_FILE, RECORD_FILE, Version},
    source_record,
};

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct RemoveArgs {
    #[command(subcommand)]
    command: RemoveCommand,
}

impl RemoveArgs {
    /// `remove sample` writes no file of a project.
    pub(crate) fn removes_a_sample(&self) -> bool {
        matches!(self.command, RemoveCommand::Sample { .. })
    }
}

#[derive(Subcommand)]
enum RemoveCommand {
    /// Remove a pipeline's file. Its data and state at the destination stay.
    Pipeline {
        /// The pipeline, by name or file.
        #[arg(
            id = "name",
            value_name = "PIPELINE",
            required_unless_present = "select"
        )]
        target: Option<String>,
        #[command(flatten)]
        selector: Selector,
        /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the current folder when it is a project, else the project in a folder above, else your own folder, `~/.clyote`.
        #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
        dir: Option<PathBuf>,
        #[command(flatten)]
        consent: Consent,
    },
    /// Remove the manifest of a source that no pipeline uses.
    #[command(alias = "manifest")]
    Source {
        /// The id of a manifest under `manifests/`, or `official:ID@VERSION` for a published one.
        #[arg(id = "name", value_name = "SOURCE")]
        id: String,
        /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the current folder when it is a project, else the project in a folder above, else your own folder, `~/.clyote`.
        #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
        dir: Option<PathBuf>,
        #[command(flatten)]
        consent: Consent,
    },
    /// Remove one transform or enrich stage from a pipeline, without reformatting its file.
    Stage {
        /// The id of the stage.
        #[arg(id = "name", value_name = "STAGE")]
        id: String,
        #[command(flatten)]
        pipeline: PipelineOption,
        #[command(flatten)]
        consent: Consent,
    },
    /// Remove the rows a sample kept of a pipeline or of a source, or all of them.
    #[command(args_conflicts_with_subcommands = true)]
    Sample {
        #[command(subcommand)]
        kind: Option<SampleOf>,
        /// Every sample of the project and of your own folder.
        #[arg(long)]
        all: bool,
        /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the current folder when it is a project, else the project in a folder above, else your own folder, `~/.clyote`.
        #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
        dir: Option<PathBuf>,
        #[command(flatten)]
        consent: Consent,
    },
}

#[derive(Subcommand)]
enum SampleOf {
    /// Remove the rows kept of a pipeline.
    Pipeline {
        /// The pipeline, by name or file.
        #[arg(
            id = "name",
            value_name = "PIPELINE",
            required_unless_present = "select"
        )]
        target: Option<String>,
        #[command(flatten)]
        selector: Selector,
        /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the current folder when it is a project, else the project in a folder above, else your own folder, `~/.clyote`.
        #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
        dir: Option<PathBuf>,
        #[command(flatten)]
        consent: Consent,
    },
    /// Remove the rows kept of a source read with no pipeline.
    #[command(alias = "manifest")]
    Source {
        /// The source, as `run source --sample` named it.
        #[arg(value_name = "SOURCE")]
        source: String,
        /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the current folder when it is a project, else the project in a folder above, else your own folder, `~/.clyote`.
        #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
        dir: Option<PathBuf>,
        #[command(flatten)]
        consent: Consent,
    },
}

#[derive(clap::Args, Clone, Copy)]
struct Consent {
    /// Say what would be removed and what stays, and write nothing.
    #[arg(long, conflicts_with = "yes")]
    plan: bool,
    /// Remove without asking. Needed without a terminal.
    #[arg(long)]
    yes: bool,
}

/// What one `remove` does, settled before anything is written.
#[derive(Debug, Default)]
struct Removal {
    /// The files to delete.
    delete: Vec<PathBuf>,
    /// The files to replace, each with its new text.
    rewrite: Vec<(PathBuf, String)>,
    /// The entry that leaves `product.lock`.
    unpin: Option<Unpin>,
    /// What leaves a rewritten file, in words.
    lines: Vec<String>,
    /// The folders to delete when nothing is left in them.
    folders: Vec<PathBuf>,
    /// The files beside them that stay.
    kept: Vec<PathBuf>,
    /// The samples that go.
    samples: Vec<Sampled>,
    /// What else the person should know.
    notes: Vec<String>,
}

/// A sample that goes, or an area with all of its samples.
#[derive(Debug)]
enum Sampled {
    One {
        place: Place,
        key: Key,
        folder: PathBuf,
    },
    Every(Place),
}

impl Sampled {
    /// The sample of `key` in `place`, when there is one. The folder of the key holds every
    /// sample of it, and all of them go.
    fn of(place: Place, key: Key) -> Result<Option<Self>, area::Refusal> {
        Ok(area::held(&place, &key)?.map(|folder| Self::One { place, key, folder }))
    }

    fn folder(&self) -> &Path {
        match self {
            Self::One { folder, .. } => folder,
            Self::Every(place) => &place.root,
        }
    }

    fn shown(&self) -> String {
        let folder = project_dir::shown(self.folder());
        match self {
            Self::One { .. } => format!("the sample in {folder}"),
            Self::Every(_) => format!("every sample in {folder}"),
        }
    }

    fn remove(&self) -> std::io::Result<()> {
        match self {
            Self::One { place, key, .. } => area::remove(place, key).map(drop),
            Self::Every(place) => area::remove_all(place).map(drop),
        }
    }
}

/// The entry `key` of the lock at `path`. The file is read again when it is written, with the
/// project held, so that what another command pinned meanwhile stays.
#[derive(Debug)]
struct Unpin {
    path: PathBuf,
    /// `manifests/<id>/manifest.yaml` or `official:<id>@<version>`.
    key: String,
}

/// Why nothing is removed.
#[derive(Debug)]
struct Refusal(String);

fn refused(message: impl Into<String>) -> Refusal {
    Refusal(message.into())
}

pub(crate) fn run(args: RemoveArgs, json: bool) -> ExitCode {
    clyote_runtime::pipeline_arg::say_project_above();
    let (planned, consent) = match args.command {
        RemoveCommand::Pipeline {
            target,
            selector,
            dir,
            consent,
        } => {
            let dir = dir.unwrap_or_else(project_dir::unsaid);
            // One pipeline, whole: the file is what is removed.
            let target = match (target, selector.select.as_slice()) {
                (Some(target), _) => target,
                (None, [one]) => one.clone(),
                (None, _) => {
                    let cli = clyote_core::product::command::CLI;
                    let message =
                        format!("`{cli} remove pipeline` removes one pipeline: name one.");
                    return Refused::Said(message).print(json);
                }
            };
            if let Some(refused) = not_a_pipeline(&places_of(&dir), &target, "remove pipeline") {
                return refused.print(json);
            }
            (plan_pipeline(&dir, &target), consent)
        }
        RemoveCommand::Source { id, dir, consent } => (
            plan_manifest(&dir.unwrap_or_else(project_dir::unsaid), &id),
            consent,
        ),
        RemoveCommand::Stage {
            id,
            pipeline,
            consent,
        } => {
            const COMMAND: &str = "remove stage";
            let path = match pipeline
                .resolve(COMMAND, json)
                .and_then(|pipeline| pipeline_arg::require_option(pipeline, COMMAND))
            {
                Ok(path) => path,
                Err(code) => return code,
            };
            (plan_stage(&path, &id), consent)
        }
        RemoveCommand::Sample {
            kind,
            all,
            dir,
            consent,
        } => {
            let (target, selector, source, dir, consent) = match kind {
                Some(SampleOf::Pipeline {
                    target,
                    selector,
                    dir,
                    consent,
                }) => (target, selector, None, dir, consent),
                Some(SampleOf::Source {
                    source,
                    dir,
                    consent,
                }) => (None, Selector::default(), Some(source), dir, consent),
                None => (None, Selector::default(), None, dir, consent),
            };
            // A source's sample is that of the folder `run --source` read it from.
            let of_source = dir.clone().unwrap_or_else(|| {
                let asked = source.as_deref().unwrap_or_default();
                project_dir::of_source(asked, project_dir::here())
            });
            let dir = dir.unwrap_or_else(project_dir::unsaid);
            let target = match (target, selector.select.as_slice()) {
                (Some(target), _) => Some(target),
                (None, [one]) => Some(one.clone()),
                (None, _) => None,
            };
            let planned = match (target, source) {
                (Some(target), _) => {
                    let places = match sample_places(&dir, &target, json) {
                        Ok(places) => places,
                        Err(code) => return code,
                    };
                    if let Some(refused) = not_a_pipeline(&places, &target, "remove sample") {
                        return refused.print(json);
                    }
                    sample_of_pipeline(&places, &target)
                }
                (None, Some(source)) => {
                    if let Err(code) = samples::source::check_address(&source, json) {
                        return code;
                    }
                    sample_of_source(&of_source, &source)
                }
                (None, None) if all => every_sample(&dir),
                (None, None) => {
                    let cli = clyote_core::product::command::CLI;
                    let message = format!(
                        "`{cli} remove sample` removes the samples of one pipeline: name one."
                    );
                    return Refused::Said(message).print(json);
                }
            };
            match planned {
                Ok(removal) => (Ok(removal), consent),
                Err(NoPlan::Sample(refusal)) => return refusal.exit(json),
                Err(NoPlan::Said(Refusal(message))) => return fail(&message, json),
            }
        }
    };
    let removal = match planned {
        Ok(removal) => removal,
        Err(Refusal(message)) => return fail(&message, json),
    };
    // `--all` with no sample anywhere: nothing to ask about.
    let nothing = removal.delete.is_empty()
        && removal.rewrite.is_empty()
        && removal.unpin.is_none()
        && removal.folders.is_empty()
        && removal.samples.is_empty();
    if consent.plan || nothing {
        report(&removal, consent.plan, json);
        return ExitCode::from(EXIT_SUCCESS);
    }
    let question = format!("{}Remove it?", summary(&removal, true));
    if let Err(exit) = consent::require(consent.yes, &question, "remove", json) {
        return exit.0;
    }
    if let Err(Refusal(message)) = carry_out(&removal) {
        return fail(&message, json);
    }
    report(&removal, false, json);
    ExitCode::from(EXIT_SUCCESS)
}

fn fail(message: &str, json: bool) -> ExitCode {
    if json {
        eprintln!("{}", json!({"error": "refused", "message": message}));
    } else {
        eprintln!(
            "{}",
            clyote_runtime::view::refusal(&format!("error: {message}"))
        );
    }
    ExitCode::from(EXIT_NOT_STARTED)
}

/// What goes and what stays, one line each.
fn summary(removal: &Removal, would: bool) -> String {
    let mut text = String::new();
    let mut list = |heading: &str, items: Vec<String>| {
        if !items.is_empty() {
            text.push_str(heading);
            text.push('\n');
            for item in items {
                text.push_str(&format!("  {item}\n"));
            }
        }
    };
    let shown = |paths: &[PathBuf]| -> Vec<String> {
        paths.iter().map(|path| project_dir::shown(path)).collect()
    };
    let mut gone: Vec<String> = shown(&removal.delete);
    gone.extend(removal.lines.iter().cloned());
    gone.extend(removal.samples.iter().map(Sampled::shown));
    list(if would { "Would remove:" } else { "Removed:" }, gone);
    list(
        if would { "Would stay:" } else { "Stays:" },
        shown(&removal.kept),
    );
    for note in &removal.notes {
        text.push_str(note);
        text.push('\n');
    }
    text
}

fn report(removal: &Removal, plan: bool, json: bool) {
    if json {
        let changed: Vec<&PathBuf> = removal
            .rewrite
            .iter()
            .map(|(path, _)| path)
            .chain(removal.unpin.iter().map(|unpin| &unpin.path))
            .collect();
        clyote_runtime::outln!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "schema_version": 1,
                "plan": plan,
                "removed": removal
                    .delete
                    .iter()
                    .map(PathBuf::as_path)
                    .chain(removal.samples.iter().map(Sampled::folder))
                    .collect::<Vec<_>>(),
                "changed": changed,
                "kept": removal.kept,
                "notes": removal.notes,
            }))
            .expect("a removal serializes")
        );
        return;
    }
    clyote_runtime::out!("{}", summary(removal, plan));
    if plan {
        clyote_runtime::outln!("Nothing was written.");
    }
}

fn carry_out(removal: &Removal) -> Result<(), Refusal> {
    // Held from the first file to the pin, and the lock read before any file goes.
    let _project = removal
        .unpin
        .as_ref()
        .and_then(|unpin| lock_project(unpin.path.parent()?));
    let unpinned = match &removal.unpin {
        Some(Unpin { path, key }) => without_pin(path, key)?.map(|text| (path, text)),
        None => None,
    };
    // Before the files: a sample is found by the path of its Pipeline as it is while it exists.
    for sample in &removal.samples {
        sample.remove().map_err(|error| {
            let folder = sample.folder().display();
            refused(format!("cannot remove {folder}: {error}"))
        })?;
    }
    for (path, text) in &removal.rewrite {
        replace(path, text)
            .map_err(|error| refused(format!("cannot write {}: {error}", path.display())))?;
    }
    for path in &removal.delete {
        std::fs::remove_file(path)
            .map_err(|error| refused(format!("cannot remove {}: {error}", path.display())))?;
    }
    for folder in &removal.folders {
        // Fails when something is left in it, which is what is wanted.
        let _ = std::fs::remove_dir(folder);
    }
    // The pin goes last: a removal that stops midway leaves it, and a download is still held to it.
    if let Some((path, text)) = unpinned {
        replace(path, &text)
            .map_err(|error| refused(format!("cannot write {}: {error}", path.display())))?;
    }
    Ok(())
}

/// Writes `text` beside `path` and renames it over, with the permissions of `path`. A link stays
/// a link: the file it names is the one written.
fn replace(path: &Path, text: &str) -> std::io::Result<()> {
    let resolved = if std::fs::symlink_metadata(path)?.is_symlink() {
        std::fs::canonicalize(path)?
    } else {
        path.to_path_buf()
    };
    let path = resolved.as_path();
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("document");
    let temporary = path.with_file_name(format!(".{name}.remove-{}", std::process::id()));
    let written = std::fs::write(&temporary, text)
        .and_then(|()| std::fs::metadata(path))
        .and_then(|metadata| std::fs::set_permissions(&temporary, metadata.permissions()))
        .and_then(|()| std::fs::rename(&temporary, path));
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    written
}

/// The files directly in `folder`, and in its folders, that are not among `gone`.
fn others(folder: &Path, gone: &[PathBuf]) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(folder) else {
        return Vec::new();
    };
    let mut found: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| !gone.contains(path))
        .collect();
    found.sort();
    found
}

/// The pipeline files of the `pipelines` folder `folder`: those in a folder of their own, and
/// those written as one file.
fn pipeline_files(folder: &Path) -> Vec<PathBuf> {
    let mut found: Vec<PathBuf> = others(folder, &[])
        .into_iter()
        .map(|entry| entry.join("pipeline.yaml"))
        .filter(|path| path.is_file())
        .collect();
    found.extend(pipeline_arg::flat_pipelines(folder).into_values());
    found.sort();
    found.dedup();
    found
}

/// Whether `folder` is named `pipelines`.
fn is_pipelines(folder: &Path) -> bool {
    folder.file_name().is_some_and(|name| name == "pipelines")
}

/// The folder of its own that the pipeline at `path` has, `pipelines/<name>`.
fn own_folder(path: &Path) -> Option<&Path> {
    path.parent().filter(|parent| {
        path.file_name().is_some_and(|name| name == "pipeline.yaml")
            && parent.parent().is_some_and(is_pipelines)
    })
}

/// The name a pipeline file goes by: its folder's, or its own when it is written as one file.
fn pipeline_name(path: &Path) -> String {
    let named = match own_folder(path) {
        Some(folder) => folder.file_name(),
        None if path.parent().is_some_and(is_pipelines) => path.file_stem(),
        None => path.parent().and_then(Path::file_name),
    };
    named
        .and_then(|name| name.to_str())
        .unwrap_or_default()
        .to_owned()
}

/// What a stage reads from another place.
struct Elsewhere {
    /// The stage that reads.
    reader: String,
    /// The Pipeline, or the output `<stage>--<table>`, it reads.
    from: String,
    /// `from` as a person reads it: `<table> of stage <stage>` for an input the file writes so.
    shown: String,
}

/// Each pipeline or output a stage of `document` reads from another place.
fn read_elsewhere(document: &Value) -> Vec<Elsewhere> {
    let mut found = Vec::new();
    for tool in Tool::ALL {
        for stage in stages(document, tool) {
            let inputs = stage
                .value
                .get("inputs")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .chain(stage.value.get("input"));
            for input in inputs {
                let text = |key: &str| input.get(key).and_then(Value::as_str);
                let read = match (text("pipeline"), text("stage"), text("table")) {
                    (Some(from), _, _) => Some((from.to_owned(), from.to_owned())),
                    (None, Some(writer), Some(table)) => Some((
                        format!("{writer}--{table}"),
                        format!("{table} of stage {writer}"),
                    )),
                    _ => None,
                };
                if let Some((from, shown)) = read {
                    found.push(Elsewhere {
                        reader: stage.id.to_owned(),
                        from,
                        shown,
                    });
                }
            }
        }
    }
    found
}

/// Whether `from`, the place a stage reads, is `id` or one of its outputs `id--table`.
fn is_output_of(from: &str, id: &str) -> bool {
    from == id
        || from
            .strip_prefix(id)
            .is_some_and(|rest| rest.starts_with("--"))
}

/// Where the pipelines of the bundle at `dir` are looked up.
fn places_of(dir: &Path) -> Places {
    let project = if dir == Path::new(".") {
        PathBuf::new()
    } else {
        dir.to_path_buf()
    };
    Places {
        project,
        config: pipeline_arg::config_root(),
    }
}

/// Where `remove sample` looks `target` up: as `run`, which made the sample, does, unless a
/// project is named.
fn sample_places(dir: &Path, target: &str, json: bool) -> Result<Places, ExitCode> {
    if dir == Path::new(".") && config_location::is_set() {
        Places::of_values(&[target.to_owned()], json)
    } else {
        Ok(places_of(dir))
    }
}

/// The usage error of a target that names no whole pipeline: a part of one, or a name that no
/// pipeline has.
fn not_a_pipeline(places: &Places, target: &str, command: &str) -> Option<Refused> {
    if pipeline_arg::split(places, &places.pipelines(), target)
        .1
        .is_some()
    {
        return Some(Refused::Said(format!(
            "`{} {command}` works on a whole pipeline: `{target}` names a part of it.",
            clyote_core::product::command::CLI
        )));
    }
    match pipeline_arg::select(places, Some(target)) {
        Selection::Unknown { name, names } => Some(Refused::Unknown { name, names }),
        _ => None,
    }
}

fn plan_pipeline(dir: &Path, target: &str) -> Result<Removal, Refusal> {
    let cli = clyote_core::product::command::CLI;
    let Selection::Named(path) = pipeline_arg::select(&places_of(dir), Some(target)) else {
        return Err(refused(format!("no pipeline named `{target}`.")));
    };
    let document = read_document_value(&path, "pipeline")
        .map_err(|failure| refused(failure.to_string().trim_end().to_owned()))?;
    let is_pipeline = match document.get("kind").and_then(Value::as_str) {
        Some(kind) => kind == "pipeline",
        None => document.get("source").is_some(),
    };
    if !is_pipeline {
        return Err(refused(format!(
            "{} is not a pipeline: `{cli} remove pipeline` removes pipelines only.",
            path.display()
        )));
    }

    // A pipeline another one reads from stays until that input is gone.
    let folder = own_folder(&path);
    let listing = folder
        .and_then(Path::parent)
        .or_else(|| path.parent().filter(|parent| is_pipelines(parent)));
    if let Some(listing) = listing {
        let mut names = vec![pipeline_name(&path)];
        names.extend(
            document
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_owned),
        );
        for tool in Tool::ALL {
            names.extend(
                stages(&document, tool)
                    .iter()
                    .map(|stage| stage.id.to_owned()),
            );
        }
        for other in pipeline_files(listing) {
            if other == path {
                continue;
            }
            let reader = read_document_value(&other, "pipeline").map_err(|_| {
                refused(format!(
                    "{} cannot be read, so it may read what this pipeline writes: fix or remove \
                     it first.",
                    other.display()
                ))
            })?;
            if let Some(found) = read_elsewhere(&reader)
                .into_iter()
                .find(|found| names.iter().any(|name| is_output_of(&found.from, name)))
            {
                return Err(refused(format!(
                    "stage {} of {} reads {}, which this pipeline writes: remove that stage first.",
                    found.reader,
                    other.display(),
                    found.shown
                )));
            }
        }
    }

    let id = document
        .get("id")
        .and_then(Value::as_str)
        .map_or_else(|| pipeline_name(&path), str::to_owned);
    let mut removal = Removal {
        delete: vec![path.clone()],
        ..Removal::default()
    };
    if let Some(folder) = folder {
        removal.kept = others(folder, &removal.delete);
        removal.folders.push(folder.to_path_buf());
    }
    match samples::of_pipeline(&path).and_then(|(place, key)| Sampled::of(place, key)) {
        Ok(sample) => removal.samples.extend(sample),
        // A sample that cannot be looked for does not keep the pipeline.
        Err(refusal) => removal.notes.push(format!(
            "Its sample was not looked for: {}",
            refusal.message
        )),
    }
    if let Some(note) = manifest_note(dir, &document, &path) {
        removal.notes.push(note);
    }
    removal.notes.push(format!(
        "Data and state at the destination are untouched: a new pipeline with the id {id} would \
         continue from that state."
    ));
    Ok(removal)
}

/// Why there is no plan to remove a sample.
enum NoPlan {
    /// The sample area refused.
    Sample(area::Refusal),
    Said(Refusal),
}

impl From<area::Refusal> for NoPlan {
    fn from(refusal: area::Refusal) -> Self {
        Self::Sample(refusal)
    }
}

fn one_sample(sample: Option<Sampled>, of: &str) -> Result<Removal, NoPlan> {
    let Some(sample) = sample else {
        return Err(NoPlan::Said(refused(format!(
            "there is no sample of {of}."
        ))));
    };
    Ok(Removal {
        samples: vec![sample],
        ..Removal::default()
    })
}

fn sample_of_pipeline(places: &Places, target: &str) -> Result<Removal, NoPlan> {
    let Selection::Named(path) = pipeline_arg::select(places, Some(target)) else {
        return Err(NoPlan::Said(refused(format!(
            "no pipeline named `{target}`."
        ))));
    };
    let (place, key) = samples::of_pipeline(&path)?;
    one_sample(Sampled::of(place, key)?, target)
}

/// The project of `dir`, for what is asked of a source: `run --source` takes the current folder.
fn project_of(dir: &Path) -> PathBuf {
    std::path::absolute(dir).unwrap_or_else(|_| dir.to_path_buf())
}

fn sample_of_source(dir: &Path, source: &str) -> Result<Removal, NoPlan> {
    let (place, key) = samples::source::of_source(source, &project_of(dir))?;
    one_sample(Sampled::of(place, key)?, source)
}

/// Every sample of the user's own folder and of the project at `dir`.
fn every_sample(dir: &Path) -> Result<Removal, NoPlan> {
    // The settings of a project are those of each Pipeline below its `pipelines/`, there or not.
    let any_pipeline = project_of(dir).join("pipelines/any/pipeline.yaml");
    let mut removal = Removal::default();
    for place in [area::place_of(None)?, area::place_of(Some(&any_pipeline))?] {
        let listed = removal
            .samples
            .iter()
            .any(|sample| sample.folder() == place.root);
        // Each sample is in a folder; an area without one holds none.
        let holds_one = area::is_area(&place.root)
            && std::fs::read_dir(&place.root).is_ok_and(|entries| {
                entries
                    .filter_map(Result::ok)
                    .any(|entry| entry.path().is_dir())
            });
        if !listed && holds_one {
            removal.samples.push(Sampled::Every(place));
        }
    }
    if removal.samples.is_empty() {
        removal
            .notes
            .push("There is no sample to remove.".to_owned());
    }
    Ok(removal)
}

/// Whether the `source` of the pipeline at `path` is the manifest `id`, at `manifest`.
fn uses(document: &Value, path: &Path, id: &str, manifest: &Path) -> bool {
    let base = path.parent().unwrap_or_else(|| Path::new("."));
    let is_the_file = |link: &str| {
        let linked = base.join(link);
        matches!(
            (linked.canonicalize(), manifest.canonicalize()),
            (Ok(left), Ok(right)) if left == right
        )
    };
    let named = |block: &Value| block.get("manifest").and_then(Value::as_str) == Some(id);
    match document.get("source") {
        Some(Value::String(link)) => {
            is_the_file(link)
                || read_document_value(&base.join(link), "source")
                    .is_ok_and(|linked| named(&linked))
        }
        Some(block) => named(block),
        None => false,
    }
}

/// The project at `--dir` as the paths under it start.
fn base_of(dir: &Path) -> PathBuf {
    if dir == Path::new(".") {
        PathBuf::new()
    } else {
        dir.to_path_buf()
    }
}

/// What `remove pipeline` says of the manifest the pipeline at `gone` used. A command is named
/// only when it would remove it: a file of the project that no other pipeline uses.
fn manifest_note(dir: &Path, document: &Value, gone: &Path) -> Option<String> {
    let cli = clyote_core::product::command::CLI;
    let name = document.pointer("/source/manifest")?.as_str()?;
    let base = base_of(dir);
    let manifest = match official::source_name(name) {
        SourceName::Official(official) => base.join(official.manifest()),
        SourceName::Project(id) => base.join("manifests").join(id).join(MANIFEST_FILE),
        SourceName::Unversioned(_) | SourceName::Invalid => return None,
    };
    let unused = users_of(&base, name, &manifest, Some(gone)).is_ok_and(|users| users.is_empty());
    if !unused || !manifest.is_file() {
        return None;
    }
    let at = if base.as_os_str().is_empty() || project_dir::is_unsaid(dir) {
        String::new()
    } else {
        format!(" --dir {}", quote(&dir.display().to_string()))
    };
    Some(format!(
        "The manifest {name} stays: `{cli} remove source {name}{at}` removes a local copy \
         nothing uses."
    ))
}

/// The pipelines of the project at `base`, without `gone`, whose source is the manifest `name`.
fn users_of(
    base: &Path,
    name: &str,
    manifest: &Path,
    gone: Option<&Path>,
) -> Result<Vec<String>, Refusal> {
    let mut users = Vec::new();
    for path in pipeline_files(&base.join("pipelines")) {
        if gone.is_some_and(|gone| gone.canonicalize().ok() == path.canonicalize().ok()) {
            continue;
        }
        let document = read_document_value(&path, "pipeline").map_err(|_| {
            refused(format!(
                "{} cannot be read, so it may use the manifest {name}: fix or remove it first.",
                path.display()
            ))
        })?;
        if uses(&document, &path, name, manifest) {
            users.push(pipeline_name(&path));
        }
    }
    Ok(users)
}

/// Refuses while a pipeline uses the manifest `name`.
fn unused(base: &Path, name: &str, manifest: &Path) -> Result<(), Refusal> {
    let users = users_of(base, name, manifest, None)?;
    if users.is_empty() {
        return Ok(());
    }
    Err(refused(format!(
        "the manifest {name} is used by: {}. Remove {} first.",
        users.join(", "),
        if users.len() == 1 { "it" } else { "them" }
    )))
}

fn not_a_link(folder: &Path) -> Result<(), Refusal> {
    if std::fs::symlink_metadata(folder).is_ok_and(|metadata| metadata.is_symlink()) {
        return Err(refused(format!(
            "{} is a link: remove it by hand.",
            folder.display()
        )));
    }
    Ok(())
}

/// The names that are a file of `folder` and no path out of it, each once.
fn add_files<'a>(delete: &mut Vec<PathBuf>, folder: &Path, names: impl Iterator<Item = &'a str>) {
    for name in names {
        let path = folder.join(name);
        let plain = !name.starts_with('.') && !name.contains(['/', '\\']);
        if plain && !delete.contains(&path) && path.is_file() {
            delete.push(path);
        }
    }
}

/// Adds to `removal` that the entry `key` leaves the lock of the project, when it is there.
fn unpin(removal: &mut Removal, base: &Path, key: String) -> Result<(), Refusal> {
    let path = base.join("product.lock");
    if without_pin(&path, &key)?.is_some() {
        removal
            .lines
            .push(format!("the pin of {key} in {}", project_dir::shown(&path)));
        removal.unpin = Some(Unpin { path, key });
    }
    Ok(())
}

/// The versions of the published source `id` the project at `base` holds, the oldest first.
fn held_versions(base: &Path, id: &str) -> Vec<String> {
    let folder = base.join("manifests").join(official::FOLDER).join(id);
    let mut found: Vec<String> = others(&folder, &[])
        .into_iter()
        .filter(|version| version.join(MANIFEST_FILE).is_file())
        .filter_map(|version| Some(version.file_name()?.to_str()?.to_owned()))
        .collect();
    found.sort_by_key(|version| Version::parse(version));
    found
}

/// The files the record beside a renamed copy of a published manifest says it brought.
fn copied_files(folder: &Path, id: &str) -> Vec<String> {
    let record = std::fs::read(folder.join(RECORD_FILE))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .unwrap_or_default();
    record["sources"][id]["copied_files"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

/// A published version the project holds: its folder's listed files and its entry of the lock.
fn plan_published(dir: &Path, official: &Official) -> Result<Removal, Refusal> {
    let cli = clyote_core::product::command::CLI;
    let base = base_of(dir);
    let key = official.key();
    let folder = base.join(official.folder());
    let of_the_id = base
        .join("manifests")
        .join(official::FOLDER)
        .join(&official.id);
    let published = base.join("manifests").join(official::FOLDER);
    for link in [&published, &of_the_id, &folder] {
        not_a_link(link)?;
    }
    let manifest = folder.join(MANIFEST_FILE);
    if !manifest.is_file() {
        return Err(refused(format!(
            "the project holds no {key}: `{cli} list sources` shows what it holds."
        )));
    }
    unused(&base, &key, &manifest)?;

    let mut delete = vec![manifest];
    let listed = held_files(&base, official).unwrap_or_default();
    let names = listed.iter().map(|(name, _)| name.as_str());
    add_files(&mut delete, &folder, names.chain([RECORD_FILE]));
    let mut removal = Removal {
        kept: others(&folder, &delete),
        delete,
        folders: vec![folder, of_the_id, published],
        ..Removal::default()
    };
    unpin(&mut removal, &base, key)?;
    Ok(removal)
}

fn plan_manifest(dir: &Path, id: &str) -> Result<Removal, Refusal> {
    // A manifest that 0.1.3 left at the top of the folder of one's own is removed from there.
    let holds = |dir: &Path| {
        let folder = match official::source_name(id) {
            SourceName::Official(official) => official.folder(),
            _ => Path::new("manifests").join(id).display().to_string(),
        };
        base_of(dir).join(folder).join(MANIFEST_FILE).is_file()
    };
    if let Some(top) = crate::commands::project_dir::before(dir)
        && !holds(dir)
        && holds(&top)
    {
        return plan_manifest(&top, id);
    }
    let cli = clyote_core::product::command::CLI;
    if let SourceName::Official(official) = official::source_name(id) {
        return plan_published(dir, &official);
    }
    if !clyote_core::valid_document_id(id) {
        let published = id.strip_prefix(official::PREFIX);
        let held = published.map(|id| held_versions(&base_of(dir), id));
        return Err(refused(
            match (published, held.as_ref().and_then(|held| held.last())) {
                (Some(published), Some(version)) => format!(
                    "{id:?} names no version: `{cli} remove source \
                     official:{published}@{version}` removes the one the project holds."
                ),
                _ => format!("{id:?} is not a manifest id."),
            },
        ));
    }
    let base = base_of(dir);
    let folder = base.join("manifests").join(id);
    let manifest = folder.join(MANIFEST_FILE);
    not_a_link(&folder)?;
    if !manifest.is_file() {
        return Err(refused(match held_versions(&base, id).last() {
            Some(version) => format!(
                "the project holds `{id}` as a published source: `{cli} remove source \
                 official:{id}@{version}` removes it."
            ),
            None if source::ships(id) => {
                format!("the manifest {id} ships with this binary: there is no file to remove.")
            }
            None => format!("no manifest named `{id}`: `{cli} list sources` shows them."),
        }));
    }
    unused(&base, id, &manifest)?;

    // The manifest, the files a published version of it brings with it, and what the registry
    // said of it.
    let mut delete = vec![manifest.clone()];
    let record = source_record::of(Some(&folder), id);
    let listed = record
        .versions(id)
        .iter()
        .flat_map(|entry| entry.files.iter().map(|file| file.name.as_str()));
    let copied = copied_files(&folder, id);
    let names = listed.chain(copied.iter().map(String::as_str));
    add_files(&mut delete, &folder, names.chain([RECORD_FILE]));
    let mut removal = Removal {
        kept: others(&folder, &delete),
        delete,
        folders: vec![folder],
        ..Removal::default()
    };
    unpin(
        &mut removal,
        &base,
        format!("manifests/{id}/{MANIFEST_FILE}"),
    )?;
    if source::ships(id) {
        removal.notes.push(format!(
            "The manifest {id} that ships with this binary stays available."
        ));
    }
    Ok(removal)
}

/// The lock file without the entry `key`, when it has one. A lock that is there and cannot be
/// read refuses: its pin would stay without a word.
fn without_pin(lock_path: &Path, key: &str) -> Result<Option<String>, Refusal> {
    let base = lock_path.parent().unwrap_or_else(|| Path::new(""));
    let held = official::lock(base).map_err(|unread| refused(unread.message.to_owned()))?;
    let Some(mut lock) = held else {
        return Ok(None);
    };
    let mut found = false;
    for section in ["manifests", "files"] {
        if let Some(entries) = lock.get_mut(section).and_then(Value::as_object_mut) {
            found |= entries.remove(key).is_some();
        }
    }
    if !found {
        return Ok(None);
    }
    let text = serde_json::to_string_pretty(&lock).expect("a lock serializes");
    Ok(Some(format!("{text}\n")))
}

fn plan_stage(path: &Path, id: &str) -> Result<Removal, Refusal> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| refused(format!("cannot read {}: {error}", path.display())))?;
    let document: Value = serde_saphyr::from_str(&text)
        .map_err(|_| refused(format!("{} is not a YAML document.", path.display())))?;
    let holding: Vec<(Tool, Value)> = Tool::ALL
        .into_iter()
        .filter_map(|tool| {
            stages(&document, tool)
                .into_iter()
                .find(|stage| stage.id == id)
                .map(|stage| (tool, stage.value.clone()))
        })
        .collect();
    let (tool, stage) = match holding.as_slice() {
        [(tool, stage)] => (*tool, stage),
        [] => {
            let ids: Vec<&str> = Tool::ALL
                .into_iter()
                .flat_map(|tool| stages(&document, tool))
                .map(|stage| stage.id)
                .collect();
            return Err(refused(if ids.is_empty() {
                format!("{} has no stage.", path.display())
            } else {
                format!(
                    "{} has no stage `{id}`. Its stages: {}.",
                    path.display(),
                    ids.join(", ")
                )
            }));
        }
        _ => {
            return Err(refused(format!(
                "{} names both a transform and an enrich stage `{id}`: remove one by hand.",
                path.display()
            )));
        }
    };
    if let Some(found) = read_elsewhere(&document)
        .into_iter()
        .find(|found| found.reader != id && is_output_of(&found.from, id))
    {
        return Err(refused(format!(
            "stage {reader} reads {}, which stage {id} writes: remove {reader} first.",
            found.shown,
            reader = found.reader
        )));
    }

    let by_hand = || {
        refused(format!(
            "{} writes this stage in a way that cannot be removed line by line, such as flow \
             style: remove `{}.{id}` by hand.",
            path.display(),
            tool.key()
        ))
    };
    let shorter = remove_stage(&text, tool.key(), id).ok_or_else(by_hand)?;
    // The text must say what the document said, less this stage and nothing else.
    let mut expected = document.clone();
    if let Some(all) = expected.get_mut(tool.key()).and_then(Value::as_object_mut) {
        all.remove(id);
        if all.is_empty()
            && let Some(map) = expected.as_object_mut()
        {
            map.remove(tool.key());
        }
    }
    let actual: Value = serde_saphyr::from_str(&shorter).map_err(|_| by_hand())?;
    if actual != expected {
        return Err(by_hand());
    }

    let base = path.parent().unwrap_or_else(|| Path::new("."));
    let mut kept = Vec::new();
    files_named(stage, base, &mut kept);
    let mut removal = Removal {
        rewrite: vec![(path.to_path_buf(), shorter)],
        lines: vec![format!(
            "the {} stage {id} from {}",
            tool.key(),
            path.display()
        )],
        kept,
        ..Removal::default()
    };
    // Removing the stage removes the only record of a destination it names, so the note says
    // where that is.
    removal.notes.push(match own_store(stage) {
        Some(store) => format!("Tables the stage wrote to {store} are untouched."),
        None => "Tables the stage wrote at the destination are untouched.".to_owned(),
    });
    Ok(removal)
}

/// The files under `base` that a value of `stage` names: they stay, being the person's own.
fn files_named(value: &Value, base: &Path, found: &mut Vec<PathBuf>) {
    match value {
        Value::String(text) if !text.is_empty() && !text.contains('\n') => {
            let path = base.join(text);
            if path.is_file() && !found.contains(&path) {
                found.push(path);
            }
        }
        Value::Array(items) => {
            for item in items {
                files_named(item, base, found);
            }
        }
        Value::Object(map) => {
            for item in map.values() {
                files_named(item, base, found);
            }
        }
        _ => {}
    }
}

/// `text` without the block of the stage `id` under the key `tool`, and without the key when it
/// held no other stage: the inverse of what `create stage` inserts. `None` when the key or the
/// stage is not written as a block.
fn remove_stage(text: &str, tool: &str, id: &str) -> Option<String> {
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let content = |line: &str| {
        let line = line.trim_end_matches(['\r', '\n']);
        (
            line.len() - line.trim_start_matches([' ', '\t']).len(),
            line.trim().to_owned(),
        )
    };
    let empty_after = |line: &str, key: &str| {
        line.strip_prefix(key).is_some_and(|rest| {
            let rest = rest.trim_start();
            rest.is_empty() || rest.starts_with('#')
        })
    };
    let key = format!("{tool}:");
    let at = lines
        .iter()
        .position(|line| empty_after(content(line).1.as_str(), &key) && content(line).0 == 0)?;
    // The block: everything up to the next line that starts a key at the margin.
    let end = (at + 1..lines.len())
        .find(|&index| {
            let (indent, line) = content(lines[index]);
            indent == 0 && !line.is_empty() && !line.starts_with('#')
        })
        .unwrap_or(lines.len());
    let child = (at + 1..end).find_map(|index| {
        let (indent, line) = content(lines[index]);
        (!line.is_empty() && !line.starts_with('#')).then_some(indent)
    })?;
    let keys = [format!("{id}:"), format!("\"{id}\":"), format!("'{id}':")];
    let start = (at + 1..end).find(|&index| {
        let (indent, line) = content(lines[index]);
        indent == child && keys.iter().any(|key| empty_after(&line, key))
    })?;
    // The stage's lines are the deeper ones under its id; blank lines between them go with it.
    let mut last = start;
    for (index, text) in lines.iter().enumerate().take(end).skip(start + 1) {
        let (indent, line) = content(text);
        if line.is_empty() {
            continue;
        }
        if indent <= child {
            break;
        }
        last = index;
    }
    let only = !(at + 1..end).any(|index| {
        let (indent, line) = content(lines[index]);
        index != start && indent == child && !line.is_empty() && !line.starts_with('#')
    });
    Some(
        lines
            .iter()
            .enumerate()
            .filter(|(index, _)| !((start..=last).contains(index) || only && *index == at))
            .map(|(_, line)| *line)
            .collect(),
    )
}

#[cfg(test)]
#[path = "../../tests/unit/commands/remove/tests.rs"]
mod tests;
