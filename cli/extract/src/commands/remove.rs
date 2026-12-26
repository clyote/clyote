//! `clyote remove`: a pipeline, a manifest or a stage, as `create` writes them.
//!
//! Only documents are removed: no data and no state at a destination is read or touched. `--plan`
//! says what would go and what stays; otherwise the person is asked, or `--yes` given.
use std::{
    path::{Path, PathBuf},
    process::ExitCode,
};

use clap::Subcommand;
use clyote_core::{
    documents::read_document_value,
    transform::{Tool, own_store, stages},
};
use clyote_runtime::consent;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{self, PipelineOption, Places, Refused, Selection, Selector};
use serde_json::{Value, json};

use super::{
    source,
    source_index::{MANIFEST_FILE, RECORD_FILE},
    source_record,
};

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct RemoveArgs {
    #[command(subcommand)]
    command: RemoveCommand,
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
        /// The project: the directory that holds `manifests/` and `pipelines/`.
        #[arg(long, default_value = ".")]
        dir: PathBuf,
        #[command(flatten)]
        consent: Consent,
    },
    /// Remove a manifest of the project that no pipeline uses.
    Manifest {
        /// The id of a manifest under `manifests/`.
        #[arg(id = "name", value_name = "MANIFEST")]
        id: String,
        /// The project: the directory that holds `manifests/` and `pipelines/`.
        #[arg(long, default_value = ".")]
        dir: PathBuf,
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
    /// What leaves a rewritten file, in words.
    lines: Vec<String>,
    /// The folders to delete when nothing is left in them.
    folders: Vec<PathBuf>,
    /// The files beside them that stay.
    kept: Vec<PathBuf>,
    /// What else the person should know.
    notes: Vec<String>,
}

/// Why nothing is removed.
#[derive(Debug)]
struct Refusal(String);

fn refused(message: impl Into<String>) -> Refusal {
    Refusal(message.into())
}

pub(crate) fn run(args: RemoveArgs, json: bool) -> ExitCode {
    let (planned, consent) = match args.command {
        RemoveCommand::Pipeline {
            target,
            selector,
            dir,
            consent,
        } => {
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
            if let Some(refused) = not_a_pipeline(&dir, &target) {
                return refused.print(json);
            }
            (plan_pipeline(&dir, &target), consent)
        }
        RemoveCommand::Manifest { id, dir, consent } => (plan_manifest(&dir, &id), consent),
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
    };
    let removal = match planned {
        Ok(removal) => removal,
        Err(Refusal(message)) => return fail(&message, json),
    };
    if consent.plan {
        report(&removal, true, json);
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
        paths
            .iter()
            .map(|path| path.display().to_string())
            .collect()
    };
    let mut gone: Vec<String> = shown(&removal.delete);
    gone.extend(removal.lines.iter().cloned());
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
        let changed: Vec<&PathBuf> = removal.rewrite.iter().map(|(path, _)| path).collect();
        clyote_runtime::outln!(
            "{}",
            serde_json::to_string_pretty(&json!({
                "schema_version": 1,
                "plan": plan,
                "removed": removal.delete,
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

/// The usage error of a target that names no whole pipeline: a part of one, or a name that no
/// pipeline has.
fn not_a_pipeline(dir: &Path, target: &str) -> Option<Refused> {
    let places = places_of(dir);
    if pipeline_arg::split(&places, &places.pipelines(), target)
        .1
        .is_some()
    {
        return Some(Refused::Said(format!(
            "`{} remove pipeline` works on a whole pipeline: `{target}` names a part of it.",
            clyote_core::product::command::CLI
        )));
    }
    match pipeline_arg::select(&places, Some(target)) {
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
    if let Some(manifest) = document.pointer("/source/manifest").and_then(Value::as_str) {
        removal.notes.push(format!(
            "The manifest {manifest} stays: `{cli} remove manifest {manifest}` removes a local copy \
             nothing uses."
        ));
    }
    removal.notes.push(format!(
        "Data and state at the destination are untouched: a new pipeline with the id {id} would \
         continue from that state."
    ));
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

fn plan_manifest(dir: &Path, id: &str) -> Result<Removal, Refusal> {
    let cli = clyote_core::product::command::CLI;
    if !clyote_core::valid_document_id(id) {
        return Err(refused(format!("{id:?} is not a manifest id.")));
    }
    let base = if dir == Path::new(".") {
        PathBuf::new()
    } else {
        dir.to_path_buf()
    };
    let folder = base.join("manifests").join(id);
    let manifest = folder.join(MANIFEST_FILE);
    if std::fs::symlink_metadata(&folder).is_ok_and(|metadata| metadata.is_symlink()) {
        return Err(refused(format!(
            "{} is a link: remove it by hand.",
            folder.display()
        )));
    }
    if !manifest.is_file() {
        return Err(refused(if source::ships(id) {
            format!("the manifest {id} ships with this binary: there is no file to remove.")
        } else {
            format!("no manifest named `{id}`: `{cli} list manifests` shows them.")
        }));
    }

    let mut users = Vec::new();
    for path in pipeline_files(&base.join("pipelines")) {
        let document = read_document_value(&path, "pipeline").map_err(|_| {
            refused(format!(
                "{} cannot be read, so it may use the manifest {id}: fix or remove it first.",
                path.display()
            ))
        })?;
        if uses(&document, &path, id, &manifest) {
            users.push(pipeline_name(&path));
        }
    }
    if !users.is_empty() {
        return Err(refused(format!(
            "the manifest {id} is used by: {}. Remove {} first.",
            users.join(", "),
            if users.len() == 1 { "it" } else { "them" }
        )));
    }

    // The manifest, the files a published version of it brings with it, and what the registry
    // said of it.
    let mut delete = vec![manifest.clone()];
    let record = source_record::of(Some(&folder), id);
    let names = record
        .versions(id)
        .iter()
        .flat_map(|entry| entry.files.iter().map(|file| file.name.as_str()))
        .chain([RECORD_FILE]);
    for name in names {
        let path = folder.join(name);
        if !delete.contains(&path) && path.is_file() {
            delete.push(path);
        }
    }
    let mut removal = Removal {
        kept: others(&folder, &delete),
        delete,
        folders: vec![folder],
        ..Removal::default()
    };
    let lock_path = base.join("product.lock");
    if let Some((text, pin)) = without_pin(&lock_path, id)? {
        removal
            .lines
            .push(format!("the pin of {pin} in {}", lock_path.display()));
        removal.rewrite.push((lock_path, text));
    }
    if source::ships(id) {
        removal.notes.push(format!(
            "The manifest {id} that ships with this binary stays available."
        ));
    }
    Ok(removal)
}

/// The lock file without the pin of the manifest `id`, when it has one. A lock that is there and
/// cannot be read refuses: its pin would stay without a word.
fn without_pin(lock_path: &Path, id: &str) -> Result<Option<(String, String)>, Refusal> {
    let unreadable = || {
        refused(format!(
            "{} cannot be read, so the pin of the manifest {id} cannot be removed: fix or delete \
             the lock first.",
            lock_path.display()
        ))
    };
    let bytes = match std::fs::read(lock_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(unreadable()),
    };
    let mut lock: Value = serde_json::from_slice(&bytes).map_err(|_| unreadable())?;
    let Some(manifests) = lock.get_mut("manifests") else {
        return Ok(None);
    };
    let manifests = manifests.as_object_mut().ok_or_else(unreadable)?;
    let pin = format!("manifests/{id}/{}", MANIFEST_FILE);
    if manifests.remove(&pin).is_none() {
        return Ok(None);
    }
    let text = serde_json::to_string_pretty(&lock).expect("a lock serializes");
    Ok(Some((format!("{text}\n"), pin)))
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
