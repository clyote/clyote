//! The manifest `detect pagination` and `detect schema` work on, and what they read the API with.
//!
//! A manifest is enough: it is named by its id or its file, and its values come from the flags.
//! When the flags give none and one Pipeline of the bundle reads that very file, that Pipeline's
//! values and network settings are used, and the command says so. A file that only has the id of a
//! manifest a Pipeline reads gets nothing of it: a secret goes to the host the manifest names.
//! `-s` names the Pipeline instead.
use crate::commands::pipeline::{Problem, source_values_of_flags};
use crate::commands::project_dir;
use crate::commands::stages::quoted_text as quoted;
use clyote_core::read_document_value;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

/// The manifest a command was given: by name or file, or through a Pipeline.
#[derive(clap::Args, Debug, Clone)]
pub(crate) struct SubjectArgs {
    /// The source: the id of its manifest under `manifests/`, or its file. Not needed with `--pipeline`.
    #[arg(value_name = "SOURCE", required_unless_present = "select")]
    pub(crate) name: Option<String>,
    /// A Pipeline that reads the manifest: its values, secrets and network settings are used.
    #[arg(
        short = 's',
        long = "pipeline",
        alias = "select",
        value_name = "PIPELINE"
    )]
    pub(crate) select: Option<String>,
    /// The file of that Pipeline, once its name is read.
    #[arg(skip)]
    pub(crate) pipeline: Option<PathBuf>,
    /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the current folder when it is a project, else the project in a folder above, else your own folder, `~/.clyote`.
    #[arg(id = "dir", long = "dir", value_name = "DIR", value_parser = crate::commands::project_dir::dir_parser())]
    pub(crate) given_dir: Option<PathBuf>,
    /// A non-secret value of the source, NAME=VALUE. Repeatable.
    #[arg(
        long = "source-value",
        value_name = "NAME=VALUE",
        conflicts_with = "select"
    )]
    pub(crate) source_value: Vec<String>,
    /// A secret of the source, as a reference: NAME=env:VARIABLE. Repeatable.
    #[arg(
        long = "source-secret",
        value_name = "NAME=REFERENCE",
        conflicts_with = "select"
    )]
    pub(crate) source_secret: Vec<String>,
}

impl SubjectArgs {
    /// `-s` as other commands read it: a file, or the name of a pipeline, looked up in the bundle
    /// of `--dir` first. Its value is left in `pipeline`.
    pub(crate) fn name_pipeline(&mut self, command: &str, json: bool) -> Result<(), ExitCode> {
        use clyote_runtime::pipeline_arg::{PIPELINES, pipelines_in, resolve_flag};
        if let Some(select) = self.select.take() {
            self.pipeline = Some(PathBuf::from(select));
        }
        // Without the option the manifest is what was named; no pipeline is picked for it.
        let Some(typed) = self.pipeline.as_deref().and_then(Path::to_str) else {
            return Ok(());
        };
        if let Some(in_bundle) = pipelines_in(&self.dir().join(PIPELINES)).remove(typed) {
            self.pipeline = Some(in_bundle);
            return Ok(());
        }
        resolve_flag(&mut self.pipeline, command, json)
    }

    /// The project: `--dir`, else as [`project_dir::unsaid`] says.
    pub(crate) fn dir(&self) -> PathBuf {
        self.given_dir.clone().unwrap_or_else(project_dir::unsaid)
    }

    /// The manifest of a Pipeline, as that Pipeline reads it.
    pub(crate) fn of_pipeline(pipeline: PathBuf) -> Self {
        Self {
            name: None,
            select: None,
            pipeline: Some(pipeline),
            given_dir: Some(PathBuf::from(".")),
            source_value: Vec::new(),
            source_secret: Vec::new(),
        }
    }
}

/// What a command reads and writes.
pub(crate) struct Subject {
    /// The manifest file.
    pub(crate) manifest: PathBuf,
    /// The source side of a Pipeline, as the loader takes it.
    pub(crate) pipeline: Value,
    /// The Pipeline file the network settings come from, when one is used.
    pub(crate) pipeline_file: Option<PathBuf>,
}

/// A manifest's file, from what was typed: a file, or an id under `manifests/` of the bundle.
fn manifest_file(name: &str, dir: &Path) -> Result<PathBuf, String> {
    let typed = Path::new(name);
    let is_file = typed.is_file()
        || typed.components().count() > 1
        || [".yaml", ".yml", ".json"]
            .iter()
            .any(|end| name.ends_with(end));
    let file = if is_file {
        typed.to_owned()
    } else {
        dir.join("manifests").join(name).join("manifest.yaml")
    };
    if file.is_file() {
        Ok(file)
    } else {
        Err(not_found(format!(
            "There is no file {}: give the id of a manifest under manifests/, or its file.",
            file.display()
        )))
    }
}

/// `detect` completes a manifest of the project. A published source is none, and declares `what`
/// itself: that is said in place of a file that is not there.
pub(crate) fn refuse_published(args: &SubjectArgs, what: &str) -> Result<(), String> {
    use clyote_core::product::command::CLI;
    use clyote_runtime::source_names::Known;
    let Some(name) = args.name.as_deref() else {
        return Ok(());
    };
    let dir = args.dir();
    let holds = |folder: &Path| {
        folder
            .join("manifests")
            .join(name)
            .join("manifest.yaml")
            .is_file()
    };
    if manifest_file(name, &dir).is_ok()
        || project_dir::own().is_some_and(|own| holds(&own))
        || crate::commands::source::ships(name)
        || crate::commands::first_use::find(name, &dir) != Known::Source
    {
        return Ok(());
    }
    Err(not_found(format!(
        "`{name}` is a published source, which declares its {what} already: there is nothing to detect. To change it, edit a copy: `{CLI} create source NAME --from {name}`."
    )))
}

/// The refusal of a manifest argument that names nothing.
fn not_found(message: String) -> String {
    Problem::new("CLY-MANIFEST-NOT-FOUND", "source", "/source", message).text()
}

/// The Pipelines of the bundle whose source is the manifest `id`, sorted.
fn readers(dir: &Path, id: &str) -> Vec<PathBuf> {
    let folder = dir.join("pipelines");
    let mut found: Vec<PathBuf> = std::fs::read_dir(&folder)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| entry.path().join("pipeline.yaml"))
        .chain(clyote_runtime::pipeline_arg::flat_pipelines(&folder).into_values())
        .filter(|file| {
            read_document_value(file, "pipeline")
                .is_ok_and(|document| document["source"]["manifest"].as_str() == Some(id))
        })
        .collect();
    found.sort();
    found
}

/// The words a hint puts after `detect pagination` for the Pipeline at `pipeline`, `MANIFEST`
/// when there is none.
pub(crate) fn detect_words(pipeline: Option<&Path>) -> String {
    let here = std::env::current_dir().unwrap_or_default();
    pipeline.map_or_else(
        || "SOURCE".to_owned(),
        |pipeline| words_for(&here, pipeline),
    )
}

/// The manifest the Pipeline reads, by position, with `--dir` when its bundle is not `here`.
/// `-s` is left for a Pipeline the position cannot stand for.
fn words_for(here: &Path, pipeline: &Path) -> String {
    position_words(here, pipeline)
        .unwrap_or_else(|| format!("--pipeline {}", quoted(&pipeline.display().to_string())))
}

/// `None` when `detect pagination <manifest>` would not read what the Pipeline reads: it takes the
/// values of the one Pipeline that reads the manifest, so this one's values or network settings
/// are lost, or another's are taken, unless it is that one.
fn position_words(here: &Path, pipeline: &Path) -> Option<String> {
    let document = read_document_value(pipeline, "pipeline").ok()?;
    let name = document["source"]["manifest"].as_str()?;
    // A published manifest is read by its Pipeline: it is not one to name by position.
    if name.starts_with(clyote_core::official::PREFIX) {
        return None;
    }
    let manifest =
        clyote_core::resolve_pipeline_blocks(pipeline, &document)?.source_manifest_path?;
    let bundle = manifest.ancestors().nth(3)?;
    let declared = read_document_value(&manifest, "source").ok()?;
    let id = declared["id"].as_str().unwrap_or(name);
    let same_reading = match readers(bundle, id).as_slice() {
        [only] => same_file(only, pipeline),
        _ => {
            document.get("network").is_none()
                && document["source"]
                    .as_object()
                    .is_some_and(|source| source.len() == 1)
        }
    };
    if !same_reading {
        return None;
    }
    let mut words = quoted(name);
    if bundle != here && !project_dir::is_unsaid(bundle) {
        let shown = bundle.strip_prefix(here).unwrap_or(bundle);
        words.push_str(&format!(" --dir {}", quoted(&shown.display().to_string())));
    }
    Some(words)
}

fn text(problems: &[Problem]) -> String {
    problems
        .iter()
        .map(Problem::text)
        .collect::<Vec<_>>()
        .join("\n")
}

/// A selection of every stream the manifest declares. The source loader takes no `schema` in it:
/// that says how a stream is written, and `read_pipeline_source` leaves it out too.
fn every_stream(document: &Value) -> Vec<Value> {
    document["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            let declared = super::resolve_local_ref(document, stream);
            let mut selected = json!({
                "name": declared["name"].as_str()?,
                "sync_mode": "full_refresh",
            });
            if let Some(namespace) = declared["namespace"].as_str() {
                selected["namespace"] = json!(namespace);
            }
            Some(selected)
        })
        .collect()
}

/// Whether both paths are one file, links followed.
fn same_file(one: &Path, other: &Path) -> bool {
    one.canonicalize()
        .is_ok_and(|one| other.canonicalize().is_ok_and(|other| one == other))
}

/// Resolve what the command was given.
pub(crate) fn open(args: &SubjectArgs, quiet: bool) -> Result<Subject, String> {
    if let Some(pipeline) = &args.pipeline {
        let (manifest, merged) = super::pipeline_manifest(pipeline)?;
        if let Some(name) = &args.name
            && manifest_file(name, &args.dir())?.canonicalize().ok() != manifest.canonicalize().ok()
        {
            return Err(not_found(format!(
                "The Pipeline {} does not read the manifest {name}.",
                pipeline.display()
            )));
        }
        return Ok(Subject {
            manifest,
            pipeline: merged,
            pipeline_file: Some(pipeline.clone()),
        });
    }
    let name = args
        .name
        .as_deref()
        .ok_or_else(|| not_found("Give the manifest's id or its file.".to_owned()))?;
    let manifest = manifest_file(name, &args.dir())?;
    // The secrets of the flags are looked for before anything is loaded: the `.env` is this one's.
    clyote_core::secrets::dotenv::manifest_at(&manifest);
    let document =
        read_document_value(&manifest, "source").map_err(|failure| failure.to_string())?;
    let id = document["id"].as_str().unwrap_or(name).to_owned();
    if args.source_value.is_empty() && args.source_secret.is_empty() {
        let readers = readers(&args.dir(), &id);
        if let [only] = readers.as_slice() {
            let (read, mut merged) = super::pipeline_manifest(only)?;
            if same_file(&read, &manifest) {
                if !quiet {
                    eprintln!("Using the values of {}", only.display());
                }
                // The command was given the manifest: every stream of it, not only those selected.
                merged["streams"] = Value::Array(every_stream(&document));
                return Ok(Subject {
                    manifest,
                    pipeline: merged,
                    pipeline_file: Some(only.clone()),
                });
            }
            eprintln!(
                "Not using the values of {}: it reads another file of the manifest id `{id}`, not {}. Give --source-value and --source-secret for this one.",
                only.display(),
                manifest.display()
            );
        }
    }
    crate::register_for_validation().map_err(|failure| failure.to_string())?;
    let (config, secrets) =
        source_values_of_flags(&id, &document, &args.source_value, &args.source_secret)
            .map_err(|problems| text(&problems))?;
    Ok(Subject {
        manifest,
        pipeline: json!({
            "id": id,
            "streams": every_stream(&document),
            "config": config,
            "secrets": secrets,
        }),
        pipeline_file: None,
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/subject/tests.rs"]
mod tests;
