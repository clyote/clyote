//! The pipeline a command works on: the `[NAME]` argument, or the only pipeline there is. Every
//! command that acts on a pipeline takes it this way, and takes the hidden `--pipeline` of 0.2.0
//! too ([`crate::renamed::HIDDEN_OPTION`]).
//!
//! An argument that is an existing file, has a path separator or ends in `.yaml`, `.yml` or
//! `.json` is a file. Anything else is a name, looked up as `pipelines/<name>/pipeline.yaml`
//! under the current directory and then under the configuration directory:
//! `$CLYOTE_CONFIG_DIR`, else `$XDG_CONFIG_HOME/clyote`, else `~/.config/clyote`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use crate::exit::EXIT_USAGE;

/// The folder of the Pipeline documents, in a project and in a configuration bundle.
pub const PIPELINES: &str = "pipelines";

/// The `[NAME]` argument of a command, beside its hidden `--pipeline`.
#[derive(clap::Args, Clone, Debug, Default)]
pub struct PipelineName {
    /// Its name or its file; not needed when there is only one pipeline.
    #[arg(id = "name", value_name = "NAME", conflicts_with = "pipeline")]
    pub name: Option<String>,
}

impl PipelineName {
    /// Sets `pipeline` from the argument, or, when the command was given neither, from the only
    /// pipeline there is, saying which. With none or several, `pipeline` stays empty and the
    /// command refuses as it does without one. A name that no pipeline has is a usage error.
    ///
    /// `command` is the command's words, such as `run` or `transform run`.
    pub fn apply(
        &self,
        pipeline: &mut Option<PathBuf>,
        command: &str,
        json: bool,
    ) -> Result<(), ExitCode> {
        self.select_into(pipeline, command, json)?;
        // The command refuses a document of another kind; this says which kind it is.
        if !json
            && let Some(path) = pipeline.as_deref()
            && let Some(kind) = declared_kind(path)
            && let Some(advice) = other_kind(&kind, path)
        {
            eprintln!(
                "{advice} `{} {command}` takes a pipeline.",
                clyote_core::product::command::CLI
            );
        }
        Ok(())
    }

    /// [`apply`](Self::apply) for a command that reads more than pipelines: it says nothing about
    /// the kind of the document.
    pub fn select_into(
        &self,
        pipeline: &mut Option<PathBuf>,
        command: &str,
        json: bool,
    ) -> Result<(), ExitCode> {
        if pipeline.is_some() {
            return Ok(());
        }
        match select(&Places::of_process(), self.name.as_deref()) {
            Selection::Named(path) => *pipeline = Some(path),
            Selection::Only { name, path } => {
                if !json {
                    eprintln!("Using pipeline `{name}` ({}).", path.display());
                }
                *pipeline = Some(path);
            }
            Selection::Several(names) => {
                if !json {
                    eprintln!(
                        "There are several pipelines: {}. Name one, as in `{} {command} {}`.",
                        names.join(", "),
                        clyote_core::product::command::CLI,
                        names[0]
                    );
                }
            }
            Selection::None => {}
            Selection::Unknown { name, names } => {
                refuse_unknown(&name, &names, json);
                return Err(ExitCode::from(EXIT_USAGE));
            }
        }
        Ok(())
    }
}

/// Settles the `--pipeline` of a command that names something else, such as a stage or a run: a
/// name becomes its file, and without the option the only pipeline is taken, as
/// [`PipelineName::apply`] does.
pub fn resolve_flag(
    pipeline: &mut Option<PathBuf>,
    command: &str,
    json: bool,
) -> Result<(), ExitCode> {
    let name = PipelineName {
        name: pipeline
            .as_deref()
            .and_then(Path::to_str)
            .map(str::to_owned),
    };
    if pipeline.is_some() && name.name.is_none() {
        // A path that is not text is a file.
        return Ok(());
    }
    *pipeline = None;
    name.apply(pipeline, command, json)
}

/// The pipeline of a command that cannot go on without one, after [`PipelineName::apply`].
pub fn require(pipeline: Option<PathBuf>, command: &str) -> Result<PathBuf, ExitCode> {
    pipeline.ok_or_else(|| {
        eprintln!(
            "error: `{} {command}` needs a pipeline: name one, or give its file.",
            clyote_core::product::command::CLI
        );
        ExitCode::from(EXIT_USAGE)
    })
}

/// The `kind` the document at `path` declares; `None` when it cannot be read or declares none.
#[must_use]
pub fn declared_kind(path: &Path) -> Option<String> {
    let document = clyote_core::documents::read_document_value(path, "pipeline").ok()?;
    Some(document.get("kind")?.as_str()?.to_owned())
}

/// What to say of a document of `kind`, when it is not a pipeline: which kind it is and the
/// command that reads it.
fn other_kind(kind: &str, path: &Path) -> Option<String> {
    let cli = clyote_core::product::command::CLI;
    let path = path.display();
    match kind {
        "pipeline" => None,
        "manifest" => Some(format!(
            "{path} is a manifest (`kind: manifest`): check it with `{cli} validate {path}`."
        )),
        "serve" => Some(format!(
            "{path} is a serve project (`kind: serve`): run it with \
             `{cli} serve --serve-project {path}`."
        )),
        other => Some(format!("{path} declares `kind: {other}`.")),
    }
}

fn refuse_unknown(name: &str, names: &[String], json: bool) {
    let message = if names.is_empty() {
        format!(
            "no pipeline named `{name}`: there is none in {PIPELINES}/ or in the configuration \
             directory. Create one with `{} create pipeline`, or pass the path of its file.",
            clyote_core::product::command::CLI
        )
    } else {
        format!(
            "no pipeline named `{name}`. Pipelines found: {}.",
            names.join(", ")
        )
    };
    if json {
        eprintln!(
            "{}",
            serde_json::json!({"error": "usage", "message": message, "pipelines": names})
        );
    } else {
        eprintln!("error: {message}");
    }
}

/// Where names are looked up.
#[derive(Debug)]
pub struct Places {
    /// The directory the command runs in.
    pub project: PathBuf,
    /// The configuration directory.
    pub config: PathBuf,
}

impl Places {
    /// The places of this process.
    #[must_use]
    pub fn of_process() -> Self {
        Self {
            project: PathBuf::new(),
            config: config_root(),
        }
    }

    /// The pipelines that have a name, by name. One in the project hides one of the same name in
    /// the configuration directory.
    #[must_use]
    pub fn pipelines(&self) -> BTreeMap<String, PathBuf> {
        let mut found = BTreeMap::new();
        let bundle = bundle_pipelines(&self.config);
        for (entry, name) in entries(&bundle) {
            let path = if entry.is_dir() {
                Some(entry.join("pipeline.yaml")).filter(|path| path.is_file())
            } else {
                entry
                    .extension()
                    .is_some_and(|extension| {
                        ["yaml", "yml", "json"]
                            .iter()
                            .any(|known| extension == *known)
                    })
                    .then(|| entry.clone())
            };
            if let Some(path) = path {
                let name = match entry.file_stem().and_then(|stem| stem.to_str()) {
                    Some(stem) if !entry.is_dir() => stem.to_owned(),
                    _ => name,
                };
                found.insert(name, path);
            }
        }
        for (entry, name) in entries(&self.project.join(PIPELINES)) {
            let path = entry.join("pipeline.yaml");
            if path.is_file() {
                found.insert(name, path);
            }
        }
        found
    }
}

/// The entries of `directory` with a UTF-8 name that is not hidden; none when it cannot be read.
fn entries(directory: &Path) -> Vec<(PathBuf, String)> {
    let Ok(read) = std::fs::read_dir(directory) else {
        return Vec::new();
    };
    read.filter_map(Result::ok)
        .filter_map(|entry| {
            let name = entry.file_name().into_string().ok()?;
            (!name.starts_with('.')).then(|| (entry.path(), name))
        })
        .collect()
}

/// What a hint calls the Pipeline at `path`: its name when `places` finds that file under it,
/// else the path.
#[must_use]
pub fn shown_in(places: &Places, path: &Path) -> String {
    places
        .pipelines()
        .into_iter()
        .find(|(_, known)| known == path)
        .map_or_else(|| path.display().to_string(), |(name, _)| name)
}

/// [`shown_in`] the places of this process: the one way a hint names a Pipeline.
#[must_use]
pub fn shown(path: &Path) -> String {
    shown_in(&Places::of_process(), path)
}

/// What a command's `[NAME]` argument, or its absence, selects.
#[derive(Debug, PartialEq, Eq)]
pub enum Selection {
    /// The argument names this document.
    Named(PathBuf),
    /// No argument, and there is exactly one pipeline.
    Only { name: String, path: PathBuf },
    /// No argument, and there are several.
    Several(Vec<String>),
    /// No argument, and there is none.
    None,
    /// The argument is a name no pipeline has.
    Unknown { name: String, names: Vec<String> },
}

/// Selects the document for `argument`.
#[must_use]
pub fn select(places: &Places, argument: Option<&str>) -> Selection {
    let Some(argument) = argument else {
        let mut found = places.pipelines();
        return match found.len() {
            0 => Selection::None,
            1 => {
                let (name, path) = found.pop_first().expect("one pipeline");
                Selection::Only { name, path }
            }
            _ => Selection::Several(found.into_keys().collect()),
        };
    };
    if is_file_spelling(&places.project, argument) {
        let path = PathBuf::from(argument);
        // A file here is this file: a bare `--pipeline` word is also looked up in the
        // configuration directory, and `./` keeps the two apart.
        return Selection::Named(
            if path.components().count() == 1 && places.project.join(&path).is_file() {
                Path::new(".").join(path)
            } else {
                path
            },
        );
    }
    let mut found = places.pipelines();
    match found.remove(argument) {
        Some(path) => Selection::Named(path),
        None => Selection::Unknown {
            name: argument.to_owned(),
            names: found.into_keys().collect(),
        },
    }
}

fn is_file_spelling(project: &Path, argument: &str) -> bool {
    argument.contains('/')
        || argument.contains(std::path::MAIN_SEPARATOR)
        || [".yaml", ".yml", ".json"]
            .iter()
            .any(|extension| argument.ends_with(extension))
        || project.join(argument).is_file()
}

/// The configuration directory, highest precedence first.
#[must_use]
pub fn config_root() -> PathBuf {
    let set = |name: &str| std::env::var_os(name).filter(|value| !value.is_empty());
    if let Some(dir) = set(clyote_core::product::env::CONFIG_DIR) {
        return PathBuf::from(dir);
    }
    if let Some(dir) = set("XDG_CONFIG_HOME") {
        return PathBuf::from(dir).join(clyote_core::product::CONFIG_DIRECTORY_NAME);
    }
    set("HOME")
        .map(PathBuf::from)
        .unwrap_or_default()
        .join(".config")
        .join(clyote_core::product::CONFIG_DIRECTORY_NAME)
}

/// The folder of the Pipeline documents of the configuration bundle under `root`.
#[must_use]
pub fn bundle_pipelines(root: &Path) -> PathBuf {
    root.join(clyote_core::commit::hidden_area::CONFIG_DIR)
        .join(PIPELINES)
}

#[cfg(test)]
#[path = "../tests/unit/pipeline_arg/tests.rs"]
mod tests;
