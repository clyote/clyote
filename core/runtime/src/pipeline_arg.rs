//! The pipeline a command works on: the `[PIPELINE]` argument, or the only pipeline there is.
//! Every command that acts on a pipeline takes it this way, and takes a hidden `--pipeline` too,
//! by which one command passes its pipeline to another.
//!
//! An argument that is an existing file, has a path separator or ends in `.yaml`, `.yml` or
//! `.json` is a file. Anything else is a name, looked up as `pipelines/<name>/pipeline.yaml`, or
//! `pipelines/<name>.yaml` (`.yml`, `.json`), under the current directory and then under the
//! configuration directory: `$CLYOTE_CONFIG_DIR`, else `~/.clyote` (see [`clyote_core::home`]).
//! With a config location a name is looked up there only.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use crate::config_location;
use crate::exit::EXIT_USAGE;
use crate::source_names::{self, Known};
use crate::suggest;

mod selector;
pub use selector::{
    Chosen, Part, Refused, Selector, Takes, choose, one_export_reads, part, split, stage_word,
    stage_word_at,
};

/// The folder of the Pipeline documents, in a project and in a configuration bundle.
pub const PIPELINES: &str = "pipelines";

/// The folder of the manifests, in a project and in a configuration bundle.
pub const MANIFESTS: &str = "manifests";

/// A folder that no system has: what a config location that cannot be read holds.
const NO_PLACE: &str = "/dev/null/no-config-location";

/// Reads the config location, when there is one, before a name is looked up in it.
///
/// # Errors
/// The exit code of the command, after the refusal is written.
pub fn require_config(json: bool) -> Result<(), ExitCode> {
    config_location::root()
        .map(|_| ())
        .map_err(|refusal| refusal.exit(json))
}

/// The `[PIPELINE]` argument of a command, beside its hidden `--pipeline`.
#[derive(clap::Args, Clone, Debug, Default)]
pub struct PipelineName {
    /// Its name or its file; not needed when there is only one pipeline.
    #[arg(id = "name", value_name = "PIPELINE", conflicts_with = "pipeline")]
    pub name: Option<String>,
    #[command(flatten)]
    pub selector: Selector,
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
        self.apply_to(pipeline, Takes::Whole, command, json)
    }

    /// [`apply`](Self::apply) for a command that works on a part of the pipeline too.
    pub fn apply_to(
        &self,
        pipeline: &mut Option<PathBuf>,
        takes: Takes<'_>,
        command: &str,
        json: bool,
    ) -> Result<(), ExitCode> {
        self.choose_into(pipeline, takes, command, json)?;
        if let Some(path) = pipeline.as_deref() {
            say_other_kind(path, command, json);
        }
        Ok(())
    }

    /// [`apply`](Self::apply) for a command that reads more than pipelines: it says nothing about
    /// the kind of the document.
    pub fn select_into(&self, pipeline: &mut Option<PathBuf>, json: bool) -> Result<(), ExitCode> {
        if let Some(given) = pipeline.as_mut() {
            // `--pipeline` takes a name as the position does.
            if let Some(text) = given.to_str().map(str::to_owned)
                && !take_former(&Places::of_values(&[text], json)?, given, json)
            {
                return Err(ExitCode::from(EXIT_USAGE));
            }
            return Ok(());
        }
        let written: Vec<String> = self.name.iter().cloned().collect();
        match select(&Places::of_values(&written, json)?, self.name.as_deref()) {
            Selection::Named(path) => *pipeline = Some(path),
            Selection::Only { name, path } => {
                if !json {
                    let path = clyote_core::home::shown(&path);
                    eprintln!("Using pipeline `{name}` ({path}).");
                }
                *pipeline = Some(path);
            }
            // The command's refusal says which there are, so that it is one message.
            Selection::Several(_) | Selection::None => {}
            Selection::Unknown { name, names } => {
                refuse_unknown(&name, &names, json);
                return Err(ExitCode::from(EXIT_USAGE));
            }
        }
        Ok(())
    }
}

/// `--pipeline PIPELINE` (or `-s`) of a command whose position names something else, such as a
/// stage or a run. One command passes its pipeline to another with it too.
#[derive(clap::Args, Clone, Debug, Default)]
pub struct PipelineOption {
    /// The pipeline, by name or file; not needed when there is only one.
    #[arg(
        short_alias = 's',
        long = "pipeline",
        alias = "select",
        value_name = "PIPELINE"
    )]
    pub pipeline: Option<PathBuf>,
}

impl PipelineOption {
    /// The file of the pipeline of `command`: the one named, else the only one there is. `None`
    /// when none is named and there is none or several. A part of a pipeline is refused.
    pub fn resolve(&self, command: &str, json: bool) -> Result<Option<PathBuf>, ExitCode> {
        let mut pipeline = None;
        match self.pipeline.as_deref().and_then(Path::to_str) {
            Some(written) => PipelineName {
                name: None,
                selector: Selector {
                    select: vec![written.to_owned()],
                },
            }
            .apply(&mut pipeline, command, json)?,
            None => {
                pipeline.clone_from(&self.pipeline);
                resolve_flag(&mut pipeline, command, json)?;
            }
        }
        Ok(pipeline)
    }
}

/// Turns `given` into the file of the pipeline it names; a file, or a text that is no name of one,
/// stays as it is.
pub fn name_to_file(places: &Places, given: &mut PathBuf) {
    if let Some(text) = given.to_str()
        && !is_file_spelling(&places.project, text)
        && let Some(path) = places.pipelines().remove(text)
    {
        *given = path;
    }
}

/// [`name_to_file`] for the value of `--pipeline`. With a config location a name is
/// looked up there only: one that no Pipeline there has is refused here, because left as written
/// it would be read as a file of the folder one is in. `false` after that refusal is written.
#[must_use]
pub fn take_former(places: &Places, given: &mut PathBuf, json: bool) -> bool {
    if config_location::is_set()
        && let Some(text) = given.to_str()
        && let Selection::Unknown { name, names } = select(places, Some(text))
    {
        refuse_unknown(&name, &names, json);
        return false;
    }
    name_to_file(places, given);
    true
}

/// Settles the pipeline option of a command that names something else, such as a stage or a run: a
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
        ..PipelineName::default()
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
        let places = Places::of_process().one();
        let names: Vec<String> = places.pipelines().into_keys().collect();
        let several = if names.len() > 1 {
            format!(" There are several: {}.", names.join(", "))
        } else {
            String::new()
        };
        let written = crate::grammar::written(command);
        let message = format!(
            "error: `{} {written}` needs a pipeline: name one, or give its file.{several}\n\nRun '{}' for its arguments.",
            clyote_core::product::command::CLI,
            crate::renamed::help_of(&written.split(' ').collect::<Vec<_>>())
        );
        eprintln!("{}", crate::view::refusal(&message));
        ExitCode::from(EXIT_USAGE)
    })
}

/// [`require`] for a command whose position names something else, such as a stage or a run: the
/// pipeline is named with `-s`.
pub fn require_option(pipeline: Option<PathBuf>, command: &str) -> Result<PathBuf, ExitCode> {
    pipeline.ok_or_else(|| {
        let message = option_needed(&Places::of_process(), command);
        eprintln!("{}", crate::view::refusal(&format!("error: {message}")));
        ExitCode::from(EXIT_USAGE)
    })
}

/// What [`require_option`] says.
#[must_use]
pub fn option_needed(places: &Places, command: &str) -> String {
    let names: Vec<String> = places.one().pipelines().into_keys().collect();
    let several = if names.len() > 1 {
        format!(" There are several: {}.", names.join(", "))
    } else {
        String::new()
    };
    format!(
        "`{} {command}` needs a pipeline: name it with `--pipeline NAME`, by name or by file.{several}",
        clyote_core::product::command::CLI
    )
}

/// The message of a command that was given no Pipeline and cannot pick one: with several, it says
/// which there are.
#[must_use]
pub fn required_message(places: &Places) -> &'static str {
    /// The longest message a diagnostic carries.
    const LONGEST: usize = 160;
    const GENERIC: &str = "Name the pipeline.";
    let names: Vec<String> = places.one().pipelines().into_keys().collect();
    if names.len() < 2 {
        return GENERIC;
    }
    let mut text = format!(
        "Name the pipeline: there are several ({}).",
        names.join(", ")
    );
    if text.chars().count() > LONGEST {
        text = format!(
            "Name the pipeline: there are {}, as `{} list pipelines` shows.",
            names.len(),
            clyote_core::product::command::CLI
        );
    }
    clyote_core::dynamic_message(text, GENERIC)
}

/// The `kind` the document at `path` declares; `None` when it cannot be read or declares none.
#[must_use]
pub fn declared_kind(path: &Path) -> Option<String> {
    let document = clyote_core::documents::read_document_value(path, "pipeline").ok()?;
    Some(document.get("kind")?.as_str()?.to_owned())
}

/// For a command that refuses a document of another kind: which kind the document at `path` is.
pub fn say_other_kind(path: &Path, command: &str, json: bool) {
    if !json
        && let Some(kind) = declared_kind(path)
        && let Some(advice) = other_kind(&kind, path)
    {
        eprintln!(
            "{advice} `{} {}` takes a pipeline.",
            clyote_core::product::command::CLI,
            crate::grammar::written(command)
        );
    }
}

/// What to say of a document of `kind`, when it is not a pipeline: which kind it is and the
/// command that reads it.
fn other_kind(kind: &str, path: &Path) -> Option<String> {
    let cli = clyote_core::product::command::CLI;
    let path = path.display();
    match kind {
        "pipeline" => None,
        "manifest" => Some(format!(
            "{path} is a manifest (`kind: manifest`): check it with \
             `{cli} validate source {path}`."
        )),
        "serve" => Some(format!(
            "{path} is a serve project (`kind: serve`): run it with \
             `{cli} serve project {path}`."
        )),
        other => Some(format!("{path} declares `kind: {other}`.")),
    }
}

/// Where a name was looked for, in a message that says no pipeline has it.
#[must_use]
pub fn looked_in() -> String {
    match config_location::location() {
        Some(Ok(location)) if config_location::is_set() => format!("in {location}"),
        _ if config_location::is_set() => "in the config location".to_owned(),
        _ => {
            // Cron and other schedulers start in another folder than the project's: say which.
            let pipelines = project_root()
                .filter(|project| !project.as_os_str().is_empty())
                .map_or_else(std::env::current_dir, Ok)
                .map_or_else(
                    |_: std::io::Error| format!("{PIPELINES}/"),
                    |folder| folder.join(PIPELINES).display().to_string(),
                );
            format!(
                "in {pipelines} or in the configuration directory ({})",
                config_root().display()
            )
        }
    }
}

/// What to do about a name no pipeline has, when there is none at all.
#[must_use]
pub fn run_elsewhere() -> String {
    format!(
        "Run the command in the project's folder, or give the path of its file. \
         `{} create pipeline` makes a new one.",
        clyote_core::product::command::CLI
    )
}

fn refuse_unknown(name: &str, names: &[String], json: bool) {
    // Names of a config location are looked up there, where no command here makes a Pipeline.
    let source = (!config_location::is_set())
        .then(|| source_names::find(name, Path::new("")))
        .flatten();
    let message = unknown_message(name, names, source);
    if json {
        eprintln!(
            "{}",
            serde_json::json!({"error": "usage", "message": message, "pipelines": names})
        );
    } else {
        eprintln!("{}", crate::view::refusal(&format!("error: {message}")));
    }
}

/// What is said of a name no Pipeline has, with the commands for the source of that name.
fn unknown_message(name: &str, names: &[String], source: Option<Known>) -> String {
    let name = config_location::shown_word(name);
    let found = if names.is_empty() {
        String::new()
    } else {
        format!(" Pipelines found: {}.", names.join(", "))
    };
    let steps = || suggest::source_steps(name, name);
    if source == Some(Known::Source) && crate::grammar::was_old() {
        return suggest::name_the_kind(name, &looked_in());
    }
    if source == Some(Known::Source) {
        return format!(
            "no pipeline named `{name}`.{found}\n`{name}` is a source.\n{}",
            steps()
        );
    }
    let message = if names.is_empty() {
        format!(
            "no pipeline named `{name}`: there is none {}. {}",
            looked_in(),
            run_elsewhere()
        )
    } else {
        format!("no pipeline named `{name}`.{found}")
    };
    if source == Some(Known::Unsure) {
        format!("{message}\nIf `{name}` is a source:\n{}", steps())
    } else {
        message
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
    /// The places of this process: the folder one is in and the configuration directory, or, with
    /// a config location, that location alone. A command that looks a name up calls
    /// [`require_config`] first, which says why the location cannot be read; a location that
    /// cannot be read holds no name here, and the folder one is in is never taken for it.
    #[must_use]
    pub fn of_process() -> Self {
        if !config_location::is_set() {
            return Self::local();
        }
        let root = config_location::root()
            .ok()
            .flatten()
            .unwrap_or_else(|| PathBuf::from(NO_PLACE));
        Self {
            project: root.clone(),
            config: root,
        }
    }

    /// The places `values` are looked up in: [`of_process`](Self::of_process), after the config
    /// location was read. When every value is a file, it is read as it is written and no store is
    /// asked: [`local`](Self::local).
    ///
    /// # Errors
    /// As [`require_config`].
    pub fn of_values(values: &[String], json: bool) -> Result<Self, ExitCode> {
        if !values.is_empty()
            && values
                .iter()
                .all(|value| is_file_spelling(Path::new(""), value))
        {
            return Ok(Self::local());
        }
        require_config(json)?;
        Ok(Self::of_process())
    }

    /// The project one is in and the configuration directory, whatever the config location.
    #[must_use]
    pub fn local() -> Self {
        Self {
            project: project_root().unwrap_or_default(),
            config: config_root(),
        }
    }

    /// The one place of a command that names no Pipeline: the project when there is one, else
    /// the configuration directory. With a config location, that location. A name is looked up in
    /// both.
    #[must_use]
    pub fn one(&self) -> Self {
        let none = || PathBuf::from(NO_PLACE);
        let (project, config) = if config_location::is_set() {
            (self.project.clone(), self.config.clone())
        } else if is_project(&self.project) && !self.is_the_folder_of_ones_own() {
            (self.project.clone(), none())
        } else {
            (none(), self.config.clone())
        };
        Self { project, config }
    }

    /// Whether the project is the configuration directory or its `config/`: with the pipelines
    /// an earlier release wrote at its top it looks like a project, and it is none.
    fn is_the_folder_of_ones_own(&self) -> bool {
        let spelled = |path: &Path| {
            let path = if path.as_os_str().is_empty() {
                Path::new(".")
            } else {
                path
            };
            path.canonicalize().ok()
        };
        let Some(project) = spelled(&self.project) else {
            return false;
        };
        let config = &self.config;
        [
            config.clone(),
            config.join(clyote_core::commit::hidden_area::CONFIG_DIR),
        ]
        .iter()
        .any(|own| spelled(own).as_ref() == Some(&project))
    }

    /// The pipelines that have a name, by name. One in the project hides one of the same name in
    /// the configuration directory, where every `.yaml`, `.yml` and `.json` file is taken for one.
    #[must_use]
    pub fn pipelines(&self) -> BTreeMap<String, PathBuf> {
        let bundle = bundle_pipelines(&self.config);
        // 0.1.3 with `--dir` wrote into the configuration directory itself: those are still
        // found, and one of the same name in `config/` hides them.
        let mut found = pipelines_in(&self.config.join(PIPELINES));
        found.extend(flat_files(&bundle, |path| !path.is_dir()));
        found.extend(folder_pipelines(&bundle));
        found.extend(pipelines_in(&self.project.join(PIPELINES)));
        found
    }

    /// The manifests under `manifests/`, by name. As with [`pipelines`](Self::pipelines), one in
    /// the project hides one of the same name in the configuration directory.
    #[must_use]
    pub fn manifests(&self) -> BTreeMap<String, PathBuf> {
        let bundle = self
            .config
            .join(clyote_core::commit::hidden_area::CONFIG_DIR)
            .join(MANIFESTS);
        [
            self.config.join(MANIFESTS),
            bundle,
            self.project.join(MANIFESTS),
        ]
        .iter()
        .flat_map(|directory| entries(directory))
        .filter_map(|(entry, name)| {
            let path = entry.join("manifest.yaml");
            path.is_file().then_some((name, path))
        })
        .collect()
    }
}

/// The extensions of a Pipeline written as one file; when two files have one name, the first of
/// these is taken.
const FLAT: [&str; 3] = ["yaml", "yml", "json"];

/// The pipelines of the `pipelines/` folder `directory`, by name: `<name>/pipeline.yaml`, and
/// the files of [`flat_pipelines`]. The folder wins over a file of its name.
#[must_use]
pub fn pipelines_in(directory: &Path) -> BTreeMap<String, PathBuf> {
    let mut found = flat_pipelines(directory);
    found.extend(folder_pipelines(directory));
    found
}

/// The Pipeline documents written as one file in `directory`, `<name>.yaml`, `.yml` or `.json`,
/// by name. A file there that is no Pipeline is left alone.
#[must_use]
pub fn flat_pipelines(directory: &Path) -> BTreeMap<String, PathBuf> {
    flat_files(directory, |path| {
        path.is_file() && is_pipeline_document(path)
    })
}

/// The `<name>/pipeline.yaml` under `directory`.
fn folder_pipelines(directory: &Path) -> impl Iterator<Item = (String, PathBuf)> {
    entries(directory).into_iter().filter_map(|(entry, name)| {
        let path = entry.join("pipeline.yaml");
        path.is_file().then_some((name, path))
    })
}

/// The `.yaml`, `.yml` and `.json` files directly in `directory` that `wanted` takes, by the name
/// before the extension.
fn flat_files(directory: &Path, wanted: impl Fn(&Path) -> bool) -> BTreeMap<String, PathBuf> {
    let mut files: Vec<(usize, String, PathBuf)> = entries(directory)
        .into_iter()
        .filter_map(|(entry, _)| {
            let extension = entry.extension()?;
            let rank = FLAT.iter().position(|known| extension == *known)?;
            let name = entry.file_stem()?.to_str()?.to_owned();
            wanted(&entry).then_some((rank, name, entry))
        })
        .collect();
    // The last one kept of a name is the one that wins.
    files.sort_by_key(|(rank, ..)| std::cmp::Reverse(*rank));
    files
        .into_iter()
        .map(|(_, name, path)| (name, path))
        .collect()
}

/// Whether the file at `path` says `kind: pipeline`. One that does not parse and says it in a
/// line of its own is a Pipeline too, so that it is reported and not passed over.
fn is_pipeline_document(path: &Path) -> bool {
    match clyote_core::documents::read_document_value(path, "pipeline") {
        Ok(document) => {
            document.get("kind").and_then(serde_json::Value::as_str) == Some("pipeline")
        }
        Err(_) => std::fs::read_to_string(path).is_ok_and(|text| {
            text.lines().any(|line| {
                line.split(" #")
                    .next()
                    .is_some_and(|code| code.trim_end() == "kind: pipeline")
            })
        }),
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
    // A child that was given the folder of a version has its files there: reading it asks no store.
    let _ = config_location::stamp_of(path);
    // A config location that nothing has read cannot hold the file, and a hint does not read it.
    if config_location::is_set() && config_location::loaded_root().is_none() {
        return path.display().to_string();
    }
    shown_in(&Places::of_process(), path)
}

/// The words that name the Pipeline at `path`, or its `part`, for a command that writes the files
/// of its project and so takes no config location: the file, where the location is a folder. The
/// files of a published version are not the project's: the name is the one it has there.
#[must_use]
pub fn in_project(path: &Path, part: Option<&str>) -> String {
    let name = if config_location::is_set() && config_location::stamp_of(path).is_none() {
        path.display().to_string()
    } else {
        shown(path)
    };
    shell_word(&part.map_or_else(|| name.clone(), |part| format!("{name}.{part}")))
}

/// `argument` as a shell word: bare when it needs no quoting, else in single quotes.
#[must_use]
pub fn shell_word(argument: &str) -> String {
    let plain = !argument.is_empty()
        && argument
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || "_./:@%+=,-".contains(c));
    if plain {
        argument.to_owned()
    } else {
        format!("'{}'", argument.replace('\'', "'\\''"))
    }
}

/// What every command says of a Pipeline that never ran: nothing is committed, and the command
/// that runs it. `location` is where the commit pointer was looked for, when a store was opened;
/// `pipeline` is the document the command was given.
#[must_use]
pub fn never_ran(pipeline_id: &str, location: Option<&str>, pipeline: Option<&Path>) -> String {
    let cli = clyote_core::product::command::CLI;
    let name = crate::suggest::named(&pipeline.map_or_else(|| pipeline_id.to_owned(), shown));
    match location {
        Some(location) => format!(
            "nothing is committed yet for pipeline {pipeline_id}: no run has written to \
             {location}. Run `{cli} run pipeline {name}` first, or check the destination in the Pipeline."
        ),
        None => format!(
            "nothing is committed yet for pipeline {pipeline_id}: no run has written to its \
             destination. Run `{cli} run pipeline {name}` first."
        ),
    }
}

/// What a command's `[PIPELINE]` argument, or its absence, selects.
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
        let mut found = places.one().pipelines();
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
        return Selection::Named(if path.is_file() {
            if path.components().count() == 1 {
                Path::new(".").join(path)
            } else {
                path
            }
        } else if places.project.join(&path).is_file() {
            // A file of the project above, named from a folder below it.
            places.project.join(path)
        } else {
            path
        });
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

/// Whether `argument` is written as a file, or is one: then it is no name.
#[must_use]
pub fn is_file_spelling(project: &Path, argument: &str) -> bool {
    argument.contains('/')
        || argument.contains(std::path::MAIN_SEPARATOR)
        || [".yaml", ".yml", ".json"]
            .iter()
            .any(|extension| argument.ends_with(extension))
        || Path::new(argument).is_file()
        || project.join(argument).is_file()
}

/// Whether `folder` is a project: it holds `pipelines/`, or a manifest under `manifests/`.
#[must_use]
pub fn is_project(folder: &Path) -> bool {
    folder.join(PIPELINES).is_dir() || holds_a_manifest(folder)
}

fn holds_a_manifest(folder: &Path) -> bool {
    let manifests = folder.join(MANIFESTS);
    manifests.join(clyote_core::official::FOLDER).is_dir()
        || std::fs::read_dir(manifests)
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| is_manifest(&entry.path().join("manifest.yaml")))
}

/// Whether `path` is a manifest of this program, by its `api_version`: many tools keep a
/// `manifests/` folder of their own.
fn is_manifest(path: &Path) -> bool {
    let version = clyote_core::product::document::API_VERSION;
    std::fs::read_to_string(path).is_ok_and(|text| {
        text.lines().any(|line| {
            line.split(" #")
                .next()
                .is_some_and(|code| code.contains("api_version") && code.contains(version))
        })
    })
}

/// The project a command is in: the folder one is in when it is one, as an empty path, else the
/// nearest folder above that holds a Pipeline or a manifest; `None` outside any. A command the
/// MCP server started looks in its own folder alone: the server names the project.
#[must_use]
pub fn project_root() -> Option<PathBuf> {
    if is_project(Path::new("")) {
        return Some(PathBuf::new());
    }
    if std::env::var_os(clyote_core::product::env::DOTENV_NAMES).is_some() {
        return None;
    }
    let here = std::env::current_dir().ok()?;
    // The current folder is spelled without links, and so is what it is compared with.
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .map(|home| std::fs::canonicalize(&home).unwrap_or(home));
    project_above(&here, home.as_deref())
}

/// The nearest folder above `here` that holds a Pipeline or a manifest. The `home` folder is a
/// project only to a command run in it, and nothing above it is looked at from below it. A folder
/// of another user, or one anybody may write to, is never taken, and nothing on another file
/// system is looked at: a project found this way is one the person could have made.
fn project_above(here: &Path, home: Option<&Path>) -> Option<PathBuf> {
    let file_system = file_system_of(here);
    here.ancestors()
        .skip(1)
        .take_while(|folder| Some(*folder) != home && file_system_of(folder) == file_system)
        .filter(|folder| of_the_person(folder))
        // A folder called `pipelines` says little by itself: it has to hold one.
        .find(|folder| {
            !pipelines_in(&folder.join(PIPELINES)).is_empty() || holds_a_manifest(folder)
        })
        .map(Path::to_path_buf)
}

#[cfg(unix)]
fn file_system_of(folder: &Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(folder).ok().map(|found| found.dev())
}

/// Whether `folder` is the person's own and no other may write anything into it.
#[cfg(unix)]
fn of_the_person(folder: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(folder).is_ok_and(|found| {
        found.uid() == rustix::process::geteuid().as_raw() && found.mode() & 0o002 == 0
    })
}

#[cfg(not(unix))]
fn file_system_of(_folder: &Path) -> Option<u64> {
    None
}

#[cfg(not(unix))]
fn of_the_person(_folder: &Path) -> bool {
    true
}

/// Before something is removed or reset: name the project when it is not the current folder.
pub fn say_project_above() {
    if let Some(project) = project_root()
        && !project.as_os_str().is_empty()
    {
        let project = clyote_core::home::shown(&project);
        clyote_core::errln!("notice: acting on the project at {project}.");
    }
}

pub use clyote_core::secrets::dotenv::config_root;

/// The folder of the Pipeline documents of the configuration bundle under `root`.
#[must_use]
pub fn bundle_pipelines(root: &Path) -> PathBuf {
    root.join(clyote_core::commit::hidden_area::CONFIG_DIR)
        .join(PIPELINES)
}

#[cfg(test)]
#[path = "../tests/unit/pipeline_arg/tests.rs"]
mod tests;
