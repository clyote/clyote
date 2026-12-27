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
pub use selector::{Chosen, Part, Refused, Selector, Takes, choose, part, split};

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
                    eprintln!("Using pipeline `{name}` ({}).", path.display());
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

/// `-s PIPELINE` of a command whose position names something else, such as a stage or a run,
/// beside the hidden `--pipeline` by which one command passes its pipeline to another.
#[derive(clap::Args, Clone, Debug, Default)]
pub struct PipelineOption {
    /// The pipeline, by name or file; not needed when there is only one.
    #[arg(short = 's', long = "select", value_name = "PIPELINE")]
    pub select: Option<String>,
    #[arg(long, hide = true, conflicts_with = "select")]
    pub pipeline: Option<PathBuf>,
}

impl PipelineOption {
    /// The file of the pipeline of `command`: the one named, else the only one there is. `None`
    /// when none is named and there is none or several. A part of a pipeline is refused.
    pub fn resolve(&self, command: &str, json: bool) -> Result<Option<PathBuf>, ExitCode> {
        let mut pipeline = self.pipeline.clone();
        if let Some(select) = &self.select {
            PipelineName {
                name: None,
                selector: Selector {
                    select: vec![select.clone()],
                },
            }
            .apply(&mut pipeline, command, json)?;
        } else {
            resolve_flag(&mut pipeline, command, json)?;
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
        let names: Vec<String> = Places::of_process().pipelines().into_keys().collect();
        let several = if names.len() > 1 {
            format!(" There are several: {}.", names.join(", "))
        } else {
            String::new()
        };
        let message = format!(
            "error: `{} {command}` needs a pipeline: name one, or give its file.{several}\n\nRun '{}' for its arguments.",
            clyote_core::product::command::CLI,
            crate::renamed::help_of(&command.split(' ').collect::<Vec<_>>())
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
    let names: Vec<String> = places.pipelines().into_keys().collect();
    let several = if names.len() > 1 {
        format!(" There are several: {}.", names.join(", "))
    } else {
        String::new()
    };
    format!(
        "`{} {command}` needs a pipeline: name it with `-s PIPELINE`, by name or by file.{several}",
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
    let names: Vec<String> = places.pipelines().into_keys().collect();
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
            "{advice} `{} {command}` takes a pipeline.",
            clyote_core::product::command::CLI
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
             `{cli} validate manifest {path}`."
        )),
        "serve" => Some(format!(
            "{path} is a serve project (`kind: serve`): run it with \
             `{cli} serve --serve-project {path}`."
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
            let pipelines = std::env::current_dir().map_or_else(
                |_| format!("{PIPELINES}/"),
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
    let found = if names.is_empty() {
        String::new()
    } else {
        format!(" Pipelines found: {}.", names.join(", "))
    };
    let steps = || suggest::source_steps(name, name);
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

#[cfg(test)]
#[path = "../tests/unit/pipeline_arg/tests.rs"]
mod tests;
