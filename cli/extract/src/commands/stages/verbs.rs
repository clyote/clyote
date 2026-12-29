//! The verbs that act on one stage, `show`, `sample` and `status` with `--stage`: each asks the stage's
//! kind for the surface's command and runs it as a child, whose output is this process's.

use std::ffi::OsString;
use std::path::Path;
use std::process::{Command, Stdio};

use clyote_core::transform::{Step, Tool};
use clyote_runtime::companion::{self, Located};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_FAILED};
use serde_json::Value;

use super::kind::{self, Kind};
use super::{log, name};

/// The surface of `step`, found and of this release, or the code and the sentence of the refusal.
pub(super) fn surface(step: &Step) -> Result<Located, (&'static str, String)> {
    let surface = kind::of(step.tool).surface;
    let located = companion::installed(surface).map_err(|why| {
        (
            companion::NOT_FOUND,
            format!("{} cannot run: {}", name(step), why.trim_end()),
        )
    })?;
    companion::verify(surface, &located).map_err(|message| (companion::INCOMPATIBLE, message))?;
    Ok(located)
}

/// The child of `step` that runs the surface's command `command` on it.
pub(super) fn child(step: &Step, program: &Located, command: &str, pipeline: &Path) -> Command {
    let variable = kind::of(step.tool).log_level;
    let mut child = program.command();
    child
        .arg(command)
        .arg("--pipeline")
        .arg(pipeline)
        .arg("--stage")
        .arg(&step.id)
        .stdin(Stdio::null());
    if std::env::var_os(variable).is_none() {
        child.env(variable, log::level().as_str());
    }
    clyote_core::serve_auth::remove_serve_variables(&mut child);
    child
}

/// The stage `stage` of the Pipeline at `pipeline`, or the sentence that says there is none.
pub(super) fn find(pipeline: &Path, stage: &str) -> Result<Step, String> {
    let document = clyote_core::read_document_value(pipeline, "pipeline")
        .map_err(|failure| failure.stderr_text().trim_end().to_owned())?;
    let mut ids = Vec::new();
    for tool in Tool::ALL {
        for entry in clyote_core::transform::stages(&document, tool) {
            if entry.id == stage {
                return Ok(Step {
                    id: entry.id.to_owned(),
                    tool,
                    after: Vec::new(),
                });
            }
            ids.push(entry.id.to_owned());
        }
    }
    Err(missing(stage, &ids))
}

/// What a `--stage` that names no stage answers.
pub(crate) fn missing(stage: &str, stages: &[String]) -> String {
    if stages.is_empty() {
        format!("This pipeline has no stage {stage}: it has no transform or enrich stage.")
    } else {
        format!(
            "This pipeline has no stage {stage}. Its stages are {}.",
            stages.join(", ")
        )
    }
}

/// Runs the command of the kind of stage `stage` that `command` picks, with `more` arguments.
/// `without` is what a kind that has no such command answers.
fn ask(
    pipeline: &Path,
    stage: &str,
    command: fn(&Kind) -> Option<&'static str>,
    more: &[OsString],
    variables: &[(&str, &str)],
    without: &dyn Fn(&Step) -> String,
) -> u8 {
    let pipeline = super::super::config_dir::resolve_pipeline(pipeline);
    let step = match find(&pipeline, stage) {
        Ok(step) => step,
        Err(message) => {
            eprintln!("{}", clyote_runtime::view::refusal(&message));
            return EXIT_NOT_STARTED;
        }
    };
    let Some(command) = command(kind::of(step.tool)) else {
        eprintln!("{}", without(&step));
        return EXIT_NOT_STARTED;
    };
    let program = match surface(&step) {
        Ok(program) => program,
        Err((code, message)) => {
            eprintln!(
                "{}",
                clyote_runtime::view::failure_lines(code, format!("{code}: {message}"))
            );
            return EXIT_NOT_STARTED;
        }
    };
    match child(&step, &program, command, &pipeline)
        .args(more)
        .envs(variables.iter().copied())
        .status()
    {
        Ok(status) => status
            .code()
            .and_then(|code| u8::try_from(code).ok())
            .unwrap_or(EXIT_RUN_FAILED),
        Err(error) => {
            eprintln!("{} could not be started: {error}", name(&step));
            EXIT_NOT_STARTED
        }
    }
}

/// `show --stage`: what the stage reads, calls and writes, offline.
pub(crate) fn show(pipeline: &Path, stage: &str, json: bool) -> u8 {
    let more: Vec<OsString> = json.then(|| "--json".into()).into_iter().collect();
    ask(pipeline, stage, |kind| Some(kind.show), &more, &[], &|_| {
        String::new()
    })
}

/// The sample of a stage: what the stage gives, over `input` or over what is committed. Nothing is
/// written.
pub(crate) fn sample(
    pipeline: &Path,
    stage: &str,
    input: Option<&Path>,
    show: Option<usize>,
    json: bool,
) -> u8 {
    let mut more = Vec::new();
    if let Some(input) = input {
        more.extend([OsString::from("--input"), input.into()]);
    }
    if let Some(show) = show {
        more.extend([OsString::from("--show"), show.to_string().into()]);
    }
    if json {
        more.push("--json".into());
    }
    let shown = super::quoted(pipeline);
    // As every process of a sample, the stage's starts no exporter.
    let quiet = &[super::NO_TELEMETRY];
    ask(pipeline, stage, |kind| kind.sample, &more, quiet, &|step| {
        format!(
            "A sample of stage {} would call a model, which costs money. `{} run pipeline {shown}.{} --plan` says what a run would call, without calling it.",
            step.id,
            clyote_core::product::binary::CLI,
            step.id
        )
    })
}

/// What the kind of `stage` holds beside its last run, such as batch jobs and token use: printed,
/// or with `json` returned as the object the surface printed. `Ok(None)` for a kind that holds
/// nothing more; `Err` with the exit code of a surface that could not say.
pub(crate) fn status(pipeline: &Path, stage: &str, json: bool) -> Result<Option<Value>, u8> {
    let pipeline = super::super::config_dir::resolve_pipeline(pipeline);
    let step = find(&pipeline, stage).map_err(|message| {
        eprintln!("{}", clyote_runtime::view::refusal(&message));
        EXIT_NOT_STARTED
    })?;
    let Some(command) = kind::of(step.tool).status else {
        return Ok(None);
    };
    let program = surface(&step).map_err(|(code, message)| {
        eprintln!(
            "{}",
            clyote_runtime::view::failure_lines(code, format!("{code}: {message}"))
        );
        EXIT_NOT_STARTED
    })?;
    let mut child = child(&step, &program, command, &pipeline);
    let could_not_start = |error: std::io::Error| {
        eprintln!("{} could not be started: {error}", name(&step));
        EXIT_NOT_STARTED
    };
    let exit = |code: Option<i32>| {
        code.and_then(|code| u8::try_from(code).ok())
            .unwrap_or(EXIT_RUN_FAILED)
    };
    if !json {
        let status = child.status().map_err(could_not_start)?;
        return match status.success() {
            true => Ok(None),
            false => Err(exit(status.code())),
        };
    }
    let output = child
        .arg("--json")
        .stderr(Stdio::inherit())
        .output()
        .map_err(could_not_start)?;
    if !output.status.success() {
        return Err(exit(output.status.code()));
    }
    Ok(Some(super::answer(&output.stdout)))
}
