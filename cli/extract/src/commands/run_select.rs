//! Which pipelines and parts one `clyote run` runs: `-s`, the position, `--all`, and the former
//! `--stage` and `--step`. Several pipelines run one after the other, each in its own process, so
//! that each has its own run ID, idempotency key, report and exit status.

use std::ffi::OsString;
use std::process::{Command, ExitCode};
use std::time::Duration;

use clyote_core::execution::CancellationPort;
use clyote_core::transform::Tool;
use clyote_runtime::cancellation::SignalCancellation;
use clyote_runtime::consent;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_CANCELLED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{
    self, Chosen, Part, PipelineName, Places, Refused, say_old, say_other_kind, shell_word,
};

use super::run::{RunArgs, RunStep};

const CLI: &str = clyote_core::product::command::CLI;

/// Sets the pipeline and the parts of `args`. `Err` is the exit code of a command that ends here:
/// a refusal, or the runs of several pipelines.
pub(super) fn settle(name: &PipelineName, args: &mut RunArgs) -> Result<(), ExitCode> {
    let json = args.json;
    let former = args
        .pipeline
        .as_ref()
        .map(|path| path.display().to_string());
    if former.is_some() && !name.selector.select.is_empty() {
        return Err(said(
            "`--pipeline` and `-s` both name the pipeline: give one.",
            json,
        ));
    }
    let places = if former.is_some() {
        Places::local()
    } else if args.all {
        Places::of_values(&[], json)?
    } else {
        Places::of_values(&name.values(), json)?
    };
    let values = if former.is_some() {
        Vec::new()
    } else if args.all {
        places.pipelines().into_keys().collect()
    } else {
        name.values()
    };
    if args.all && values.is_empty() {
        return Err(said("`--all`: there is no pipeline to run.", json));
    }
    if values.is_empty() {
        name.select_into(&mut args.pipeline, json)?;
        // The refusal that follows says which there are.
        if !json && args.pipeline.is_none() && places.pipelines().len() > 1 {
            eprintln!("`{CLI} run --all` runs every one.");
        }
    } else {
        let mut chosen =
            pipeline_arg::choose(&places, &values).map_err(|refused| refused.print(json))?;
        for one in &chosen {
            refuse_streams(one).map_err(|message| said(&message, json))?;
        }
        if args.all && !args.plan {
            let names: Vec<&str> = chosen.iter().map(|one| one.name.as_str()).collect();
            let question = format!(
                "Run every pipeline, {} in all ({})?",
                names.len(),
                names.join(", ")
            );
            consent::require(args.yes, &question, "run", json).map_err(|exit| exit.0)?;
        }
        if chosen.len() > 1 {
            return Err(several(&chosen, args));
        }
        let one = chosen.remove(0);
        args.pipeline = Some(one.path);
        args.parts = one.parts.into_iter().map(|(part, _)| part).collect();
    }
    let shown = args
        .pipeline
        .as_deref()
        .map_or_else(|| "PIPELINE".to_owned(), pipeline_arg::shown);
    if let Some(former) = former {
        say_old(
            &format!("--pipeline {former}"),
            &format!("-s {shown}"),
            json,
        );
    }
    former_part(args, &shown)?;
    if let Some(path) = args.pipeline.as_deref() {
        say_other_kind(path, "run", json);
    }
    Ok(())
}

/// Turns `--stage` or `--step` into the part it names.
fn former_part(args: &mut RunArgs, shown: &str) -> Result<(), ExitCode> {
    let (option, word, part) = if let Some(stage) = args.stage.take() {
        (
            format!("--stage {stage}"),
            stage.clone(),
            Part::Stage(stage),
        )
    } else if let Some(step) = args.step.take() {
        let (word, part) = match step {
            RunStep::Extract => ("extract", Part::Extract),
            RunStep::Transform => ("transform", Part::Tool(Tool::Transform)),
            RunStep::Enrich => ("enrich", Part::Tool(Tool::Enrich)),
        };
        (format!("--step {word}"), word.to_owned(), part)
    } else {
        return Ok(());
    };
    if !args.parts.is_empty() {
        return Err(said(
            "name the part once: `-s` already names it, without the option.",
            args.json,
        ));
    }
    say_old(&option, &format!("-s {shown}.{word}"), args.json);
    args.parts.push(part);
    Ok(())
}

/// `run` takes the extraction and the stages; one stream alone is not available yet.
fn refuse_streams(one: &Chosen) -> Result<(), String> {
    for (part, written) in &one.parts {
        match part {
            Part::Stream(_) => {
                return Err(format!(
                    "`{written}` names one stream, and `{CLI} run` cannot run one stream alone \
                     yet: it takes extract, transform, enrich or a stage."
                ));
            }
            Part::Word(word) => {
                return Err(format!(
                    "pipeline {} has no stage `{word}`: `{CLI} run` takes extract, transform, \
                     enrich or a stage, and cannot run one stream alone yet.",
                    one.name
                ));
            }
            Part::Extract | Part::Tool(_) | Part::Stage(_) => {}
        }
    }
    Ok(())
}

fn said(message: &str, json: bool) -> ExitCode {
    Refused::Said(message.to_owned()).print(json)
}

/// Runs each of `chosen` in turn and stops at the first that does not succeed.
fn several(chosen: &[Chosen], args: &RunArgs) -> ExitCode {
    let json = args.json;
    if args.idempotency_key.is_some() {
        return said(
            "`--idempotency-key` names one run: leave it out to run several pipelines.",
            json,
        );
    }
    if args.stage.is_some() || args.step.is_some() || !args.backfill.is_empty() {
        return said(
            "`--stage`, `--step` and `--backfill` work on one pipeline: name the parts with `-s`.",
            json,
        );
    }
    let exe = match std::env::current_exe() {
        Ok(exe) => exe,
        Err(error) => {
            eprintln!(
                "{}",
                clyote_runtime::view::refusal(&format!(
                    "error: cannot find this executable to run each pipeline: {error}"
                ))
            );
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let options = other_arguments(std::env::args_os().skip(1));
    for (index, one) in chosen.iter().enumerate() {
        if SignalCancellation.is_cancelled() {
            not_run(None, &chosen[index..], json);
            return ExitCode::from(EXIT_RUN_CANCELLED);
        }
        if !json {
            eprintln!(
                "Running pipeline `{}` ({} of {}).",
                one.name,
                index + 1,
                chosen.len()
            );
        }
        let mut command = clyote_runtime::companion::own_command(&exe);
        command.args(&options).arg("-s").args(selectors(one));
        let code = wait(command);
        if code != EXIT_SUCCESS {
            not_run(Some(&one.name), &chosen[index + 1..], json);
            return ExitCode::from(code);
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// The selector values that give one child its pipeline and its parts.
fn selectors(one: &Chosen) -> Vec<String> {
    if one.parts.is_empty() {
        return vec![one.name.clone()];
    }
    one.parts
        .iter()
        .map(|(_, written)| written.clone())
        .collect()
}

/// The words of the command line but the selector, `--all` and `--yes`.
fn other_arguments(typed: impl Iterator<Item = OsString>) -> Vec<OsString> {
    let mut kept = Vec::new();
    // Whether the words that follow are values of `-s`.
    let mut selected = false;
    for word in typed {
        let text = word.to_str().unwrap_or_default();
        if text == "-s" || text == "--select" {
            selected = true;
            continue;
        }
        if text.starts_with("--select=") || (text.starts_with("-s") && text.len() > 2) {
            selected = false;
            continue;
        }
        if selected && !text.starts_with('-') {
            continue;
        }
        selected = false;
        if text == "--all" || text == "--yes" {
            continue;
        }
        kept.push(word);
    }
    kept
}

/// The exit code of one child, which a signal to this process reaches too.
fn wait(mut command: Command) -> u8 {
    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            eprintln!(
                "{}",
                clyote_runtime::view::refusal(&format!(
                    "error: cannot run the next pipeline: {error}"
                ))
            );
            return EXIT_NOT_STARTED;
        }
    };
    let mut told = false;
    loop {
        match child.try_wait() {
            // A child a signal ended has no code.
            Ok(Some(status)) => {
                return status
                    .code()
                    .and_then(|code| u8::try_from(code).ok())
                    .unwrap_or(EXIT_RUN_CANCELLED);
            }
            Ok(None) => {
                if !told && SignalCancellation.is_cancelled() {
                    super::serve::terminate(child.id());
                    told = true;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(error) => {
                eprintln!(
                    "{}",
                    clyote_runtime::view::refusal(&format!(
                        "error: cannot wait for the run: {error}"
                    ))
                );
                return EXIT_NOT_STARTED;
            }
        }
    }
}

/// Says what did not run: a line for each with `--json`, so that each pipeline has one.
fn not_run(after: Option<&str>, left: &[Chosen], json: bool) {
    if left.is_empty() {
        return;
    }
    if json {
        for one in left {
            clyote_runtime::outln!(
                "{}",
                serde_json::json!({"pipeline": one.name, "status": "not_run"})
            );
        }
        return;
    }
    let names: Vec<String> = left.iter().map(|one| shell_word(&one.name)).collect();
    let why = after.map_or_else(
        || "the command was stopped".to_owned(),
        |name| format!("`{name}` did not succeed"),
    );
    eprintln!("Not run, because {why}: {}.", names.join(", "));
}

#[cfg(test)]
#[path = "../../tests/unit/commands/run_select.rs"]
mod tests;
