//! Which pipelines and parts one `clyote run` runs: `-s`, the position, `--all` and `--stage`.
//! Several pipelines run one after the other, each in its own process, so that each has its own
//! run ID, idempotency key, report and exit status.

use std::ffi::OsString;
use std::path::Path;
use std::process::{Command, ExitCode};
use std::time::Duration;

use clyote_core::execution::CancellationPort;
use clyote_core::transform::{Tool, stages};
use clyote_runtime::cancellation::SignalCancellation;
use clyote_runtime::config_location::shown_word;
use clyote_runtime::consent;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_RUN_CANCELLED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{
    self, Chosen, Part, PipelineName, Places, Refused, say_other_kind, shell_word,
};
use clyote_runtime::result::Process;
use clyote_runtime::suggest::Asked;
use serde_json::Value;

use super::run::RunArgs;

const CLI: &str = clyote_core::product::command::CLI;

/// Sets the pipeline and the parts of `args`. `Err` is the exit code of a command that ends here:
/// a refusal, or the runs of several pipelines.
pub(super) fn settle(name: &PipelineName, args: &mut RunArgs) -> Result<(), ExitCode> {
    let json = args.json;
    let by_option = args.pipeline.is_some();
    if by_option && !name.selector.select.is_empty() {
        return Err(said(
            "`--pipeline` and `-s` both name the pipeline: give one.",
            json,
        ));
    }
    let places = if by_option {
        Places::local()
    } else if args.all {
        // Every Pipeline of one place, never of two.
        Places::of_values(&[], json)?.one()
    } else {
        Places::of_values(&name.values(), json)?
    };
    let values = if by_option {
        Vec::new()
    } else if args.all {
        places.pipelines().into_keys().collect()
    } else {
        name.values()
    };
    if args.all && values.is_empty() {
        return Err(said(
            &format!("`--all`: there is no pipeline to run in {}.", every_place()),
            json,
        ));
    }
    // Silent under `--quiet`, as the events of that level are.
    if args.all && !by_option && !json && clyote_runtime::log::enabled("WARNING") {
        eprintln!(
            "Every pipeline of {}: {}.",
            every_place(),
            values.join(", ")
        );
    }
    if values.is_empty() {
        name.select_into(&mut args.pipeline, json)?;
        // The refusal that follows says which there are.
        if !json && args.pipeline.is_none() && places.one().pipelines().len() > 1 {
            eprintln!("`{CLI} run pipeline --all` runs every one.");
        }
    } else {
        let mut chosen =
            pipeline_arg::choose(&places, &values).map_err(|refused| refused.print(json))?;
        for one in &chosen {
            refuse_streams(one, args.sample).map_err(|message| said(&message, json))?;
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
            // Each child is run without `--yes`, so none of them can refuse it.
            if args.yes && !args.all {
                let targets: Vec<(&Path, Vec<Part>)> = chosen
                    .iter()
                    .map(|one| {
                        let parts = one.parts.iter().map(|(part, _)| part.clone()).collect();
                        (one.path.as_path(), parts)
                    })
                    .collect();
                let message = yes_alone(&targets, args);
                return Err(super::parallel::usage(&mut Process, json, &message));
            }
            return Err(several(&chosen, args));
        }
        let one = chosen.remove(0);
        args.pipeline = Some(one.path);
        args.parts = one.parts.into_iter().map(|(part, _)| part).collect();
    }
    stage_part(args)?;
    if let Some(path) = args.pipeline.as_deref() {
        say_other_kind(path, "run", json);
    }
    Ok(())
}

/// The place whose Pipelines `--all` runs, as a person reads it.
fn every_place() -> String {
    if clyote_runtime::config_location::is_set() {
        return "the config location".to_owned();
    }
    // With what 0.1.3 wrote at its top, the folder of one's own looks like a project.
    let project = pipeline_arg::project_root().filter(|project| {
        let absolute = std::path::absolute(super::project_dir::here()).unwrap_or_default();
        !(super::project_dir::is_own(project)
            || super::project_dir::is_own(&super::project_dir::home_place(absolute)))
    });
    match project {
        Some(project) => {
            let project = if project.as_os_str().is_empty() {
                std::env::current_dir().unwrap_or(project)
            } else {
                project
            };
            format!("the project {}", super::project_dir::shown(&project))
        }
        None => format!(
            "{} (no project here)",
            super::project_dir::shown(&pipeline_arg::config_root())
        ),
    }
}

/// Turns `--stage` into the part it names.
fn stage_part(args: &mut RunArgs) -> Result<(), ExitCode> {
    let Some(stage) = args.stage.take() else {
        return Ok(());
    };
    if !args.parts.is_empty() {
        return Err(said(
            "name the part once: the name has it already, so leave the option out.",
            args.json,
        ));
    }
    args.parts.push(Part::Stage(stage));
    Ok(())
}

/// `run` takes the extraction and the stages; one stream alone is not available yet.
fn refuse_streams(one: &Chosen, sample: bool) -> Result<(), String> {
    for (part, written) in &one.parts {
        match part {
            Part::Stream(_) => {
                return Err(format!(
                    "`{written}` names one stream, and `{CLI} run pipeline` cannot run one stream alone \
                     yet: it takes extract, transform, enrich or a stage."
                ));
            }
            Part::Word(word) => {
                let document = clyote_core::documents::read_document_value(&one.path, "pipeline")
                    .unwrap_or(Value::Null);
                if let Some(message) = tables_for_step(&one.name, &document, word, sample) {
                    return Err(message);
                }
                return Err(format!(
                    "pipeline {} has no stage `{word}`: `{CLI} run pipeline` takes extract, transform, \
                     enrich or a stage, and cannot run one stream alone yet.",
                    one.name
                ));
            }
            Part::Extract | Part::Tool(_) | Part::Stage(_) => {}
        }
    }
    Ok(())
}

/// [`yes_alone`] for a run of one Pipeline, or of none, that has `--yes` and no `--all`.
pub(super) fn yes_of_one(args: &RunArgs) -> Option<String> {
    let named = args
        .pipeline
        .as_deref()
        .map(|path| (path, args.parts.clone()));
    (args.yes && !args.all).then(|| yes_alone(named.as_slice(), args))
}

/// The refusal of `--yes` with nothing that it answers. Where one of `targets`, each a Pipeline
/// and the parts named of it, has an enrich stage to run, it gives the command that runs it.
fn yes_alone(targets: &[(&Path, Vec<Part>)], args: &RunArgs) -> String {
    const ALONE: &str = "`--yes` goes with `--all` or with a source.";
    // A plan calls no model.
    if args.plan || !targets.iter().any(|(path, parts)| enriches(path, parts)) {
        return ALONE.to_owned();
    }
    let words: Vec<String> = targets
        .iter()
        // `--with-enrich` is refused beside these alone.
        .filter(|(_, parts)| {
            parts.is_empty()
                || !parts
                    .iter()
                    .all(|part| matches!(part, Part::Extract | Part::Tool(Tool::Transform)))
        })
        .flat_map(|(path, parts)| {
            let name = pipeline_arg::shown(path);
            let document = document_at(path);
            // A sample takes no part.
            if parts.is_empty() || args.sample {
                return vec![shell_word(&name)];
            }
            parts
                .iter()
                .map(|part| shell_word(&format!("{name}.{}", word_of(part, &document))))
                .collect()
        })
        .collect();
    let sample = if args.sample { " --sample" } else { "" };
    format!(
        "{ALONE} An enrich stage runs with `--with-enrich`: {CLI} run pipeline {}{}{sample} --with-enrich",
        words.join(" "),
        clyote_runtime::config_location::repeated()
    )
}

/// Whether `parts` of the Pipeline at `path`, or all of it when none is named, have an enrich
/// stage. A Pipeline that cannot be read has none to tell of.
fn enriches(path: &Path, parts: &[Part]) -> bool {
    let document = document_at(path);
    let enrich = stages(&document, Tool::Enrich);
    if parts.is_empty() {
        return !enrich.is_empty();
    }
    parts.iter().any(|part| match part {
        Part::Extract => false,
        Part::Tool(tool) => *tool == Tool::Enrich && !enrich.is_empty(),
        Part::Stage(id) | Part::Stream(id) | Part::Word(id) => {
            enrich.iter().any(|stage| stage.id == id)
        }
    })
}

/// The Pipeline at `path`, or null when it cannot be read.
fn document_at(path: &Path) -> Value {
    let path = super::config_dir::resolve_pipeline(path);
    clyote_core::documents::read_document_value(&path, "pipeline").unwrap_or(Value::Null)
}

/// How `part` of the Pipeline `document` is written after its name.
fn word_of(part: &Part, document: &Value) -> String {
    match part {
        Part::Extract => "extract".to_owned(),
        Part::Tool(tool) => tool.key().to_owned(),
        Part::Stage(id) => pipeline_arg::stage_word(document, id),
        Part::Stream(id) | Part::Word(id) => id.clone(),
    }
}

/// The refusal of `raw`, `transformed` or `enriched`: SQL names tables by these, and `run` takes
/// the step that writes them.
pub(super) fn tables_for_step(
    pipeline: &str,
    document: &Value,
    word: &str,
    sample: bool,
) -> Option<String> {
    let tables = word.split('.').next()?;
    let (step, tool) = match tables {
        "raw" => ("extract", None),
        "transformed" => ("transform", Some(Tool::Transform)),
        "enriched" => ("enrich", Some(Tool::Enrich)),
        _ => return None,
    };
    // No command is printed for a step the Pipeline does not have.
    if tool.is_some_and(|tool| stages(document, tool).is_empty()) {
        return Some(format!(
            "`{tables}` names tables, and pipeline {pipeline} has no {step} stage."
        ));
    }
    let asked = Asked::Pipeline {
        name: pipeline,
        sample,
    };
    // A sample calls a model only when told to.
    let command = asked.run(Some(step), sample && tool == Some(Tool::Enrich));
    Some(format!(
        "`{tables}` names tables; the step is `{step}`: {command}"
    ))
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
    if args.stage.is_some() || !args.backfill.is_empty() {
        return said(
            "`--stage` and `--backfill` work on one pipeline: name one.",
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
    let options = other_arguments(clyote_runtime::grammar::typed().into_iter());
    for (index, one) in chosen.iter().enumerate() {
        if SignalCancellation.is_cancelled() {
            not_run(None, &chosen[index..], json);
            return ExitCode::from(EXIT_RUN_CANCELLED);
        }
        if !json {
            eprintln!(
                "Running pipeline `{}` ({} of {}).",
                shown_word(&one.name),
                index + 1,
                chosen.len()
            );
        }
        let mut command = one_pipeline(&exe, &options, one);
        // `--yes` goes with `--all` alone, so a child gets it as nobody to ask.
        if std::env::args_os().any(|word| word == "--yes") {
            command.stdin(std::process::Stdio::null());
        }
        let code = wait(command);
        if code != EXIT_SUCCESS {
            not_run(Some(&one.name), &chosen[index + 1..], json);
            return ExitCode::from(code);
        }
    }
    ExitCode::from(EXIT_SUCCESS)
}

/// The command that runs one of the pipelines. The line that tells of something newer is said
/// once, by the command the person typed.
fn one_pipeline(exe: &std::path::Path, options: &[OsString], one: &Chosen) -> Command {
    let mut command = clyote_runtime::companion::own_command(exe);
    command
        .args(options)
        .arg("-s")
        .args(selectors(one))
        .env(clyote_core::product::env::NO_UPDATE_CHECK, "1");
    command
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

/// Says what did not run: a line for each with `--json`, so that each pipeline has one. A place
/// that can hold a credential is not named, as in every message.
fn not_run(after: Option<&str>, left: &[Chosen], json: bool) {
    if left.is_empty() {
        return;
    }
    if json {
        for one in left {
            clyote_runtime::outln!(
                "{}",
                serde_json::json!({"pipeline": shown_word(&one.name), "status": "not_run"})
            );
        }
        return;
    }
    let names: Vec<String> = left
        .iter()
        .map(|one| shell_word(shown_word(&one.name)))
        .collect();
    let why = after.map_or_else(
        || "the command was stopped".to_owned(),
        |name| format!("`{}` did not succeed", shown_word(name)),
    );
    eprintln!("Not run, because {why}: {}.", names.join(", "));
}

#[cfg(test)]
#[path = "../../tests/unit/commands/run_select.rs"]
mod tests;
