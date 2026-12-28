//! `clyote check`: reach the source and the destination of a pipeline, writing nothing. Each side
//! is checked on its own, so a source that fails does not hide what the destination answers. It
//! also asks the model server of a `chat_completions` or `ollama` enrich stage whether it has the
//! model, without a generation. It sends nothing to a `notify` target unless `--notify` asks for
//! one marked test.
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::{Value, json};

use super::execute::{self, ExecutionArgs};
use super::needed;

#[derive(clap::Args)]
pub(crate) struct CheckArgs {
    #[command(flatten)]
    pub(crate) execution: ExecutionArgs,
    /// Seconds the check of the destination may take.
    #[arg(long, default_value_t = 30, value_parser = clap::value_parser!(u64).range(1..))]
    timeout_seconds: u64,
    /// Check one side only.
    #[arg(long, value_enum, value_name = "SIDE")]
    only: Option<Side>,
    /// Also send one marked test notice to each `notify` target.
    #[arg(long, conflicts_with = "replay")]
    notify: bool,
    /// Ask only a model server that takes no key, so that no model key is sent.
    #[arg(long)]
    keyless_models: bool,
    /// Ask no model server: what the MCP server gives for a Pipeline its operator did not approve.
    #[arg(long, hide = true)]
    no_models: bool,
}

impl CheckArgs {
    /// The check of a source read with no Pipeline: there is no destination and no model to ask.
    pub(super) fn source_only(execution: ExecutionArgs) -> Self {
        Self {
            execution,
            timeout_seconds: 30,
            only: Some(Side::Source),
            notify: false,
            keyless_models: false,
            no_models: true,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Side {
    Source,
    Destination,
}

/// What the model servers of the Pipeline answered.
#[derive(Default)]
struct Models {
    /// The stages whose server has the model, each with what was said.
    reached: Vec<(String, String)>,
    /// The refusals of the others.
    refused: Vec<String>,
}

/// Asks, for each enrich stage with a server of its own, whether it has the stage's model. The
/// stage's tool does the asking, with the client a run uses. A Pipeline that does not load is
/// reported by the source check.
fn check_models(path: &Path, keyless_only: bool) -> Models {
    use clyote_core::transform::{Tool, stages};
    use clyote_runtime::companion::{ToolValidation, validate_saying};
    let mut models = Models::default();
    let Ok(pipeline) = super::selected_pipeline(Some(path)) else {
        return models;
    };
    let Ok(document) = clyote_core::read_document_value(&pipeline, "pipeline") else {
        return models;
    };
    for stage in stages(&document, Tool::Enrich) {
        let provider = stage
            .value
            .pointer("/model/provider")
            .and_then(Value::as_str);
        let keyed = stage.value.pointer("/model/api_key_secret").is_some();
        if !matches!(provider, Some("chat_completions" | "ollama")) || (keyless_only && keyed) {
            continue;
        }
        let arguments = [
            "--pipeline".into(),
            pipeline.as_os_str().to_owned(),
            "--stage".into(),
            stage.id.into(),
            "--reach-model".into(),
        ];
        match validate_saying(super::stages::surface_of(Tool::Enrich), &arguments) {
            (ToolValidation::Passed, said) => models.reached.push((stage.id.to_owned(), said)),
            (ToolValidation::Failed(why) | ToolValidation::Skipped(why), _) => {
                models.refused.push(format!("Model ({}): {why}", stage.id));
            }
        }
    }
    models
}

/// What is said of a destination that has no access check: the Pipeline's own, or a stage's.
fn not_checked_words(stage: Option<&str>) -> String {
    let which = stage.map_or_else(
        || "Destination".to_owned(),
        |stage| format!("Destination of stage {stage}"),
    );
    format!(
        "{which}: not checked, this destination type has no access check. The first run proves it."
    )
}

/// Whether the pipeline at `path` names a destination: one used only to read names none.
fn names_destination(path: Option<&Path>) -> bool {
    path.and_then(|path| clyote_core::read_document_value(path, "pipeline").ok())
        .is_some_and(|document| document.get("destination").is_some())
}

pub(crate) fn run(args: CheckArgs) -> ExitCode {
    let execution = &args.execution;
    super::expiry::warn(execution.pipeline.as_deref());
    let asked_destination = args.only != Some(Side::Source)
        && (args.only.is_some() || names_destination(execution.pipeline.as_deref()));
    // A replay reaches nothing. Else every secret the check will read is looked at before the
    // first request, and all with no value are named at once.
    if execution.replay.is_none() {
        let reached = needed::Reached {
            source: args.only != Some(Side::Destination),
            destination: asked_destination,
            models: args.only.is_none() && !args.keyless_models,
            notify: args.notify,
        };
        if let Some(failure) = needed::to_check(execution.pipeline.as_deref(), &reached) {
            return execute::refuse_validation(failure, execution.json);
        }
    }
    let source = (args.only != Some(Side::Destination)).then(|| execute::check(execution));
    // A Pipeline that does not load was refused by the source check: the other checks would load
    // it again and say the same.
    let refused = matches!(source, Some(Err(_)))
        && super::load_pipeline(execution.pipeline.as_deref()).is_err();
    // A replay reads a recording and reaches nothing. A pipeline used only to read names no
    // destination, unless one is asked for.
    let destination = (asked_destination && !refused && execution.replay.is_none()).then(|| {
        super::destination::check_destination(
            execution.pipeline.as_deref(),
            Duration::from_secs(args.timeout_seconds),
        )
    });
    // What is said of the destinations: one line each, and whether every one was asked.
    let asked = destination.as_ref().and_then(|answer| answer.as_ref().ok());
    let reached = asked.is_some_and(|not_checked| !not_checked.contains(&None));
    let not_checked: Vec<String> = asked
        .into_iter()
        .flatten()
        .map(|stage| not_checked_words(stage.as_deref()))
        .collect();
    // A replay reaches nothing, and `--only` names a side that is not the model.
    let models = match execution.pipeline.as_deref() {
        Some(path)
            if args.only.is_none() && !args.no_models && !refused && execution.replay.is_none() =>
        {
            check_models(path, args.keyless_models)
        }
        _ => Models::default(),
    };
    // A Pipeline that does not load is reported by the source check, and sends nothing.
    let notified = execution
        .pipeline
        .as_deref()
        .filter(|path| args.notify && super::load_selected_pipeline(Some(path)).is_ok())
        .map(super::notify::test);
    if execution.json {
        let mut report = source
            .as_ref()
            .and_then(|source| source.as_ref().ok())
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .unwrap_or_else(|| json!({}));
        if !not_checked.is_empty() {
            report["destination"] =
                json!({"status": "not_checked", "message": not_checked.join(" ")});
        } else if reached {
            report["destination"] = json!({"status": "succeeded"});
        }
        if !models.reached.is_empty() {
            report["models"] = models
                .reached
                .iter()
                .map(
                    |(stage, said)| json!({"stage": stage, "status": "succeeded", "message": said}),
                )
                .collect();
        }
        match notified {
            Some(Ok(())) => report["notify"] = json!({"status": "accepted"}),
            Some(Err(reason)) => {
                report["notify"] = json!({"status": "not_delivered", "reason": reason});
            }
            None => {}
        }
        if report.as_object().is_some_and(|object| !object.is_empty()) {
            clyote_runtime::outln!("{report}");
        }
    } else {
        if let Some(Ok(text)) = &source {
            clyote_runtime::outln!("{text}");
        }
        if reached {
            if clyote_runtime::view::steps_on_stdout() {
                let line = clyote_runtime::view::step_line_out("Destination", "reachable", "");
                clyote_runtime::outln!("{line}");
            } else {
                clyote_runtime::outln!("Destination: reachable.");
            }
        }
        for line in &not_checked {
            clyote_runtime::outln!("{line}");
        }
        for (stage, said) in &models.reached {
            clyote_runtime::outln!("Model ({stage}): {said}");
        }
        if matches!(notified, Some(Ok(()))) {
            clyote_runtime::outln!("Notify: the test notice was accepted.");
        }
    }
    if matches!(source, Some(Ok(_)))
        && let Some(note) = execution.recording_note()
    {
        // Beside `--json`, standard output stays one JSON document.
        if execution.json {
            eprintln!("{note}");
        } else {
            clyote_runtime::outln!("{note}");
        }
    }
    if let Some(Err(reason)) = notified {
        let message = if reason == "no_target" {
            "The Pipeline has no notify target to send a test to."
        } else {
            clyote_core::dynamic_message(
                format!("A notify target did not accept the test notice: {reason}."),
                "A notify target did not accept the test notice.",
            )
        };
        let refusal = clyote_core::ValidationFailure(vec![clyote_core::diagnostic(
            "CLY-NOTIFY-NOT-DELIVERED",
            "pipeline",
            "/notify",
            message,
        )]);
        eprint!("{}", refusal.stderr_text());
    }
    for refusal in &models.refused {
        eprintln!("{refusal}");
    }
    match (source, destination) {
        (_, Some(Err(refusal))) => {
            eprint!("{}", clyote_core::diagnostic_stderr_text_of_lines(&refusal));
            ExitCode::from(EXIT_NOT_STARTED)
        }
        (Some(Err(code)), _) => code,
        _ if matches!(notified, Some(Err(_))) || !models.refused.is_empty() => {
            ExitCode::from(EXIT_NOT_STARTED)
        }
        _ => ExitCode::from(EXIT_SUCCESS),
    }
}
