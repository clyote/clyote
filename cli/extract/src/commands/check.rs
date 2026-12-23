//! `clyote check`: reach the source and the destination of a pipeline, writing nothing. Each side
//! is checked on its own, so a source that fails does not hide what the destination answers. It
//! sends nothing to a `notify` target unless `--notify` asks for one marked test.
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use serde_json::{Value, json};

use super::execute::{self, ExecutionArgs};

#[derive(clap::Args)]
pub(crate) struct CheckArgs {
    #[command(flatten)]
    pub(crate) execution: ExecutionArgs,
    /// Seconds the check of the destination may take.
    #[arg(long, default_value_t = 30)]
    timeout_seconds: u64,
    /// Check one side only.
    #[arg(long, value_enum, value_name = "SIDE")]
    only: Option<Side>,
    /// Also send one marked test notice to each `notify` target.
    #[arg(long, conflicts_with = "replay")]
    notify: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
enum Side {
    Source,
    Destination,
}

/// Whether the pipeline at `path` names a destination: one used only to read names none.
fn names_destination(path: Option<&Path>) -> bool {
    path.and_then(|path| clyote_core::read_document_value(path, "pipeline").ok())
        .is_some_and(|document| document.get("destination").is_some())
}

pub(crate) fn run(args: CheckArgs) -> ExitCode {
    let execution = &args.execution;
    super::expiry::warn(execution.pipeline.as_deref());
    let source = (args.only != Some(Side::Destination)).then(|| execute::check(execution));
    // A replay reads a recording and reaches nothing. A pipeline used only to read names no
    // destination, unless one is asked for.
    let destination = (args.only != Some(Side::Source)
        && execution.replay.is_none()
        && (args.only.is_some() || names_destination(execution.pipeline.as_deref())))
    .then(|| {
        super::destination::check_destination(
            execution.pipeline.as_deref(),
            Duration::from_secs(args.timeout_seconds),
        )
    });
    let reached = matches!(destination, Some(Ok(())));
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
        if reached {
            report["destination"] = json!({"status": "succeeded"});
        }
        match notified {
            Some(Ok(())) => report["notify"] = json!({"status": "accepted"}),
            Some(Err(reason)) => {
                report["notify"] = json!({"status": "not_delivered", "reason": reason});
            }
            None => {}
        }
        if report.as_object().is_some_and(|object| !object.is_empty()) {
            println!("{report}");
        }
    } else {
        if let Some(Ok(text)) = &source {
            println!("{text}");
        }
        if reached {
            if clyote_runtime::view::steps_on_stdout() {
                let line = clyote_runtime::view::step_line_out("Destination", "reachable", "");
                println!("{line}");
            } else {
                println!("Destination: reachable.");
            }
        }
        if matches!(notified, Some(Ok(()))) {
            println!("Notify: the test notice was accepted.");
        }
    }
    if matches!(source, Some(Ok(_)))
        && let Some(note) = execution.recording_note()
    {
        // Beside `--json`, standard output stays one JSON document.
        if execution.json {
            eprintln!("{note}");
        } else {
            println!("{note}");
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
    match (source, destination) {
        (_, Some(Err(refusal))) => {
            eprint!("{}", clyote_core::diagnostic_stderr_text_of_lines(&refusal));
            ExitCode::from(EXIT_NOT_STARTED)
        }
        (Some(Err(code)), _) => code,
        _ if matches!(notified, Some(Err(_))) => ExitCode::from(EXIT_NOT_STARTED),
        _ => ExitCode::from(EXIT_SUCCESS),
    }
}
