//! `clyote check`: reach the source and the destination of a pipeline, writing nothing. Each side
//! is checked on its own, so a source that fails does not hide what the destination answers.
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
    if execution.json {
        let mut report = source
            .as_ref()
            .and_then(|source| source.as_ref().ok())
            .and_then(|text| serde_json::from_str::<Value>(text).ok())
            .unwrap_or_else(|| json!({}));
        if reached {
            report["destination"] = json!({"status": "succeeded"});
        }
        if report.as_object().is_some_and(|object| !object.is_empty()) {
            println!("{report}");
        }
    } else {
        if let Some(Ok(text)) = &source {
            println!("{text}");
        }
        if reached {
            println!("Destination: reachable.");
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
    match (source, destination) {
        (_, Some(Err(refusal))) => {
            eprint!("{}", clyote_core::diagnostic_stderr_text_of_lines(&refusal));
            ExitCode::from(EXIT_NOT_STARTED)
        }
        (Some(Err(code)), _) => code,
        _ => ExitCode::from(EXIT_SUCCESS),
    }
}
