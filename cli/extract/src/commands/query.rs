//! `clyote query`: one SELECT over the committed tables of a pipeline. The extract-and-load
//! runtime links no SQL engine: the transform surface does the work, and this names the pipeline
//! and starts it.
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use clyote_runtime::companion::{self, TRANSFORM, forward};
use clyote_runtime::exit::EXIT_NOT_STARTED;
use clyote_runtime::pipeline_arg::PipelineName;

#[derive(clap::Args)]
pub(crate) struct QueryArgs {
    /// Its name or its file.
    #[arg(value_name = "PIPELINE")]
    name: String,
    /// One SELECT over the committed tables.
    #[arg(
        value_name = "SQL",
        required_unless_present = "file",
        conflicts_with = "file"
    )]
    sql: Option<String>,
    /// Read the SELECT from this file.
    #[arg(long, value_name = "FILE")]
    file: Option<PathBuf>,
    /// The most rows to print [default 50]. Every row is still read and counted.
    #[arg(long, value_name = "N")]
    show: Option<usize>,
}

/// The global options the transform surface takes too.
pub(crate) struct Globals<'a> {
    pub(crate) json: bool,
    pub(crate) log_level: Option<&'a str>,
    pub(crate) quiet: bool,
}

/// The words of the transform surface's `query` over the Pipeline at `pipeline`. Each value is
/// one word after its `=`, so SQL that starts with `-` stays a value.
fn words(args: &QueryArgs, pipeline: PathBuf, globals: &Globals<'_>) -> Vec<OsString> {
    let mut words: Vec<OsString> = vec!["query".into(), "--pipeline".into(), pipeline.into()];
    if let Some(sql) = &args.sql {
        words.push(format!("--sql={sql}").into());
    }
    if let Some(file) = &args.file {
        words.push("--file".into());
        words.push(file.clone().into());
    }
    if let Some(show) = args.show {
        words.push(format!("--show={show}").into());
    }
    if globals.json {
        words.push("--json".into());
    }
    if let Some(level) = globals.log_level {
        words.push(format!("--log-level={level}").into());
    }
    if globals.quiet {
        words.push("--quiet".into());
    }
    words
}

pub(crate) fn run(args: QueryArgs, globals: &Globals<'_>) -> ExitCode {
    let mut pipeline = None;
    let name = PipelineName {
        name: Some(args.name.clone()),
    };
    if let Err(code) = name.apply(&mut pipeline, "query", globals.json) {
        return code;
    }
    let pipeline = match clyote_runtime::pipeline_arg::require(pipeline, "query") {
        Ok(path) => path,
        Err(code) => return code,
    };
    let located = match companion::installed(&TRANSFORM)
        .and_then(|located| companion::verify(&TRANSFORM, &located).map(|_| located))
    {
        Ok(located) => located,
        Err(message) => {
            eprintln!("{}", message.trim_end());
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let mut command = located.command();
    command.args(words(&args, pipeline, globals));
    forward::become_command(command)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/query.rs"]
mod tests;
