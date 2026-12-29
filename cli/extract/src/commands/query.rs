//! `clyote query`: one SELECT over the committed tables of a pipeline, or, with none, the list of
//! those tables. The extract-and-load runtime links no SQL engine: the transform surface does the
//! work, and this names the pipeline and starts it.
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use clyote_runtime::companion::{self, TRANSFORM};
use clyote_runtime::exit::EXIT_NOT_STARTED;
use clyote_runtime::pipeline_arg::{PipelineName, Refused, Selector};

#[derive(clap::Args)]
pub(crate) struct QueryArgs {
    /// Its name or its file; not needed when there is only one pipeline.
    #[arg(value_name = "PIPELINE")]
    name: Option<String>,
    /// The pipeline, as the position does; one value, so that the SQL after it stays the SQL.
    #[arg(
        short = 's',
        long = "select",
        value_name = "PIPELINE[.PART]",
        hide = true
    )]
    select: Option<String>,
    /// One SELECT over the committed tables; without it, the tables are listed.
    #[arg(value_name = "SQL", conflicts_with = "file")]
    sql: Option<String>,
    /// Read the SELECT from this file.
    #[arg(long, value_name = "FILE")]
    file: Option<PathBuf>,
    /// The most rows to print [default 50]. Every row is still read and counted.
    #[arg(long = "limit", value_name = "N")]
    show: Option<usize>,
    /// Ask the rows `run pipeline --sample` kept, not what its runs committed.
    #[arg(long)]
    sample: bool,
    /// The source of `query source`; none for a Pipeline.
    #[arg(skip)]
    source: Option<String>,
}

/// What `query source` takes.
#[derive(clap::Args)]
pub(crate) struct QuerySourceArgs {
    /// The source, as `run source --sample` named it.
    #[arg(value_name = "SOURCE")]
    source: String,
    /// One SELECT over the rows kept.
    #[arg(value_name = "SQL", conflicts_with = "file")]
    sql: Option<String>,
    /// Read the SELECT from this file.
    #[arg(long, value_name = "FILE")]
    file: Option<PathBuf>,
    /// The most rows to print [default 50]. Every row is still read and counted.
    #[arg(long = "limit", value_name = "N")]
    show: Option<usize>,
    /// The rows `run source --sample` kept: all there is of a source with no pipeline.
    #[arg(long)]
    sample: bool,
}

impl From<QuerySourceArgs> for QueryArgs {
    fn from(asked: QuerySourceArgs) -> Self {
        Self {
            name: None,
            select: None,
            sql: asked.sql,
            file: asked.file,
            show: asked.show,
            sample: asked.sample,
            source: Some(asked.source),
        }
    }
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
    // With no SELECT the surface lists the tables. An empty SELECT is one, and is refused.
    if args.sql.is_none() && args.file.is_none() {
        words.push("--list".into());
    }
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

/// With `-s` or `--source`, the one word without an option is the SQL: clap reads it in the
/// place of the pipeline.
fn after_select(args: &mut QueryArgs) -> Result<(), &'static str> {
    if args.select.is_none() && args.source.is_none() {
        return Ok(());
    }
    if args.select.is_some() && args.source.is_some() {
        return Err("`--source` and `-s` both say what to ask: give one.");
    }
    if args.sql.is_none() && args.file.is_none() {
        args.sql = args.name.take();
    }
    if args.name.is_some() {
        return Err(if args.source.is_some() {
            "`--source` reads no Pipeline: leave the name out."
        } else {
            "`-s` and the position both name the pipeline: give one."
        });
    }
    Ok(())
}

pub(crate) fn run(mut args: QueryArgs, globals: &Globals<'_>) -> ExitCode {
    if let Err(message) = after_select(&mut args) {
        return Refused::Said(message.to_owned()).print(globals.json);
    }
    if let Some(asked) = args.source.clone() {
        return run_source(&asked, &args, globals);
    }
    let mut pipeline = None;
    let name = PipelineName {
        name: args.name.clone(),
        selector: Selector {
            select: args.select.clone().into_iter().collect(),
        },
    };
    if let Err(code) = name.apply(&mut pipeline, "query", globals.json) {
        return code;
    }
    let pipeline = match clyote_runtime::pipeline_arg::require(pipeline, "query") {
        Ok(path) => path,
        Err(code) => return code,
    };
    forward_to_transform(&args, pipeline, None, globals)
}

/// `query source`: over the sample of a source, which no Pipeline names.
fn run_source(asked: &str, args: &QueryArgs, globals: &Globals<'_>) -> ExitCode {
    use super::samples::source;
    if !args.sample {
        return source::needs_sample("query", asked, globals.json);
    }
    let (folder, pipeline) = match source::folder_of(asked, globals.json) {
        Ok(found) => found,
        Err(code) => return code,
    };
    forward_to_transform(args, pipeline, Some(folder), globals)
}

/// Starts the transform surface over the Pipeline at `pipeline`. `of_source` is the sample
/// already found for `query source`.
fn forward_to_transform(
    args: &QueryArgs,
    pipeline: PathBuf,
    of_source: Option<PathBuf>,
    globals: &Globals<'_>,
) -> ExitCode {
    // How the surface's hints name what was asked: by the words given here, not by the file the
    // sample holds.
    let named = match &args.source {
        Some(source) => format!("--of-source={source}"),
        None => format!("--asked={}", clyote_runtime::pipeline_arg::shown(&pipeline)),
    };
    // Before the tool is looked for: that there is no sample needs none to be said.
    let mut pipeline = pipeline;
    let sample = match of_source {
        Some(folder) => Some(folder),
        None if args.sample => match super::samples::folder_of(&pipeline, globals.json) {
            Ok((folder, held)) => {
                pipeline = held.unwrap_or(pipeline);
                Some(folder)
            }
            Err(code) => return code,
        },
        None => None,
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
    command.args(words(args, pipeline, globals)).arg(named);
    if let Some(folder) = sample {
        command.arg(clyote_runtime::samples::OPTION).arg(folder);
    }
    clyote_runtime::grammar::hand_over(command)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/query.rs"]
mod tests;
