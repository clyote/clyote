//! `clyote query`: one SELECT over the committed tables of a pipeline. The extract-and-load
//! runtime links no SQL engine: the transform surface does the work, and this names the pipeline
//! and starts it.
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::ExitCode;

use clyote_core::transform::{Tool, stages};
use clyote_runtime::companion::{self, TRANSFORM};
use clyote_runtime::exit::EXIT_NOT_STARTED;
use clyote_runtime::pipeline_arg::{PipelineName, Refused, Selector, shell_word};
use clyote_runtime::suggest;
use serde_json::Value;

#[derive(clap::Args)]
pub(crate) struct QueryArgs {
    /// Its name or its file; not needed when there is only one pipeline.
    #[arg(value_name = "PIPELINE")]
    name: Option<String>,
    /// The pipeline, as the position does; one value, so that the SQL after it stays the SQL.
    #[arg(short = 's', long = "select", value_name = "PIPELINE[.PART]")]
    select: Option<String>,
    /// One SELECT over the committed tables.
    #[arg(value_name = "SQL", conflicts_with = "file")]
    sql: Option<String>,
    /// Read the SELECT from this file.
    #[arg(long, value_name = "FILE")]
    file: Option<PathBuf>,
    /// The most rows to print [default 50]. Every row is still read and counted.
    #[arg(long, value_name = "N")]
    show: Option<usize>,
    /// Ask the rows `sample pipeline` kept, not what its runs committed.
    #[arg(long)]
    sample: bool,
    /// The source of `query source`; none for a Pipeline.
    #[arg(skip)]
    source: Option<String>,
}

/// What `query source` takes.
#[derive(clap::Args)]
pub(crate) struct QuerySourceArgs {
    /// The source, as `sample source` named it.
    #[arg(value_name = "SOURCE")]
    source: String,
    /// One SELECT over the rows kept.
    #[arg(value_name = "SQL", conflicts_with = "file")]
    sql: Option<String>,
    /// Read the SELECT from this file.
    #[arg(long, value_name = "FILE")]
    file: Option<PathBuf>,
    /// The most rows to print [default 50]. Every row is still read and counted.
    #[arg(long, value_name = "N")]
    show: Option<usize>,
    /// The rows `sample source` kept: all there is of a source with no pipeline.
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

/// The most tables named to a person who gave no SELECT.
const MOST_TABLES: usize = 20;

/// The tables a SELECT over `pipeline` asks: its streams, and what its stages write.
fn tables_of(pipeline: &Value) -> Vec<&str> {
    let streams = [
        pipeline.get("streams"),
        pipeline.pointer("/extract/streams"),
    ]
    .into_iter()
    .flatten()
    .filter_map(Value::as_array)
    .flatten()
    .filter_map(|stream| stream.get("name").and_then(Value::as_str));
    let written = Tool::ALL
        .into_iter()
        .flat_map(|tool| stages(pipeline, tool))
        .filter_map(|stage| stage.value.get("outputs")?.as_object())
        .flat_map(|outputs| outputs.keys().map(String::as_str));
    let mut tables: Vec<&str> = Vec::new();
    for table in streams.chain(written) {
        if !tables.contains(&table) {
            tables.push(table);
        }
    }
    tables
}

/// What `query` says when it was given no SELECT: the `tables` that can be asked and one command
/// to copy. `asked` is what names the pipeline or the source in that command.
fn select_needed(name: &str, asked: &str, tables: &[&str]) -> String {
    let mut message = "`query` needs one SELECT, after the pipeline or in `--file`.".to_owned();
    let Some(first) = tables.first() else {
        let example = suggest::query(asked, "\"SELECT * FROM a_table LIMIT 10\"");
        return format!("{message}\nFor example:\n  {example}");
    };
    let listed = tables[..tables.len().min(MOST_TABLES)].join(", ");
    let more = tables.len().saturating_sub(MOST_TABLES);
    let more = if more > 0 {
        format!(" and {more} more")
    } else {
        String::new()
    };
    let plain = !first.starts_with(|c: char| c.is_ascii_digit())
        && first
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    let select = if plain {
        format!("\"SELECT * FROM {first} LIMIT 10\"")
    } else {
        shell_word(&format!(
            "SELECT * FROM \"{}\" LIMIT 10",
            first.replace('"', "\"\"")
        ))
    };
    let example = suggest::query(asked, &select);
    message.push_str(&format!(
        "\nTables of `{name}`: {listed}{more}.\nFor example:\n  {example}"
    ));
    message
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
    if args.sql.is_none() && args.file.is_none() {
        let name = clyote_runtime::pipeline_arg::shown(&pipeline);
        let sample = if args.sample { " --sample" } else { "" };
        let asked = format!("pipeline {}{sample}", shell_word(&name));
        let document = clyote_core::read_document_value(&pipeline, "pipeline").unwrap_or_default();
        let message = select_needed(&name, &asked, &tables_of(&document));
        return Refused::Said(message).print(globals.json);
    }
    forward_to_transform(&args, pipeline, None, globals)
}

/// `query --source`: over the sample of a source, which no Pipeline names.
fn run_source(asked: &str, args: &QueryArgs, globals: &Globals<'_>) -> ExitCode {
    use super::samples::source;
    if !args.sample {
        return source::needs_sample("query", asked, globals.json);
    }
    let (folder, pipeline) = match source::folder_of(asked, globals.json) {
        Ok(found) => found,
        Err(code) => return code,
    };
    if args.sql.is_none() && args.file.is_none() {
        let command = format!("source {} --sample", shell_word(asked));
        // The Pipeline of a sample is held beside its rows, not written as a file.
        let document = match clyote_runtime::samples::open(&folder, None) {
            Ok(sample) => {
                clyote_core::read_document_value(&sample.pipeline, "pipeline").unwrap_or_default()
            }
            Err(refusal) => return refusal.exit(globals.json),
        };
        let message = select_needed(asked, &command, &tables_of(&document));
        return Refused::Said(message).print(globals.json);
    }
    forward_to_transform(args, pipeline, Some(folder), globals)
}

/// Starts the transform surface over the Pipeline at `pipeline`. `of_source` is the sample
/// already found for `--source`.
fn forward_to_transform(
    args: &QueryArgs,
    pipeline: PathBuf,
    of_source: Option<PathBuf>,
    globals: &Globals<'_>,
) -> ExitCode {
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
    command.args(words(args, pipeline, globals));
    if let Some(folder) = sample {
        command.arg(clyote_runtime::samples::OPTION).arg(folder);
    }
    clyote_runtime::grammar::hand_over(command)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/query.rs"]
mod tests;
