//! `clyote reset`: give up what was committed, so that it can be read again.
use std::path::Path;
use std::process::ExitCode;

use clap::Subcommand;
use clyote_runtime::pipeline_arg::{self, PipelineName, Refused, Takes};

use super::state;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct ResetArgs {
    #[command(subcommand)]
    command: ResetCommand,
}

#[derive(Subcommand)]
enum ResetCommand {
    /// Clear the state of exactly one stream and release its committed identity.
    State(StateVerb),
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
struct StateVerb {
    #[command(subcommand)]
    kind: StateKind,
}

#[derive(Subcommand)]
enum StateKind {
    /// Clear the state of one stream of a pipeline and release its committed identity.
    ///
    /// It needs the stream, named as PIPELINE.STREAM. With `--start-over` it takes the Pipeline
    /// alone.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: state::ResetStateArgs,
    },
}

pub(crate) fn run(args: ResetArgs, json: bool) -> ExitCode {
    clyote_runtime::pipeline_arg::say_project_above();
    const COMMAND: &str = "reset state";
    let ResetCommand::State(StateVerb {
        kind: StateKind::Pipeline { name, mut args },
    }) = args.command;
    let taken = Takes::Stream(&mut args.given);
    match name
        .apply_to(&mut args.pipeline, taken, COMMAND, json)
        .and_then(|()| pipeline_arg::require(args.pipeline.clone(), COMMAND))
    {
        Ok(pipeline) => match args.given.take() {
            Some(_) if args.start_over => {
                Refused::Said(takes_no_stream(COMMAND, &name, &pipeline)).print(json)
            }
            Some(stream) => {
                args.stream = stream;
                state::reset_state(args, json)
            }
            None if args.start_over => state::reset_state(args, json),
            None => Refused::Said(needs_stream(COMMAND, &name, &pipeline)).print(json),
        },
        Err(code) => code,
    }
}

/// What `reset state --start-over` answers when a stream is named beside it.
fn takes_no_stream(command: &str, name: &PipelineName, path: &Path) -> String {
    let document = clyote_core::read_document_value(path, "pipeline").unwrap_or_default();
    let cli = clyote_core::product::command::CLI;
    format!(
        "`--start-over` starts the whole Pipeline over, not one stream: name the Pipeline alone, \
         `{cli} {command} pipeline {} --start-over`.",
        pipeline_word(name, &document)
    )
}

/// The word that names the Pipeline in a command a message asks to write.
fn pipeline_word(name: &PipelineName, document: &serde_json::Value) -> String {
    name.values()
        .into_iter()
        .next()
        .filter(|word| !word.contains(['/', '.']))
        .or_else(|| document["id"].as_str().map(str::to_owned))
        .unwrap_or_else(|| "PIPELINE".to_owned())
}

/// What `repair` and `reset state` answer when no stream is named: the form to write, with the
/// streams of the Pipeline.
pub(super) fn needs_stream(command: &str, name: &PipelineName, path: &Path) -> String {
    let document = clyote_core::read_document_value(path, "pipeline").unwrap_or_default();
    let pipeline = pipeline_word(name, &document);
    let streams: Vec<String> = document["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|stream| {
            let name = stream["name"].as_str()?;
            Some(
                stream["namespace"]
                    .as_str()
                    .map_or_else(|| name.to_owned(), |space| format!("{space}/{name}")),
            )
        })
        .collect();
    let cli = clyote_core::product::command::CLI;
    let form = format!("`{cli} {command}` needs a stream: name it as PIPELINE.STREAM");
    match streams.first() {
        Some(first) => format!(
            "{form}, such as `{pipeline}.{first}`. The streams of `{pipeline}`: {}.",
            streams.join(", ")
        ),
        None => format!("{form}."),
    }
}
