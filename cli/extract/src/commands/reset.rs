//! `clyote reset`: give up what was committed, so that it can be read again.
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
    State {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: state::ResetStateArgs,
    },
}

pub(crate) fn run(args: ResetArgs, json: bool) -> ExitCode {
    const COMMAND: &str = "reset state";
    let ResetCommand::State { name, mut args } = args.command;
    let taken = Takes::Stream(&mut args.given);
    match name
        .apply_to(&mut args.pipeline, taken, COMMAND, json)
        .and_then(|()| pipeline_arg::require(args.pipeline.clone(), COMMAND))
    {
        Ok(_) => match args.given.take() {
            Some(stream) => {
                args.stream = stream;
                state::reset_state(args)
            }
            None => {
                let cli = clyote_core::product::command::CLI;
                let message =
                    format!("`{cli} reset state` needs a stream: name it as PIPELINE.STREAM.");
                Refused::Said(message).print(json)
            }
        },
        Err(code) => code,
    }
}
