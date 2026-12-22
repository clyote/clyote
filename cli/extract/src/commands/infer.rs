//! `clyote infer`: what a source's records look like, read from a sample.
use std::process::ExitCode;

use super::manifest;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct InferArgs {
    #[command(subcommand)]
    command: InferCommand,
}

#[derive(clap::Subcommand)]
enum InferCommand {
    /// Infer each stream's JSON Schema from a bounded sample and write it to the manifest.
    Schema(manifest::infer_schema::InferSchemaArgs),
}

pub(crate) fn run(args: InferArgs) -> ExitCode {
    let InferCommand::Schema(mut args) = args.command;
    if let Err(code) = args.subject.name_pipeline("infer schema") {
        return code;
    }
    manifest::finish(manifest::infer_schema::run(args).map(manifest::say_written))
}
