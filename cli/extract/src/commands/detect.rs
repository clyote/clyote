//! `clyote detect`: what a source does, found by asking it.
use std::process::ExitCode;

use super::manifest;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct DetectArgs {
    #[command(subcommand)]
    command: DetectCommand,
}

#[derive(clap::Subcommand)]
enum DetectCommand {
    /// Find how a stream pages with a few GET requests, and write it to the manifest.
    Pagination(manifest::detect_pagination::DetectPaginationArgs),
}

pub(crate) fn run(args: DetectArgs) -> ExitCode {
    let DetectCommand::Pagination(mut args) = args.command;
    if let Err(code) = args.subject.name_pipeline("detect pagination") {
        return code;
    }
    manifest::finish(manifest::detect_pagination::run(args).map(manifest::say_written))
}
