//! `clyote list`: what there is, one kind of thing at a time.
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Subcommand;
use clyote_runtime::pipeline_arg::PipelineName;

use super::{destination, discover, pipeline, publish, repair, source, status};

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct ListArgs {
    #[command(subcommand)]
    pub(crate) command: ListCommand,
}

#[derive(Subcommand)]
pub(crate) enum ListCommand {
    /// List the pipeline files of the project, without contacting anything.
    Pipelines(pipeline::list::ListArgs),
    /// List the source types, the published manifests and the ones under the project's manifests folder.
    #[command(alias = "sources")]
    Manifests {
        /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the
        /// config location, else the current folder when it is a project, else your own folder,
        /// `~/.clyote`.
        #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
        dir: Option<PathBuf>,
    },
    /// List the versions of the config published at the config location.
    ConfigVersions,
    /// List the destinations in the catalog, and whether this build can run each.
    Destinations,
    /// List the streams a pipeline's source offers, with their schemas.
    Streams {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: discover::DiscoverArgs,
    },
    /// List the newest runs of a pipeline.
    Runs {
        #[command(flatten)]
        name: PipelineName,
        /// Pipeline document whose destination stores the commit pointer.
        #[arg(long, hide = true)]
        pipeline: Option<PathBuf>,
        /// The most runs to list, newest first (1 to 100).
        #[arg(long, default_value_t = 10)]
        limit: u64,
        /// Print the runs as JSON.
        #[arg(long)]
        json: bool,
    },
    /// List the open and complete repairs of a pipeline.
    Repairs {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: repair::ListArgs,
    },
}

pub(crate) fn run(command: ListCommand, json: bool) -> ExitCode {
    match command {
        ListCommand::Pipelines(args) => pipeline::list::run(&args, json),
        ListCommand::Manifests { dir } => match super::project_dir::read(dir, json) {
            Ok(dir) => source::list_command(&dir, json),
            Err(code) => code,
        },
        ListCommand::ConfigVersions => publish::list_versions(json),
        ListCommand::Destinations => destination::list_command(json),
        ListCommand::Streams { name, mut args } => {
            args.json |= json;
            match name.apply(&mut args.pipeline, "list streams", args.json) {
                Ok(()) => discover::discover(args),
                Err(code) => code,
            }
        }
        ListCommand::Runs {
            name,
            mut pipeline,
            limit,
            json: local,
        } => {
            let json = local || json;
            match name.apply(&mut pipeline, "list runs", json) {
                Ok(()) => status::status(status::StatusArgs::newest(pipeline, limit, json)),
                Err(code) => code,
            }
        }
        ListCommand::Repairs { name, mut args } => {
            match name.apply(args.pipeline_mut(), "list repairs", json) {
                Ok(()) => repair::list(args),
                Err(code) => code,
            }
        }
    }
}
