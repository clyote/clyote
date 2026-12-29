//! `clyote list`: what there is, one kind of thing at a time.
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Subcommand;
use clyote_runtime::pipeline_arg::PipelineName;

use super::update::UpdateArgs;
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
    /// List the sources: the types, the published ones and those of the project.
    #[command(alias = "manifests")]
    Sources {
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
    /// List the samples kept on this machine, and until when.
    Samples {
        /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the
        /// current folder when it is a project, else your own folder, `~/.clyote`.
        #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
        dir: Option<PathBuf>,
    },
    /// List the streams a source offers, with their schemas.
    Streams(StreamsVerb),
    /// List a pipeline's run history, newest first.
    Runs(RunsVerb),
    /// List the open and complete repairs of a pipeline.
    Repairs(RepairsVerb),
    /// List newer versions of this program and of published sources, changing nothing.
    ///
    /// It only looks: the version of this program and the newest release, and each published source
    /// the Pipelines of the project name, with the newest version this program supports and the line
    /// to write. Two GET requests of public files, with nothing of the project in them.
    Updates(UpdateArgs),
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct StreamsVerb {
    #[command(subcommand)]
    kind: StreamsKind,
}

#[derive(Subcommand)]
enum StreamsKind {
    /// List the streams a pipeline's source offers, with their schemas.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: discover::DiscoverArgs,
    },
    /// List the streams a source offers, with no pipeline.
    #[command(alias = "manifest")]
    Source {
        /// A source id `list sources` shows, `official:id@x.y.z`, an OpenAPI document or the
        /// URL of one list of an API.
        #[arg(value_name = "SOURCE")]
        source: String,
        #[command(flatten)]
        values: super::samples::source::SourceValues,
        /// Never ask for a value.
        #[arg(long)]
        yes: bool,
        /// Print the streams as JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct RunsVerb {
    #[command(subcommand)]
    kind: RunsKind,
}

#[derive(Subcommand)]
enum RunsKind {
    /// List the history of a pipeline's runs, newest first.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        /// Pipeline document whose destination stores the commit pointer.
        #[arg(long, hide = true)]
        pipeline: Option<PathBuf>,
        /// The most runs to list, newest first (1 to 100).
        #[arg(long, value_name = "N", default_value_t = 10)]
        limit: u64,
        /// Print the runs as JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct RepairsVerb {
    #[command(subcommand)]
    kind: RepairsKind,
}

#[derive(Subcommand)]
enum RepairsKind {
    /// List the open and complete repairs of a pipeline.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: repair::ListArgs,
    },
}

pub(crate) fn run(command: ListCommand, json: bool) -> ExitCode {
    match command {
        ListCommand::Pipelines(args) => pipeline::list::run(&args, json),
        ListCommand::Sources { dir } => match super::project_dir::read(dir, json) {
            Ok(dir) => source::list_command(&dir, json),
            Err(code) => code,
        },
        ListCommand::ConfigVersions => publish::list_versions(json),
        ListCommand::Destinations => destination::list_command(json),
        ListCommand::Updates(args) => super::update::run(args, json),
        ListCommand::Samples { dir } => match super::project_dir::read(dir, json) {
            Ok(dir) => super::samples::list(&dir, json),
            Err(code) => code,
        },
        ListCommand::Streams(StreamsVerb {
            kind:
                StreamsKind::Source {
                    source,
                    values,
                    yes,
                    json: asked,
                },
        }) => {
            let json = asked || json;
            let from = super::samples::source::SourceArgs::of(source, values);
            let found = match super::samples::source::held(&from, &[], yes, json) {
                Ok(found) => found,
                Err(code) => return code,
            };
            discover::discover(discover::DiscoverArgs {
                pipeline: Some(found.pipeline.clone()),
                json,
            })
        }
        ListCommand::Streams(StreamsVerb {
            kind: StreamsKind::Pipeline { name, mut args },
        }) => {
            args.json |= json;
            match name.apply(&mut args.pipeline, "list streams", args.json) {
                Ok(()) => discover::discover(args),
                Err(code) => code,
            }
        }
        ListCommand::Runs(RunsVerb {
            kind:
                RunsKind::Pipeline {
                    name,
                    mut pipeline,
                    limit,
                    json: local,
                },
        }) => {
            let json = local || json;
            match name.apply(&mut pipeline, "list runs", json) {
                Ok(()) => status::status(status::StatusArgs::newest(pipeline, limit, json)),
                Err(code) => code,
            }
        }
        ListCommand::Repairs(RepairsVerb {
            kind: RepairsKind::Pipeline { name, mut args },
        }) => match name.apply(args.pipeline_mut(), "list repairs", json) {
            Ok(()) => repair::list(args),
            Err(code) => code,
        },
    }
}
