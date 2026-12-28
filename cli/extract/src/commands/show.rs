//! `clyote show`: one thing, by its name or its file.
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::Subcommand;
use clyote_runtime::pipeline_arg::{self, PipelineName, PipelineOption, Selector, Takes};

use super::{destination, inspect, source, state_show, status};

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct ShowArgs {
    #[command(subcommand)]
    pub(crate) command: ShowCommand,
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct StateVerb {
    #[command(subcommand)]
    kind: StateKind,
}

#[derive(Subcommand)]
enum StateKind {
    /// Show the committed state of a pipeline.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: state_show::ShowStateArgs,
    },
}

#[derive(Subcommand)]
pub(crate) enum ShowCommand {
    /// Show what a pipeline selects, its configuration and its checks, with no secret value.
    Pipeline {
        /// Its name or its file; not needed when there is only one pipeline.
        #[arg(value_name = "PIPELINE")]
        name: Option<String>,
        #[command(flatten)]
        selector: Selector,
        /// Show one stage of the pipeline: what it reads, calls and writes.
        #[arg(long, value_name = "NAME", hide = true)]
        stage: Option<String>,
    },
    /// Show one source: its streams and every value it asks for.
    #[command(alias = "manifest")]
    Source {
        /// A source id `list sources` shows, or the file of a manifest.
        #[arg(id = "name", value_name = "SOURCE")]
        target: String,
        /// The project: the directory that holds `manifests/` and `pipelines/`. Without it, the
        /// config location, else the current folder when it is a project, else your own folder,
        /// `~/.clyote`.
        #[arg(long, value_parser = crate::commands::project_dir::dir_parser())]
        dir: Option<PathBuf>,
    },
    /// Show one destination: its write modes, formats and every value its config_schema asks for.
    Destination {
        /// A destination id `list destinations` shows, or a file.
        #[arg(id = "name", value_name = "DESTINATION")]
        target: String,
    },
    /// Show the committed state of a pipeline: cursor, output schema and last committed run.
    State(StateVerb),
    /// Show one run of a pipeline.
    Run {
        /// The id of the run, or the file of a run record.
        #[arg(value_name = "RUN")]
        run: String,
        #[command(flatten)]
        pipeline: PipelineOption,
        /// Print the run as JSON.
        #[arg(long)]
        json: bool,
    },
}

/// Whether `target` is written as a file rather than an id: it has a path separator or a document
/// extension.
fn is_file(target: &str) -> bool {
    target.contains('/')
        || [".yaml", ".yml", ".json"]
            .iter()
            .any(|extension| target.ends_with(extension))
}

pub(crate) fn run(command: ShowCommand, json: bool) -> ExitCode {
    match command {
        ShowCommand::Pipeline {
            name,
            selector,
            mut stage,
        } => {
            let mut pipeline = None;
            const COMMAND: &str = "show pipeline";
            let name = PipelineName { name, selector };
            match name
                .choose_into(&mut pipeline, Takes::Stage(&mut stage), COMMAND, json)
                .and_then(|()| pipeline_arg::require(pipeline, COMMAND))
            {
                Ok(path) => match stage {
                    Some(stage) => ExitCode::from(super::stages::show(&path, &stage, json)),
                    None => inspect::file(&path, json),
                },
                Err(code) => code,
            }
        }
        ShowCommand::Source { target, dir } => {
            if is_file(&target) {
                inspect::file(Path::new(&target), json)
            } else {
                match super::project_dir::read(dir, json) {
                    Ok(dir) => source::describe_command(&target, &dir, json),
                    Err(code) => code,
                }
            }
        }
        ShowCommand::Destination { target } => {
            if is_file(&target) {
                inspect::file(Path::new(&target), json)
            } else {
                destination::describe_command(&target, json)
            }
        }
        ShowCommand::State(StateVerb {
            kind: StateKind::Pipeline { name, mut args },
        }) => {
            args.json |= json;
            const COMMAND: &str = "show state";
            match name.apply(&mut args.pipeline, COMMAND, args.json) {
                Ok(()) => match pipeline_arg::require(args.pipeline.clone(), COMMAND) {
                    Ok(_) => state_show::show_state(args),
                    Err(code) => code,
                },
                Err(code) => code,
            }
        }
        ShowCommand::Run {
            run,
            pipeline,
            json: local,
        } => {
            let json = local || json;
            if is_file(&run) {
                return inspect::file(Path::new(&run), json);
            }
            match pipeline.resolve("show run", json) {
                Ok(pipeline) => status::status(status::StatusArgs::one(pipeline, run, json)),
                Err(code) => code,
            }
        }
    }
}
