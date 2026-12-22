//! `clyote create`: a pipeline, a manifest or a stage.
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Subcommand;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS, EXIT_USAGE};

use super::{manifest, pipeline, source};

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct CreateArgs {
    #[command(subcommand)]
    pub(crate) command: CreateCommand,
}

#[derive(Subcommand)]
pub(crate) enum CreateCommand {
    /// Connect a source to a destination; at a terminal, asks for what is missing.
    Pipeline(Box<pipeline::create::CreateArgs>),
    /// Write a source manifest from flags, an OpenAPI document or the published ones.
    Manifest(Box<ManifestArgs>),
    /// Add one transform or enrich stage to a pipeline, without reformatting the rest of its file.
    Stage(Box<pipeline::add::AddArgs>),
}

#[derive(clap::Args)]
pub(crate) struct ManifestArgs {
    #[command(flatten)]
    pub(crate) flags: manifest::create::CreateArgs,
    /// An OpenAPI 3 document: its manifest is derived, offline.
    #[arg(
        long = "from-openapi",
        value_name = "FILE",
        conflicts_with_all = ["base_url", "stream", "from_registry"]
    )]
    from_openapi: Option<PathBuf>,
    /// Download the published manifest NAME, or NAME@VERSION, into the bundle.
    #[arg(long = "from-registry", conflicts_with_all = ["base_url", "stream", "out"])]
    pub(crate) from_registry: bool,
    /// With --from-registry: the bundle, the directory that holds `manifests/` and `pipelines/`.
    #[arg(long, default_value = ".", requires = "from_registry")]
    dir: PathBuf,
}

pub(crate) fn run(args: CreateArgs, json: bool) -> ExitCode {
    match args.command {
        CreateCommand::Pipeline(inner) => pipeline::create::run(*inner, json),
        CreateCommand::Stage(inner) => pipeline::add::run(*inner, json),
        CreateCommand::Manifest(inner) => create_manifest(*inner, json),
    }
}

fn create_manifest(args: ManifestArgs, json: bool) -> ExitCode {
    let ManifestArgs {
        flags,
        from_openapi,
        from_registry,
        dir,
    } = args;
    if flags.id.is_none() && from_openapi.is_none() {
        let cli = clyote_core::product::command::CLI;
        eprintln!(
            "error: `{cli} create manifest` needs a NAME.\n\nRun '{cli} help create manifest' \
             for its arguments."
        );
        return ExitCode::from(EXIT_USAGE);
    }
    if from_registry {
        let id = flags.id.as_deref().unwrap_or_default();
        return source::pull_command(id, &dir, flags.force, json);
    }
    let written = match from_openapi {
        Some(input) => manifest::import::run(manifest::import::ImportArgs::openapi(
            input,
            flags.id,
            flags.out,
            flags.report_json,
        )),
        None => manifest::create::run(flags),
    };
    match written {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(message) => {
            eprintln!("{message}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}
