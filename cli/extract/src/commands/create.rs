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
    ///
    /// From a URL or a document, the API is then read for where the records are, how it pages and
    /// what a record holds. --offline contacts no API.
    Manifest(Box<ManifestArgs>),
    /// Add one transform or enrich stage to a pipeline, without reformatting the rest of its file.
    Stage(Box<pipeline::add::AddArgs>),
}

#[derive(clap::Args)]
pub(crate) struct ManifestArgs {
    #[command(flatten)]
    pub(crate) flags: manifest::create::CreateArgs,
    /// An OpenAPI 3 document, a file or an `https://` URL: the manifest is derived from it, and the
    /// other flags say what differs.
    #[arg(
        long = "from-openapi",
        value_name = "FILE|URL",
        conflicts_with = "from_registry"
    )]
    from_openapi: Option<String>,
    /// Download the published manifest MANIFEST, or MANIFEST@VERSION, into the project.
    #[arg(
        long = "from-registry",
        conflicts_with_all = [
            "base_url", "stream", "records_path", "param", "header", "primary_key", "auth",
            "auth_header", "auth_param", "documentation", "out", "report_json",
        ]
    )]
    pub(crate) from_registry: bool,
    /// The project: the directory that holds `manifests/` and `pipelines/`.
    #[arg(long, default_value = ".", conflicts_with = "out")]
    dir: PathBuf,
    /// Say what would be written, and write nothing. The manifest goes to standard output.
    #[arg(long)]
    plan: bool,
    /// Contact nothing: write only what the flags or the document say, without reading the API.
    #[arg(long, conflicts_with = "from_registry")]
    offline: bool,
    /// A non-secret value the API is read with, NAME=VALUE. Repeatable.
    #[arg(
        long = "source-value",
        value_name = "NAME=VALUE",
        conflicts_with_all = ["from_registry", "offline"]
    )]
    source_value: Vec<String>,
    /// A secret the API is read with, as a reference: NAME=env:VARIABLE. Repeatable.
    #[arg(
        long = "source-secret",
        value_name = "NAME=REFERENCE",
        conflicts_with_all = ["from_registry", "offline"]
    )]
    source_secret: Vec<String>,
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
        mut flags,
        from_openapi,
        from_registry,
        dir,
        plan,
        offline,
        source_value,
        source_secret,
    } = args;
    let needs_name = |of: &str| {
        let cli = clyote_core::product::command::CLI;
        let help = format!("{cli} help create manifest");
        let message = format!(
            "error: `{cli} create manifest` needs a MANIFEST{of}.\n\nRun '{help}' for its arguments."
        );
        if json {
            let refusal = serde_json::json!({
                "error": "usage",
                "message": message,
                "help": ["create", "manifest"],
                "help_command": help,
            });
            eprintln!("{refusal}");
        } else {
            eprintln!("{}", clyote_runtime::view::refusal(&message));
        }
        ExitCode::from(EXIT_USAGE)
    };
    if flags.report_json {
        eprintln!("`--report-json` is now `--json`; the old name goes away in a later release.");
    }
    // The former name keeps its report on standard error.
    flags.document = json && !flags.report_json;
    flags.report_json |= json;
    // With `--json` a refusal that is a sentence alone is a JSON object too.
    let document = flags.document;
    let refuse = |message: &str| {
        if document {
            refused(&manifest::refusal_as_json(message))
        } else {
            refused(message)
        }
    };
    if flags.id.is_none() && from_openapi.is_none() {
        return needs_name("");
    }
    if from_registry {
        let id = flags.id.as_deref().unwrap_or_default();
        return source::pull_command(id, &dir, flags.force, plan, json);
    }
    // The look at the API reads the `.env` of the project written to.
    clyote_core::secrets::dotenv::pin(&dir);
    let api = manifest::look::Api {
        offline,
        source_value,
        source_secret,
        ..Default::default()
    };
    let written = match from_openapi {
        Some(location) => {
            // A file names the manifest when MANIFEST is not given; an address has no name of its own.
            let fetched = if manifest::openapi::is_address(&location) {
                if api.offline {
                    return refuse(
                        "--offline contacts nothing: download the document and give the file to --from-openapi.",
                    );
                }
                if flags.id.is_none() {
                    return needs_name(" with the URL of a document");
                }
                match manifest::openapi::fetch(&location) {
                    Ok(fetched) => Some(fetched),
                    Err(message) => return refuse(&message),
                }
            } else {
                None
            };
            manifest::import::run(manifest::import::ImportArgs {
                address: fetched.as_ref().map(|_| location.clone()),
                input: fetched
                    .as_ref()
                    .map_or_else(|| PathBuf::from(&location), |found| found.file.clone()),
                dir,
                plan,
                api,
                flags,
            })
        }
        None => manifest::create::run(flags, &dir, plan, &api),
    };
    match written {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(message) => refuse(&message),
    }
}

fn refused(message: &str) -> ExitCode {
    eprintln!("{}", clyote_runtime::view::refusal(message));
    ExitCode::from(EXIT_NOT_STARTED)
}
