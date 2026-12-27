//! The `clyote` command surface for extract and load: argument parsing, adapter composition,
//! destination registration, and command dispatch. Each command lives in `commands`, and [`run`] is
//! the whole of it.
// A closed standard error is not a failure (`errln!`). Before every `mod`, so each has it.
macro_rules! eprintln {
    ($($arg:tt)*) => { clyote_core::errln!($($arg)*) };
}
macro_rules! eprint {
    ($($arg:tt)*) => { clyote_core::err!($($arg)*) };
}

#[cfg(test)]
#[path = "../tests/unit/command_grammar.rs"]
mod command_grammar_tests;
#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;
mod commands;
#[cfg(test)]
#[path = "../tests/unit/suggested_commands.rs"]
mod suggested_commands_tests;
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

use clyote_runtime::config_location;
use clyote_runtime::help::is_experimental;
use clyote_runtime::pipeline_arg::{PipelineName, Refused, Selector, Takes};
use clyote_runtime::view::{self, LogFormat};
use std::{ffi::OsString, process::ExitCode};

use clap::{CommandFactory, Parser, Subcommand};
use commands::check::CheckArgs;
use commands::create::{CreateArgs, CreateCommand};
use commands::detect::DetectArgs;
use commands::execute::SampleArgs;
use commands::export::ExportArgs;
use commands::help::HelpArgs;
use commands::infer::InferArgs;
use commands::list::ListArgs;
use commands::publish::PublishArgs;
use commands::query::QueryArgs;
use commands::read::ReadArgs;
use commands::remove::RemoveArgs;
use commands::repair::RepairArgs;
use commands::reset::ResetArgs;
use commands::run::RunArgs;
use commands::serve::ServeArgs;
use commands::show::ShowArgs;
use commands::status::StatusArgs;
use commands::update::UpdateArgs;
pub use commands::update::notice::UpdateNotice;
use commands::validate::ValidateArgs;

/// The headings of `clyote --help` and the commands under each, in order.
pub(crate) const HELP_GROUPS: &[(&str, &[&str])] = &[
    (
        "Describe",
        &["create", "remove", "list", "show", "detect", "infer"],
    ),
    ("Check", &["validate", "check", "sample"]),
    ("Run", &["run", "serve", "status"]),
    ("Share", &["publish"]),
    ("Data", &["export", "query", "repair", "reset"]),
    ("Tools", &["enrich", "ops", "mcp", "update"]),
    ("Help", &["explain", "completions", "help"]),
];

/// The heading of the options every command takes, listed after its own.
const GLOBAL: &str = "Global options";

/// What `clyote` alone prints: where to start, as the installer says it.
const START: &str = "\
Start here:
  clyote create pipeline <name>   say where the data comes from and where it goes
  clyote sample <name>            read one page, writing no data
  clyote run <name>               load the data

All commands: clyote --help
Documentation: https://clyote.com/docs/";

/// `clyote --help`: the commands under their headings, one line each.
fn help_template() -> String {
    let commands = Command::augment_subcommands(clap::Command::new("commands"));
    let mut text = String::from("{about-with-newline}\n{usage-heading} {usage}\n");
    for (heading, names) in HELP_GROUPS {
        text.push_str(&format!("\n{heading}:\n"));
        for name in *names {
            let about = commands
                .find_subcommand(name)
                .and_then(clap::Command::get_about)
                .map(ToString::to_string)
                .unwrap_or_default();
            let label = if is_experimental(clyote_core::product::binary::CLI, &[name]) {
                " (experimental)"
            } else {
                ""
            };
            text.push_str(&format!("  {name:<11} {about}{label}\n"));
        }
    }
    text.push_str("\nOptions:\n{options}{after-help}");
    text
}

#[derive(Parser)]
#[command(
    name = clyote_core::product::binary::CLI,
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Extract data from APIs, transform it with SQL and enrich it with models",
    help_template = help_template()
)]
pub(crate) struct Cli {
    /// Level of the structured events on stderr: `error`, `warn`, `info` (the default) or
    /// `debug`. Overrides `CLYOTE_LOG_LEVEL`.
    #[arg(long, alias = "log_level", global = true, help_heading = GLOBAL, value_name = "LEVEL")]
    log_level: Option<String>,
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true, help_heading = GLOBAL)]
    json: bool,
    /// Suppress non-error progress and info logs on stderr (mirrors `CLYOTE_QUIET=1`).
    #[arg(long, short = 'q', global = true, help_heading = GLOBAL)]
    quiet: bool,
    /// How events and errors are written: `auto` writes steps for a person at a terminal, log
    /// lines there when a level is named, and JSON lines otherwise.
    #[arg(
        long,
        global = true,
        help_heading = GLOBAL,
        value_enum,
        default_value_t,
        value_name = "FORMAT",
        hide_default_value = true
    )]
    log_format: LogFormat,
    /// Print hashes and memory estimates in the lines for people too.
    #[arg(long, global = true, help_heading = GLOBAL)]
    verbose: bool,
    /// Accepted, and changes nothing: the project's `.env` is read without it. `serve` never
    /// reads it.
    #[arg(long, global = true, help_heading = GLOBAL)]
    #[allow(dead_code, reason = "scripts that pass it keep working")]
    dotenv: bool,
    /// Read pipelines and manifests from a folder, or from the version published at a `gs://`,
    /// `s3://`, `az://` or `postgres://` address. Overrides `CLYOTE_CONFIG_LOCATION`.
    /// Experimental.
    #[arg(long, global = true, help_heading = GLOBAL, value_name = "LOCATION")]
    config_location: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write a pipeline, a manifest or a stage.
    Create(CreateArgs),
    /// Remove a pipeline, a manifest or a stage; data and state stay.
    Remove(RemoveArgs),
    /// List pipelines, manifests, destinations, streams, runs or repairs.
    List(ListArgs),
    /// Show a pipeline, manifest, destination, state or run.
    Show(ShowArgs),
    /// Find how an API pages, and write it to the manifest.
    Detect(DetectArgs),
    /// Infer each stream's schema, and write it to the manifest.
    Infer(InferArgs),
    /// Check a pipeline, a manifest, a project or everything, offline.
    ///
    /// The word after `validate` says what is checked: a pipeline with the source and destination
    /// it names, a manifest alone, or a serve project with every pipeline it lists. Without a word,
    /// every pipeline and every manifest under manifests/ is checked. A published source the
    /// project lacks is downloaded first; otherwise nothing is read from the network or a cloud.
    Validate(ValidateArgs),
    /// Reach a pipeline's source and destination, writing no data.
    Check {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: CheckArgs,
    },
    /// Read a few pages and check their schema, writing no data.
    Sample {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: SampleArgs,
    },
    /// Read a pipeline's streams and commit them to its destination.
    Run {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: RunArgs,
    },
    /// Run pipelines on requests, or on schedules with --serve-project.
    ///
    /// `serve PIPELINE` answers requests and starts no run on a timer: a scheduler outside, such as
    /// cron or an orchestrator, calls `POST /run`. `serve --serve-project FILE` hosts the
    /// pipelines the file lists and starts their runs itself, from `schedule` or
    /// `interval_seconds`. `serve PIPELINE --rules FILE` runs a transform stage when an upstream
    /// pipeline commits.
    #[command(args_conflicts_with_subcommands = true)]
    Serve {
        #[command(subcommand)]
        command: Option<ServeCommand>,
        /// Its name or its file; not needed when there is only one pipeline.
        #[arg(
            id = "name",
            value_name = "PIPELINE",
            conflicts_with_all = ["pipeline", "serve_project"]
        )]
        name: Option<String>,
        #[command(flatten)]
        selector: Selector,
        #[command(flatten)]
        args: Box<ServeArgs>,
        #[command(flatten)]
        events: commands::serve::events::CommitEvents,
    },
    /// Show the last run of a pipeline.
    Status {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: StatusArgs,
    },
    /// Write committed records to files, or print them.
    Export {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: ExportArgs,
    },
    /// Ask committed tables in SQL, writing nothing.
    ///
    /// Experimental: one SELECT over the streams of the pipeline and the tables its stages
    /// write. It reads all of each table it names, or refuses.
    Query(QueryArgs),
    /// Extract a past period of a stream again.
    ///
    /// It needs the stream, as PIPELINE.STREAM; only `--abandon` takes the pipeline alone.
    Repair(Box<RepairArgs>),
    /// Give up committed state, so that data is read again.
    Reset(ResetArgs),
    /// Publish a project's config for every run to read.
    Publish(PublishArgs),
    // The command surfaces beside extract and load. The product binary runs a surface it holds
    // before anything here reads the arguments; this `run` hands the process to the executable
    // beside it when the word is the first argument and the surface is not held. The variants exist
    // for the listing in `--help` and `help --json`, and for the refusal of an option written
    // before the word (`CommandTelemetry::Skipped`: nothing of them is observed here).
    // Its commands are what `run`, `validate` and `show` become over stages.
    #[command(hide = true)]
    Transform {
        #[arg(
            value_name = "ARGS",
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        args: Vec<String>,
    },
    /// Evaluate models, propose labels and release budget.
    Enrich {
        /// Arguments of `clyote enrich`, as `clyote enrich eval PIPELINE` passes `eval PIPELINE`
        #[arg(
            value_name = "ARGS",
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        args: Vec<String>,
    },
    /// Clean up and audit what a destination stores.
    Ops {
        /// Arguments of `clyote ops`, as `clyote ops clean orders` passes `clean orders`
        #[arg(
            value_name = "ARGS",
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        args: Vec<String>,
    },
    /// Serve AI agents over MCP; `mcp install` adds it to AI clients.
    Mcp {
        /// Arguments of `clyote mcp`, as `clyote mcp --workdir DIR` passes `--workdir DIR`
        #[arg(
            value_name = "ARGS",
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        args: Vec<String>,
    },
    /// Only look for newer versions; change nothing.
    ///
    /// It only looks: the version of this program and the newest release, and each published source
    /// the Pipelines of the project name, with the newest version this program supports and the line
    /// to write. Two GET requests of public files, with nothing of the project in them.
    Update(UpdateArgs),
    /// Explain a diagnostic code and how to resolve it.
    Explain {
        /// The code as a refusal prints it, such as `CLY-CLI-PIPELINE-REQUIRED`.
        #[arg(value_name = "CODE")]
        code: String,
    },
    /// Print shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Print help for a command or a kind, or the command tree as JSON.
    Help(HelpArgs),
}

#[derive(Subcommand)]
enum ServeCommand {
    /// Print the digest form of a serve token read from standard input, for the serve token digest
    /// variables.
    TokenDigest(commands::serve_token_digest::ServeTokenDigestArgs),
}

/// Effect and document annotations for every visible leaf command of `clyote`.
///
/// Kept right beside `Command`; the drift test checks that every visible leaf in `Cli::command()`
/// has an entry here, every entry matches a visible leaf, and every `effect_flags` flag exists.
pub(crate) const COMMAND_ANNOTATIONS: &[clyote_runtime::help::CommandAnnotation] = {
    use clyote_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["create", "pipeline"],
            takes_documents: &[
                "pipeline:writes",
                "source_manifest:writes",
                "destination_manifest:reads",
            ],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["create", "manifest"],
            takes_documents: &["source_manifest:writes"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["create", "stage"],
            takes_documents: &["pipeline:writes", "source_manifest:reads"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["remove", "pipeline"],
            takes_documents: &["pipeline:writes"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["remove", "manifest"],
            takes_documents: &["source_manifest:writes", "pipeline:reads"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["remove", "stage"],
            takes_documents: &["pipeline:writes"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["remove", "sample"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["list", "pipelines"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["list", "manifests"],
            takes_documents: &["source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["list", "config-versions"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["list", "destinations"],
            takes_documents: &["destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["list", "streams"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["list", "runs"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["list", "repairs"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["show", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["show", "manifest"],
            takes_documents: &["source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["show", "destination"],
            takes_documents: &["destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["show", "state"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["show", "run"],
            takes_documents: &["pipeline:reads", "run_record:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["detect", "pagination"],
            takes_documents: &[
                "source_manifest:reads",
                "source_manifest:writes",
                "pipeline:reads",
            ],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["infer", "schema"],
            takes_documents: &[
                "source_manifest:reads",
                "source_manifest:writes",
                "pipeline:reads",
            ],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["validate"],
            takes_documents: &["pipeline:reads", "serve_project:reads", "manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["validate", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["validate", "manifest"],
            takes_documents: &["manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["validate", "project"],
            takes_documents: &["serve_project:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["check"],
            takes_documents: &["pipeline:reads", "destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[("--record", Effect::WritesFiles)],
            reaches: &[Reach::Source, Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["sample"],
            takes_documents: &["pipeline:reads", "source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[("--record", Effect::WritesFiles)],
            reaches: &[Reach::Source, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["serve"],
            takes_documents: &["pipeline:reads", "serve_project:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["serve", "token-digest"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["status"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["export"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--out", Effect::WritesFiles)],
            reaches: &[Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["query"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["reset", "state"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["publish", "config"],
            takes_documents: &[
                "pipeline:reads",
                "source_manifest:reads",
                "destination_manifest:reads",
            ],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Registry],
            unavailable_feature: None,
        },
        // The forwarding commands carry the strongest effect of the executable they start: what
        // `help --json` says of them must not read as safer than what the sibling can do.
        Ann {
            path: &["enrich"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["ops"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["mcp"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["update"],
            takes_documents: &["pipeline:reads", "source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Registry],
            unavailable_feature: None,
        },
        Ann {
            path: &["explain"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["completions"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["help"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
    ]
};

// How a command of `clyote` is covered by telemetry (`CommandTelemetry`) is shared with the
// companion binaries: `clyote_runtime::telemetry`. The table below sits right beside
// [`COMMAND_ANNOTATIONS`]; the drift test checks that every visible leaf has exactly one entry here.
use clyote_runtime::telemetry::{CommandTelemetry, observed};

/// The telemetry of every visible leaf command, by its path. An operation is `clyote.` and the
/// path with dots, and `_` for `-`, so the span of `detect pagination` is
/// `clyote.detect.pagination`.
pub(crate) const COMMAND_TELEMETRY: &[(&[&str], CommandTelemetry)] = &[
    (&["create", "pipeline"], observed("clyote.create.pipeline")),
    (&["create", "manifest"], observed("clyote.create.manifest")),
    (&["create", "stage"], observed("clyote.create.stage")),
    (
        &["remove", "pipeline"],
        observed(clyote_core::product::telemetry::REMOVE_PIPELINE),
    ),
    (
        &["remove", "manifest"],
        observed(clyote_core::product::telemetry::REMOVE_MANIFEST),
    ),
    (
        &["remove", "stage"],
        observed(clyote_core::product::telemetry::REMOVE_STAGE),
    ),
    (
        &["remove", "sample"],
        observed(clyote_core::product::telemetry::REMOVE_SAMPLE),
    ),
    (&["list", "pipelines"], observed("clyote.list.pipelines")),
    (&["list", "manifests"], observed("clyote.list.manifests")),
    (
        &["list", "config-versions"],
        observed(clyote_core::product::telemetry::LIST_CONFIG_VERSIONS),
    ),
    (
        &["list", "destinations"],
        observed("clyote.list.destinations"),
    ),
    (&["list", "streams"], observed("clyote.list.streams")),
    (&["list", "runs"], observed("clyote.list.runs")),
    (&["list", "repairs"], observed("clyote.list.repairs")),
    (&["show", "pipeline"], observed("clyote.show.pipeline")),
    (&["show", "manifest"], observed("clyote.show.manifest")),
    (
        &["show", "destination"],
        observed("clyote.show.destination"),
    ),
    (&["show", "state"], observed("clyote.show.state")),
    (&["show", "run"], observed("clyote.show.run")),
    (
        &["detect", "pagination"],
        observed("clyote.detect.pagination"),
    ),
    (&["infer", "schema"], observed("clyote.infer.schema")),
    (
        &["validate"],
        CommandTelemetry::Observed {
            operation: "clyote.validate",
            start_failure_class: "validation",
        },
    ),
    (
        &["validate", "pipeline"],
        CommandTelemetry::Observed {
            operation: clyote_core::product::telemetry::VALIDATE_PIPELINE,
            start_failure_class: "validation",
        },
    ),
    (
        &["validate", "manifest"],
        CommandTelemetry::Observed {
            operation: clyote_core::product::telemetry::VALIDATE_MANIFEST,
            start_failure_class: "validation",
        },
    ),
    (
        &["validate", "project"],
        CommandTelemetry::Observed {
            operation: clyote_core::product::telemetry::VALIDATE_PROJECT,
            start_failure_class: "validation",
        },
    ),
    (&["check"], observed("clyote.check")),
    (&["sample"], observed("clyote.sample")),
    (&["run"], CommandTelemetry::Own),
    (&["serve"], CommandTelemetry::Own),
    (
        &["serve", "token-digest"],
        observed("clyote.serve.token_digest"),
    ),
    (&["status"], observed("clyote.status")),
    (&["export"], CommandTelemetry::Skipped),
    (&["query"], CommandTelemetry::Skipped),
    (&["repair"], observed("clyote.repair")),
    (&["reset", "state"], observed("clyote.reset.state")),
    (
        &["publish", "config"],
        observed(clyote_core::product::telemetry::PUBLISH_CONFIG),
    ),
    (&["enrich"], CommandTelemetry::Skipped),
    (&["ops"], CommandTelemetry::Skipped),
    (&["mcp"], CommandTelemetry::Skipped),
    (
        &["update"],
        observed(clyote_core::product::telemetry::UPDATE),
    ),
    (&["explain"], CommandTelemetry::Skipped),
    (&["completions"], CommandTelemetry::Skipped),
    (&["help"], CommandTelemetry::Skipped),
];

/// The subcommand names the arguments select, outermost first, as Clap resolved them (an alias or
/// a flag before the command does not change it). Empty when the arguments do not parse.
fn invoked_path(args: &[std::ffi::OsString]) -> Vec<String> {
    clyote_runtime::telemetry::invoked_path(Cli::command(), args)
}

/// The telemetry of the leaf command `path` names; `None` for a hidden stub (a command that moved).
fn telemetry_of(path: &[String]) -> Option<&'static CommandTelemetry> {
    clyote_runtime::telemetry::telemetry_of(COMMAND_TELEMETRY, path)
}

/// Register every destination adapter this binary compiles in with the core,
/// and declare each adapter (source or destination) its Cargo features left
/// out, so configuration and control state that select it fail naming the
/// feature. Idempotent; configuration loading and control-record reads rely on
/// it.
fn register_destinations() -> Result<(), &'static str> {
    // Every destination of this build, the Iceberg rules and secret syntaxes it loads with, the
    // database sources, and the `clyote-view` source, whose origin is read through the store of its
    // destination.
    clyote_destinations::register()?;
    #[cfg(feature = "sheets")]
    clyote_sheets::register().map_err(|_| "Google Sheets source registration rejected")?;
    #[cfg(not(feature = "http"))]
    clyote_core::adapters::register_source_not_compiled("http");
    Ok(())
}

const ADAPTER_REGISTRATION_FAILED: &str = "CLY-DESTINATION-REGISTRATION-FAILED";

fn register_for_validation() -> Result<(), clyote_core::ValidationFailure> {
    register_destinations().map_err(|message| {
        clyote_core::ValidationFailure(vec![clyote_core::diagnostic(
            ADAPTER_REGISTRATION_FAILED,
            "configuration",
            "",
            message,
        )])
    })
}

fn registration_failure_exit(message: &str) -> ExitCode {
    eprintln!("{ADAPTER_REGISTRATION_FAILED} {message}");
    ExitCode::from(clyote_runtime::exit::EXIT_NOT_STARTED)
}

#[cfg(test)]
#[test]
fn adapter_registration_failure_exits_as_not_started() {
    assert_eq!(
        crate::registration_failure_exit("test adapter registration rejected"),
        std::process::ExitCode::from(clyote_runtime::exit::EXIT_NOT_STARTED)
    );
}

/// The word of a command that hands the process over to a sibling executable, when `command` is
/// one. Only an option written before the word gets here (`clyote --json transform`).
fn forwarded_word(command: &Command) -> Option<&'static str> {
    match command {
        Command::Transform { .. } => Some("transform"),
        Command::Enrich { .. } => Some("enrich"),
        Command::Ops { .. } => Some("ops"),
        Command::Mcp { .. } => Some("mcp"),
        _ => None,
    }
}

/// Run `clyote` with `args`, the program name first. It is the whole of a process: it installs the
/// panic hook, settles the log level and starts the telemetry, each of which a process has once.
pub fn run(args: Vec<OsString>) -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `clyote_panic` line.
    clyote_runtime::panic_hook::install();
    // A refusal of the words themselves is worded for whoever reads it.
    view::settle_words(&args, clyote_core::product::env::LOG_LEVEL);
    if let Some(code) = clyote_runtime::cli::refuse_child_command(&args) {
        return code;
    }
    if let Some(code) = commands::kinds::refusal(&args) {
        return code;
    }
    let args = clyote_runtime::cli::named(args, clyote_core::product::binary::CLI);
    // Not the whole list of commands: the three to begin with.
    if args.len() == 1 {
        eprintln!("{START}");
        return ExitCode::from(clyote_runtime::exit::EXIT_USAGE);
    }
    // `clyote-transform|enrich|ops|mcp ...` becomes another executable of the same release, before
    // anything is parsed, logged or exported: that executable does all of that itself. The `clyote`
    // binary comes here only for a word it does not run itself: a surface it leaves out, or one
    // `CLYOTE_<TOOL>_BIN` names another executable for.
    if let Some(tool) = args
        .get(1)
        .and_then(|word| clyote_runtime::companion::forward::tool_for(word))
    {
        return clyote_runtime::companion::forward::forward(tool, args[2..].to_vec());
    }
    // `clyote NAME` of a Pipeline or a source says the command to write.
    if let Some(code) = commands::first_use::not_a_command(&args) {
        return code;
    }
    let mut cli = match clyote_runtime::cli::parse_cli::<Cli>(&args) {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    if let Command::Serve { args: serve, .. } = &mut cli.command {
        serve.given = given_to_serve(&args);
    }
    // Before any other effect: an invalid level refuses the command with exit code 2. The archive
    // writer's collection warnings go through the same level filter as every event.
    if let Err(code) = clyote_runtime::cli::start_logging(
        &clyote_runtime::cli::RUNTIME_LOG,
        cli.log_level.as_deref(),
        cli.quiet,
    ) {
        return code;
    }
    settle_view(&cli);
    // A location is read by the first command that looks a name up in it, and its temporary copy
    // goes when this function returns.
    install_config_location();
    let _copy = config_location::Cleanup;
    config_location::set_flag(cli.config_location.clone());
    config_location::set_quiet(cli.quiet || view::program_asked());
    // The exporters start once per process: through the wrapper for a command it observes, through
    // a downloading `create manifest` for itself, and only as the log export otherwise (`run` and `serve` start
    // their own providers beside it).
    let telemetry = telemetry_of(&invoked_path(&args));
    let own = starts_own_telemetry(&cli.command);
    if !own && matches!(telemetry, Some(CommandTelemetry::Observed { .. })) {
        let _telemetry = clyote_runtime::cli::start_telemetry(
            clyote_core::product::binary::CLI,
            env!("CARGO_PKG_VERSION"),
        );
        // Said before the exporters of the guard above end.
        let _dotenv = clyote_runtime::dotenv_note::SaidAtEnd;
        return clyote_runtime::cli::run_observed(telemetry, || dispatch(cli));
    }
    // A sample sends no telemetry: not even the log export is started for one.
    let sample = matches!(&cli.command, Command::Run { args, .. } if args.of_a_sample());
    let _logs = (!own && !sample).then(|| {
        clyote_runtime::telemetry::LogExport::from_environment(
            clyote_core::product::binary::CLI,
            env!("CARGO_PKG_VERSION"),
        )
    });
    // Said before the log export above ends.
    let _dotenv = clyote_runtime::dotenv_note::SaidAtEnd;
    dispatch(cli)
}

/// Which options of `serve` the words gave: clap fills the others with their defaults, which
/// `settings.yaml` comes before.
fn given_to_serve(args: &[OsString]) -> commands::serve::Given {
    let matches = Cli::command().try_get_matches_from(args).ok();
    let serve = matches
        .as_ref()
        .and_then(|matches| matches.subcommand_matches("serve"));
    let given = |id: &str| {
        serve.and_then(|serve| serve.value_source(id))
            == Some(clap::parser::ValueSource::CommandLine)
    };
    commands::serve::Given {
        port: given("port"),
        max_active_runs: given("max_active_runs"),
    }
}

/// Gives the process the stores a config location can name, the way to the published sources and
/// the way to tell that a name is one. A surface other than this one calls it too, since it may
/// look a name up.
pub fn install_config_location() {
    clyote_destinations::install_config_stores();
    commands::official::install();
    commands::first_use::install();
}

/// The commands that write the files of a project: a config location is where published files are
/// read, so none applies to them. `remove sample` writes none, and looks a name up as `run` does.
fn writes_project_files(command: &Command) -> Option<&'static str> {
    match command {
        Command::Create(_) => Some("create"),
        Command::Remove(args) if !args.removes_a_sample() => Some("remove"),
        Command::Detect(_) => Some("detect"),
        Command::Infer(_) => Some("infer"),
        _ => None,
    }
}

/// Who reads this process: every command but `serve`, whose events are its output, and the words
/// another surface answers, has steps for a person at a terminal. The events of `serve` are log
/// lines there.
fn settle_view(cli: &Cli) {
    let has_view = !matches!(
        cli.command,
        Command::Serve { .. }
            | Command::Transform { .. }
            | Command::Enrich { .. }
            | Command::Ops { .. }
            | Command::Mcp { .. }
    );
    view::settle(view::Asked {
        format: cli.log_format,
        has_view,
        json: cli.json || view::program_asked(),
        level_named: matches!(cli.command, Command::Serve { .. })
            || cli.log_level.is_some()
            || std::env::var_os(clyote_core::product::env::LOG_LEVEL).is_some(),
        verbose: cli.verbose,
    });
}

/// Whether the command starts the process telemetry itself (a `create manifest` that copies a
/// published one does), so the log export must not start a second time.
fn starts_own_telemetry(command: &Command) -> bool {
    cfg!(feature = "http")
        && matches!(
            command,
            Command::Create(CreateArgs {
                command: CreateCommand::Manifest(manifest),
            }) if manifest.copies_published()
        )
}

/// The command, after the logging level and the telemetry are settled. The early returns are the
/// commands that need no adapter; the observed ones are inside the wrapper in [`run`], so their
/// refusals are counted too.
fn dispatch(cli: Cli) -> ExitCode {
    if let Some(word) = forwarded_word(&cli.command) {
        return commands::companion::options_before(word, cli.json);
    }
    if let Command::Explain { code } = &cli.command {
        return commands::explain::run(code, cli.json);
    }
    if let Command::Help(args) = &cli.command {
        return commands::help::run(args, cli.json);
    }
    if let Command::Serve {
        command: Some(ServeCommand::TokenDigest(args)),
        ..
    } = &cli.command
    {
        return commands::serve_token_digest::run(args);
    }
    if let Err(message) = register_destinations() {
        return registration_failure_exit(message);
    }
    if let Some(word) = writes_project_files(&cli.command) {
        if config_location::has_flag() {
            return config_location::Refusal::new(
                config_location::LOCATION_INVALID,
                format!(
                    "`{word}` writes the files of a project and takes no --config-location: run \
                     it in the project, then `{} publish config`.",
                    clyote_core::product::command::CLI
                ),
            )
            .exit(cli.json);
        }
        config_location::ignore();
    }
    match cli.command {
        Command::Create(args) => commands::create::run(args, cli.json),
        Command::Remove(args) => commands::remove::run(args, cli.json),
        Command::List(args) => commands::list::run(args.command, cli.json),
        Command::Show(args) => commands::show::run(args.command, cli.json),
        Command::Detect(args) => commands::detect::run(args, cli.json),
        Command::Infer(args) => commands::infer::run(args, cli.json),
        Command::Check { name, mut args } => {
            args.execution.json |= cli.json;
            let json = args.execution.json;
            match name.apply(&mut args.execution.pipeline, "check", json) {
                Ok(()) => commands::check::run(args),
                Err(code) => code,
            }
        }
        Command::Sample { name, mut args } => {
            let json = args.execution.json || cli.json;
            if args.from.source.is_some() {
                return commands::samples::source::look(&name, args, json);
            }
            let taken = Takes::Stage(&mut args.stage);
            match name.apply_to(&mut args.execution.pipeline, taken, "sample", json) {
                Ok(()) if let Some(message) = args.stage_refusal() => {
                    Refused::Said(message.to_owned()).print(json)
                }
                Ok(()) if args.all => commands::read::read(ReadArgs {
                    pipeline: args.execution.pipeline,
                    state: args.state,
                }),
                Ok(())
                    if args.execution.pipeline.is_none()
                        && !json
                        && let Some(code) = commands::first_use::nothing_to_sample() =>
                {
                    code
                }
                Ok(()) => commands::execute::sample(args, json),
                Err(code) => code,
            }
        }
        Command::Run { name, args } => commands::run::run(name, args),
        Command::Publish(args) => commands::publish::run(args, cli.json),
        Command::Update(args) => commands::update::run(args, cli.json),
        Command::Repair(args) => commands::repair::repair(*args),
        Command::Reset(args) => commands::reset::run(args, cli.json),
        Command::Status { name, mut args } => {
            let json = args.json || cli.json;
            let taken = Takes::Stage(&mut args.stage);
            match name.apply_to(&mut args.pipeline, taken, "status", json) {
                Ok(()) => commands::status::status(args),
                Err(code) => code,
            }
        }
        Command::Export { name, mut args } => {
            let globals = commands::export::Globals {
                json: cli.json,
                log_level: cli.log_level.as_deref(),
                quiet: cli.quiet,
            };
            // A source read alone names no Pipeline, so none is looked for.
            if args.source.is_some() {
                return commands::export::run_source(&name, args, &globals);
            }
            let taken = Takes::StageOrStream(&mut args.stage, &mut args.stream);
            match name.apply_to(&mut args.pipeline, taken, "export", cli.json) {
                Ok(()) => commands::export::run(args, &globals),
                Err(code) => code,
            }
        }
        Command::Query(args) => commands::query::run(
            args,
            &commands::query::Globals {
                json: cli.json,
                log_level: cli.log_level.as_deref(),
                quiet: cli.quiet,
            },
        ),
        Command::Serve {
            name,
            selector,
            mut args,
            mut events,
            ..
        } => {
            // A server takes its secrets from where it is deployed, never from a `.env`, and
            // downloads nothing, for itself or for a child it starts.
            clyote_core::secrets::dotenv::forbid();
            clyote_core::official::never_download();
            match args.name_pipeline(PipelineName { name, selector }, &mut events, cli.json) {
                Ok(()) if events.asked() => commands::serve::events::listen(&args, &events),
                Ok(()) => commands::serve::serve(*args),
                Err(code) => code,
            }
        }
        Command::Transform { .. }
        | Command::Enrich { .. }
        | Command::Ops { .. }
        | Command::Mcp { .. } => {
            unreachable!("a forwarding command returns before the adapters register")
        }
        Command::Explain { .. } => unreachable!("`explain` returns before the adapters register"),
        Command::Help(_) => unreachable!("`help` returns before the adapters register"),
        Command::Completions { shell } => {
            let subcommands = clyote_runtime::help::top_level_subcommands(&Cli::command());
            let names: Vec<&str> = subcommands.iter().map(String::as_str).collect();
            clyote_runtime::exit::print_shell_completions(
                clyote_core::product::binary::CLI,
                &shell,
                &names,
            )
        }
        Command::Validate(args) => commands::validate::run(args, cli.json),
    }
}
