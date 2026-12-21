//! The `clyote` command surface for extract and load: argument parsing, adapter composition,
//! destination registration, and command dispatch. Each command lives in `commands`, and [`run`] is
//! the whole of it.
#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;
mod commands;
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

use clyote_runtime::cli::{
    REASON_CONTROL_STORE, REASON_DUCKDB_PATH, REASON_PIPELINE_ID, RemovedFlag,
};
use clyote_runtime::exit::EXIT_NOT_STARTED;
use clyote_runtime::help::is_experimental;
use clyote_runtime::pipeline_arg::PipelineName;
use std::{ffi::OsString, path::PathBuf, process::ExitCode};

use clap::{CommandFactory, Parser, Subcommand};
use commands::destination::DestinationArgs;
use commands::discover::DiscoverArgs;
use commands::execute::{ExecutionArgs, SampleArgs};
use commands::help::HelpArgs;
use commands::inspect::InspectArgs;
use commands::manifest::ManifestArgs;
use commands::pipeline::PipelineArgs;
use commands::read::ReadArgs;
use commands::repair::RepairArgs;
use commands::run::RunArgs;
use commands::serve::ServeArgs;
use commands::source::SourceArgs;
use commands::state::{StateArgs, StateCommand};
use commands::status::StatusArgs;

/// The headings of `clyote --help` and the commands under each, in order.
pub(crate) const HELP_GROUPS: &[(&str, &[&str])] = &[
    ("Start", &["pipeline", "source", "destination", "manifest"]),
    (
        "Check",
        &["validate", "sample", "check", "discover", "explain"],
    ),
    ("Run", &["run", "transform", "enrich", "serve"]),
    ("Look", &["status", "state", "inspect", "read"]),
    ("Operate", &["repair", "ops", "iceberg"]),
    ("Agents", &["mcp"]),
    ("More", &["completions", "help"]),
];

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
    about = "Extract data from APIs described by manifests and commit it to a destination",
    help_template = help_template()
)]
pub(crate) struct Cli {
    /// Level of the structured events on stderr: `error`, `warn`, `info` (the default) or
    /// `debug`. Overrides `CLYOTE_LOG_LEVEL`.
    #[arg(long, alias = "log_level", global = true, value_name = "LEVEL")]
    log_level: Option<String>,
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true)]
    json: bool,
    /// Suppress non-error progress and info logs on stderr (mirrors `CLYOTE_QUIET=1`).
    #[arg(long, short = 'q', global = true)]
    quiet: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// List, describe and check destinations.
    Destination(DestinationArgs),
    /// List, describe and download source manifests.
    Source(SourceArgs),
    /// Write, extend and list Pipeline files.
    Pipeline(PipelineArgs),
    // Removed: `clyote pipeline create` replaces it, `source list` its listing and `manifest import`
    // its manifest flags. The hidden stub refuses with exit code 2 and names the new path.
    #[command(hide = true, disable_help_flag = true)]
    Init {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Describe a manifest, pipeline or run record file.
    Inspect(InspectArgs),
    /// Import a manifest and derive its schemas and pagination.
    Manifest(ManifestArgs),
    /// List the streams a pipeline's source offers, with their schemas.
    Discover {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: DiscoverArgs,
    },
    /// Check a few pages against the schema, writing nothing.
    Sample {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: SampleArgs,
    },
    // Renamed to `sample`. The hidden stub refuses with exit code 64 and names it.
    #[command(hide = true, disable_help_flag = true)]
    DryRun {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Run the check the manifest declares, writing nothing.
    Check {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: ExecutionArgs,
    },
    /// Print the records read and the state reached, writing nothing.
    Read {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: ReadArgs,
    },
    /// Read a pipeline's streams and commit them to its destination.
    Run {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: RunArgs,
    },
    /// Extract a past period of a stream again.
    Repair(RepairArgs),
    /// Explain a diagnostic code and how to resolve it.
    Explain {
        #[arg(value_name = "CODE")]
        code: String,
    },
    /// Print shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Show one run of a pipeline, or its newest runs.
    Status {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: StatusArgs,
    },
    // Moved to `clyote ops`. These hidden stubs refuse with exit code 2 and name the new binary.
    #[command(hide = true, disable_help_flag = true)]
    History {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    #[command(hide = true, disable_help_flag = true)]
    Gc {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    #[command(hide = true, disable_help_flag = true)]
    Repartition {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    #[command(hide = true, disable_help_flag = true)]
    Attachments {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Show a pipeline's committed state, or reset one stream's.
    State(StateArgs),
    /// Maintain the Iceberg tables a destination publishes.
    Iceberg(commands::iceberg_maintenance::IcebergArgs),
    /// Run pipelines on their schedule, or when a request asks.
    #[command(args_conflicts_with_subcommands = true)]
    Serve {
        #[command(subcommand)]
        command: Option<ServeCommand>,
        #[command(flatten)]
        args: Box<ServeArgs>,
    },
    // The four other command surfaces. The product binary runs a surface it holds before anything
    // here reads the arguments; this `run` hands the process to the executable beside it when the word
    // is the first argument and the surface is not held. The variants exist for the listing in `--help`
    // and `help --json`, and for the refusal of an option written before the word
    // (`CommandTelemetry::Skipped`: nothing of them is observed here).
    /// Run SQL over what a pipeline committed.
    Transform {
        /// Arguments of `clyote transform`, as `clyote transform run --pipeline FILE` passes `run --pipeline FILE`
        #[arg(
            value_name = "ARGS",
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        args: Vec<String>,
    },
    /// Call a model for each committed row.
    Enrich {
        /// Arguments of `clyote enrich`, as `clyote enrich plan --pipeline FILE` passes `plan --pipeline FILE`
        #[arg(
            value_name = "ARGS",
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        args: Vec<String>,
    },
    /// Clean up, export, audit and migrate committed data.
    Ops {
        /// Arguments of `clyote ops`, as `clyote ops gc --pipeline FILE` passes `gc --pipeline FILE`
        #[arg(
            value_name = "ARGS",
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        args: Vec<String>,
    },
    /// Serve Clyote to an AI agent over MCP on stdio.
    Mcp {
        /// Arguments of `clyote mcp`, as `clyote mcp --workdir DIR` passes `--workdir DIR`
        #[arg(
            value_name = "ARGS",
            trailing_var_arg = true,
            allow_hyphen_values = true
        )]
        args: Vec<String>,
    },
    /// Check a pipeline with source and destination, or one file, offline.
    ///
    /// The `kind` of the file decides what is checked: a pipeline with the source and destination it
    /// names, a manifest alone, or a serve project with every pipeline it lists. A name is a
    /// pipeline. Nothing is read from the network or a cloud.
    Validate {
        #[command(flatten)]
        name: PipelineName,
        /// Pipeline document; it names its source and destination.
        #[arg(long)]
        pipeline: Option<PathBuf>,
        /// Emit the report/diagnostics as JSON.
        #[arg(long)]
        json: bool,
        /// Check the tool of one stage only, beside the Pipeline's documents.
        #[arg(long, value_name = "NAME", conflicts_with = "serve_project")]
        stage: Option<String>,
    },
    /// Print help for a command, or the command tree as JSON.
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
            path: &["source", "list"],
            takes_documents: &["source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["source", "describe"],
            takes_documents: &["source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["source", "pull"],
            takes_documents: &["source_manifest:writes"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["destination", "list"],
            takes_documents: &["destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["destination", "describe"],
            takes_documents: &["destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["destination", "check"],
            takes_documents: &["pipeline:reads", "destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["pipeline", "add"],
            takes_documents: &["pipeline:writes", "source_manifest:reads"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["pipeline", "list"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["pipeline", "create"],
            takes_documents: &[
                "pipeline:writes",
                "source_manifest:writes",
                "destination_manifest:reads",
            ],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["inspect"],
            takes_documents: &["manifest:reads", "pipeline:reads", "run_record:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["manifest", "create"],
            takes_documents: &["source_manifest:writes"],
            effect: Effect::None,
            effect_flags: &[("--out", Effect::WritesFiles)],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["manifest", "import"],
            takes_documents: &["source_manifest:writes"],
            effect: Effect::None,
            effect_flags: &[("--out", Effect::WritesFiles)],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["manifest", "infer-schema"],
            takes_documents: &[
                "source_manifest:reads",
                "source_manifest:writes",
                "pipeline:reads",
            ],
            effect: Effect::None,
            effect_flags: &[
                ("--write", Effect::WritesFiles),
                ("--output", Effect::WritesFiles),
            ],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["manifest", "detect-pagination"],
            takes_documents: &[
                "source_manifest:reads",
                "source_manifest:writes",
                "pipeline:reads",
            ],
            effect: Effect::None,
            effect_flags: &[
                ("--write", Effect::WritesFiles),
                ("--output", Effect::WritesFiles),
            ],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["discover"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["sample"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--record", Effect::WritesFiles)],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["check"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--record", Effect::WritesFiles)],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["read"],
            takes_documents: &["pipeline:reads", "source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair", "plan"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair", "run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair", "list"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair", "abandon"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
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
            path: &["status"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["state", "show"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["state", "reset"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["iceberg", "maintain"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: if cfg!(feature = "iceberg-rest") {
                None
            } else {
                Some("iceberg")
            },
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
            path: &["validate"],
            takes_documents: &["pipeline:reads", "serve_project:reads", "manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        // The forwarding commands carry the strongest effect of the executable they start: what
        // `help --json` says of them must not read as safer than what the sibling can do.
        Ann {
            path: &["transform"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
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
/// path with dots, and `_` for `-`, so the span of `source pull` is `clyote.source.pull`.
pub(crate) const COMMAND_TELEMETRY: &[(&[&str], CommandTelemetry)] = &[
    (&["source", "list"], observed("clyote.source.list")),
    (&["source", "describe"], observed("clyote.source.describe")),
    (&["source", "pull"], CommandTelemetry::Own),
    (
        &["destination", "list"],
        observed("clyote.destination.list"),
    ),
    (
        &["destination", "describe"],
        observed("clyote.destination.describe"),
    ),
    (
        &["destination", "check"],
        observed("clyote.destination.check"),
    ),
    (&["pipeline", "add"], observed("clyote.pipeline.add")),
    (&["pipeline", "list"], observed("clyote.pipeline.list")),
    (&["pipeline", "create"], observed("clyote.pipeline.create")),
    (&["inspect"], observed("clyote.inspect")),
    (&["manifest", "create"], observed("clyote.manifest.create")),
    (&["manifest", "import"], observed("clyote.manifest.import")),
    (
        &["manifest", "infer-schema"],
        observed("clyote.manifest.infer_schema"),
    ),
    (
        &["manifest", "detect-pagination"],
        observed("clyote.manifest.detect_pagination"),
    ),
    (&["discover"], observed("clyote.discover")),
    (&["sample"], observed("clyote.sample")),
    (&["check"], observed("clyote.check")),
    (&["read"], observed("clyote.read")),
    (&["run"], CommandTelemetry::Own),
    (&["repair", "plan"], observed("clyote.repair.plan")),
    (&["repair", "run"], observed("clyote.repair.run")),
    (&["repair", "list"], observed("clyote.repair.list")),
    (&["repair", "abandon"], observed("clyote.repair.abandon")),
    (&["explain"], CommandTelemetry::Skipped),
    (&["completions"], CommandTelemetry::Skipped),
    (&["status"], observed("clyote.status")),
    (&["state", "show"], observed("clyote.state.show")),
    (&["state", "reset"], observed("clyote.state.reset")),
    (
        &["iceberg", "maintain"],
        observed("clyote.iceberg.maintain"),
    ),
    (&["serve"], CommandTelemetry::Own),
    (
        &["serve", "token-digest"],
        observed("clyote.serve.token_digest"),
    ),
    (
        &["validate"],
        CommandTelemetry::Observed {
            operation: "clyote.validate",
            start_failure_class: "validation",
        },
    ),
    (&["transform"], CommandTelemetry::Skipped),
    (&["enrich"], CommandTelemetry::Skipped),
    (&["ops"], CommandTelemetry::Skipped),
    (&["mcp"], CommandTelemetry::Skipped),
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
    // Every destination of this build, the Iceberg rules and secret syntaxes it loads with, and
    // the `clyote-view` source, whose origin is read through the store of its destination.
    clyote_destinations::register()?;
    #[cfg(feature = "postgres")]
    clyote_postgres::register().map_err(|_| "PostgreSQL source registration rejected")?;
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
        std::process::ExitCode::from(EXIT_NOT_STARTED)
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

/// Refuses a command that moved to `clyote ops`. The arguments are not read, so no option
/// reaches the removed code, and the exit code is 2.
fn moved_to_ops(name: &str, _args: &[String]) -> ExitCode {
    eprintln!("CLY-COMMAND-MOVED: {name} moved to clyote ops");
    ExitCode::from(EXIT_NOT_STARTED)
}

/// Refuses `clyote dry-run`, the former name of `sample`, as a usage error. Its arguments are not
/// read.
fn renamed_to_sample(json: bool) -> ExitCode {
    const MESSAGE: &str = "`dry-run` is now `sample`";
    if json {
        eprintln!(
            "{}",
            serde_json::json!({
                "error": "usage",
                "message": MESSAGE,
                "help": ["sample"],
            })
        );
    } else {
        eprintln!(
            "error: {MESSAGE}\n\nRun '{} help sample' for its arguments.",
            clyote_core::product::command::CLI
        );
    }
    ExitCode::from(clyote_runtime::exit::EXIT_USAGE)
}

/// The flags that `--pipeline` replaced, each refused with its replacement and the help of its
/// command (`clyote_runtime::cli::parse_cli`).
const REMOVED_FLAGS: &[RemovedFlag] = &[
    RemovedFlag {
        path: &["status"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["status"],
        flag: "--database",
        reason: REASON_DUCKDB_PATH,
    },
    RemovedFlag {
        path: &["state", "reset"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["run"],
        flag: "--control-database",
        reason: REASON_CONTROL_STORE,
    },
    RemovedFlag {
        path: &["serve"],
        flag: "--control-database",
        reason: REASON_CONTROL_STORE,
    },
];

/// Run `clyote` with `args`, the program name first. It is the whole of a process: it installs the
/// panic hook, settles the log level and starts the telemetry, each of which a process has once.
pub fn run(args: Vec<OsString>) -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `clyote_panic` line.
    clyote_runtime::panic_hook::install();
    let args = clyote_runtime::cli::named(args, clyote_core::product::binary::CLI);
    // `clyote transform|enrich|ops|mcp ...` becomes another executable of the same release, before
    // anything is parsed, logged or exported: that executable does all of that itself. The `clyote`
    // binary comes here only for a word it does not run itself: a surface it leaves out, or one
    // `CLYOTE_<TOOL>_BIN` names another executable for.
    if let Some(tool) = args
        .get(1)
        .and_then(|word| clyote_runtime::companion::forward::tool_for(word))
    {
        return clyote_runtime::companion::forward::forward(tool, args[2..].to_vec());
    }
    let cli = match clyote_runtime::cli::parse_cli::<Cli>(REMOVED_FLAGS, &args) {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2. The archive
    // writer's collection warnings go through the same level filter as every event.
    if let Err(code) = clyote_runtime::cli::start_logging(
        &clyote_runtime::cli::RUNTIME_LOG,
        cli.log_level.as_deref(),
        cli.quiet,
    ) {
        return code;
    }
    // The exporters start once per process: through the wrapper for a command it observes, through
    // `source pull` for itself, and only as the log export otherwise (`run` and `serve` start
    // their own providers beside it).
    let telemetry = telemetry_of(&invoked_path(&args));
    if matches!(telemetry, Some(CommandTelemetry::Observed { .. })) {
        let _telemetry = clyote_runtime::cli::start_telemetry(
            clyote_core::product::binary::CLI,
            env!("CARGO_PKG_VERSION"),
        );
        return clyote_runtime::cli::run_observed(telemetry, || dispatch(cli));
    }
    let starts_own_telemetry = match &cli.command {
        Command::Source(args) => args.starts_telemetry(),
        _ => false,
    };
    let _logs = (!starts_own_telemetry).then(|| {
        clyote_runtime::telemetry::LogExport::from_environment(
            clyote_core::product::binary::CLI,
            env!("CARGO_PKG_VERSION"),
        )
    });
    dispatch(cli)
}

/// The command, after the logging level and the telemetry are settled. The early returns are the
/// commands that need no adapter; the observed ones are inside the wrapper in [`run`], so their
/// refusals are counted too.
fn dispatch(cli: Cli) -> ExitCode {
    if let Some(word) = forwarded_word(&cli.command) {
        return commands::companion::options_before(word, cli.json);
    }
    if let Command::DryRun { args } = &cli.command {
        return renamed_to_sample(cli.json || args.iter().any(|arg| arg == "--json"));
    }
    if let Command::Explain { code } = &cli.command {
        return commands::explain::run(code);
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
    match cli.command {
        Command::Destination(args) => commands::destination::run(args, cli.json),
        Command::Source(args) => commands::source::run(args, cli.json),
        Command::Pipeline(args) => commands::pipeline::run(args, cli.json),
        Command::Init { .. } => commands::moved(
            "init",
            "clyote pipeline create (clyote source list for --list-sources, clyote manifest import for --manifest and --openapi)",
        ),
        Command::Inspect(args) => commands::inspect::inspect(args, cli.json),
        Command::Manifest(args) => commands::manifest::run(args),
        Command::Discover { name, mut args } => {
            match name.apply(&mut args.pipeline, "discover", args.json || cli.json) {
                Ok(()) => commands::discover::discover(args),
                Err(code) => code,
            }
        }
        Command::Sample { name, mut args } => {
            let json = args.execution.json || cli.json;
            match name.apply(&mut args.execution.pipeline, "sample", json) {
                Ok(()) => commands::execute::sample(args, json),
                Err(code) => code,
            }
        }
        Command::DryRun { .. } => unreachable!("`dry-run` returns before the adapters register"),
        Command::Check { name, mut args } => {
            let json = args.json || cli.json;
            match name.apply(&mut args.pipeline, "check", json) {
                Ok(()) => commands::execute::check(args),
                Err(code) => code,
            }
        }
        Command::Read { name, mut args } => {
            let applied = if args.names_a_removed_flag() {
                Ok(())
            } else {
                name.apply(&mut args.pipeline, "read", cli.json)
            };
            match applied {
                Ok(()) => commands::read::read(args),
                Err(code) => code,
            }
        }
        Command::Run { name, args } => commands::run::run(name, args),
        Command::Repair(args) => commands::repair::repair(args),
        Command::Status { name, mut args } => {
            let json = args.json || cli.json;
            match name.apply(&mut args.pipeline, "status", json) {
                Ok(()) => commands::status::status(args),
                Err(code) => code,
            }
        }
        Command::Attachments { args } => moved_to_ops("attachments", &args),
        Command::History { args } => moved_to_ops("history", &args),
        Command::Gc { args } => moved_to_ops("gc", &args),
        Command::Repartition { args } => moved_to_ops("repartition", &args),
        Command::State(args) => match args.command {
            StateCommand::Show(args) => commands::state_show::show_state(args),
            StateCommand::Reset(args) => commands::state::reset_state(args),
        },
        Command::Iceberg(args) => {
            #[cfg(feature = "iceberg-rest")]
            {
                commands::iceberg_maintenance::run(args)
            }
            #[cfg(not(feature = "iceberg-rest"))]
            {
                let _ = args;
                clyote_runtime::exit::command_not_compiled(
                    clyote_core::product::binary::CLI,
                    "iceberg maintain",
                    "iceberg",
                    cli.json,
                )
            }
        }
        Command::Serve { args, .. } => commands::serve::serve(*args),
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
        Command::Validate {
            name,
            mut pipeline,
            json,
            stage,
        } => {
            let json_asked = json || cli.json;
            match name.select_into(&mut pipeline, "validate", json_asked) {
                Ok(()) => match pipeline.as_deref().filter(|_| name.name.is_some()) {
                    Some(path) => commands::validate::validate_named(path, json, stage.as_deref()),
                    None => {
                        commands::validate::validate(pipeline.as_deref(), json, stage.as_deref())
                    }
                },
                Err(code) => code,
            }
        }
    }
}
