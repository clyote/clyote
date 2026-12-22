//! The `clyote ops` command surface: operator commands that are no part of the extract-and-load
//! runtime, which carries no staged-object collection and no archive audit. The `clyote ops`
//! executable and `clyote ops` both call [`run`].
mod cancellation;
#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;
mod commands;
mod register;
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

use std::ffi::OsString;
use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand};
use clyote_core::product;
use clyote_runtime::cli::{self as bootstrap, REASON_DUCKDB_PATH, REASON_PIPELINE_ID, RemovedFlag};
use clyote_runtime::panic_hook;
use clyote_runtime::telemetry::{CommandTelemetry, observed};
use commands::attachments::AttachmentsArgs;
use commands::clean::CleanArgs;
use commands::export::ExportArgs;
use commands::flat_parts::FlatPartsArgs;
use commands::history::HistoryArgs;
use commands::iceberg::IcebergArgs;
use commands::migrate::MigrateArgs;
use commands::repartition::RepartitionArgs;

#[derive(Parser)]
#[command(
    name = clyote_core::product::command::OPS,
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Operator commands for Clyote: cleaning of staged objects and caches, flat parts publication, archive chain audit, run index repair and output contract migration"
)]
struct Cli {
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
    /// Inventory attachment metadata, or copy it with `sync`, from one pinned committed stream.
    Attachments(AttachmentsArgs),
    /// Export committed parts to a directory, or decode committed rows as JSON Lines.
    Export(ExportArgs),
    /// Finish the flat parts publication of a `layout: flat_parts` pipeline; --prune deletes stray names.
    FlatParts(FlatPartsArgs),
    /// Remove staged objects, raw files or cache entries nothing references.
    Clean(CleanArgs),
    /// Verify a pipeline's pointer and archive chain, or repair its run index.
    History(HistoryArgs),
    /// Expire old snapshot references of the Iceberg tables a destination publishes.
    Iceberg(IcebergArgs),
    /// Move a destination's data to the current output contract version, in place; --dry-run writes nothing.
    Migrate(MigrateArgs),
    /// Plan or apply a source-independent rewrite of a committed object stream.
    Repartition(RepartitionArgs),
    /// Generate shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Print help for a command, or emit the command tree as JSON.
    Help {
        /// Command path to describe, e.g. `history audit`.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

/// Effect and document annotations for every visible leaf command of `clyote ops`.
const COMMAND_ANNOTATIONS: &[clyote_runtime::help::CommandAnnotation] = {
    use clyote_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["attachments", "inventory"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["attachments", "sync"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination],
            unavailable_feature: if cfg!(all(feature = "gcs", feature = "http", unix)) {
                None
            } else if cfg!(feature = "gcs") {
                Some("http")
            } else {
                Some("gcs")
            },
        },
        Ann {
            path: &["export"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--out", Effect::WritesFiles)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["flat-parts"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[("--prune", Effect::Deletes)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["clean"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["history", "audit"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["history", "index"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[
                ("--remove", Effect::ChangesState),
                ("--apply", Effect::ChangesState),
            ],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["iceberg"],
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
            path: &["migrate"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repartition", "plan"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repartition", "apply"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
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

/// The telemetry of every visible leaf command of `clyote ops`, by its path, beside
/// [`COMMAND_ANNOTATIONS`]. An observed command is the span `clyote ops.` and its path with dots and
/// `_` for `-`. The commands that already had a span keep it, at the granularity they had: one span
/// for `history audit` and `history index`, one for `repartition plan` and `repartition apply`.
/// `completions` and `help` only print. The table test checks that every visible leaf has exactly
/// one entry.
const COMMAND_TELEMETRY: &clyote_runtime::telemetry::CommandTable = &[
    (
        &["attachments", "inventory"],
        observed("clyote-ops.attachments.inventory"),
    ),
    (
        &["attachments", "sync"],
        observed("clyote-ops.attachments.sync"),
    ),
    (&["export"], CommandTelemetry::Own),
    (&["flat-parts"], observed("clyote-ops.flat_parts")),
    (&["clean"], CommandTelemetry::Own),
    (&["history", "audit"], CommandTelemetry::Own),
    (&["history", "index"], CommandTelemetry::Own),
    (&["iceberg"], CommandTelemetry::Own),
    (&["migrate"], CommandTelemetry::Own),
    (&["repartition", "plan"], CommandTelemetry::Own),
    (&["repartition", "apply"], CommandTelemetry::Own),
    (&["completions"], CommandTelemetry::Skipped),
    (&["help"], CommandTelemetry::Skipped),
];

/// The flags that `--pipeline` replaced, each refused with its replacement and the help of its
/// command (`clyote_runtime::cli::parse_cli`).
const REMOVED_FLAGS: &[RemovedFlag] = &[
    RemovedFlag {
        path: &["history", "audit"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["history", "audit"],
        flag: "--database",
        reason: REASON_DUCKDB_PATH,
    },
    RemovedFlag {
        path: &["history", "index"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["history", "index"],
        flag: "--database",
        reason: REASON_DUCKDB_PATH,
    },
    RemovedFlag {
        path: &["attachments", "inventory"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["attachments", "sync"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
];

/// Run `clyote ops` with `args`, the program name first. It is the whole of a process: it installs
/// the panic hook, settles the log level and starts the telemetry, each of which a process has once.
pub fn run(args: Vec<OsString>) -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `clyote_panic` line.
    panic_hook::install();
    let args = bootstrap::named(args, product::command::OPS);
    register::register_destinations();
    let cli = match bootstrap::parse_cli::<Cli>(REMOVED_FLAGS, &args) {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2.
    if let Err(code) =
        bootstrap::start_logging(&bootstrap::RUNTIME_LOG, cli.log_level.as_deref(), cli.quiet)
    {
        return code;
    }
    let _telemetry = bootstrap::start_telemetry(product::binary::OPS, env!("CARGO_PKG_VERSION"));
    // One span, count and finish event for each command that has none of its own.
    let telemetry = bootstrap::command_telemetry(Cli::command(), COMMAND_TELEMETRY, &args);
    bootstrap::run_observed(telemetry, || dispatch(cli))
}

/// The command, inside the span of the wrapper in [`run`] when `COMMAND_TELEMETRY` observes it.
/// `clean`, `export`, `history`, `migrate` and `repartition` open their own spans here.
fn dispatch(cli: Cli) -> ExitCode {
    match cli.command {
        Command::Attachments(args) => commands::attachments::attachments(args, cli.json),
        Command::Export(args) => clyote_runtime::telemetry::command("clyote-ops.export", || {
            commands::export::export(args, cli.json)
        }),
        Command::FlatParts(args) => commands::flat_parts::flat_parts(args),
        Command::Clean(args) => clyote_runtime::telemetry::command("clyote-ops.clean", || {
            let globals = commands::clean::Globals {
                log_level: cli.log_level.as_deref(),
                quiet: cli.quiet,
            };
            commands::clean::clean(args, &globals)
        }),
        Command::History(args) => clyote_runtime::telemetry::command("clyote-ops.history", || {
            commands::history::history(args)
        }),
        Command::Iceberg(args) => clyote_runtime::telemetry::command("clyote-ops.iceberg", || {
            commands::iceberg::iceberg(args, cli.json)
        }),
        Command::Migrate(args) => clyote_runtime::telemetry::command("clyote-ops.migrate", || {
            commands::migrate::migrate(args)
        }),
        Command::Repartition(args) => {
            clyote_runtime::telemetry::command("clyote-ops.repartition", || {
                commands::repartition::repartition(args)
            })
        }
        Command::Completions { shell } => {
            let subcommands = clyote_runtime::help::top_level_subcommands(&Cli::command());
            let names: Vec<&str> = subcommands.iter().map(String::as_str).collect();
            clyote_runtime::exit::print_shell_completions(
                clyote_core::product::command::OPS,
                &shell,
                &names,
            )
        }
        Command::Help { path } => clyote_runtime::help::run_help_command(
            &Cli::command(),
            COMMAND_ANNOTATIONS,
            &path,
            cli.json,
        ),
    }
}

#[cfg(test)]
mod help_drift_tests {
    use clap::CommandFactory;
    use clyote_runtime::help::verify_tree;

    use super::{COMMAND_ANNOTATIONS, Cli};

    #[test]
    fn u14_t24_clyote_ops_help_tree_has_no_drift() {
        verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
            .unwrap_or_else(|errors| panic!("clyote ops help drifted:\n{}", errors.join("\n")));
    }
}
