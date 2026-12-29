//! The `clyote ops` command surface: operator commands that are no part of the extract-and-load
//! runtime, which carries no staged-object collection and no archive audit. The `clyote ops`
//! executable and `clyote ops` both call [`run`].
// A closed standard error is not a failure (`errln!`). Before every `mod`, so each has it.
macro_rules! eprintln {
    ($($arg:tt)*) => { clyote_core::errln!($($arg)*) };
}
macro_rules! eprint {
    ($($arg:tt)*) => { clyote_core::err!($($arg)*) };
}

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
use clyote_runtime::cli as bootstrap;
use clyote_runtime::grammar;
use clyote_runtime::panic_hook;
use clyote_runtime::telemetry::{CommandTelemetry, observed};
use commands::attachments::{InventoryVerb, SyncVerb};
use commands::clean::CleanArgs;
use commands::export::ExportArgs;
use commands::flat_parts::FlatPartsArgs;
use commands::history::{AuditVerb, IndexVerb};
use commands::iceberg::IcebergArgs;
use commands::repartition::RepartitionArgs;

#[derive(Parser)]
#[command(
    name = clyote_core::product::command::OPS,
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Operator commands for Clyote: cleaning of staged objects and caches, flat parts publication, archive chain audit and run index repair"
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
    /// List the attachment metadata of one pinned committed stream.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    List {
        #[command(subcommand)]
        command: ListCommand,
    },
    /// Copy the attachments of one pinned committed stream.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Copy {
        #[command(subcommand)]
        command: CopyCommand,
    },
    /// Export committed parts to a directory, or decode committed rows as JSON Lines.
    // `clyote export` runs it; a person does not type it.
    #[command(hide = true)]
    Export(ExportArgs),
    /// Publish the files of a `layout: flat_parts` pipeline that are not out yet.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Publish {
        #[command(subcommand)]
        command: PublishCommand,
    },
    /// Remove staged objects, raw files or cache entries nothing references.
    Clean(CleanVerb),
    /// Verify a pipeline's pointer and archive chain.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Audit {
        #[command(subcommand)]
        command: AuditCommand,
    },
    /// Index the run history of a pipeline, or repair or remove the index.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Index {
        #[command(subcommand)]
        command: IndexCommand,
    },
    /// Expire old snapshot references of the Iceberg tables a destination publishes.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Expire {
        #[command(subcommand)]
        command: ExpireCommand,
    },
    /// Rewrite a committed object stream from a saved plan, without reading the source.
    Repartition(RepartitionVerb),
    /// Generate shell completions (`bash`, `zsh`, `fish`).
    // `clyote` lists `completions` and `help` once: these run and are not listed.
    #[command(hide = true)]
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Print help for a command, or emit the command tree as JSON.
    #[command(hide = true)]
    Help {
        /// Command path to describe, e.g. `audit history`.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

#[derive(Subcommand)]
enum ListCommand {
    /// Inspect attachment metadata in one pinned committed stream; does not copy files.
    Attachments(InventoryVerb),
}

#[derive(Subcommand)]
enum CopyCommand {
    /// Copy observed attachments from a pinned committed stream.
    Attachments(SyncVerb),
}

#[derive(Subcommand)]
enum PublishCommand {
    /// Finish the flat parts publication of a `layout: flat_parts` pipeline; --prune deletes stray names.
    Files(FlatPartsVerb),
}

#[derive(Subcommand)]
enum AuditCommand {
    /// Verify the pointer and complete archive chain, without changing stored state.
    History(AuditVerb),
}

#[derive(Subcommand)]
enum IndexCommand {
    /// Build the run index of the archive chain in one walk and swap the pointer to it; with
    /// --remove, write the pointer back without the index (both refused while a run holds the
    /// lease); with --collect, delete the objects under the pipeline's run-index/ prefix that the
    /// pointer's index does not reach and that are older than a safety age. --plan writes nothing.
    History(IndexVerb),
}

#[derive(Subcommand)]
enum ExpireCommand {
    /// Expire old snapshot references of the Iceberg tables a destination publishes.
    Snapshots(IcebergVerb),
}

clyote_runtime::of_a_pipeline! {
    /// Finish the flat parts publication of a `layout: flat_parts` pipeline; --prune deletes stray names.
    FlatPartsVerb, FlatPartsKind, FlatPartsArgs
}

clyote_runtime::of_a_pipeline! {
    /// Remove staged objects, raw files or cache entries nothing references.
    CleanVerb, CleanKind, CleanArgs
}

clyote_runtime::of_a_pipeline! {
    /// Expire old snapshot references of the Iceberg tables a destination publishes.
    IcebergVerb, IcebergKind, IcebergArgs
}

clyote_runtime::of_a_pipeline! {
    /// Rewrite a committed object stream from a saved plan, without reading the source.
    RepartitionVerb, RepartitionKind, RepartitionArgs
}

/// Effect and document annotations for every visible leaf command of `clyote ops`.
const COMMAND_ANNOTATIONS: &[clyote_runtime::help::CommandAnnotation] = {
    use clyote_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["list", "attachments", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["copy", "attachments", "pipeline"],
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
            path: &["publish", "files", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[("--prune", Effect::Deletes)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["clean", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["audit", "history", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["index", "history", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[("--collect", Effect::Deletes)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["expire", "snapshots", "pipeline"],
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
            path: &["repartition", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
    ]
};

/// The telemetry of every leaf command of `clyote ops`, hidden ones included, by its path, beside
/// [`COMMAND_ANNOTATIONS`]. An observed command is the span `clyote ops.` and its path with dots and
/// `_` for `-`. The commands that already had a span keep it, at the granularity they had: one span
/// for `audit history` and `index history`, one for `repartition`.
/// `completions` and `help` only print. The table test checks that every visible leaf has exactly
/// one entry.
const COMMAND_TELEMETRY: &clyote_runtime::telemetry::CommandTable = &[
    (
        &["list", "attachments", "pipeline"],
        observed("clyote.ops.attachments.inventory"),
    ),
    (
        &["copy", "attachments", "pipeline"],
        observed("clyote.ops.attachments.sync"),
    ),
    (&["export"], CommandTelemetry::Own),
    (
        &["publish", "files", "pipeline"],
        observed("clyote.ops.flat_parts"),
    ),
    (&["clean", "pipeline"], CommandTelemetry::Own),
    (&["audit", "history", "pipeline"], CommandTelemetry::Own),
    (&["index", "history", "pipeline"], CommandTelemetry::Own),
    (&["expire", "snapshots", "pipeline"], CommandTelemetry::Own),
    (&["repartition", "pipeline"], CommandTelemetry::Own),
    (&["completions"], CommandTelemetry::Skipped),
    (&["help"], CommandTelemetry::Skipped),
];

/// Run `clyote ops` with `args`, the program name first. It is the whole of a process: it installs
/// the panic hook, settles the log level and starts the telemetry, each of which a process has once.
pub fn run(args: Vec<OsString>) -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `clyote_panic` line.
    panic_hook::install();
    let args = bootstrap::named(args, product::command::OPS);
    register::register_destinations();
    // A command written without the kind of its name is read as it was.
    let args = match grammar::rewrite(
        &args,
        product::command::OPS,
        &Cli::command(),
        &grammar::OPS,
        &grammar::is_local_pipeline,
    ) {
        Ok(rewritten) => {
            grammar::keep(&rewritten, product::command::OPS);
            rewritten.args
        }
        Err(message) => return grammar::refuse(&message, &args),
    };
    let cli = match bootstrap::parse_cli::<Cli>(&args) {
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
    // Said before the exporters of the guard above end.
    let _dotenv = clyote_runtime::dotenv_note::SaidAtEnd;
    grammar::said_in_full(bootstrap::run_observed(telemetry, || dispatch(cli)))
}

/// The one span of `audit history` and `index history`.
fn history_span(run: impl FnOnce() -> ExitCode) -> ExitCode {
    clyote_runtime::telemetry::command("clyote.ops.history", run)
}

/// The command, inside the span of the wrapper in [`run`] when `COMMAND_TELEMETRY` observes it.
/// `clean`, `export`, `history` and `repartition` open their own spans here.
fn dispatch(cli: Cli) -> ExitCode {
    match cli.command {
        Command::List {
            command: ListCommand::Attachments(verb),
        } => commands::attachments::list(verb, cli.json),
        Command::Copy {
            command: CopyCommand::Attachments(verb),
        } => commands::attachments::copy(verb, cli.json),
        Command::Export(args) => clyote_runtime::telemetry::command("clyote.ops.export", || {
            commands::export::export(args, cli.json)
        }),
        Command::Publish {
            command: PublishCommand::Files(verb),
        } => commands::flat_parts::flat_parts(verb.into_args()),
        Command::Clean(verb) => clyote_runtime::telemetry::command("clyote.ops.clean", || {
            let globals = commands::clean::Globals {
                log_level: cli.log_level.as_deref(),
                quiet: cli.quiet,
            };
            commands::clean::clean(verb.into_args(), &globals)
        }),
        Command::Audit {
            command: AuditCommand::History(verb),
        } => history_span(|| commands::history::audit_history(verb)),
        Command::Index {
            command: IndexCommand::History(verb),
        } => history_span(|| commands::history::index_history(verb)),
        Command::Expire {
            command: ExpireCommand::Snapshots(verb),
        } => clyote_runtime::telemetry::command("clyote.ops.iceberg", || {
            commands::iceberg::iceberg(verb.into_args(), cli.json)
        }),
        Command::Repartition(verb) => {
            clyote_runtime::telemetry::command("clyote.ops.repartition", || {
                commands::repartition::repartition(verb.into_args())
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
    fn clyote_ops_help_tree_has_no_drift() {
        verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
            .unwrap_or_else(|errors| panic!("clyote ops help drifted:\n{}", errors.join("\n")));
    }
}
