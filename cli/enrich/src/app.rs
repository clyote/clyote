//! The `clyote enrich` command line: its arguments, its help annotations, its telemetry table and its
//! dispatch. The `clyote enrich` executable and `clyote enrich` both call [`run`].

#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;

use std::ffi::OsString;
use std::process::ExitCode;

use crate::cache_prune::{CacheCommand, cache};
use crate::describe::{DescribeArgs, describe};
use crate::eval::{EvalArgs, eval};
use crate::ledger::{LedgerCommand, ledger};
use crate::plan::{PlanArgs, plan};
use crate::run::RunArgs;
use crate::status::{StatusArgs, status};
use crate::taxonomy::{TaxonomyCommand, taxonomy};
use crate::validate::{ValidateArgs, validate};
use clap::{CommandFactory, Parser, Subcommand};
use clyote_core::product;
use clyote_runtime::cli as bootstrap;
use clyote_runtime::panic_hook;
use clyote_runtime::pipeline_arg::PipelineName;
use clyote_runtime::telemetry::{CommandTelemetry, observed};

#[derive(Parser)]
#[command(
    name = product::command::ENRICH,
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Enrich what Clyote committed: transcribe, summarize, score and classify each row with a model (experimental)"
)]
struct Cli {
    /// Level of the structured events on stderr: `error`, `warn`, `info` (the default) or
    /// `debug`. Overrides `CLYOTE_ENRICH_LOG_LEVEL`.
    #[arg(long, alias = "log_level", global = true, value_name = "LEVEL")]
    log_level: Option<String>,
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true)]
    json: bool,
    /// Suppress non-error progress and info logs on stderr (mirrors `CLYOTE_ENRICH_QUIET=1`).
    #[arg(long, short = 'q', global = true)]
    quiet: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Enrich what Clyote committed: call the model for each input row and write each output table
    /// to the pipeline's GCS or local destination. Exit codes: 0 succeeded, 2 could not start, 3
    /// failed (budget, breaker, credentials), 4 cancelled.
    Run {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: Box<RunArgs>,
    },
    /// Print what a run would call and cost: items, model calls, cache hits, tokens and USD. Nothing
    /// is paid and nothing is written.
    Plan {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: Box<PlanArgs>,
    },
    /// Print what a stage holds in its control area, read only: its batch jobs and their phase, the
    /// installation ledger's holds for batch jobs and running runs, and the tokens used in
    /// the period at each level. No model is called and nothing is written or released.
    Status(StatusArgs),
    /// Check a pipeline's enrich stage, its taxonomy and prompt files and its output table
    /// schemas without network, store or lease: exit code 0 when valid, 2 when not.
    Validate {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: ValidateArgs,
    },
    /// Print what a pipeline's enrich stage reads, calls and writes, offline: the input stream,
    /// what each operation reads, the model, the three token limits and, per output table, its complete
    /// schema and output pipeline id.
    Describe(DescribeArgs),
    /// Run one operation of a stage over a small labelled set for two or more models, and print each
    /// model's agreement with the labels and what it cost. This calls the models and counts against the
    /// token limits; it writes no output table.
    Eval(Box<EvalArgs>),
    /// Manage the result cache of the analysis fields: `prune` lists the entries that no pipeline
    /// references and, with `--delete`, removes the old ones. Nothing is deleted without the flag.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Cache {
        #[command(subcommand)]
        command: CacheCommand,
    },
    /// Manage the installation's token ledger (`CLYOTE_TOKEN_LIMIT`): `release` takes back the
    /// reservations of a run that died.
    Ledger {
        #[command(subcommand)]
        command: LedgerCommand,
    },
    /// Give a smart classification its labels: `propose` drafts a taxonomy from a sample, `approve`
    /// turns an edited draft into the approved file, `drift` drafts the next version when the labels stop
    /// covering the items.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Taxonomy {
        #[command(subcommand)]
        command: TaxonomyCommand,
    },
    /// Generate shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Print help for a command, or emit the command tree as JSON.
    Help {
        /// Command path to describe, e.g. `taxonomy propose`.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

/// Effect and document annotations for every visible leaf command of `clyote enrich`.
const COMMAND_ANNOTATIONS: &[clyote_runtime::help::CommandAnnotation] = {
    use clyote_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["plan"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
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
            path: &["validate"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["describe"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["eval"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["cache", "prune"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--delete", Effect::Deletes)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["ledger", "release"],
            takes_documents: &[],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["taxonomy", "propose"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["taxonomy", "approve"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["taxonomy", "drift"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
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

/// The telemetry of every visible leaf command of `clyote enrich`, by its path, beside
/// [`COMMAND_ANNOTATIONS`]. An observed command is the span `enrich.` and its path with dots and `_`
/// for `-`; `run`, `plan` and `eval` keep the spans of their own, and `completions` and `help` only
/// print. The table test checks that every visible leaf has exactly one entry.
const COMMAND_TELEMETRY: &clyote_runtime::telemetry::CommandTable = &[
    (&["run"], CommandTelemetry::Own),
    (&["plan"], CommandTelemetry::Own),
    (&["status"], observed("enrich.status")),
    (
        &["validate"],
        CommandTelemetry::Observed {
            operation: "enrich.validate",
            start_failure_class: "validation",
        },
    ),
    (&["describe"], observed("enrich.describe")),
    (&["eval"], CommandTelemetry::Own),
    (&["cache", "prune"], observed("enrich.cache.prune")),
    (&["ledger", "release"], observed("enrich.ledger.release")),
    (
        &["taxonomy", "propose"],
        observed("enrich.taxonomy.propose"),
    ),
    (
        &["taxonomy", "approve"],
        observed("enrich.taxonomy.approve"),
    ),
    (&["taxonomy", "drift"], observed("enrich.taxonomy.drift")),
    (&["completions"], CommandTelemetry::Skipped),
    (&["help"], CommandTelemetry::Skipped),
];

/// Run `clyote enrich` with `args`, the program name first. It is the whole of a process: it installs
/// the panic hook, settles the log level and starts the telemetry, each of which a process has once.
pub fn run(args: Vec<OsString>) -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `clyote_panic` line.
    panic_hook::install();
    let args = bootstrap::named(args, product::command::ENRICH);
    if let Some(code) =
        bootstrap::answer_version_json(product::command::ENRICH, env!("CARGO_PKG_VERSION"), &args)
    {
        return code;
    }
    let cli = match bootstrap::parse_cli::<Cli>(&[], &args) {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2.
    if let Err(code) =
        bootstrap::start_logging(&bootstrap::ENRICH_LOG, cli.log_level.as_deref(), cli.quiet)
    {
        return code;
    }
    let _telemetry = bootstrap::start_telemetry(product::binary::ENRICH, env!("CARGO_PKG_VERSION"));
    // One span, count and finish event for each command that has none of its own.
    let telemetry = bootstrap::command_telemetry(Cli::command(), COMMAND_TELEMETRY, &args);
    bootstrap::run_observed(telemetry, || dispatch(cli))
}

/// The command, inside the span of the wrapper in [`run`] when `COMMAND_TELEMETRY` observes it.
/// `run`, `plan` and `eval` open their own spans here.
fn dispatch(cli: Cli) -> ExitCode {
    match cli.command {
        Command::Run { name, mut args } => {
            let command = format!("{} run", product::command::ENRICH);
            let quiet = args.json || cli.quiet;
            match name.apply(&mut args.pipeline, &command, quiet) {
                Ok(()) => {
                    clyote_runtime::telemetry::command("enrich.run", || crate::run::run(&args))
                }
                Err(code) => code,
            }
        }
        Command::Plan { name, mut args } => {
            let command = format!("{} plan", product::command::ENRICH);
            let quiet = args.json || cli.quiet;
            match name.apply(&mut args.pipeline, &command, quiet) {
                Ok(()) => clyote_runtime::telemetry::command("enrich.plan", || plan(&args)),
                Err(code) => code,
            }
        }
        Command::Eval(args) => clyote_runtime::telemetry::command("enrich.eval", || eval(&args)),
        Command::Status(args) => status(&args),
        Command::Validate { name, mut args } => {
            let command = format!("{} validate", product::command::ENRICH);
            let quiet = args.json || cli.quiet;
            match name.apply(&mut args.pipeline, &command, quiet) {
                Ok(()) => validate(&args),
                Err(code) => code,
            }
        }
        Command::Describe(args) => describe(&args),
        Command::Taxonomy { command } => taxonomy(&command),
        Command::Cache { command } => cache(&command),
        Command::Ledger { command } => ledger(&command),
        Command::Completions { shell } => {
            let subcommands = clyote_runtime::help::top_level_subcommands(&Cli::command());
            let names: Vec<&str> = subcommands.iter().map(String::as_str).collect();
            clyote_runtime::exit::print_shell_completions(product::command::ENRICH, &shell, &names)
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
    fn u14_t24_enrich_help_tree_has_no_drift() {
        verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
            .unwrap_or_else(|errors| panic!("clyote enrich help drifted:\n{}", errors.join("\n")));
    }
}
