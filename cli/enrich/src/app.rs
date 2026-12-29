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
use crate::ledger::{ReleaseArgs, release};
use crate::plan::{PlanArgs, plan};
use crate::run::RunArgs;
use crate::status::{StatusArgs, status};
use crate::taxonomy::{ApproveVerb, DriftVerb, ProposeVerb, TaxonomyCommand, taxonomy};
use crate::validate::{ValidateArgs, validate};
use clap::{CommandFactory, Parser, Subcommand};
use clyote_core::product;
use clyote_runtime::cli as bootstrap;
use clyote_runtime::grammar;
use clyote_runtime::panic_hook;
use clyote_runtime::pipeline_arg::{PipelineName, Takes};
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

/// What `evaluate` takes after the word `pipeline`.
#[derive(clap::Args)]
struct EvalOf {
    #[command(flatten)]
    name: PipelineName,
    #[command(flatten)]
    args: Box<EvalArgs>,
}

clyote_runtime::of_a_pipeline! {
    /// Run one operation of a stage over a small labelled set for two or more models, and print each
    /// model's agreement with the labels and what it cost. This calls the models and counts against the
    /// token limits; it writes no output table.
    EvalVerb, EvalKind, EvalOf
}

#[derive(Subcommand)]
enum ReleaseCommand {
    /// Take back the reservations of a run that died, so they stop counting against the installation
    /// total. Tokens it really used stay counted.
    Budget(ReleaseArgs),
}

#[derive(Subcommand)]
enum ProposeCommand {
    /// Draft a taxonomy from a deterministic sample of the texts a smart classification reads.
    /// The draft `v<N>.draft.yaml` is written to the destination's store, create-only: a second
    /// propose for the same version changes nothing and pays nothing. Exit codes: 0 done, 2 refused
    /// before any call (invalid documents, no text to sample), 3 the model or the store failed.
    Taxonomy(ProposeVerb),
}

#[derive(Subcommand)]
enum ApproveCommand {
    /// Check an edited draft, stamp it approved and write the approved taxonomy file. With
    /// `on_version_change: reclassify` also write the backfill pipeline stub of a stage that reads
    /// a view or files source, else name the `--backfill` run. Exit codes: 0 done, 2 refused (the
    /// draft is invalid, or the file in the repository is as new or newer), 3 a file could not be
    /// written.
    Taxonomy(ApproveVerb),
}

#[derive(Subcommand)]
enum DetectCommand {
    /// Check whether the active taxonomy still covers the items: sum the stats of the committed runs
    /// over the window and, with at least `min_items` items and an `other` share above the
    /// threshold, write the draft `v<N+1>.draft.yaml` (create-only, never active), seeded with the
    /// current labels and the model's suggestions, and announce it with a `taxonomy.proposed` event
    /// when the destination has `events`. A repeat changes nothing. Exit codes: 0 checked, 2 refused
    /// (invalid documents, no approved taxonomy yet), 3 the store failed or the event could not be
    /// sent after the draft was written.
    Drift(DriftVerb),
}

#[derive(Subcommand)]
enum Command {
    /// Enrich what Clyote committed: call the model for each input row and write each output table
    /// to the pipeline's GCS or local destination. Exit codes: 0 succeeded, 2 could not start, 3
    /// failed (budget, breaker, credentials), 4 cancelled.
    #[command(hide = true)]
    Run {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: Box<RunArgs>,
    },
    /// Print what a run would call and cost: items, model calls, cache hits, tokens and USD. Nothing
    /// is paid and nothing is written.
    #[command(hide = true)]
    Plan {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: Box<PlanArgs>,
    },
    /// Print what a stage holds in its control area, read only: its batch jobs and their phase, the
    /// installation ledger's holds for batch jobs and running runs, and the tokens used in
    /// the period at each level. No model is called and nothing is written or released.
    #[command(hide = true)]
    Status(StatusArgs),
    /// Check a pipeline's enrich stage, its taxonomy and prompt files and its output table
    /// schemas without network, store or lease: exit code 0 when valid, 2 when not.
    #[command(hide = true)]
    Validate {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: ValidateArgs,
        /// Print the schema the stage computes for this output table, whatever the Pipeline
        /// declares: what `create stage` writes into the file.
        #[arg(long, value_name = "TABLE", hide = true)]
        print_schema: Option<String>,
        /// Ask the model server whether it has the stage's models, without a generation: what
        /// `check` runs.
        #[arg(long, hide = true, conflicts_with = "print_schema")]
        reach_model: bool,
    },
    /// Print what a pipeline's enrich stage reads, calls and writes, offline: the input stream,
    /// what each operation reads, the model, the three token limits and, per output table, its complete
    /// schema and output pipeline id.
    #[command(hide = true)]
    Describe(DescribeArgs),
    /// Run one operation of a stage over a small labelled set for two or more models, and print each
    /// model's agreement with the labels and what it cost. This calls the models and counts against the
    /// token limits; it writes no output table.
    Evaluate(EvalVerb),
    // The child that `clyote ops clean --cache` starts; it is not typed by a person.
    #[command(
        hide = true,
        disable_help_subcommand = true,
        arg_required_else_help = true
    )]
    Cache {
        #[command(subcommand)]
        command: CacheCommand,
    },
    /// Release the token budget a run that died still holds (`CLYOTE_TOKEN_LIMIT`).
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Release {
        #[command(subcommand)]
        command: ReleaseCommand,
    },
    /// Draft the labels of a smart classification from a sample.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Propose {
        #[command(subcommand)]
        command: ProposeCommand,
    },
    /// Turn an edited draft of labels into the approved file.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Approve {
        #[command(subcommand)]
        command: ApproveCommand,
    },
    /// Draft the next labels when the approved ones stop covering the items.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Detect {
        #[command(subcommand)]
        command: DetectCommand,
    },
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
        /// Command path to describe, e.g. `propose taxonomy`.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

/// Effect and document annotations for every visible leaf command of `clyote enrich`.
const COMMAND_ANNOTATIONS: &[clyote_runtime::help::CommandAnnotation] = {
    use clyote_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["evaluate", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["release", "budget"],
            takes_documents: &[],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["propose", "taxonomy", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["approve", "taxonomy", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["detect", "drift", "pipeline"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
    ]
};

/// The commands help hides. The verbs of `clyote` run `run`, `validate`, `sample`, `show`,
/// `status` and `serve` of a stage in a child process, and no one types those. `completions` and
/// `help` are listed once, by `clyote`.
#[cfg(test)]
const INTERNAL: &[&str] = &[
    "run",
    "plan",
    "status",
    "validate",
    "describe",
    "completions",
    "help",
];

/// The telemetry of every leaf command of `clyote enrich`, by its path, beside
/// [`COMMAND_ANNOTATIONS`]. An observed command is the span `enrich.` and its path with dots and `_`
/// for `-`; `run`, `plan` and `eval` keep the spans of their own, and `completions` and `help` only
/// print. The table test checks that every visible leaf has exactly one entry.
const COMMAND_TELEMETRY: &clyote_runtime::telemetry::CommandTable = &[
    (&["run"], CommandTelemetry::Own),
    (&["plan"], CommandTelemetry::Own),
    (&["status"], observed("clyote.enrich.status")),
    (
        &["validate"],
        CommandTelemetry::Observed {
            operation: "clyote.enrich.validate",
            start_failure_class: "validation",
        },
    ),
    (&["describe"], observed("clyote.enrich.describe")),
    (&["evaluate", "pipeline"], CommandTelemetry::Own),
    (
        &["release", "budget"],
        observed("clyote.enrich.ledger.release"),
    ),
    (
        &["propose", "taxonomy", "pipeline"],
        observed("clyote.enrich.taxonomy.propose"),
    ),
    (
        &["approve", "taxonomy", "pipeline"],
        observed("clyote.enrich.taxonomy.approve"),
    ),
    (
        &["detect", "drift", "pipeline"],
        observed("clyote.enrich.taxonomy.drift"),
    ),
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
    // A command written without the kind of its name is read as it was.
    let args = match grammar::rewrite(
        &args,
        product::command::ENRICH,
        &Cli::command(),
        &grammar::ENRICH,
        &grammar::is_local_pipeline,
    ) {
        Ok(rewritten) => {
            grammar::keep(&rewritten, product::command::ENRICH);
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
        bootstrap::start_logging(&bootstrap::ENRICH_LOG, cli.log_level.as_deref(), cli.quiet)
    {
        return code;
    }
    let _telemetry = bootstrap::start_telemetry(product::binary::ENRICH, env!("CARGO_PKG_VERSION"));
    // One span, count and finish event for each command that has none of its own.
    let telemetry = bootstrap::command_telemetry(Cli::command(), COMMAND_TELEMETRY, &args);
    // Said before the exporters of the guard above end.
    let _dotenv = clyote_runtime::dotenv_note::SaidAtEnd;
    grammar::said_in_full(bootstrap::run_observed(telemetry, || dispatch(cli)))
}

/// The command that works on the labels of a classification.
fn labels(mut command: TaxonomyCommand, quiet: bool) -> ExitCode {
    // `propose` and `approve` write beside the pipeline's files: the project's, not the copy of a
    // config location.
    if !matches!(command, TaxonomyCommand::Drift(_)) {
        clyote_runtime::config_location::ignore();
    }
    let words = command.words();
    let (documents, json) = command.documents();
    let taken = Takes::Stage(&mut documents.stage);
    let quiet = json || quiet;
    match documents
        .name
        .apply_to(&mut documents.pipeline, taken, words, quiet)
    {
        Ok(()) => taxonomy(&command),
        Err(code) => code,
    }
}

/// The command, inside the span of the wrapper in [`run`] when `COMMAND_TELEMETRY` observes it.
/// `run`, `plan` and `eval` open their own spans here.
fn dispatch(cli: Cli) -> ExitCode {
    match cli.command {
        Command::Run { name, mut args } => {
            let quiet = args.json || cli.quiet;
            let taken = Takes::Stage(&mut args.stage);
            match name.apply_to(&mut args.pipeline, taken, "enrich run", quiet) {
                Ok(()) => {
                    // What `settings.yaml` names is read with the secret syntaxes of this build.
                    crate::documents::register();
                    let _collector = bootstrap::settings_telemetry(
                        args.pipeline.as_deref(),
                        product::binary::ENRICH,
                        env!("CARGO_PKG_VERSION"),
                    );
                    clyote_runtime::telemetry::command("clyote.enrich.run", || {
                        crate::run::run(&args)
                    })
                }
                Err(code) => code,
            }
        }
        Command::Plan { name, mut args } => {
            let quiet = args.json || cli.quiet;
            let taken = Takes::Stage(&mut args.stage);
            match name.apply_to(&mut args.pipeline, taken, "enrich plan", quiet) {
                Ok(()) => clyote_runtime::telemetry::command("clyote.enrich.plan", || plan(&args)),
                Err(code) => code,
            }
        }
        Command::Evaluate(verb) => {
            let EvalOf { name, mut args } = verb.into_args();
            let quiet = args.json || cli.quiet;
            let taken = Takes::Stage(&mut args.stage);
            match name.apply_to(&mut args.pipeline, taken, "enrich evaluate", quiet) {
                Ok(()) => clyote_runtime::telemetry::command("clyote.enrich.eval", || eval(&args)),
                Err(code) => code,
            }
        }
        Command::Status(args) => status(&args),
        Command::Validate {
            name,
            mut args,
            print_schema,
            reach_model,
        } => {
            let quiet = args.json || cli.quiet;
            match clyote_runtime::companion::receive_candidate().and_then(|candidate| {
                let taken = Takes::Stage(&mut args.stage);
                name.apply_to(&mut args.pipeline, taken, "enrich validate", quiet)
                    .map(|()| candidate)
            }) {
                Ok(_candidate) => match print_schema {
                    Some(table) => crate::validate::print_schema(&args, &table),
                    None if reach_model => crate::reach::reach(&args),
                    None => validate(&args),
                },
                Err(code) => code,
            }
        }
        Command::Describe(args) => describe(&args),
        Command::Propose {
            command: ProposeCommand::Taxonomy(verb),
        } => labels(TaxonomyCommand::Propose(verb), cli.quiet),
        Command::Approve {
            command: ApproveCommand::Taxonomy(verb),
        } => labels(TaxonomyCommand::Approve(verb), cli.quiet),
        Command::Detect {
            command: DetectCommand::Drift(verb),
        } => labels(TaxonomyCommand::Drift(verb), cli.quiet),
        // Hidden, so the wrapper does not observe it: it keeps its span here.
        Command::Cache { command } => {
            clyote_runtime::telemetry::command("clyote.enrich.cache.prune", || cache(&command))
        }
        Command::Release {
            command: ReleaseCommand::Budget(args),
        } => release(&args),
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
    fn enrich_help_tree_has_no_drift() {
        verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
            .unwrap_or_else(|errors| panic!("clyote enrich help drifted:\n{}", errors.join("\n")));
    }
}
