//! The `clyote-transform` command line: its arguments, its help annotations, its telemetry table and its
//! dispatch. The `clyote-transform` executable and `clyote-transform` both call [`run`].

#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;

use std::ffi::OsString;
use std::process::ExitCode;

use crate::command::{self, RunArgs};
use crate::describe::{DescribeArgs, describe};
use crate::develop::{DevelopArgs, develop};
use crate::query::{QueryArgs, query};
use crate::sample::{SampleArgs, sample};
use crate::serve::{ServeArgs, serve};
use crate::validate::{ValidateArgs, validate};
use clap::{CommandFactory, Parser, Subcommand};
use clyote_core::product;
use clyote_runtime::cli as bootstrap;
use clyote_runtime::panic_hook;
use clyote_runtime::pipeline_arg::{PipelineName, Takes};
use clyote_runtime::telemetry::{CommandTelemetry, observed};

#[derive(Parser)]
#[command(
    name = product::command::TRANSFORM,
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Transform what Clyote committed: run a pipeline's SQL outputs, or develop SQL against a local Parquet file"
)]
struct Cli {
    /// Level of the structured events on stderr: `error`, `warn`, `info` (the default) or
    /// `debug`. Overrides `CLYOTE_TRANSFORM_LOG_LEVEL`.
    #[arg(long, alias = "log_level", global = true, value_name = "LEVEL")]
    log_level: Option<String>,
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true)]
    json: bool,
    /// Suppress non-error progress and info logs on stderr (mirrors `CLYOTE_TRANSFORM_QUIET=1`).
    #[arg(long, short = 'q', global = true)]
    quiet: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Apply a pipeline's transform stage to what Clyote committed, and write each output table
    /// to the pipeline's destination.
    #[command(hide = true)]
    Run {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: Box<RunArgs>,
    },
    /// Run a transform when an upstream commit notification matches its rules.
    #[command(hide = true)]
    Serve(ServeArgs),
    /// Run one SQL file over one local Parquet input, then print the result or write it to Parquet.
    #[command(hide = true)]
    Develop(DevelopArgs),
    /// Print what a stage gives over the rows committed now, or over a local Parquet file,
    /// writing nothing.
    #[command(hide = true)]
    Sample(SampleArgs),
    /// Run one SELECT over the committed tables of a pipeline, writing nothing.
    #[command(hide = true)]
    Query(QueryArgs),
    /// Check a transform pipeline's documents and SQL without network, store or lease: exit code
    /// 0 when valid, 2 when not.
    #[command(hide = true)]
    Validate {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: ValidateArgs,
    },
    /// Print what a pipeline's transform stage reads and writes, offline: each input's relation,
    /// origin pipeline and stream, and each output's SQL file, primary key, schema and output
    /// pipeline id.
    #[command(hide = true)]
    Describe(DescribeArgs),
    /// Generate shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Print help for a command, or emit the command tree as JSON.
    Help {
        /// Command path to describe, e.g. `run`.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

/// Effect and document annotations for every visible leaf command of `clyote-transform`.
const COMMAND_ANNOTATIONS: &[clyote_runtime::help::CommandAnnotation] = {
    use clyote_runtime::help::{CommandAnnotation as Ann, Effect};
    &[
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

/// The commands the verbs of `clyote` run in a child process (`run`, `validate`, `sample`, `show`,
/// `status` and `serve` of a stage, and `query`). Help hides them: no one types them.
#[cfg(test)]
const INTERNAL: &[&str] = &[
    "run", "serve", "develop", "sample", "query", "validate", "describe",
];

/// The telemetry of every leaf command of `clyote-transform`, by its path, beside
/// [`COMMAND_ANNOTATIONS`]. An observed command is the span `transform.` and its path with dots and
/// `_` for `-`; `run` and `serve` keep the spans of their own, and `completions` and `help` only
/// print. The table test checks that every visible leaf has exactly one entry.
const COMMAND_TELEMETRY: &clyote_runtime::telemetry::CommandTable = &[
    (&["run"], CommandTelemetry::Own),
    (&["serve"], CommandTelemetry::Own),
    (&["develop"], observed("clyote.transform.develop")),
    (&["sample"], observed("clyote.transform.sample")),
    (&["query"], observed("clyote.transform.query")),
    (
        &["validate"],
        CommandTelemetry::Observed {
            operation: "clyote.transform.validate",
            start_failure_class: "validation",
        },
    ),
    (&["describe"], observed("clyote.transform.describe")),
    (&["completions"], CommandTelemetry::Skipped),
    (&["help"], CommandTelemetry::Skipped),
];

/// Run `clyote-transform` with `args`, the program name first. It is the whole of a process: it installs
/// the panic hook, settles the log level and starts the telemetry, each of which a process has once.
pub fn run(args: Vec<OsString>) -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `clyote_panic` line.
    panic_hook::install();
    let args = bootstrap::named(args, product::command::TRANSFORM);
    if let Some(code) = bootstrap::answer_version_json(
        product::command::TRANSFORM,
        env!("CARGO_PKG_VERSION"),
        &args,
    ) {
        return code;
    }
    let cli = match bootstrap::parse_cli::<Cli>(&args) {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2.
    if let Err(code) = bootstrap::start_logging(
        &bootstrap::TRANSFORM_LOG,
        cli.log_level.as_deref(),
        cli.quiet,
    ) {
        return code;
    }
    let _telemetry =
        bootstrap::start_telemetry(product::binary::TRANSFORM, env!("CARGO_PKG_VERSION"));
    // One span, count and finish event for each command that has none of its own.
    let telemetry = bootstrap::command_telemetry(Cli::command(), COMMAND_TELEMETRY, &args);
    // Said before the exporters of the guard above end.
    let _dotenv = clyote_runtime::dotenv_note::SaidAtEnd;
    bootstrap::run_observed(telemetry, || dispatch(cli))
}

/// The command, inside the span of the wrapper in [`run`] when `COMMAND_TELEMETRY` observes it.
/// `run` and `serve` open their own spans here.
fn dispatch(cli: Cli) -> ExitCode {
    match cli.command {
        Command::Run { name, mut args } => {
            let quiet = args.json || cli.quiet;
            let taken = Takes::Stage(&mut args.stage);
            match name.apply_to(&mut args.pipeline, taken, "transform run", quiet) {
                Ok(()) => {
                    // What `settings.yaml` names is read with the secret syntaxes of this build.
                    command::register();
                    let _collector = bootstrap::settings_telemetry(
                        args.pipeline.as_deref(),
                        product::binary::TRANSFORM,
                        env!("CARGO_PKG_VERSION"),
                    );
                    clyote_runtime::telemetry::command("clyote.transform.run", || {
                        command::run(&args)
                    })
                }
                Err(code) => code,
            }
        }
        Command::Serve(args) => {
            clyote_runtime::telemetry::command("clyote.transform.serve", || serve(&args))
        }
        Command::Develop(args) => develop(&args),
        Command::Sample(args) => sample(&args),
        Command::Query(args) => {
            // A person at a terminal reads the refusal alone: the events are for a program.
            clyote_runtime::view::settle(clyote_runtime::view::Asked {
                has_view: true,
                json: args.json || cli.json,
                level_named: cli.log_level.is_some()
                    || std::env::var_os(clyote_core::product::env::TRANSFORM_LOG_LEVEL).is_some(),
                ..Default::default()
            });
            query(&args)
        }
        Command::Validate { name, mut args } => {
            let quiet = args.json || cli.quiet;
            match clyote_runtime::companion::receive_candidate().and_then(|candidate| {
                let taken = Takes::Stage(&mut args.stage);
                name.apply_to(&mut args.pipeline, taken, "transform validate", quiet)
                    .map(|()| candidate)
            }) {
                Ok(_candidate) => validate(&args),
                Err(code) => code,
            }
        }
        Command::Describe(args) => describe(&args),
        Command::Completions { shell } => {
            let subcommands = clyote_runtime::help::top_level_subcommands(&Cli::command());
            let names: Vec<&str> = subcommands.iter().map(String::as_str).collect();
            clyote_runtime::exit::print_shell_completions(
                product::command::TRANSFORM,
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
    fn transform_help_tree_has_no_drift() {
        verify_tree(&Cli::command(), COMMAND_ANNOTATIONS).unwrap_or_else(|errors| {
            panic!("clyote transform help drifted:\n{}", errors.join("\n"))
        });
    }
}
