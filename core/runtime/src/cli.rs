//! The start of every command surface's `run`, written once: naming the program, refusing a removed
//! flag with its replacement, settling the log level, answering `--version --json`, starting the
//! process telemetry and wrapping the command a table observes.
//!
//! `clyote`, `clyote ops`, `clyote-transform` and `clyote enrich` call these functions in this
//! order, and keep in `run` only what differs between them: their `Cli`, their help annotations,
//! their command telemetry table and their dispatch. The order is part of the contract: a usage
//! refusal and an invalid level end the process with exit code 2 before any other effect.
//!
//! A surface runs once in a process, as all of it: it installs the panic hook, the log level and the
//! telemetry providers, which a process has once. Its arguments are given to it, not read from the
//! process, because the `clyote` binary runs a surface from the arguments after its word.
use std::ffi::OsString;
use std::path::Path;
use std::process::ExitCode;

use clap::Parser;
use clyote_core::product::{command, env};
use clyote_core::settings::Settings;

use crate::exit::{EXIT_NOT_STARTED, EXIT_USAGE, format_cli_error, format_help_command};
use crate::log;
use crate::telemetry::{
    CommandTable, CommandTelemetry, ProcessTelemetry, invoked_path, observed_command, telemetry_of,
};

/// Why a removed flag was removed: the pipeline id is the Pipeline document's.
pub const REASON_PIPELINE_ID: &str = "the pipeline id is read from the Pipeline document";
/// Why a removed flag was removed: the DuckDB path is the Pipeline document's.
pub const REASON_DUCKDB_PATH: &str = "the DuckDB path is read from the Pipeline document";
/// Why a removed flag was removed: the Pipeline document determines the control store.
pub const REASON_CONTROL_STORE: &str = "the control store is determined by the Pipeline document";

/// A flag that an earlier release of one command had and that naming the pipeline replaced.
pub struct RemovedFlag {
    /// The command it was removed from: its subcommand names, outermost first. A flag given to a
    /// command below this path matches too.
    pub path: &'static [&'static str],
    /// The flag, with its two leading hyphens.
    pub flag: &'static str,
    /// Why it was removed, in a phrase that follows "name the pipeline instead".
    pub reason: &'static str,
}

/// The names of the two variables that settle the level of the structured events on stderr:
/// the level itself and the switch that lowers it to `error`.
pub struct LogEnvironment {
    /// The variable that names the level.
    pub level: &'static str,
    /// The variable that, set to `1`, lowers the level to `error`.
    pub quiet: &'static str,
}

/// The variables of `clyote` and `clyote ops`.
pub const RUNTIME_LOG: LogEnvironment = LogEnvironment {
    level: env::LOG_LEVEL,
    quiet: env::QUIET,
};
/// The variables of `clyote-transform`.
pub const TRANSFORM_LOG: LogEnvironment = LogEnvironment {
    level: env::TRANSFORM_LOG_LEVEL,
    quiet: env::TRANSFORM_QUIET,
};
/// The variables of `clyote enrich`.
pub const ENRICH_LOG: LogEnvironment = LogEnvironment {
    level: env::ENRICH_LOG_LEVEL,
    quiet: env::ENRICH_QUIET,
};

/// The commands of a surface that only a child of `clyote` runs, by their words: what the verbs of
/// `clyote` do over a stage or a destination. Help lists none of them.
const CHILD_ONLY: [&[&str]; 8] = [
    &["transform"],
    &["enrich", "run"],
    &["enrich", "plan"],
    &["enrich", "validate"],
    &["enrich", "describe"],
    &["enrich", "status"],
    &["enrich", "cache"],
    &["ops", "export"],
];

/// The words of [`CHILD_ONLY`] that the command line `args`, the program name first, names: the
/// leading words, past the global options and `help`.
fn child_only(args: &[OsString]) -> Option<&'static [&'static str]> {
    let mut words = Vec::new();
    let mut rest = args.iter().skip(1).map(|argument| argument.to_str());
    while let Some(Some(argument)) = rest.next() {
        match argument {
            "--json" | "-q" | "--quiet" | "--verbose" | "--dotenv" => {}
            "--log-level" | "--log_level" | "--log-format" | "--config-location" => {
                let _ = rest.next();
            }
            "help" if words.is_empty() => {}
            _ if [
                "--log-level=",
                "--log_level=",
                "--log-format=",
                "--config-location=",
            ]
            .iter()
            .any(|flag| argument.starts_with(flag)) => {}
            _ if argument.starts_with('-') => break,
            _ => {
                words.push(argument);
                if words.len() == 2 {
                    break;
                }
            }
        }
    }
    CHILD_ONLY
        .into_iter()
        .find(|command| words.starts_with(command))
}

/// Refuses a typed command line that names a command only a child of `clyote` runs, as any unknown
/// subcommand is refused. `None` for every other line.
#[must_use]
pub fn refuse_child_command(args: &[OsString]) -> Option<ExitCode> {
    let (unknown, known) = child_only(args)?.split_last()?;
    let known: Vec<String> = known.iter().map(|word| (*word).to_owned()).collect();
    let help = format_help_command(command::CLI, &known);
    let message = format!("unrecognized subcommand '{unknown}'\n\nRun '{help}' for its arguments.");
    if args.iter().any(|argument| argument == "--json") {
        eprintln!(
            "{}",
            serde_json::json!({
                "error": "usage",
                "message": message,
                "help": known,
                "help_command": help,
            })
        );
    } else {
        eprintln!("{}", crate::view::refusal(&format!("error: {message}")));
    }
    Some(ExitCode::from(EXIT_USAGE))
}

/// `args`, the program name first, with `binary` as the program name: what usage lines and refusals
/// call the command, whatever name or word the process was started with.
pub fn named(mut args: Vec<OsString>, binary: &str) -> Vec<OsString> {
    match args.first_mut() {
        Some(program) => *program = OsString::from(binary),
        None => args.push(OsString::from(binary)),
    }
    args
}

/// Extract up to two leading subcommand names from `args`, skipping global flags before them.
pub fn command_path_from_args(args: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut path = Vec::new();
    let mut iter = args.into_iter().skip(1);
    while let Some(arg) = iter.next() {
        if arg == "--" {
            break;
        }
        if path.is_empty() {
            if matches!(
                arg.as_str(),
                "--log-level" | "--log_level" | "--log-format" | "--config-location"
            ) {
                let _ = iter.next();
                continue;
            }
            if arg.starts_with('-') {
                continue;
            }
            path.push(arg);
        } else if arg.starts_with('-') {
            break;
        } else {
            path.push(arg);
            if path.len() == 2 {
                break;
            }
        }
    }
    path
}

/// If `error` is a flag of `removed` that the command in `args` was given, a diagnostic that names
/// the flag, its replacement (`--pipeline`) and the command's help path under `binary`.
pub fn removed_flag_diagnostic(
    error: &clap::Error,
    binary: &str,
    removed: &[RemovedFlag],
    args: impl IntoIterator<Item = String>,
) -> Option<String> {
    if error.kind() != clap::error::ErrorKind::UnknownArgument {
        return None;
    }
    let raw = match error.get(clap::error::ContextKind::InvalidArg)? {
        clap::error::ContextValue::String(value) => value.as_str(),
        _ => return None,
    };
    let flag = raw.split('=').next().unwrap_or(raw);
    let path = command_path_from_args(args);
    let entry = removed.iter().find(|entry| {
        entry.flag == flag
            && path.len() >= entry.path.len()
            && entry.path.iter().zip(&path).all(|(a, b)| *a == b.as_str())
    })?;
    Some(format!(
        "error: `{flag}` was removed; name the pipeline instead ({}). See `{binary} {} --help`.",
        entry.reason,
        entry.path.join(" ")
    ))
}

/// Parse `args` as `C`. A refusal is `Err` with the exit code of [`format_cli_error`], and its
/// text names `<binary> help <path>`; a flag of `removed` is refused with its replacement and exit
/// code 64.
pub fn parse_cli<C: Parser>(removed: &[RemovedFlag], args: &[OsString]) -> Result<C, ExitCode> {
    C::try_parse_from(args).map_err(|error| {
        let command = C::command();
        let text = args.iter().map(|arg| arg.to_string_lossy().into_owned());
        if let Some(diagnostic) = removed_flag_diagnostic(&error, command.get_name(), removed, text)
        {
            eprintln!("{}", crate::view::refusal(&diagnostic));
            return ExitCode::from(EXIT_USAGE);
        }
        let (code, to_stderr, text) = format_cli_error(&command, args, &error);
        if to_stderr && text.starts_with("error: ") {
            eprint!("{}", crate::view::refusal(&text));
        } else if to_stderr {
            eprint!("{text}");
        } else {
            crate::out!("{text}");
        }
        ExitCode::from(code)
    })
}

/// The answer to `<binary> --version --json` (`product` and `version`, which the companions
/// verify), when that is exactly what `args` ask; `None` for any other arguments.
pub fn answer_version_json(binary: &str, version: &str, args: &[OsString]) -> Option<ExitCode> {
    if args.iter().skip(1).eq(["--version", "--json"]) {
        crate::outln!(
            "{}",
            serde_json::json!({
                "product": binary,
                "version": version,
            })
        );
        return Some(ExitCode::SUCCESS);
    }
    None
}

/// Settle the level of the structured events on stderr from `--log-level`, `--quiet` and the
/// variables of `environment`, and send the run index warnings through the same filter. An invalid
/// level prints `CLY-LOG-LEVEL-INVALID` and is `Err` with exit code 2. `--quiet` and the quiet
/// variable lower the level to `error` unless `--log-level` named one.
pub fn start_logging(
    environment: &LogEnvironment,
    flag: Option<&str>,
    quiet: bool,
) -> Result<(), ExitCode> {
    let variable = std::env::var(environment.level).ok();
    let level = match log::resolve_level(flag, variable.as_deref()) {
        Ok(level) => level,
        Err(()) => {
            eprintln!("{}", log::INVALID_LEVEL_CODE);
            return Err(ExitCode::from(EXIT_NOT_STARTED));
        }
    };
    let quieted = quiet || std::env::var(environment.quiet).ok().as_deref() == Some("1");
    let lowered = quieted && flag.is_none();
    log::set_level(if lowered {
        log::resolve_level(Some("error"), None).unwrap_or(level)
    } else {
        level
    });
    if flag.is_some() || variable.is_some() || quieted {
        log::keep_level();
    }
    // A person at a terminal who names a level reads log lines, on every surface.
    crate::view::settle_logs(
        flag.is_some()
            || std::env::var_os(environment.level).is_some_and(|value| !value.is_empty()),
    );
    clyote_core::commit::set_run_index_warning_sink(log::emit);
    Ok(())
}

/// Whether `clyote mcp` started this process. Such a command takes from `settings.yaml` only what
/// cannot reach further than the server's own start: an agent can write the file.
pub(crate) fn started_by_mcp() -> bool {
    std::env::var_os(env::DOTENV_NAMES).is_some()
}

/// Takes `log` of the `settings.yaml` beside `pipeline`, for what no flag and no variable gave. A
/// file that cannot be used is left to the load of the Pipeline to refuse.
pub fn take_settings_log(pipeline: Option<&Path>) {
    if let Some(Ok(Some(settings))) = pipeline.map(clyote_core::settings::of_pipeline) {
        settings_log(&settings);
    }
}

/// [`take_settings_log`] of a file that was read already.
pub fn settings_log(settings: &Settings) {
    let (level, format) = log_of_file(settings, started_by_mcp());
    if let Some(level) = level {
        log::default_level(level);
    }
    if let Some(format) = format {
        crate::view::default_format(format);
    }
}

/// The level and the format a process takes from the file: neither under `clyote mcp`.
fn log_of_file(
    settings: &Settings,
    of_a_server: bool,
) -> (Option<log::LogLevel>, Option<crate::view::LogFormat>) {
    if of_a_server {
        return (None, None);
    }
    let level = settings.log_level().and_then(log::LogLevel::parse);
    let format = match settings.log_format() {
        Some("json") => Some(crate::view::LogFormat::Json),
        Some("human") => Some(crate::view::LogFormat::Human),
        _ => None,
    };
    (level, format)
}

/// Start the shared telemetry providers of the process named `service`, once. `service` is the
/// surface's name in `clyote_core::product::binary`, never the name of the executable file. Hold
/// the result in `run` until the process ends: dropping it flushes the exporters. With no OTLP endpoint
/// nothing starts.
pub fn start_telemetry(service: &'static str, version: &'static str) -> ProcessTelemetry {
    ProcessTelemetry::from_environment(service, version)
}

/// The exporters of the collector that the `settings.yaml` beside `pipeline` names, for a command
/// that runs that Pipeline and found no endpoint in its environment, and the `log` of that file.
/// Hold the result until the command ends.
pub fn settings_telemetry(
    pipeline: Option<&std::path::Path>,
    service: &'static str,
    version: &'static str,
) -> Option<ProcessTelemetry> {
    take_settings_log(pipeline);
    pipeline
        .is_some_and(crate::telemetry::take_settings_collector)
        .then(|| ProcessTelemetry::from_environment(service, version))
}

/// The telemetry that `table` names for the command `args` select; `None` for arguments that select
/// no command of the table (a command that moved, or arguments that did not parse).
pub fn command_telemetry<'table>(
    command: clap::Command,
    table: &'table CommandTable,
    args: &[OsString],
) -> Option<&'table CommandTelemetry> {
    telemetry_of(table, &invoked_path(command, args))
}

/// Run the command inside the span, count and finish event of `telemetry` when it is
/// `Observed`; run it as it is for every other kind, which has its own telemetry or none.
pub fn run_observed(
    telemetry: Option<&CommandTelemetry>,
    run: impl FnOnce() -> ExitCode,
) -> ExitCode {
    if let Some(&CommandTelemetry::Observed {
        operation,
        start_failure_class,
    }) = telemetry
    {
        return observed_command(operation, start_failure_class, run);
    }
    run()
}

#[cfg(test)]
#[path = "../tests/unit/cli/tests.rs"]
mod tests;
