//! `clyote transform`, `clyote enrich`, `clyote ops` and `clyote mcp`, when this executable does not
//! run the surface itself: the process becomes another executable.
//!
//! The `clyote` binary runs a surface it holds in its own process. This module is for the two other
//! cases: `CLYOTE_<TOOL>_BIN` names another executable, or this build leaves the surface out and the
//! executable of the tool's name is beside it. That executable is found by the rule of the parent
//! module (never `PATH`) and must report this release (`verify`). Then it gets the arguments that
//! follow the word, with the same standard streams and the same environment. On Unix the process is
//! replaced (`exec`), so the exit code, the signals, the process id and every byte of the streams are
//! the other executable's, and nothing of `clyote` stays alive between a supervisor and the tool.
//! Elsewhere it is started and waited for, and its exit code is returned.
//!
//! Nothing here parses an argument, starts logging or telemetry, or reads a document: the started
//! executable does all of that for itself.
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use super::{CLYOTE_OPS, ENRICH, MCP, NOT_FOUND, START_FAILED, TRANSFORM, Tool, locate, verify};
use crate::exit::EXIT_NOT_STARTED;

/// The words of `clyote` that select a command surface, and the surface each selects.
pub const FORWARDED: [(&str, &Tool); 4] = [
    ("transform", &TRANSFORM),
    ("enrich", &ENRICH),
    ("ops", &CLYOTE_OPS),
    ("mcp", &MCP),
];

/// The first argument of a `clyote` that runs one of its surfaces for another command of `clyote`:
/// the child processes start this way, so a child's command is never taken for one a person typed.
pub const CHILD: &str = "__child";

/// The word of `clyote` that selects the surface of `tool`; `None` for `clyote` itself.
pub fn word_of(tool: &Tool) -> Option<&'static str> {
    FORWARDED
        .iter()
        .find(|(_, other)| other.name == tool.name)
        .map(|&(word, _)| word)
}

/// The surface that `word`, the first argument after the program name, selects; `None` for any
/// other word.
pub fn tool_for(word: &OsStr) -> Option<&'static Tool> {
    FORWARDED
        .iter()
        .find(|(name, _)| OsStr::new(name) == word)
        .map(|&(_, tool)| tool)
}

/// The executable to start for `tool`, found from `env` (the value of `tool.bin_env`) or beside
/// `current_exe`, and verified. The error is the whole refusal, starting with its diagnostic code.
pub fn prepare(
    tool: &Tool,
    env: Option<OsString>,
    current_exe: Option<&Path>,
) -> Result<PathBuf, String> {
    let located = locate(tool, env, current_exe, false).map_err(|reason| not_found(&reason))?;
    verify(tool, &located)?;
    Ok(located.path)
}

/// The refusal for a lookup that found nothing, from the text of [`locate`].
fn not_found(reason: &str) -> String {
    format!("{NOT_FOUND}: {}", reason.trim_end())
}

/// The refusal for an executable that was verified and then did not start.
fn start_failed(program: &Path, error: &std::io::Error) -> String {
    format!(
        "{START_FAILED}: could not start {}: {error}.",
        program.display()
    )
}

/// Hand the process to the sibling executable of `tool` with `args`, the arguments after the word.
/// On Unix this returns only when the sibling was not started; the exit code is then 2, as for every
/// command refused before it could start.
pub fn forward(tool: &Tool, args: Vec<OsString>) -> ExitCode {
    let program = match prepare(
        tool,
        std::env::var_os(tool.bin_env),
        std::env::current_exe().ok().as_deref(),
    ) {
        Ok(program) => program,
        Err(message) => {
            eprintln!("{}", message.trim_end());
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    start(&program, args)
}

/// Replace this process with `program`. The environment is not touched, so the serve tokens, the
/// log level and every other variable reach the sibling as the caller set them.
#[cfg(unix)]
fn start(program: &Path, args: Vec<OsString>) -> ExitCode {
    let mut command = std::process::Command::new(program);
    command.args(args);
    become_command(command)
}

/// Replace this process with `command`, with its streams; off Unix, run it and return its exit
/// code.
#[cfg(unix)]
pub fn become_command(mut command: std::process::Command) -> ExitCode {
    use std::os::unix::process::CommandExt;

    // `exec` returns only when it failed.
    let error = command.exec();
    eprintln!("{}", start_failed(Path::new(command.get_program()), &error));
    ExitCode::from(EXIT_NOT_STARTED)
}

/// Start `program`, wait for it and return its exit code.
#[cfg(not(unix))]
fn start(program: &Path, args: Vec<OsString>) -> ExitCode {
    let mut command = std::process::Command::new(program);
    command.args(args);
    become_command(command)
}

/// Run `command` with this process's streams and return its exit code.
#[cfg(not(unix))]
pub fn become_command(mut command: std::process::Command) -> ExitCode {
    match command.status() {
        Ok(status) => ExitCode::from(
            status
                .code()
                .and_then(|code| u8::try_from(code).ok())
                .unwrap_or(crate::exit::EXIT_FAILURE),
        ),
        Err(error) => {
            eprintln!("{}", start_failed(Path::new(command.get_program()), &error));
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/companion/forward/tests.rs"]
mod tests;
