//! Companion command surfaces: where the code that runs `clyote ops`, `clyote mcp`,
//! `clyote-transform`, `clyote enrich` or `clyote` is, and its verification.
//!
//! The `clyote` executable holds every surface its Cargo features compile in, and declares them with
//! [`declare_own_surfaces`]. A caller resolves a surface in this order:
//! 1. The absolute path in `CLYOTE_<TOOL>_BIN` (`CLYOTE_BIN`, `CLYOTE_OPS_BIN`,
//!    `CLYOTE_TRANSFORM_BIN`, `CLYOTE_ENRICH_BIN`, `CLYOTE_MCP_BIN`). When set, it is the only
//!    candidate.
//! 2. This executable, when it holds the surface: the current executable file, run as `clyote` with
//!    the surface's word. No alias file of another name is needed.
//! 3. Otherwise (a build that leaves the surface out, or one of the single-surface binaries) an
//!    executable file of the tool's name in the directory of the calling executable.
//!
//! `PATH` is never searched. Before running a companion with user documents, [`verify`] probes
//! the executable for its product and package version and requires the same ones: `--version --json`
//! for the transform and enrich surfaces, `--version` (`<name> <version>`) for the others.
//!
//! [`forward`] hands the process to another executable for `clyote-transform`, `enrich`, `ops` and
//! `mcp`, when this one does not run the surface itself.
use std::ffi::{OsStr, OsString};
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Output, Stdio};
use std::sync::OnceLock;

use clyote_core::product::binary;

pub mod forward;

/// Diagnostic code for an executable that fails the identity check of [`verify`].
pub const INCOMPATIBLE: &str = "CLY-COMPANION-INCOMPATIBLE";
/// Diagnostic code for a `clyote-transform`, `enrich`, `ops` or `mcp` that found no executable.
pub const NOT_FOUND: &str = "CLY-COMPANION-NOT-FOUND";
/// Diagnostic code for an executable that was found and verified but could not be started.
pub const START_FAILED: &str = "CLY-COMPANION-START-FAILED";

/// How an executable answers the identity probe of [`verify`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probe {
    /// `--version --json` prints `{"product": ..., "version": ...}`.
    Json,
    /// `--version` prints `<name> <version>`.
    Plain,
}

/// A Clyote executable resolved by [`locate`] and verified by [`verify`].
#[derive(Clone, Copy, Debug)]
pub struct Tool {
    /// Environment variable holding an explicit absolute path to the executable.
    pub bin_env: &'static str,
    /// Base name, without platform suffix, of an executable file that holds only this surface.
    pub name: &'static str,
    /// What a user types for the surface, and the `product` its executable must report.
    pub command: &'static str,
    /// How the executable states its product and version.
    pub probe: Probe,
    /// Known subcommands of the tool, for suggesting direct invocations.
    pub subcommands: &'static [&'static str],
    /// Install guidance when no executable is found.
    pub install: &'static str,
}

/// The `clyote` extraction binary.
pub const CLYOTE: Tool = Tool {
    bin_env: clyote_core::product::env::BIN,
    name: clyote_core::product::binary::CLI,
    command: clyote_core::product::command::CLI,
    probe: Probe::Plain,
    subcommands: &[],
    install: "Install `clyote` from the same release beside this executable, or set CLYOTE_BIN to its absolute path.",
};

/// The `clyote ops` operator binary.
pub const CLYOTE_OPS: Tool = Tool {
    bin_env: clyote_core::product::env::OPS_BIN,
    name: clyote_core::product::binary::OPS,
    command: clyote_core::product::command::OPS,
    probe: Probe::Plain,
    subcommands: &[
        "list",
        "copy",
        "export",
        "publish",
        "clean",
        "audit",
        "index",
        "expire",
        "repartition",
        "completions",
        "help",
    ],
    install: "Use a `clyote` built with `ops` (the default), or set CLYOTE_OPS_BIN to a `clyote ops` of the same release.",
};

/// The `clyote mcp` server executable, started by `clyote mcp`.
pub const MCP: Tool = Tool {
    bin_env: clyote_core::product::env::MCP_BIN,
    name: clyote_core::product::binary::MCP,
    command: clyote_core::product::command::MCP,
    probe: Probe::Plain,
    subcommands: &[],
    install: "Use a `clyote` built with `mcp` (the default), or set CLYOTE_MCP_BIN to a `clyote mcp` of the same release.",
};

/// The `clyote-transform` executable, which runs the transform stages. No command of `clyote` is its
/// own: `run`, `sample`, `validate` and `serve` start it.
pub const TRANSFORM: Tool = Tool {
    bin_env: clyote_core::product::env::TRANSFORM_BIN,
    name: clyote_core::product::binary::TRANSFORM,
    command: clyote_core::product::command::TRANSFORM,
    probe: Probe::Json,
    subcommands: &["run", "serve", "develop", "validate", "completions", "help"],
    install: "Use a `clyote` built with the feature `transform`, which the default build holds, and unset CLYOTE_TRANSFORM_BIN if it is set.",
};

/// `clyote enrich`, the enrichment companion.
pub const ENRICH: Tool = Tool {
    bin_env: clyote_core::product::env::ENRICH_BIN,
    name: clyote_core::product::binary::ENRICH,
    command: clyote_core::product::command::ENRICH,
    probe: Probe::Json,
    subcommands: &[
        "run",
        "plan",
        "validate",
        "cache",
        "evaluate",
        "release",
        "propose",
        "approve",
        "detect",
        "completions",
        "help",
    ],
    install: "Use a `clyote` built with `enrich` (the default), or set CLYOTE_ENRICH_BIN to a `clyote enrich` of the same release.",
};

impl Tool {
    /// What a message calls the tool: the words a person types for it and, for the transform
    /// stages, which have no command of their own, what they are.
    #[must_use]
    pub fn shown(&self) -> String {
        if self.name == binary::TRANSFORM {
            "the transform stage".to_owned()
        } else {
            format!("`{}`", self.command)
        }
    }
}

/// The surfaces this executable holds, by their names; unset in a single-surface binary.
static OWN_SURFACES: OnceLock<&'static [&'static str]> = OnceLock::new();

/// Declare the surfaces this executable holds (the [`Tool::name`] of each). The `clyote` binary
/// calls it once, before any surface runs; a later call changes nothing.
pub fn declare_own_surfaces(names: &'static [&'static str]) {
    let _ = OWN_SURFACES.set(names);
}

/// Whether this executable holds the surface of `tool`.
pub fn is_own(tool: &Tool) -> bool {
    OWN_SURFACES
        .get()
        .is_some_and(|names| names.contains(&tool.name))
}

/// Where [`locate`] found the surface.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LocationSource {
    /// Explicit absolute path from `Tool::bin_env`.
    Env,
    /// This executable, with the word that selects the surface; `None` for `clyote` itself. Its
    /// command puts [`forward::CHILD`] first, then the word.
    Own(Option<&'static str>),
    /// Sibling file in the directory of the calling executable.
    Beside,
}

/// A resolved surface: the executable file and how it was found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Located {
    pub path: PathBuf,
    pub source: LocationSource,
}

impl Located {
    /// The command that runs the surface, with serve authentication tokens stripped. Arguments
    /// appended to it are the surface's own.
    pub fn command(&self) -> Command {
        match self.source {
            LocationSource::Own(word) => {
                let mut command = own_command(&self.path);
                command.arg(forward::CHILD);
                if let Some(word) = word {
                    command.arg(word);
                }
                command
            }
            LocationSource::Env | LocationSource::Beside => companion_command(&self.path),
        }
    }
}

/// A command that runs `current_exe`, this executable, with serve authentication tokens stripped.
/// The child is named `clyote` in a process list, whatever the file is called.
pub fn own_command(current_exe: &Path) -> Command {
    let mut command = companion_command(current_exe);
    #[cfg(unix)]
    std::os::unix::process::CommandExt::arg0(&mut command, current_exe.with_file_name(binary::CLI));
    command
}

/// Locate `tool` using the current process's environment and executable path. Never searches `PATH`.
pub fn installed(tool: &Tool) -> Result<Located, String> {
    locate(
        tool,
        std::env::var_os(tool.bin_env),
        std::env::current_exe().ok().as_deref(),
        is_own(tool),
    )
}

/// Locate `tool` from an explicit environment variable value, in `current_exe` when `own` says it
/// holds the surface, or beside `current_exe`.
///
/// An environment variable that is set and non-empty is the only candidate: a relative or
/// non-executable path fails instead of falling back. `PATH` is never searched. A file beside
/// `current_exe` that is `current_exe` under another name is not found: an alias of a binary that
/// leaves a surface out does not provide it.
pub fn locate(
    tool: &Tool,
    env: Option<OsString>,
    current_exe: Option<&Path>,
    own: bool,
) -> Result<Located, String> {
    if let Some(value) = env.filter(|value| !value.is_empty()) {
        let named = PathBuf::from(&value);
        if !named.is_absolute() {
            return Err(format!(
                "{} is {}, which is not an absolute path. Set it to the absolute path of an executable that runs {}, or unset it.\n",
                tool.bin_env,
                named.display(),
                tool.shown()
            ));
        }
        if !is_executable(&named) {
            return Err(format!(
                "{} names {}, which is not an executable file. Fix the path, or unset {}.\n{}\n",
                tool.bin_env,
                named.display(),
                tool.bin_env,
                tool.install
            ));
        }
        return Ok(Located {
            path: named,
            source: LocationSource::Env,
        });
    }

    if own && let Some(current) = current_exe {
        return Ok(Located {
            path: current.to_path_buf(),
            source: LocationSource::Own(forward::word_of(tool)),
        });
    }

    let file = file_name(tool);
    let beside = current_exe
        .and_then(Path::parent)
        .map(|dir| dir.join(&file));
    if let Some(beside) = beside.as_ref().filter(|candidate| {
        is_executable(candidate)
            && (tool.name == binary::CLI
                || !current_exe.is_some_and(|current| same_file(candidate, current)))
    }) {
        return Ok(Located {
            path: beside.clone(),
            source: LocationSource::Beside,
        });
    }

    let beside_text = beside.map_or_else(
        || "the directory of this executable is unknown".to_owned(),
        |path| path.display().to_string(),
    );
    Err(format!(
        "an executable for {} was not found. Searched, in order:\n  1. {}: not set\n  2. beside caller: {beside_text}\n{}\n",
        tool.shown(),
        tool.bin_env,
        tool.install
    ))
}

/// Build a `Command` for a companion executable with serve authentication tokens stripped.
pub fn companion_command(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(program);
    clyote_core::serve_auth::remove_serve_variables(&mut command);
    // A server's child reads no `.env`, and the child of a command told to read it does.
    if let Some(value) = clyote_core::secrets::dotenv::passed_on() {
        command.env(clyote_core::product::env::DOTENV, value);
    }
    // A key a person typed for this command reaches its children, in their environment alone.
    command.envs(clyote_core::secrets::dotenv::typed_values());
    // And the version of the config this process read.
    crate::config_location::pass_to(&mut command);
    // A service's child downloads nothing either, whatever starts it.
    if clyote_core::official::never_downloads() {
        command.env(clyote_core::product::env::SOURCES_DOWNLOAD, "off");
    }
    command
}

/// Whether the two paths are one file, links of either kind followed.
#[cfg(unix)]
fn same_file(left: &Path, right: &Path) -> bool {
    use std::os::unix::fs::MetadataExt;

    match (std::fs::metadata(left), std::fs::metadata(right)) {
        (Ok(left), Ok(right)) => left.dev() == right.dev() && left.ino() == right.ino(),
        _ => false,
    }
}

/// Whether the two paths resolve to one file.
#[cfg(not(unix))]
fn same_file(left: &Path, right: &Path) -> bool {
    match (std::fs::canonicalize(left), std::fs::canonicalize(right)) {
        (Ok(left), Ok(right)) => left == right,
        _ => false,
    }
}

#[derive(serde::Deserialize)]
struct Identity {
    product: String,
    version: String,
}

/// The product and version that `stdout`, the answer to the probe of `tool`, states.
fn reported_identity(tool: &Tool, stdout: &[u8]) -> Option<(String, String)> {
    match tool.probe {
        Probe::Json => serde_json::from_slice::<Identity>(stdout)
            .ok()
            .map(|id| (id.product, id.version)),
        Probe::Plain => {
            let text = std::str::from_utf8(stdout).ok()?;
            // The product is a command and may hold a space; the version never does.
            let (product, version) = text.trim().rsplit_once(' ')?;
            Some((product.to_owned(), version.to_owned()))
        }
    }
}

/// Probe `located` for its product and version (`--version --json`, or `--version` for a tool whose
/// [`Probe`] is plain) and require the expected product and package version.
pub fn verify(tool: &Tool, located: &Located) -> Result<String, String> {
    let version = env!("CARGO_PKG_VERSION");
    let flags: &[&str] = match tool.probe {
        Probe::Json => &["--version", "--json"],
        Probe::Plain => &["--version"],
    };
    let reason = match located.command().args(flags).output() {
        Ok(output) if output.status.success() => match reported_identity(tool, &output.stdout) {
            Some((product, found)) if product == tool.command && found == version => {
                return Ok(found);
            }
            Some((product, found)) => format!("reported {product} {found}"),
            None => "returned no valid product and version".to_owned(),
        },
        Ok(output) => format!("version probe exited with {}", output.status),
        Err(error) => format!("version probe failed: {error}"),
    };
    let expected = if tool.name == binary::TRANSFORM {
        format!("{} of release {version}", tool.shown())
    } else {
        format!("{} {version}", tool.command)
    };
    Err(format!(
        "{INCOMPATIBLE}: {} {reason}. Expected {expected}. {}",
        located.path.display(),
        tool.install
    ))
}

/// Bounded output size kept from a quiet `<tool> validate` run.
const QUIET_OUTPUT_LIMIT: usize = 4096;

/// Outcome of an offline `<tool> validate` check.
pub enum ToolValidation {
    /// The tool is not installed; nothing was checked.
    Skipped(String),
    /// The tool accepted the documents.
    Passed,
    /// The tool refused the documents (bounded output).
    Failed(String),
}

/// Run `<tool> validate <args>...` quietly; missing executable is `Skipped`, never a failure.
pub fn validate_quietly(tool: &Tool, args: &[OsString]) -> ToolValidation {
    validate_saying(tool, args).0
}

/// [`validate_quietly`] for a check that says something when it passes: with it comes the standard
/// output of the tool, bounded, empty unless it passed.
pub fn validate_saying(tool: &Tool, args: &[OsString]) -> (ToolValidation, String) {
    let located = match installed(tool) {
        Ok(located) => located,
        Err(message) => {
            let why = message.lines().next().unwrap_or("").to_owned();
            return (ToolValidation::Skipped(why), String::new());
        }
    };
    if let Err(message) = verify(tool, &located) {
        return (ToolValidation::Failed(message), String::new());
    }
    run_validate(&located, args, &[])
}

/// Run `<surface> validate <args>...` with stdout/stderr captured and bounded, and `variables`
/// added to its environment.
pub fn validate_program(
    located: &Located,
    args: &[OsString],
    variables: &[(&str, &str)],
) -> ToolValidation {
    run_validate(located, args, variables).0
}

fn run_validate(
    located: &Located,
    args: &[OsString],
    variables: &[(&str, &str)],
) -> (ToolValidation, String) {
    let mut command = located.command();
    command
        .arg("validate")
        .args(args)
        .envs(variables.iter().copied());
    match output_with_candidate(&mut command) {
        Ok(output) if output.status.success() => {
            let said = bounded(String::from_utf8_lossy(&output.stdout).into_owned());
            (ToolValidation::Passed, said)
        }
        Ok(output) => {
            let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
            text.push_str(&String::from_utf8_lossy(&output.stderr));
            (ToolValidation::Failed(bounded(text)), String::new())
        }
        Err(error) => {
            let why = format!("could not start {}: {error}", located.path.display());
            (ToolValidation::Skipped(why), String::new())
        }
    }
}

/// `text` cut at [`QUIET_OUTPUT_LIMIT`], on a character boundary, and trimmed.
fn bounded(mut text: String) -> String {
    let end = (0..=QUIET_OUTPUT_LIMIT.min(text.len()))
        .rev()
        .find(|index| text.is_char_boundary(*index))
        .unwrap_or(0);
    text.truncate(end);
    text.trim().to_owned()
}

/// Run `command` to its end, its output captured, with the documents this process holds (see
/// [`clyote_core::candidate`]) on its standard input.
pub fn output_with_candidate(command: &mut Command) -> std::io::Result<Output> {
    let Some(documents) = clyote_core::candidate::to_input()? else {
        return command.output();
    };
    let mut child = command
        .env(clyote_core::product::env::CANDIDATE_ON_STDIN, "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    // The child reads all of it before it works. One that ends early leaves the rest unread, and
    // its own output says why.
    if let Some(mut input) = child.stdin.take() {
        let _ = input.write_all(&documents);
    }
    child.wait_with_output()
}

/// In a child: holds the documents its parent holds, when it says it does. `Err` is the exit code
/// of a child that could not take them, so that it never checks the files on disk in their place.
pub fn receive_candidate() -> Result<Option<clyote_core::candidate::Held>, ExitCode> {
    if std::env::var_os(clyote_core::product::env::CANDIDATE_ON_STDIN).is_none() {
        return Ok(None);
    }
    clyote_core::candidate::receive(std::io::stdin().lock())
        .map(Some)
        .map_err(|error| {
            eprintln!("error: the documents to check were not received: {error}");
            ExitCode::from(crate::exit::EXIT_NOT_STARTED)
        })
}

fn file_name(tool: &Tool) -> String {
    format!("{}{}", tool.name, std::env::consts::EXE_SUFFIX)
}

fn is_executable(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::PermissionsExt::mode(&metadata.permissions()) & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

#[cfg(test)]
#[path = "../tests/unit/companion/tests.rs"]
mod tests;
