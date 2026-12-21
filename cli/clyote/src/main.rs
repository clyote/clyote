//! The `clyote` executable: every command of Clyote in one binary.
//!
//! The command surface is chosen before anything reads the arguments:
//!
//! 1. The name the program is run under. `clyote-transform`, `clyote-enrich`, `clyote-ops` and
//!    `clyote-mcp`, a link or a copy of this file, are those surfaces.
//! 2. The first argument. `clyote transform|enrich|ops|mcp ...` runs that surface in this process,
//!    unless `CLYOTE_<TOOL>_BIN` names another executable for it.
//! 3. Otherwise extract and load. It also hands over a word whose surface this build leaves out, or
//!    that a variable overrides, to the executable the companion lookup finds.
//!
//! One process runs one surface: the panic hook, the log level and the telemetry providers are
//! set once. Nothing else lives here; each surface is a library.
#[cfg(test)]
#[path = "../tests/unit/dispatch.rs"]
mod tests;

use std::ffi::{OsStr, OsString};
use std::path::Path;
use std::process::ExitCode;

use clyote_core::product::binary;
use clyote_runtime::companion::{self, Tool, forward};

/// The entry point of a command surface: its arguments, the program name first.
type Entry = fn(Vec<OsString>) -> ExitCode;

/// The surfaces this build holds beside extract and load, by the word that selects each.
const LINKED: &[(&str, Entry)] = &[
    #[cfg(feature = "transform")]
    ("transform", clyote_transform_cli::run),
    #[cfg(feature = "enrich")]
    ("enrich", clyote_enrich_cli::run),
    #[cfg(feature = "ops")]
    ("ops", clyote_ops::run),
    #[cfg(feature = "mcp")]
    ("mcp", clyote_mcp::run),
];

/// What this executable tells the companion lookup it holds. `clyote` itself is one: serve and the
/// MCP server run it again as a child.
const OWN: &[&str] = &[
    binary::CLI,
    #[cfg(feature = "transform")]
    binary::TRANSFORM,
    #[cfg(feature = "enrich")]
    binary::ENRICH,
    #[cfg(feature = "ops")]
    binary::OPS,
    #[cfg(feature = "mcp")]
    binary::MCP,
];

/// The entry point of the surface of `word`, when this build holds it.
fn entry(word: &str) -> Option<Entry> {
    LINKED
        .iter()
        .find(|(name, _)| *name == word)
        .map(|&(_, run)| run)
}

/// What the arguments select.
#[derive(Debug, PartialEq, Eq)]
enum Route {
    /// The surface of a word, with the arguments it runs with, the program name first.
    Surface(&'static str, Vec<OsString>),
    /// Extract and load, with the process's arguments unchanged.
    Extract(Vec<OsString>),
}

/// The word of the surface that `program`, the name the executable was run under, names.
fn alias_word(program: &OsStr) -> Option<&'static str> {
    let name = Path::new(program).file_name()?.to_str()?;
    let name = name
        .strip_suffix(std::env::consts::EXE_SUFFIX)
        .unwrap_or(name);
    forward::FORWARDED
        .iter()
        .find(|(_, tool)| tool.name == name)
        .map(|&(word, _)| word)
}

/// The route of `args`, the program name first. `holds` says whether this build holds the surface of
/// a word, and `overridden` whether a variable names another executable for a tool.
fn route(
    mut args: Vec<OsString>,
    holds: impl Fn(&str) -> bool,
    overridden: impl Fn(&Tool) -> bool,
) -> Route {
    if let Some(word) = args.first().and_then(|program| alias_word(program)) {
        return Route::Surface(word, args);
    }
    let selected = args
        .get(1)
        .and_then(|word| forward::tool_for(word))
        .filter(|tool| !overridden(tool))
        .and_then(forward::word_of)
        .filter(|word| holds(word));
    match selected {
        Some(word) => {
            args.remove(1);
            Route::Surface(word, args)
        }
        None => Route::Extract(args),
    }
}

/// Whether the override variable of `tool` is set.
fn overridden(tool: &Tool) -> bool {
    std::env::var_os(tool.bin_env).is_some_and(|value| !value.is_empty())
}

fn main() -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `clyote_panic` line.
    clyote_runtime::panic_hook::install();
    companion::declare_own_surfaces(OWN);
    let args: Vec<OsString> = std::env::args_os().collect();
    match route(args, |word| entry(word).is_some(), overridden) {
        Route::Surface(word, args) => match entry(word) {
            Some(run) => run(args),
            // A link of a surface's name to a build that leaves the surface out.
            None => clyote_runtime::exit::command_not_compiled(binary::CLI, word, word, false),
        },
        Route::Extract(args) => clyote_extract::run(args),
    }
}
