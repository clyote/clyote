//! The `clyote` executable: every command of Clyote in one binary.
//!
//! The command surface is chosen before anything reads the arguments, by the first argument alone:
//! the name the program is run under selects nothing.
//!
//! 1. `clyote-transform|enrich|ops|mcp ...` runs that surface in this process, unless
//!    `CLYOTE_<TOOL>_BIN` names another executable for it.
//! 2. Otherwise extract and load. It also hands over a word whose surface this build leaves out, or
//!    that a variable overrides, to the executable the companion lookup finds.
//!
//! One process runs one surface: the panic hook, the log level and the telemetry providers are
//! set once. Around the surface, a person at a terminal may be told once a day that something
//! newer exists ([`clyote_extract::UpdateNotice`]). Nothing else lives here; each surface is a
//! library.
#[cfg(test)]
#[path = "../tests/unit/dispatch.rs"]
mod tests;

use std::ffi::OsString;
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

/// The route of `args`, the program name first. `holds` says whether this build holds the surface of
/// a word, and `overridden` whether a variable names another executable for a tool.
fn route(
    mut args: Vec<OsString>,
    holds: impl Fn(&str) -> bool,
    overridden: impl Fn(&Tool) -> bool,
) -> Route {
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
    // The Kafka client compiles a second rustls provider (`ring`) into the build, and rustls then
    // picks none by itself: a client library that names none would panic. This installs the
    // workspace's provider, the one rustls picked while it was the only one.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    companion::declare_own_surfaces(OWN);
    // An enrich stage takes the types of a table of a transform stage from its SQL.
    #[cfg(all(feature = "transform", feature = "enrich"))]
    clyote_core::register_table_planner(clyote_transform_cli::validate::planned_schema);
    let mut args: Vec<OsString> = std::env::args_os().collect();
    // Another command of this executable started it; anything else is what a person or a
    // program typed, which reaches no command that only such a child runs.
    let child = args.get(1).is_some_and(|word| word == forward::CHILD);
    if child {
        args.remove(1);
    } else if let Some(code) = clyote_runtime::cli::refuse_child_command(&args) {
        return code;
    }
    // Every surface may look a name up in a config location. The copy a surface reads goes when
    // this function returns.
    clyote_extract::install_config_location();
    let _copy = clyote_runtime::config_location::Cleanup;
    // The line is for a person, after the command: it changes neither what the command does nor
    // how it ends.
    let notice = clyote_extract::UpdateNotice::start(&args, child);
    let code = match route(args, |word| entry(word).is_some(), overridden) {
        Route::Surface(word, args) => match entry(word) {
            Some(run) => run(args),
            // `route` selects only a surface this build holds.
            None => clyote_runtime::exit::command_not_compiled(binary::CLI, word, word, false),
        },
        Route::Extract(args) => clyote_extract::run(args),
    };
    notice.say();
    code
}
