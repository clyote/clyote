//! Companion executable integration (`clyote-transform`, `clyote enrich`, `clyote ops`, `clyote mcp`).
//!
//! Lookup, identity verification and the hand-over live in `clyote_runtime::companion`
//! (`CLYOTE_<TOOL>_BIN`, this executable when it holds the surface, a file beside it, never `PATH`).
//! `run` hands the process over before it parses anything, when the first argument is one of the four
//! words, so what reaches this module is the refusal of an option written before the word.
use std::process::ExitCode;

use clyote_runtime::companion::forward::FORWARDED;
use clyote_runtime::exit::EXIT_USAGE;

pub(crate) use clyote_runtime::companion::{
    ENRICH, INCOMPATIBLE, TRANSFORM, ToolValidation, installed, validate_program, validate_quietly,
    verify,
};

/// The refusal of `clyote --json transform ...`: an option written before the word is parsed by
/// `clyote` and not passed on, so the sibling would never see it.
fn options_before_message(word: &str) -> String {
    let command = FORWARDED
        .iter()
        .find(|(name, _)| *name == word)
        .map_or("the command", |(_, tool)| tool.command);
    format!(
        "options written before `{word}` are not passed to {command}; write them after the word, as in `clyote {word} --json`"
    )
}

/// Refuse `clyote <option> transform ...` (and `enrich`, `ops`, `mcp`) with exit code 64, as for any
/// other usage error. With `json` the refusal is the JSON object of the other usage errors.
pub(crate) fn options_before(word: &str, json: bool) -> ExitCode {
    let message = options_before_message(word);
    if json {
        eprintln!(
            "{}",
            serde_json::json!({
                "error": "usage",
                "message": message,
                "help": [word],
            })
        );
    } else {
        eprintln!(
            "{}",
            clyote_runtime::view::refusal(&format!("error: {message}"))
        );
    }
    ExitCode::from(EXIT_USAGE)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/companion/tests.rs"]
mod tests;
