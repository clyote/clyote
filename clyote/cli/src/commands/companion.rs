//! Companion executable integration and moved-command stubs (`clyote transform`, `clyote enrich`).
//!
//! Lookup and identity verification live in `clyote_runtime::companion` (P4: `CLYOTE_<TOOL>_BIN`
//! or beside the calling executable, never `PATH`). `clyote transform` and `clyote enrich` are hidden
//! stubs that refuse with `CLY-COMMAND-MOVED` and exit code 2.
use std::process::ExitCode;

use clyote_runtime::companion::{LocationSource, Tool};
use clyote_runtime::exit::EXIT_NOT_STARTED;

pub(crate) use clyote_runtime::companion::{
    ENRICH, INCOMPATIBLE, TRANSFORM, ToolValidation, installed, validate_program, validate_quietly,
    verify,
};

/// Suggest the direct companion invocation for arguments handed to the retired `clyote <tool>` stub.
fn suggested_command(tool: &Tool, args: &[String]) -> String {
    if args.is_empty() {
        return format!("{} run --pipeline ...", tool.name);
    }
    let first = args[0].as_str();
    if tool.subcommands.contains(&first) {
        format!("{} {}", tool.name, args.join(" "))
    } else {
        format!("{} run {}", tool.name, args.join(" "))
    }
}

/// Format the `CLY-COMMAND-MOVED` refusal message for a retired `clyote <tool>` stub.
fn moved_message(
    tool: &Tool,
    args: &[String],
    location: Result<clyote_runtime::companion::Located, String>,
) -> String {
    let suggested = suggested_command(tool, args);
    match location {
        Ok(located) => {
            let where_found = match located.source {
                LocationSource::Beside => "found beside clyote".to_owned(),
                LocationSource::Env => format!("found via {}", tool.bin_env),
            };
            format!(
                "CLY-COMMAND-MOVED: {} is its own executable. Run '{suggested}' ({where_found}).",
                tool.name
            )
        }
        Err(_) => format!(
            "CLY-COMMAND-MOVED: {} is its own executable. Run '{suggested}'.\n{}",
            tool.name, tool.install
        ),
    }
}

/// Refuse `clyote transform ...` or `clyote enrich ...` with exit code 2 and `CLY-COMMAND-MOVED`.
pub(crate) fn moved(tool: &Tool, args: &[String]) -> ExitCode {
    eprintln!("{}", moved_message(tool, args, installed(tool)));
    ExitCode::from(EXIT_NOT_STARTED)
}

#[cfg(test)]
#[path = "../../tests/unit/commands/companion/tests.rs"]
mod tests;
