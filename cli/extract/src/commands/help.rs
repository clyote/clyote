//! `clyote help`: print command help text or emit the parser-derived command tree as JSON.
use std::process::ExitCode;

use clap::CommandFactory;
use clyote_core::product;
use clyote_runtime::companion::forward::FORWARDED;
use clyote_runtime::companion::{
    ENRICH, Located, LocationSource, TRANSFORM, Tool, forward, installed, verify,
};
use clyote_runtime::help::{CompanionInfo, HelpTree, run_help_command_with_companions};

#[derive(clap::Args)]
pub(crate) struct HelpArgs {
    /// Command path to describe, e.g. `destination check`.
    #[arg(value_name = "COMMAND")]
    pub(crate) path: Vec<String>,
}

/// The tree `<tool> help --json` prints; `None` when it prints none.
fn help_tree_of(located: &Located) -> Option<HelpTree> {
    let output = located.command().args(["help", "--json"]).output().ok()?;
    if !output.status.success() {
        return None;
    }
    serde_json::from_slice(&output.stdout).ok()
}

/// The trees of the surfaces this executable holds, by word. A surface beside it is not one of
/// them: its forwarding command stays in the tree as it is.
fn held_surfaces() -> Vec<(&'static str, HelpTree)> {
    FORWARDED
        .iter()
        .filter_map(|&(word, tool)| {
            let located = installed(tool).ok()?;
            if !matches!(located.source, LocationSource::Own(_)) {
                return None;
            }
            help_tree_of(&located).map(|tree| (word, tree))
        })
        .collect()
}

/// Probe a verified companion's top-level commands via `<tool> help --json`, falling back to its
/// declared command list if the probe does not return a `HelpTree`.
fn companion_commands(tool: &Tool, located: &Located) -> Vec<String> {
    if let Some(tree) = help_tree_of(located) {
        let mut names = Vec::new();
        for cmd in &tree.commands {
            if let Some(first) = cmd.path.first()
                && !names.contains(first)
            {
                names.push(first.clone());
            }
        }
        if !names.is_empty() {
            return names;
        }
    }
    tool.subcommands
        .iter()
        .map(|name| (*name).to_owned())
        .collect()
}

/// Build the `companions` JSON entries and the human-readable companions section for `clyote help`.
fn inspect_companions() -> (Vec<CompanionInfo>, String) {
    let mut infos = Vec::new();
    let mut lines = vec!["Companion tools (same release):".to_owned()];

    for tool in [&TRANSFORM, &ENRICH] {
        let verified = installed(tool).and_then(|located| {
            let version = verify(tool, &located)?;
            Ok((located, version))
        });
        let word = forward::word_of(tool).unwrap_or(tool.command);
        match verified {
            Ok((located, version)) => {
                let where_found = match located.source {
                    LocationSource::Own(_) => format!("built into {}", product::command::CLI),
                    LocationSource::Beside => "found beside clyote".to_owned(),
                    LocationSource::Env => format!("found via {}", tool.bin_env),
                };
                let commands = companion_commands(tool, &located).join(", ");
                lines.push(format!(
                    "  {word:<9} {where_found} ({version})   commands: {commands}   run `{} help`",
                    tool.command
                ));
                infos.push(CompanionInfo {
                    binary: tool.command.to_owned(),
                    available: true,
                    path: Some(located.path.display().to_string()),
                    version: Some(version),
                    install: None,
                });
            }
            Err(_) => {
                lines.push(format!(
                    "  {word:<9} not found: use a clyote that builds it in, or set {} to a `{}` of the same release",
                    tool.bin_env, tool.command
                ));
                infos.push(CompanionInfo {
                    binary: tool.command.to_owned(),
                    available: false,
                    path: None,
                    version: None,
                    install: Some(tool.install.to_owned()),
                });
            }
        }
    }

    (infos, lines.join("\n"))
}

pub(crate) fn run(args: &HelpArgs, json: bool) -> ExitCode {
    let (companions, section) = if args.path.is_empty() {
        let (infos, text) = inspect_companions();
        (infos, Some(text))
    } else {
        (Vec::new(), None)
    };
    run_help_command_with_companions(
        &crate::Cli::command(),
        crate::COMMAND_ANNOTATIONS,
        &args.path,
        json,
        companions,
        section.as_deref(),
        if json { held_surfaces() } else { Vec::new() },
    )
}

#[cfg(test)]
#[path = "../../tests/unit/commands/help/tests.rs"]
mod tests;
