//! `clyote help`: print command help text or emit the parser-derived command tree as JSON.
use std::ffi::OsStr;
use std::process::ExitCode;

use clap::CommandFactory;
use clyote_runtime::companion::forward::FORWARDED;
use clyote_runtime::companion::{
    ENRICH, Located, LocationSource, TRANSFORM, Tool, forward, installed, verify,
};
use clyote_runtime::help::{CompanionInfo, HelpTree, run_help_command_with_companions};

#[derive(clap::Args)]
pub(crate) struct HelpArgs {
    /// A command such as `list streams`, or a kind: pipeline, manifest, stage or destination.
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
            let mut tree = help_tree_of(&located)?;
            tree.commands.retain(|entry| listed(word, &entry.path));
            Some((word, tree))
        })
        .collect()
}

/// `help ops …`, `help enrich …` and `help mcp …` as text are the help of the surface itself, what
/// `<the words> --help` prints: it names the surface's commands and only the options it takes.
/// `None` for any other path, and when no executable has the surface: the help of the forwarding
/// command is then all there is.
fn surface_help(path: &[String]) -> Option<ExitCode> {
    let (word, rest) = path.split_first()?;
    let tool = forward::tool_for(OsStr::new(word))?;
    let located = installed(tool).ok()?;
    if !matches!(located.source, LocationSource::Own(_)) {
        verify(tool, &located).ok()?;
    }
    let mut command = located.command();
    command.args(rest).arg("--help");
    Some(forward::become_command(command))
}

/// The words under `enrich` that no other command of `clyote` does.
const ENRICH_ONLY: [&str; 6] = [
    "evaluate", "release", "propose", "approve", "detect", "cache",
];

/// Whether the command `path` of the surface `word` is one of `clyote`'s. `help` and `completions`
/// are listed once, and what `enrich` shares with the pipeline's commands (`run`, `validate`,
/// `status`) is not listed twice.
fn listed(word: &str, path: &[String]) -> bool {
    let Some(first) = path.first().map(String::as_str) else {
        return true;
    };
    if matches!(first, "help" | "completions") {
        return false;
    }
    word != "enrich" || ENRICH_ONLY.contains(&first)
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
    let mut lines = Vec::new();

    for tool in [&TRANSFORM, &ENRICH] {
        let verified = installed(tool).and_then(|located| {
            let version = verify(tool, &located)?;
            Ok((located, version))
        });
        let word = forward::word_of(tool).unwrap_or(tool.command);
        match verified {
            Ok((located, version)) => {
                let where_found = match located.source {
                    LocationSource::Own(_) => String::new(),
                    LocationSource::Beside => "found beside clyote".to_owned(),
                    LocationSource::Env => format!("found via {}", tool.bin_env),
                };
                // A surface built in is part of the command list itself.
                if !matches!(located.source, LocationSource::Own(_)) {
                    let commands = companion_commands(tool, &located).join(", ");
                    // The transform stages have no command of their own, so none prints their help.
                    let more = if tool.command == TRANSFORM.command {
                        String::new()
                    } else {
                        format!("   run `{} help`", tool.command)
                    };
                    lines.push(format!(
                        "  {word:<9} {where_found} ({version})   commands: {commands}{more}"
                    ));
                }
                infos.push(CompanionInfo {
                    binary: tool.command.to_owned(),
                    available: true,
                    path: Some(located.path.display().to_string()),
                    version: Some(version),
                    install: None,
                });
            }
            Err(_) => {
                lines.push(if tool.command == TRANSFORM.command {
                    format!("  {word:<9} not found: use a clyote built with the feature `transform`")
                } else {
                    format!(
                        "  {word:<9} not found: use a clyote that builds it in, or set {} to a `{}` of the same release",
                        tool.bin_env, tool.command
                    )
                });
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

    let section = if lines.is_empty() {
        String::new()
    } else {
        lines.insert(0, "Companion tools (same release):".to_owned());
        lines.join("\n")
    };
    (infos, section)
}

pub(crate) fn run(args: &HelpArgs, json: bool) -> ExitCode {
    if let Some(kind) = super::kinds::asked(&args.path) {
        let surfaces = if json { held_surfaces() } else { Vec::new() };
        return super::kinds::help(kind, json, surfaces);
    }
    if !json && let Some(code) = surface_help(&args.path) {
        return code;
    }
    let (companions, section) = if args.path.is_empty() {
        let (infos, text) = inspect_companions();
        (infos, Some(text).filter(|text| !text.is_empty()))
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
