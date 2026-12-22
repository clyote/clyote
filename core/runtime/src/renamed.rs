//! The commands that have another name since 0.3.0. An old name is a usage error that says the new
//! one; nothing runs under it. This module leaves with 0.4.0.

use std::ffi::OsString;
use std::process::ExitCode;

use crate::exit::EXIT_USAGE;

/// Every old command, by its words, and the command of this release.
pub const RENAMED: &[(&str, &str)] = &[
    ("pipeline create", "create pipeline"),
    ("pipeline add", "create stage"),
    ("pipeline list", "list pipelines"),
    ("pipeline", "create pipeline"),
    ("manifest create", "create manifest"),
    ("manifest import", "create manifest --from-openapi"),
    ("manifest infer-schema", "infer schema"),
    ("manifest detect-pagination", "detect pagination"),
    ("manifest config-schema", "show manifest"),
    ("manifest", "create manifest"),
    ("source list", "list manifests"),
    ("source describe", "show manifest"),
    ("source pull", "create manifest --from-registry"),
    ("source", "list manifests"),
    ("destination list", "list destinations"),
    ("destination describe", "show destination"),
    ("destination check", "check"),
    ("destination spec", "show destination"),
    ("destination", "list destinations"),
    ("discover", "list streams"),
    ("inspect", "show"),
    ("dry-run", "sample"),
    ("read", "sample --all"),
    ("init", "create pipeline"),
    ("state show", "show state"),
    ("state reset", "reset state"),
    ("state", "show state"),
    ("transform run", "run --stage"),
    ("transform serve", "serve --rules"),
    ("transform develop", "sample --stage"),
    ("transform sample", "sample --stage"),
    ("transform validate", "validate"),
    ("transform describe", "show pipeline --stage"),
    ("transform", "run --stage"),
    ("enrich run", "run --with-enrich"),
    ("enrich plan", "run --plan"),
    ("enrich validate", "validate"),
    ("enrich describe", "show pipeline --stage"),
    ("enrich status", "status --stage"),
    ("repair plan", "repair --plan"),
    ("repair run", "repair"),
    ("repair list", "list repairs"),
    ("repair abandon", "repair --abandon"),
    ("iceberg maintain", "ops iceberg"),
    ("iceberg", "ops iceberg"),
    ("ops export", "export"),
    ("history", "ops history"),
    ("gc", "ops gc"),
    ("repartition", "ops repartition"),
    ("attachments", "ops attachments"),
];

/// The most words an old name has.
const LONGEST: usize = 3;

/// The words that select the command in `args`, the program name first: the leading ones, past the
/// global options and `help`.
fn leading_words(args: &[OsString]) -> Vec<&str> {
    let mut words = Vec::new();
    let mut rest = args.iter().skip(1).map(|argument| argument.to_str());
    while let Some(Some(argument)) = rest.next() {
        match argument {
            "--json" | "-q" | "--quiet" => {}
            "--log-level" | "--log_level" => {
                let _ = rest.next();
            }
            "help" if words.is_empty() => {}
            _ if argument.starts_with("--log-level=") || argument.starts_with("--log_level=") => {}
            _ if argument.starts_with('-') => break,
            _ => {
                words.push(argument);
                if words.len() == LONGEST {
                    break;
                }
            }
        }
    }
    words
}

/// The old command `args` start with, and its name now; the longest match wins.
#[must_use]
pub fn find(args: &[OsString]) -> Option<(&'static str, &'static str)> {
    let words = leading_words(args);
    (1..=words.len()).rev().find_map(|length| {
        let typed = words[..length].join(" ");
        RENAMED.iter().find(|(old, _)| *old == typed).copied()
    })
}

/// The command that prints the arguments of the command `path`. The text help of another surface's
/// command is that surface's own, so it is asked there.
fn help_of(path: &[&str]) -> String {
    let cli = clyote_core::product::command::CLI;
    let words = path.join(" ");
    if path.len() > 1 && matches!(path[0], "enrich" | "ops" | "mcp") {
        format!("{cli} {words} --help")
    } else {
        format!("{cli} help {words}")
    }
}

/// Refuses an old command name with the usage code, saying the new one. `None` when `args`, the
/// program name first, name no old command.
#[must_use]
pub fn refusal(args: &[OsString]) -> Option<ExitCode> {
    let (old, new) = find(args)?;
    let message = format!("`{old}` is now `{new}`");
    let path: Vec<&str> = new
        .split_whitespace()
        .take_while(|word| !word.starts_with('-'))
        .collect();
    if args.iter().any(|argument| argument == "--json") {
        eprintln!(
            "{}",
            serde_json::json!({"error": "usage", "message": message, "help": path})
        );
    } else {
        eprintln!(
            "error: {message}\n\nRun '{}' for its arguments.",
            help_of(&path)
        );
    }
    Some(ExitCode::from(EXIT_USAGE))
}

#[cfg(test)]
#[path = "../tests/unit/renamed/tests.rs"]
mod tests;
