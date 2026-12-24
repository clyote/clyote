//! The commands and options that have another name since 0.3.0. An old name is a usage error that
//! says the new one; nothing runs under it. The one exception is [`HIDDEN_OPTION`]. This module
//! leaves with 0.4.0.

use std::ffi::OsString;
use std::process::ExitCode;

use crate::exit::EXIT_USAGE;

/// Every old command, by its words, and the command of this release.
pub const RENAMED: &[(&str, &str)] = &[
    ("pipeline create", "create pipeline"),
    ("pipeline add", "create stage"),
    ("pipeline list", "list pipelines"),
    ("manifest create", "create manifest"),
    ("manifest import", "create manifest --from-openapi"),
    ("manifest infer-schema", "infer schema"),
    ("manifest detect-pagination", "detect pagination"),
    ("manifest config-schema", "show manifest"),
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
    ("transform run", "run -s PIPELINE.STAGE"),
    ("transform serve", "serve --rules"),
    ("transform develop", "sample -s PIPELINE.STAGE"),
    ("transform sample", "sample -s PIPELINE.STAGE"),
    ("transform validate", "validate"),
    ("transform describe", "show pipeline -s PIPELINE.STAGE"),
    ("transform", "run -s PIPELINE.STAGE"),
    ("enrich run", "run --with-enrich"),
    ("enrich plan", "run --plan"),
    ("enrich validate", "validate"),
    ("enrich describe", "show pipeline -s PIPELINE.STAGE"),
    ("enrich status", "status -s PIPELINE.STAGE"),
    ("repair plan", "repair --plan"),
    ("repair run", "repair"),
    ("repair list", "list repairs"),
    ("repair abandon", "repair --abandon"),
    ("iceberg maintain", "ops iceberg"),
    ("iceberg", "ops iceberg"),
    ("ops export", "export"),
    ("history", "ops history"),
    ("gc", "ops clean"),
    ("ops gc", "ops clean"),
    ("enrich cache prune", "ops clean --cache"),
    ("enrich cache", "ops clean --cache"),
    ("repartition", "ops repartition"),
    ("repartition plan", "ops repartition --plan"),
    ("repartition apply", "ops repartition --from-plan"),
    ("ops repartition plan", "ops repartition --plan"),
    ("ops repartition apply", "ops repartition --from-plan"),
    ("attachments", "ops attachments"),
];

/// The option that named the pipeline before it went by position. A command that takes the position
/// still runs it, so that the schedules of 0.2.0 do not break: help and completions leave it out,
/// and `help --json` marks it as deprecated. It is refused beside the position, and it leaves with
/// 0.4.0. It stays in the help of the commands whose `[NAME]` is something other than the pipeline.
pub const HIDDEN_OPTION: &str = "--pipeline";

/// The options that named a part before `-s PIPELINE[.PART]`. A command that took one still takes
/// it for one release, hidden and marked as deprecated as [`HIDDEN_OPTION`] is, and says the new
/// form on stderr. On a command where the word means something else, the option is visible.
pub const HIDDEN_PART_OPTIONS: &[&str] = &["--stage", "--step", "--stream"];

/// What `ops` called the memory budget before every command said `--memory-limit-bytes`. Hidden
/// and deprecated for one release, as the others are.
pub const HIDDEN_MEMORY_OPTION: &str = "--memory-bytes";

/// Every old option of a command, by the command's words: the option and its name now.
pub const RENAMED_OPTIONS: &[(&str, &str, &str)] = &[
    ("ops history index", "--apply", "--collect"),
    ("ops migrate", "--dry-run", "--plan"),
];

/// The kinds `clyote help <kind>` lists the commands of. `clyote pipeline …` and `clyote manifest …`
/// are answered by that binary, with the command to write.
pub const KINDS: &[&str] = &["pipeline", "manifest", "stage", "destination"];

/// The most words an old name has.
const LONGEST: usize = 3;

/// The words that select the command in `args`, the program name first: the leading ones, past the
/// global options and `help`; and whether `help` was among them.
fn leading_words(args: &[OsString]) -> (bool, Vec<&str>) {
    let mut words = Vec::new();
    let mut help = false;
    let mut rest = args.iter().skip(1).map(|argument| argument.to_str());
    while let Some(Some(argument)) = rest.next() {
        match argument {
            "--json" | "-q" | "--quiet" | "--verbose" | "--dotenv" => {}
            "--log-level" | "--log_level" | "--log-format" | "--config-location" => {
                let _ = rest.next();
            }
            "help" if words.is_empty() => help = true,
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
                if words.len() == LONGEST {
                    break;
                }
            }
        }
    }
    (help, words)
}

/// The old command `args` start with, and its name now; the longest match wins.
#[must_use]
pub fn find(args: &[OsString]) -> Option<(&'static str, &'static str)> {
    let (help, words) = leading_words(args);
    // `help <kind>` lists the commands that work on one.
    if help && matches!(words[..], [word] if KINDS.contains(&word)) {
        return None;
    }
    (1..=words.len()).rev().find_map(|length| {
        let typed = words[..length].join(" ");
        RENAMED.iter().find(|(old, _)| *old == typed).copied()
    })
}

/// The old option `args` give their command, as typed with the command's words, and both as they
/// are named now.
#[must_use]
pub fn find_option(args: &[OsString]) -> Option<(String, String)> {
    let words = leading_words(args).1.join(" ");
    RENAMED_OPTIONS.iter().find_map(|(command, old, new)| {
        let of_command = words
            .strip_prefix(command)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(' '));
        let given = args
            .iter()
            .take_while(|argument| *argument != "--")
            .any(|argument| argument == old);
        (of_command && given).then(|| (format!("{command} {old}"), format!("{command} {new}")))
    })
}

/// The command that prints the arguments of the command `path`. The text help of another surface's
/// command is that surface's own, so it is asked there.
pub(crate) fn help_of(path: &[&str]) -> String {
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
    let (old, new) = find(args)
        .map(|(old, new)| (old.to_owned(), new.to_owned()))
        .or_else(|| find_option(args))?;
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
        let text = format!(
            "error: {message}\n\nRun '{}' for its arguments.",
            help_of(&path)
        );
        eprintln!("{}", crate::view::refusal(&text));
    }
    Some(ExitCode::from(EXIT_USAGE))
}

#[cfg(test)]
#[path = "../tests/unit/renamed/tests.rs"]
mod tests;
