//! The kinds a person thinks of first: `clyote help pipeline` lists every command that works on
//! one, as lines ready to copy. A command starts with what to do, so `clyote pipeline run x` is
//! refused with the command to write.
use clyote_runtime::outln;
use std::ffi::OsString;
use std::path::Path;
use std::process::ExitCode;

use super::first_use;

use clap::CommandFactory;
use clyote_runtime::companion::{forward, installed};
use clyote_runtime::exit::{EXIT_SUCCESS, EXIT_USAGE};
use clyote_runtime::help::{HelpTree, build_tree, merge_surface};
use clyote_runtime::pipeline_arg::shell_word;
use clyote_runtime::renamed::KINDS;
use clyote_runtime::source_names::Known;
use clyote_runtime::{config_location, suggest};

const CLI: &str = clyote_core::product::command::CLI;

/// One command of the list of a kind: the kind, the command's words, the arguments to fill in and
/// what the command does. A command that takes a kind and is not listed under it fails a test.
pub(crate) struct Row {
    pub(crate) kind: &'static str,
    pub(crate) command: &'static str,
    pub(crate) arguments: &'static str,
    words: &'static str,
}

const fn row(
    kind: &'static str,
    command: &'static str,
    arguments: &'static str,
    words: &'static str,
) -> Row {
    Row {
        kind,
        command,
        arguments,
        words,
    }
}

#[rustfmt::skip]
pub(crate) const TABLE: &[Row] = &[
    row("pipeline", "create pipeline", "PIPELINE --source MANIFEST --destination DESTINATION", "make one"),
    row("pipeline", "list pipelines", "", "which ones there are"),
    row("pipeline", "show pipeline", "PIPELINE", "what it selects and checks"),
    row("pipeline", "validate pipeline", "PIPELINE", "check its documents, offline"),
    row("pipeline", "check", "PIPELINE", "reach its source and destination"),
    row("pipeline", "sample", "PIPELINE", "read a few records, write nothing"),
    row("pipeline", "run", "PIPELINE", "extract, then run its stages"),
    row("pipeline", "serve", "PIPELINE", "run it on requests over HTTP"),
    row("pipeline", "status", "PIPELINE", "its last run"),
    row("pipeline", "list runs", "PIPELINE", "its newest runs"),
    row("pipeline", "show run", "RUN_ID -s PIPELINE", "one run"),
    row("pipeline", "list streams", "PIPELINE", "the streams its source offers"),
    row("pipeline", "show state", "PIPELINE", "what is committed"),
    row("pipeline", "query", "PIPELINE 'SQL'", "ask the committed tables"),
    row("pipeline", "export", "PIPELINE --out DIR", "write the committed records to files"),
    row("pipeline", "repair", "PIPELINE.STREAM --from DATE --plan", "extract a past period again"),
    row("pipeline", "list repairs", "PIPELINE", "its repairs"),
    row("pipeline", "reset state", "PIPELINE.STREAM --plan", "forget the state of one stream"),
    row("pipeline", "create stage", "STAGE -s PIPELINE --kind transform", "add a stage"),
    row("pipeline", "remove stage", "STAGE -s PIPELINE --plan", "remove a stage"),
    row("pipeline", "remove pipeline", "PIPELINE --plan", "remove its file, not its data"),
    row("pipeline", "remove sample", "PIPELINE --plan", "remove what `run --sample` kept"),
    row("pipeline", "detect pagination", "MANIFEST -s PIPELINE", "find how a stream pages, with its values"),
    row("pipeline", "infer schema", "MANIFEST -s PIPELINE", "read the schemas from a sample, with its values"),
    row("pipeline", "ops clean", "PIPELINE --plan", "remove what nothing references"),
    row("pipeline", "ops history audit", "PIPELINE", "verify the commit history"),
    row("pipeline", "ops history index", "PIPELINE --plan", "index the run history"),
    row("pipeline", "ops iceberg", "PIPELINE --plan", "expire old Iceberg snapshots"),
    row("pipeline", "ops flat-parts", "PIPELINE", "finish a publication of flat parts"),
    row("pipeline", "ops repartition", "PIPELINE.STREAM --plan", "rewrite a committed stream"),
    row("pipeline", "ops attachments inventory", "PIPELINE.STREAM --pointer-generation N --descriptor FILE --format FORMAT", "list the attachments of a stream"),
    row("pipeline", "ops attachments sync", "PIPELINE.STREAM --pointer-generation N --descriptor FILE --format FORMAT --target-bucket BUCKET --target-prefix PREFIX --allowed-origin URL", "copy the attachments of a stream"),
    row("pipeline", "enrich eval", "PIPELINE.STAGE --operation NAME --set FILE --models A,B", "compare models on labelled rows"),
    row("pipeline", "enrich taxonomy propose", "PIPELINE.STAGE --plan", "draft a taxonomy"),
    row("pipeline", "enrich taxonomy approve", "PIPELINE.STAGE --draft FILE --by NAME", "approve a draft"),
    row("pipeline", "enrich taxonomy drift", "PIPELINE.STAGE", "whether the taxonomy still covers the rows"),

    row("manifest", "create manifest", "MANIFEST --url URL", "make one"),
    row("manifest", "list manifests", "", "which ones there are"),
    row("manifest", "show manifest", "MANIFEST", "its streams and the values it asks for"),
    row("manifest", "validate manifest", "MANIFEST", "check it, offline"),
    row("manifest", "detect pagination", "MANIFEST", "find how a stream pages"),
    row("manifest", "infer schema", "MANIFEST", "read the schemas from a sample"),
    row("manifest", "create pipeline", "PIPELINE --source MANIFEST --destination DESTINATION", "use it in a pipeline"),
    row("manifest", "remove manifest", "MANIFEST --plan", "remove one that no pipeline uses"),
    row("manifest", "sample", "--source MANIFEST", "read a few records, with no pipeline"),
    row("manifest", "run", "--source MANIFEST --sample", "keep a sample, with no pipeline"),
    row("manifest", "query", "--source MANIFEST --sample 'SQL'", "ask that sample"),
    row("manifest", "export", "--source MANIFEST --sample --out DIR", "write that sample to files"),
    row("manifest", "remove sample", "--source MANIFEST --plan", "remove that sample"),

    row("stage", "create stage", "STAGE -s PIPELINE --kind transform", "make one"),
    row("stage", "show pipeline", "PIPELINE.STAGE", "what one does"),
    row("stage", "validate pipeline", "PIPELINE.STAGE", "check one, offline"),
    row("stage", "sample", "PIPELINE.STAGE", "what one would write"),
    row("stage", "run", "PIPELINE.STAGE", "run one alone"),
    row("stage", "serve", "PIPELINE.STAGE --rules FILE", "run one after an upstream run"),
    row("stage", "status", "PIPELINE.STAGE", "the last run of one"),
    row("stage", "export", "PIPELINE.STAGE --out DIR", "write the tables of one to files"),
    row("stage", "enrich eval", "PIPELINE.STAGE --operation NAME --set FILE --models A,B", "compare models on labelled rows"),
    row("stage", "enrich taxonomy propose", "PIPELINE.STAGE --plan", "draft a taxonomy"),
    row("stage", "enrich taxonomy approve", "PIPELINE.STAGE --draft FILE --by NAME", "approve a draft"),
    row("stage", "enrich taxonomy drift", "PIPELINE.STAGE", "whether the taxonomy still covers the rows"),
    row("stage", "remove stage", "STAGE -s PIPELINE --plan", "remove one"),

    row("destination", "list destinations", "", "which ones there are"),
    row("destination", "show destination", "DESTINATION", "its write modes and the values it asks for"),
    row("destination", "create pipeline", "PIPELINE --source MANIFEST --destination DESTINATION", "use one in a pipeline"),
    row("destination", "check", "PIPELINE --only destination", "reach the destination of a pipeline"),
];

/// Whether this process can run the command `words`: one of another surface only where that
/// surface is.
fn runs_here(words: &str) -> bool {
    words
        .split_whitespace()
        .next()
        .and_then(|word| forward::tool_for(std::ffi::OsStr::new(word)))
        .is_none_or(|tool| installed(tool).is_ok())
}

/// The lines `clyote help <kind>` prints.
fn lines(kind: &str, here: impl Fn(&str) -> bool) -> Vec<String> {
    let mut lines = vec![format!("Commands that work on a {kind}:"), String::new()];
    for entry in TABLE
        .iter()
        .filter(|entry| entry.kind == kind && here(entry.command))
    {
        let typed = format!("{CLI} {} {}", entry.command, entry.arguments);
        lines.push(format!("  {:<62} # {}", typed.trim_end(), entry.words));
    }
    lines.push(String::new());
    lines.push(format!(
        "`{CLI} help COMMAND` gives the arguments of one of them."
    ));
    lines
}

/// `tree` with the commands that work on `kind` alone.
fn of_kind(mut tree: HelpTree, kind: &str) -> HelpTree {
    tree.commands.retain(|command| {
        let words = command.path.join(" ");
        TABLE
            .iter()
            .any(|entry| entry.kind == kind && entry.command == words)
    });
    tree
}

/// The kind `clyote help <path>` asks about, when it asks about one.
pub(crate) fn asked(path: &[String]) -> Option<&'static str> {
    match path {
        [word] => KINDS.iter().copied().find(|kind| kind == word),
        _ => None,
    }
}

/// `clyote help <kind>`; with `--json`, the command tree with those commands alone.
pub(crate) fn help(kind: &str, json: bool, surfaces: Vec<(&str, HelpTree)>) -> ExitCode {
    if !json {
        outln!("{}", lines(kind, runs_here).join("\n"));
        return ExitCode::from(EXIT_SUCCESS);
    }
    let mut tree = match build_tree(&crate::Cli::command(), crate::COMMAND_ANNOTATIONS) {
        Ok(tree) => tree,
        Err(errors) => panic!("CLI help annotations drifted from parser: {errors:?}"),
    };
    for (word, surface) in surfaces {
        merge_surface(&mut tree, word, surface);
    }
    outln!(
        "{}",
        serde_json::to_string_pretty(&of_kind(tree, kind)).expect("help tree serializes")
    );
    ExitCode::from(EXIT_SUCCESS)
}

/// The global options `words` starts with, taken off.
pub(crate) fn past_options(mut words: &[String]) -> &[String] {
    while let Some(first) = words.first() {
        let taken = match first.as_str() {
            "--log-level" | "--log_level" | "--log-format" | "--config-location" => 2,
            word if word.starts_with('-') => 1,
            _ => break,
        };
        words = &words[taken.min(words.len())..];
    }
    words
}

/// What to say of `typed`, the words after `kind`, when a command was started with a kind.
fn answer(kind: &str, typed: &[String]) -> String {
    let typed = past_options(typed);
    let Some(verb) = typed.first() else {
        return format!(
            "`{kind}` is no command: `{CLI} help {kind}` lists what works on a {kind}."
        );
    };
    let of_verb: Vec<&Row> = TABLE
        .iter()
        .filter(|entry| {
            entry.kind == kind && entry.command.split(' ').next() == Some(verb.as_str())
        })
        .collect();
    // `show pipeline` before `show run`: the command that names the kind.
    let named = of_verb.iter().find(|entry| {
        entry
            .command
            .split(' ')
            .nth(1)
            .is_some_and(|word| word.trim_end_matches('s') == kind)
    });
    let found = named.or_else(|| (of_verb.len() == 1).then(|| &of_verb[0]));
    let Some(found) = found else {
        return format!(
            "`{kind} {verb}` is no command: `{CLI} help {kind}` lists what works on a {kind}."
        );
    };
    // The words of the command that were typed are not said twice.
    let said = found
        .command
        .split(' ')
        .zip(typed)
        .take_while(|(word, typed)| word == typed)
        .count();
    let rest: String = typed[said..]
        .iter()
        .map(|word| format!(" {}", shell_word(word)))
        .collect();
    format!(
        "`{kind} {verb}` is no command. Write `{CLI} {}{rest}`.",
        found.command
    )
}

/// What to say of `manifest NAME` when the name is a source: the commands that do something with
/// it. `None` when the word after `manifest` is a command's, or names no source.
fn source_answer(kind: &str, typed: &[String]) -> Option<String> {
    let name = past_options(typed).first()?;
    let verb = |entry: &Row| entry.command.split(' ').next() == Some(name.as_str());
    if kind != "manifest" || TABLE.iter().any(verb) || config_location::is_set() {
        return None;
    }
    let claim = match first_use::find(name, &crate::commands::project_dir::here()) {
        Known::Source => format!("`{name}` is a source."),
        Known::Unsure => format!("If `{name}` is a source:"),
        Known::Not => return None,
    };
    Some(format!(
        "`{kind} {name}` is no command. {claim}\nSee what it asks for:\n  {}\n{}",
        suggest::show_source(name),
        suggest::source_steps(name, name)
    ))
}

/// Refuses `clyote pipeline …` and `clyote manifest …` with the usage code; `None` when `args`, the
/// program name first, start with neither.
pub(crate) fn refusal(args: &[OsString]) -> Option<ExitCode> {
    let words: Vec<String> = args
        .iter()
        .skip(1)
        .map(|word| word.to_string_lossy().into_owned())
        .collect();
    let (kind, typed) = past_options(&words).split_first()?;
    if !matches!(kind.as_str(), "pipeline" | "manifest") {
        return None;
    }
    let message = source_answer(kind, typed).unwrap_or_else(|| answer(kind, typed));
    if words.iter().any(|word| word == "--json") {
        eprintln!(
            "{}",
            serde_json::json!({
                "error": "usage",
                "message": message,
                "help": [kind],
                "help_command": format!("{CLI} help {kind}"),
            })
        );
    } else {
        eprintln!(
            "{}",
            clyote_runtime::view::refusal(&format!("error: {message}"))
        );
    }
    Some(ExitCode::from(EXIT_USAGE))
}

#[cfg(test)]
#[path = "../../tests/unit/commands/kinds/tests.rs"]
mod tests;
