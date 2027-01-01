//! The kinds a person thinks of first: `clyote help pipeline` lists every command that works on
//! one, as lines ready to copy. A command starts with what to do, so `clyote pipeline run x` is
//! refused with the command to write.
use clyote_runtime::outln;
use std::ffi::OsString;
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
    row("pipeline", "create pipeline", "PIPELINE --source SOURCE --destination DESTINATION", "make one"),
    row("pipeline", "list pipelines", "", "which ones there are"),
    row("pipeline", "show pipeline", "PIPELINE", "what it selects and checks"),
    row("pipeline", "validate pipeline", "PIPELINE", "check its documents, offline"),
    row("pipeline", "check pipeline", "PIPELINE", "reach its source and destination"),
    row("pipeline", "run pipeline", "PIPELINE --sample", "see a few rows, commit nothing"),
    row("pipeline", "run pipeline", "PIPELINE", "extract, then run its stages"),
    row("pipeline", "serve pipeline", "PIPELINE", "run it on requests over HTTP"),
    row("pipeline", "status pipeline", "PIPELINE", "its last run"),
    row("pipeline", "list runs pipeline", "PIPELINE", "its newest runs"),
    row("pipeline", "show run", "RUN_ID --pipeline PIPELINE", "one run"),
    row("pipeline", "list streams pipeline", "PIPELINE", "the streams its source offers"),
    row("pipeline", "show state pipeline", "PIPELINE", "what is committed"),
    row("pipeline", "query pipeline", "PIPELINE 'SQL'", "ask the committed tables"),
    row("pipeline", "export pipeline", "PIPELINE --out DIR", "write the committed records to files"),
    row("pipeline", "repair pipeline", "PIPELINE.extract.STREAM --from DATE --plan", "extract a past period again"),
    row("pipeline", "list repairs pipeline", "PIPELINE", "its repairs"),
    row("pipeline", "reset state pipeline", "PIPELINE.extract.STREAM --plan", "forget the state of one stream"),
    row("pipeline", "create stage", "STAGE --pipeline PIPELINE --kind transform", "add a stage"),
    row("pipeline", "remove stage", "STAGE --pipeline PIPELINE --plan", "remove a stage"),
    row("pipeline", "remove pipeline", "PIPELINE --plan", "remove its file, not its data"),
    row("pipeline", "remove sample pipeline", "PIPELINE --plan", "remove what its sample kept"),
    row("pipeline", "detect pagination source", "SOURCE --pipeline PIPELINE", "find how a stream pages, with its values"),
    row("pipeline", "detect schema source", "SOURCE --pipeline PIPELINE", "read the schemas from a sample, with its values"),
    row("pipeline", "ops clean pipeline", "PIPELINE --plan", "remove what nothing references"),
    row("pipeline", "ops audit history pipeline", "PIPELINE", "verify the commit history"),
    row("pipeline", "ops index history pipeline", "PIPELINE --plan", "index the run history"),
    row("pipeline", "ops expire snapshots pipeline", "PIPELINE --plan", "expire old Iceberg snapshots"),
    row("pipeline", "ops publish files pipeline", "PIPELINE", "finish a publication of flat parts"),
    row("pipeline", "ops repartition pipeline", "PIPELINE.extract.STREAM --plan", "rewrite a committed stream"),
    row("pipeline", "ops list attachments pipeline", "PIPELINE.extract.STREAM --pointer-generation N --descriptor FILE --format FORMAT", "list the attachments of a stream"),
    row("pipeline", "ops copy attachments pipeline", "PIPELINE.extract.STREAM --pointer-generation N --descriptor FILE --format FORMAT --target-bucket BUCKET --target-prefix PREFIX --allowed-origin URL", "copy the attachments of a stream"),
    row("pipeline", "enrich evaluate pipeline", "PIPELINE.enrich.STAGE --operation NAME --set FILE --models A,B", "compare models on labelled rows"),
    row("pipeline", "enrich propose taxonomy pipeline", "PIPELINE.enrich.STAGE --plan", "draft a taxonomy"),
    row("pipeline", "enrich approve taxonomy pipeline", "PIPELINE.enrich.STAGE --draft FILE --by NAME", "approve a draft"),
    row("pipeline", "enrich detect drift pipeline", "PIPELINE.enrich.STAGE", "whether the taxonomy still covers the rows"),

    row("source", "create source", "SOURCE --url URL", "make one"),
    row("source", "list sources", "", "which ones there are"),
    row("source", "show source", "SOURCE", "its streams and the values it asks for"),
    row("source", "validate source", "SOURCE", "check it, offline"),
    row("source", "check source", "SOURCE", "reach it with its values"),
    row("source", "list streams source", "SOURCE", "the streams it offers"),
    row("source", "detect pagination source", "SOURCE", "find how a stream pages"),
    row("source", "detect schema source", "SOURCE", "read the schemas from a sample"),
    row("source", "create pipeline", "PIPELINE --source SOURCE --destination DESTINATION", "use it in a pipeline"),
    row("source", "remove source", "SOURCE --plan", "remove one that no pipeline uses"),
    row("source", "run source", "SOURCE --sample", "see a few rows, with no pipeline"),
    row("source", "run source", "SOURCE", "load it into this machine"),
    row("source", "query source", "SOURCE --sample 'SQL'", "ask the sample of it"),
    row("source", "export source", "SOURCE --sample --out DIR", "write that sample to files"),
    row("source", "remove sample source", "SOURCE --plan", "remove that sample"),

    row("stage", "create stage", "STAGE --pipeline PIPELINE --kind transform", "make one"),
    row("stage", "show pipeline", "PIPELINE.transform.STAGE", "what one does"),
    row("stage", "validate pipeline", "PIPELINE.transform.STAGE", "check one, offline"),
    row("stage", "run pipeline", "PIPELINE.transform.STAGE --sample", "what one would write"),
    row("stage", "run pipeline", "PIPELINE.transform.STAGE", "run one alone"),
    row("stage", "serve pipeline", "PIPELINE.transform.STAGE --rules FILE", "run one after an upstream run"),
    row("stage", "status pipeline", "PIPELINE.transform.STAGE", "the last run of one"),
    row("stage", "export pipeline", "PIPELINE.transformed --out DIR", "write the tables of the stages to files"),
    row("stage", "enrich evaluate pipeline", "PIPELINE.enrich.STAGE --operation NAME --set FILE --models A,B", "compare models on labelled rows"),
    row("stage", "enrich propose taxonomy pipeline", "PIPELINE.enrich.STAGE --plan", "draft a taxonomy"),
    row("stage", "enrich approve taxonomy pipeline", "PIPELINE.enrich.STAGE --draft FILE --by NAME", "approve a draft"),
    row("stage", "enrich detect drift pipeline", "PIPELINE.enrich.STAGE", "whether the taxonomy still covers the rows"),
    row("stage", "remove stage", "STAGE --pipeline PIPELINE --plan", "remove one"),

    row("destination", "list destinations", "", "which ones there are"),
    row("destination", "show destination", "DESTINATION", "its write modes and the values it asks for"),
    row("destination", "create pipeline", "PIPELINE --source SOURCE --destination DESTINATION", "use one in a pipeline"),
    row("destination", "check pipeline", "PIPELINE --only destination", "reach the destination of a pipeline"),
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

/// The word a kind is listed under: `manifest` is the former word for a source, taken for ever.
fn listed_as(kind: &str) -> &str {
    if kind == "manifest" { "source" } else { kind }
}

/// The kind `clyote help <path>` asks about, when it asks about one.
pub(crate) fn asked(path: &[String]) -> Option<&'static str> {
    match path {
        [word] => KINDS.iter().copied().find(|kind| *kind == listed_as(word)),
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
    let listed = listed_as(kind);
    let Some(verb) = typed.first() else {
        return format!(
            "`{kind}` is no command: `{CLI} help {listed}` lists what works on a {listed}."
        );
    };
    // `sample` is taught as `run` with `--sample`.
    if verb == "sample" {
        let rest: String = typed[1..]
            .iter()
            .filter(|word| *word != listed)
            .map(|word| format!(" {}", shell_word(word)))
            .collect();
        return format!(
            "`{kind} {verb}` is no command. Write `{CLI} run {listed}{rest} --sample`."
        );
    }
    let of_verb: Vec<&Row> = TABLE
        .iter()
        .filter(|entry| {
            entry.kind == listed && entry.command.split(' ').next() == Some(verb.as_str())
        })
        .collect();
    // `detect pagination` before `detect schema`: the command the typed words begin.
    let begun = of_verb.iter().find(|entry| {
        entry
            .command
            .split(' ')
            .nth(1)
            .is_some_and(|word| typed.get(1).is_some_and(|typed| typed == word))
    });
    // `show pipeline` before `show run`: the command that names the kind.
    let named = of_verb.iter().find(|entry| {
        entry
            .command
            .split(' ')
            .nth(1)
            .is_some_and(|word| word.trim_end_matches('s') == listed)
    });
    let found = begun
        .or(named)
        .or_else(|| (of_verb.len() == 1).then(|| &of_verb[0]));
    let Some(found) = found else {
        return format!(
            "`{kind} {verb}` is no command: `{CLI} help {listed}` lists what works on a {listed}."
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

/// What to say of `source NAME` when the name is a source: the commands that do something with
/// it. `None` when the word after `source` is a command's, or names no source.
fn source_answer(kind: &str, typed: &[String]) -> Option<String> {
    let name = past_options(typed).first()?;
    let verb = |entry: &Row| entry.command.split(' ').next() == Some(name.as_str());
    if kind == "pipeline" || TABLE.iter().any(verb) || config_location::is_set() {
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

/// Refuses `clyote pipeline …`, `clyote source …` and `clyote manifest …` with the usage code;
/// `None` when `args`, the program name first, start with none of them.
pub(crate) fn refusal(args: &[OsString]) -> Option<ExitCode> {
    let words: Vec<String> = args
        .iter()
        .skip(1)
        .map(|word| word.to_string_lossy().into_owned())
        .collect();
    let (kind, typed) = past_options(&words).split_first()?;
    if !matches!(kind.as_str(), "pipeline" | "source" | "manifest") {
        return None;
    }
    // What is printed again holds no credential; a word that is one names no source.
    let shown = clyote_runtime::grammar::shown(typed);
    let message = Some(typed)
        .filter(|typed| typed.first() == shown.first())
        .and_then(|typed| source_answer(kind, typed))
        .unwrap_or_else(|| answer(kind, &shown));
    if words.iter().any(|word| word == "--json") {
        eprintln!(
            "{}",
            serde_json::json!({
                "error": "usage",
                "message": message,
                "help": [listed_as(kind)],
                "help_command": format!("{CLI} help {}", listed_as(kind)),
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
