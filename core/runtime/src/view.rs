//! What a person at a terminal reads, beside what a program reads. A command that has a view for
//! people settles it once, at its start: at a terminal the structured events become short lines (or
//! nothing, where the command's own output already says it), errors say the cause first, and
//! technical details wait for `--verbose`. Everywhere else the events are the same JSON lines and
//! the output the same text.
//!
//! Success, warning and error are words; colour only repeats them, and `NO_COLOR` turns it off.

use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, Ordering};

use clyote_core::product::event::{
    CURSOR_WARNING, MORE_PAGES, PREFIX, RUN_LIFECYCLE, RUN_PROGRESS, RUN_RESOURCES,
    RUN_START_FAILED, RUN_TERMINAL,
};
use clyote_core::{Diagnostic, diagnostic_explain_line, diagnostic_registry};
use serde_json::Value;

/// How the events on standard error are written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum LogFormat {
    /// Lines for people when standard error is a terminal, JSON otherwise.
    #[default]
    Auto,
    /// Lines for people.
    Human,
    /// One JSON object for each event.
    Json,
}

static PEOPLE: AtomicBool = AtomicBool::new(false);
static VERBOSE: AtomicBool = AtomicBool::new(false);
static ATTENDED: AtomicBool = AtomicBool::new(false);

/// What a command was asked, as far as its view goes.
#[derive(Clone, Copy, Debug, Default)]
pub struct Asked {
    pub format: LogFormat,
    /// Whether the command has a view for people that `auto` may choose.
    pub has_view: bool,
    /// Whether `--json` was given: a program is reading.
    pub json: bool,
    /// Whether a level of events was named: someone asked to see them.
    pub level_named: bool,
    pub verbose: bool,
}

/// Settles the view of the process. Without a call, everything is as a program reads it.
pub fn settle(asked: Asked) {
    let terminal = std::io::stderr().is_terminal();
    PEOPLE.store(chooses_people(asked, terminal), Ordering::Relaxed);
    let with_view = Asked {
        has_view: true,
        ..asked
    };
    ATTENDED.store(chooses_people(with_view, terminal), Ordering::Relaxed);
    VERBOSE.store(asked.verbose, Ordering::Relaxed);
}

fn chooses_people(asked: Asked, terminal: bool) -> bool {
    match asked.format {
        LogFormat::Human => true,
        LogFormat::Json => false,
        LogFormat::Auto => asked.has_view && terminal && !asked.json && !asked.level_named,
    }
}

/// Whether a person reads this process.
#[must_use]
pub fn for_people() -> bool {
    PEOPLE.load(Ordering::Relaxed)
}

/// Whether a person is at the terminal of standard error and asked for nothing a program reads. A
/// command without a view of its own, whose events stay as they are, may add a line of plain words.
#[must_use]
pub fn person_attends() -> bool {
    ATTENDED.load(Ordering::Relaxed)
}

/// Whether technical details, such as hashes and memory estimates, are printed: always for a
/// program, and for a person with `--verbose`.
#[must_use]
pub fn details() -> bool {
    !for_people() || VERBOSE.load(Ordering::Relaxed)
}

/// Who reads the result of a command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reader {
    /// A person at a terminal.
    pub people: bool,
    /// Technical details are wanted: see [`details`].
    pub details: bool,
}

/// The reader of this process.
#[must_use]
pub fn reader() -> Reader {
    Reader {
        people: for_people(),
        details: details(),
    }
}

/// The first block of a run ID, which a person reads; `--verbose` prints it whole.
#[must_use]
pub fn short_id(id: &str) -> &str {
    id.split_once('-').map_or(id, |(first, _)| first)
}

/// What a person reads of records that did not match their stream's schema: one sentence for each
/// such stream, from how many were compared and how many did not match.
#[must_use]
pub fn mismatch_sentences<'a>(
    streams: impl IntoIterator<Item = (&'a str, usize, usize)>,
) -> Vec<String> {
    streams
        .into_iter()
        .filter(|(_, _, mismatching)| *mismatching > 0)
        .map(|(stream, examined, mismatching)| {
            let stream = crate::table::clean(stream);
            format!(
                "Warning: {stream}: {mismatching} of {examined} records did not match the stream's schema."
            )
        })
        .collect()
}

/// What a word says, which its colour repeats.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tone {
    Success,
    Warning,
    Error,
}

/// `word`, coloured when a person reads it on a terminal that takes colour. `terminal` says
/// whether the stream the word goes to is one.
#[must_use]
pub fn painted(word: &str, tone: Tone, terminal: bool) -> String {
    let colour = for_people()
        && terminal
        && std::env::var_os("NO_COLOR").is_none_or(|value| value.is_empty());
    paint(word, tone, colour)
}

fn paint(word: &str, tone: Tone, colour: bool) -> String {
    if !colour {
        return word.to_owned();
    }
    let number = match tone {
        Tone::Success => 32,
        Tone::Warning => 33,
        Tone::Error => 31,
    };
    format!("\x1b[{number}m{word}\x1b[0m")
}

/// The events whose content the command's own output already says.
const SAID_BY_THE_COMMAND: [&str; 6] = [
    MORE_PAGES,
    CURSOR_WARNING,
    RUN_LIFECYCLE,
    RUN_TERMINAL,
    RUN_START_FAILED,
    RUN_RESOURCES,
];

/// The line a person reads for a structured event: how far a run is, or a warning or error the
/// command does not print itself. `None` for an event that says nothing more to a person.
#[must_use]
pub fn line_of(event: &Value) -> Option<String> {
    let text = |key: &str| event[key].as_str().filter(|value| !value.is_empty());
    let name = text("event").or_else(|| text("message"))?;
    if name == RUN_PROGRESS {
        let count = |key: &str| event[key].as_u64().unwrap_or_default();
        let stream = text("stream").map_or_else(
            || format!("stream {}", count("stream_index")),
            crate::table::clean,
        );
        return Some(format!(
            "  {stream}: {}, {}, {} s",
            counted(count("records"), "record"),
            counted(count("pages"), "page"),
            count("elapsed_seconds")
        ));
    }
    let (label, tone) = match text("severity") {
        Some("ERROR") => ("Error:", Tone::Error),
        Some("WARNING") => ("Warning:", Tone::Warning),
        _ => return None,
    };
    if SAID_BY_THE_COMMAND.contains(&name) {
        return None;
    }
    let what = name
        .strip_prefix(PREFIX)
        .unwrap_or(name)
        .replace(['_', '.'], " ");
    let why: Vec<&str> = ["code", "error_code", "reason"]
        .into_iter()
        .filter_map(text)
        .collect();
    let label = painted(label, tone, std::io::stderr().is_terminal());
    let mut line = if why.is_empty() {
        format!("{label} {what}")
    } else {
        format!("{label} {what}: {}", why.join(", "))
    };
    // An event that says what to change, such as the limit a run stopped at.
    if let Some(remedy) = text("remedy") {
        line.push_str(&format!("\n  What to do: {remedy}"));
    }
    Some(line)
}

/// `1 record`, `2 records`.
#[must_use]
pub fn counted(count: u64, noun: &str) -> String {
    if count == 1 {
        format!("1 {noun}")
    } else {
        format!("{count} {noun}s")
    }
}

/// The diagnostics of a refusal as a person reads them: the cause with its file and key, what to
/// do, then the code.
#[must_use]
pub fn diagnostics_text(diagnostics: &[Diagnostic]) -> String {
    let label = painted("error:", Tone::Error, std::io::stderr().is_terminal());
    let mut text = String::new();
    for diagnostic in diagnostics {
        text.push_str(&format!("{label} {}\n", diagnostic.message));
        if diagnostic.path.is_empty() {
            text.push_str(&format!("  In the {} file.\n", diagnostic.document));
        } else {
            text.push_str(&format!(
                "  In the {} file, at {}.\n",
                diagnostic.document, diagnostic.path
            ));
        }
        if let Some(http_error) = &diagnostic.http_error {
            text.push_str(&format!("  {http_error}\n"));
        }
        if let Some(action) = diagnostic_registry::hint(diagnostic.code) {
            text.push_str(&format!("  What to do: {action}\n"));
        }
        text.push_str(&format!("  Code: {}\n", diagnostic.code));
    }
    let codes: Vec<&str> = diagnostics
        .iter()
        .map(|diagnostic| diagnostic.code)
        .collect();
    push_explain_line(&mut text, &codes);
    text
}

/// A failure known by its code alone, in the same order.
#[must_use]
pub fn code_text(code: &str) -> String {
    let label = painted("error:", Tone::Error, std::io::stderr().is_terminal());
    let Some(entry) = diagnostic_registry::lookup(code) else {
        return format!("{label} {code}\n");
    };
    let mut text = format!("{label} {}\n", entry.summary);
    if let Some(action) = diagnostic_registry::hint(code) {
        text.push_str(&format!("  What to do: {action}\n"));
    }
    text.push_str(&format!("  Code: {code}\n"));
    push_explain_line(&mut text, &[code]);
    text
}

/// The line that says how to read what a code means.
fn push_explain_line(text: &mut String, codes: &[&str]) {
    if let Some(line) = diagnostic_explain_line(codes) {
        text.push_str(&line);
        text.push('\n');
    }
}

#[cfg(test)]
#[path = "../tests/unit/view/tests.rs"]
mod tests;
