//! What a person at a terminal reads, beside what a program reads. A process has one view,
//! settled once at its start:
//!
//! - **Program**: standard error is not a terminal, or `--json` or `--log-format json` was given.
//!   Events are JSON lines and every byte of the output is what a scheduler or a collector reads.
//! - **Steps**: a person uses a command at a terminal and named no level. Finished steps are one
//!   line each, without log tags; errors say the cause first; technical details wait for
//!   `--verbose`.
//! - **Logs**: a person at a terminal named `--log-level`, or gave `--log-format human`. One line
//!   for each event: `HH:MM:SS [LEVEL] event   key=value`.
//! - **Short**: `--log-format human` where the logs are not for this reader (not a terminal, or
//!   with `--json`): the short lines for people, without colour unless it is a terminal.
//!
//! Colour only repeats what a word or a mark says: violet for a finished step and `[INFO]`, red for
//! an error, dim for details and `[DEBUG]`, bold for the word of a warning. `NO_COLOR`,
//! `TERM=dumb` and a pipe turn it off, and without a UTF-8 locale the marks are plain.

use std::ffi::OsString;
use std::io::IsTerminal;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Mutex, PoisonError};

use clyote_core::product::event::{
    CURSOR_WARNING, DOTENV_USED, MORE_PAGES, PREFIX, RUN_LIFECYCLE, RUN_PROGRESS, RUN_RESOURCES,
    RUN_START_FAILED, RUN_TERMINAL, SECRET_EXPIRING, SOURCE_DOWNLOADED, STREAM_TURN,
};
use clyote_core::{Diagnostic, diagnostic_explain_line, diagnostic_registry};
use serde_json::Value;

/// How the events on standard error are written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, clap::ValueEnum)]
pub enum LogFormat {
    /// Steps for a person when standard error is a terminal, log lines there when a level is
    /// named, JSON otherwise.
    #[default]
    Auto,
    /// Log lines at a terminal; short lines without colour elsewhere.
    Human,
    /// One JSON object for each event.
    Json,
}

/// How the process is read.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum View {
    Program,
    Short,
    Steps,
    Logs,
}

static VIEW: AtomicU8 = AtomicU8::new(View::Program as u8);
static VERBOSE: AtomicBool = AtomicBool::new(false);
std::thread_local! {
    /// Whether the query of this thread came on the command line, so that there is no query file.
    static INLINE_QUERY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// The SQL of `query` was typed on the command line: its refusals name no file.
pub fn query_is_inline() {
    INLINE_QUERY.set(true);
}

static ATTENDED: AtomicBool = AtomicBool::new(false);
/// What the view was last settled from, and whether by [`settle`], for [`default_format`].
static SETTLED: Mutex<Option<(Asked, bool)>> = Mutex::new(None);

/// What a command was asked, as far as its view goes.
#[derive(Clone, Copy, Debug, Default)]
pub struct Asked {
    pub format: LogFormat,
    /// Whether the command has steps for a person that `auto` may choose.
    pub has_view: bool,
    /// Whether `--json` was given: a program is reading.
    pub json: bool,
    /// Whether a level of events was named: someone asked to see them.
    pub level_named: bool,
    pub verbose: bool,
}

/// Settles the view of the process. Without a call, everything is as a program reads it.
pub fn settle(asked: Asked) {
    *SETTLED.lock().unwrap_or_else(PoisonError::into_inner) = Some((asked, true));
    let terminal = std::io::stderr().is_terminal();
    VIEW.store(chooses(asked, terminal) as u8, Ordering::Relaxed);
    ATTENDED.store(attended(asked, terminal), Ordering::Relaxed);
    // Every text failure a person reads at a terminal has one shape.
    clyote_core::word_stderr_for_people(failures_for_people);
    // A person who waits is told that a request without an answer is tried again.
    clyote_core::execution::say_unanswered_retries(attended(asked, terminal));
    VERBOSE.store(asked.verbose, Ordering::Relaxed);
}

/// [`settle`] from the words of the command line, before they are parsed, so that a refusal of
/// them is worded for whoever reads it. `level_variable` names the level of events too.
pub fn settle_words(args: &[OsString], level_variable: &str) {
    let words: Vec<String> = args
        .iter()
        .map(|word| word.to_string_lossy().into_owned())
        .collect();
    let asked = asked_by(&words);
    let level = std::env::var_os(level_variable).is_some_and(|value| !value.is_empty());
    settle(Asked {
        level_named: asked.level_named || level,
        ..asked
    });
}

/// The value of `option` among `words`, as `option=value` or as the word after it.
fn value_of<'a>(words: &'a [String], option: &str) -> Option<&'a str> {
    words.iter().enumerate().find_map(|(at, word)| {
        if word == option {
            return words.get(at + 1).map(String::as_str);
        }
        word.strip_prefix(option)?.strip_prefix('=')
    })
}

/// What the words of a command line ask, as far as the view goes.
fn asked_by(words: &[String]) -> Asked {
    Asked {
        format: match value_of(words, "--log-format") {
            Some("json") => LogFormat::Json,
            Some("human") => LogFormat::Human,
            _ => LogFormat::Auto,
        },
        has_view: true,
        json: words.iter().any(|word| word == "--json"),
        level_named: ["--log-level", "--log_level"]
            .iter()
            .any(|option| value_of(words, option).is_some()),
        verbose: words.iter().any(|word| word == "--verbose"),
    }
}

/// Whether the command line asks for JSON, as an answer or as the events.
#[must_use]
pub fn json_asked() -> bool {
    let words: Vec<String> = std::env::args_os()
        .map(|word| word.to_string_lossy().into_owned())
        .collect();
    let asked = asked_by(&words);
    asked.json || matches!(asked.format, LogFormat::Json)
}

/// Whether an option on the command line asks for output a program reads.
#[must_use]
pub fn program_asked() -> bool {
    std::env::args_os().any(|word| word == "--json")
}

/// [`settle`] for a command that has no steps of its own: a person at a terminal who named a
/// level reads log lines, and everything else is as a program reads it.
pub fn settle_logs(level_named: bool) {
    let asked = Asked {
        level_named,
        json: program_asked(),
        ..Asked::default()
    };
    *SETTLED.lock().unwrap_or_else(PoisonError::into_inner) = Some((asked, false));
    VIEW.store(
        chooses(asked, std::io::stderr().is_terminal()) as u8,
        Ordering::Relaxed,
    );
}

/// Takes the format of `settings.yaml`, when neither `--log-format` nor `--json` was given. The
/// view is settled again, as the command settled it.
pub(crate) fn default_format(format: LogFormat) {
    let settled = *SETTLED.lock().unwrap_or_else(PoisonError::into_inner);
    let Some((asked, whole)) = settled else {
        return;
    };
    // `--log-format auto` is a choice too, which `asked` cannot tell from none.
    let named = std::env::args_os()
        .map(|word| word.to_string_lossy().into_owned())
        .take_while(|word| word != "--")
        .any(|word| word == "--log-format" || word.starts_with("--log-format="));
    let Some(asked) = with_format(asked, format, named) else {
        return;
    };
    if whole {
        settle(asked);
    } else {
        VIEW.store(
            chooses(asked, std::io::stderr().is_terminal()) as u8,
            Ordering::Relaxed,
        );
    }
}

/// `asked` with the format of a file; `None` when the command line gave one, or a program reads.
fn with_format(asked: Asked, format: LogFormat, named: bool) -> Option<Asked> {
    (!named && !asked.json && asked.format == LogFormat::Auto).then_some(Asked { format, ..asked })
}

fn chooses(asked: Asked, terminal: bool) -> View {
    match asked.format {
        LogFormat::Human if asked.json || !terminal => View::Short,
        LogFormat::Human => View::Logs,
        LogFormat::Json => View::Program,
        LogFormat::Auto if !terminal || asked.json => View::Program,
        LogFormat::Auto if asked.level_named => View::Logs,
        LogFormat::Auto if asked.has_view => View::Steps,
        LogFormat::Auto => View::Program,
    }
}

/// Whether a person is at the terminal and asked for nothing a program or a log reader reads.
fn attended(asked: Asked, terminal: bool) -> bool {
    match asked.format {
        LogFormat::Human => true,
        LogFormat::Json => false,
        LogFormat::Auto => terminal && !asked.json && !asked.level_named,
    }
}

fn view() -> u8 {
    VIEW.load(Ordering::Relaxed)
}

/// Whether the events are written for a person and not as JSON lines.
#[must_use]
pub fn for_people() -> bool {
    view() != View::Program as u8
}

/// Whether a person reads finished steps.
#[must_use]
pub fn for_steps() -> bool {
    view() == View::Steps as u8
}

/// Whether a person reads the events as log lines.
#[must_use]
pub fn for_logs() -> bool {
    view() == View::Logs as u8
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
    /// `--verbose` was given: what only a person who asks reads, on a terminal or not.
    pub verbose: bool,
}

/// The reader of this process.
#[must_use]
pub fn reader() -> Reader {
    Reader {
        people: for_people(),
        details: details(),
        verbose: VERBOSE.load(Ordering::Relaxed),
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
    /// A finished step, or a run that succeeded.
    Success,
    /// An event of level `INFO`.
    Info,
    Warning,
    Error,
    /// A detail, or an event of level `DEBUG`.
    Dim,
}

/// What the terminal of one stream can show.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Look {
    pub colour: bool,
    /// More than 16 colours.
    pub rich: bool,
    /// The marks can be written.
    pub utf8: bool,
}

/// The look of a stream that `terminal` says is a terminal or not, from the environment `var`
/// reads.
fn look_of(terminal: bool, var: impl Fn(&str) -> Option<String>) -> Look {
    let set = |name: &str| var(name).filter(|value| !value.is_empty());
    let term = set("TERM").unwrap_or_default();
    let locale = set("LC_ALL")
        .or_else(|| set("LC_CTYPE"))
        .or_else(|| set("LANG"))
        .unwrap_or_default()
        .to_ascii_lowercase();
    Look {
        colour: terminal && set("NO_COLOR").is_none() && term != "dumb",
        rich: set("COLORTERM").is_some() || term.contains("256color"),
        utf8: locale.contains("utf-8") || locale.contains("utf8"),
    }
}

/// The look of this process's stream; no colour unless a person reads it.
fn look(terminal: bool) -> Look {
    let look = look_of(terminal, |name| std::env::var(name).ok());
    Look {
        colour: look.colour && for_people(),
        ..look
    }
}

/// `word`, coloured when a person reads it on a terminal that takes colour. `terminal` says
/// whether the stream the word goes to is one.
#[must_use]
pub fn painted(word: &str, tone: Tone, terminal: bool) -> String {
    paint(word, tone, look(terminal))
}

fn paint(word: &str, tone: Tone, look: Look) -> String {
    if !look.colour {
        return word.to_owned();
    }
    let code = match tone {
        // A violet that reads on a dark and on a light background; magenta with 16 colours.
        Tone::Success | Tone::Info if look.rich => "38;5;98",
        Tone::Success | Tone::Info => "35",
        Tone::Warning => "1",
        Tone::Error => "31",
        Tone::Dim => "2",
    };
    format!("\x1b[{code}m{word}\x1b[0m")
}

/// `error:` as a line begins with it: after `✗` for a person at a terminal, where the mark can
/// be written.
#[must_use]
pub fn error_label() -> String {
    error_text(
        for_steps() || for_logs(),
        look(std::io::stderr().is_terminal()),
    )
}

fn error_text(people: bool, look: Look) -> String {
    let word = if people && look.utf8 {
        "✗ error:"
    } else {
        "error:"
    };
    paint(word, Tone::Error, look)
}

/// One finished step as a person reads it: a mark, a short label, the value, and dim details.
fn step_text(label: &str, value: &str, detail: &str, look: Look) -> String {
    let mark = if look.utf8 { "✓" } else { "ok" };
    let mut line = format!(
        "  {} {label:<12} {}",
        paint(mark, Tone::Success, look),
        crate::table::clean(value)
    );
    if !detail.is_empty() {
        line.push(' ');
        line.push_str(&paint(&crate::table::clean(detail), Tone::Dim, look));
    }
    line
}

/// [`step_text`] for standard error.
#[must_use]
pub fn step_line(label: &str, value: &str, detail: &str) -> String {
    step_text(label, value, detail, look(std::io::stderr().is_terminal()))
}

/// [`step_text`] for standard output.
#[must_use]
pub fn step_line_out(label: &str, value: &str, detail: &str) -> String {
    step_text(label, value, detail, look(std::io::stdout().is_terminal()))
}

/// What was not done, in the columns of [`step_text`] and with a mark of its own.
fn skipped_text(label: &str, value: &str, detail: &str, look: Look) -> String {
    let line = step_text(
        label,
        value,
        detail,
        Look {
            colour: false,
            ..look
        },
    );
    let mark = if look.utf8 { "✓" } else { "ok" };
    paint(&line.replacen(mark, "-", 1), Tone::Dim, look)
}

/// [`skipped_text`] for standard error.
#[must_use]
pub fn skipped_line(label: &str, value: &str, detail: &str) -> String {
    skipped_text(label, value, detail, look(std::io::stderr().is_terminal()))
}

/// Whether a person reads standard output in steps too, as well as standard error.
#[must_use]
pub fn steps_on_stdout() -> bool {
    for_steps() && std::io::stdout().is_terminal()
}

/// `message`, a refusal, as a person at a terminal reads it: it begins with `✗ error:`, and its
/// names are in backticks. It is unchanged for everyone else.
#[must_use]
pub fn refusal(message: &str) -> String {
    if !errors_for_people() || message.starts_with(&error_label()) {
        return message.to_owned();
    }
    let said = message.strip_prefix("error: ").unwrap_or(message);
    format!("{} {}", error_label(), ticked(said))
}

/// Whether a failure is worded for a person: at a terminal, in the steps or the log lines.
#[must_use]
pub fn errors_for_people() -> bool {
    for_steps() || for_logs()
}

/// A failure a command words itself: `plain` for everyone but a person at a terminal, who reads
/// the cause, what to do and the code.
#[must_use]
pub fn failure_lines(code: &str, plain: String) -> String {
    failures_for_people(&[(code, plain.clone())]).map_or(plain, |text| text.trim_end().to_owned())
}

/// What to do when the source answered `status`, which the action of one code for every status
/// cannot say.
#[must_use]
pub fn http_action(status: u16) -> Option<&'static str> {
    Some(match status {
        401 | 403 => {
            "Check the secrets the Pipeline names for the source: their values, and that they have not expired."
        }
        404 => "Check `base_url` and the path of the stream in the manifest.",
        429 => "Wait for the rate limit of the source to reset, then run again.",
        500..=599 => "The source failed on its side: run again later.",
        _ => return None,
    })
}

fn failures_for_people(items: &[(&str, String)]) -> Option<String> {
    errors_for_people()
        .then(|| failure_text(items, &error_label(), look(std::io::stderr().is_terminal())))
}

/// One failure read apart, from the text a program gets.
struct Said {
    cause: String,
    place: Option<String>,
    details: Vec<String>,
    action: Option<String>,
}

/// The codes a run stops with because of the status the source answered: refused at once, or
/// retried until the next wait no longer fitted the budget.
const ANSWERED: [&str; 2] = ["CLY-SOURCE-HTTP", "CLY-EXECUTION-WAIT-EXCEEDS-BUDGET"];

/// Reads `block`, a failure of `code` as a program gets it: the line that holds the code, then
/// the lines under it.
fn said(code: &str, block: &str) -> Said {
    let mut action = None;
    let mut lines: Vec<&str> = Vec::new();
    for line in block.lines().filter(|line| !line.trim().is_empty()) {
        match line.trim_start().strip_prefix("Action: ") {
            Some(named) => action = Some(named.to_owned()),
            None => lines.push(line),
        }
    }
    let first = if lines.is_empty() {
        code
    } else {
        lines.remove(0)
    };
    let mut details = Vec::new();
    // `<command> failed: CODE` and `CODE [document] message at /key` alike.
    let (before, mut cause) = match first.find(code).filter(|_| !code.is_empty()) {
        Some(at) => (
            &first[..at],
            first[at + code.len()..].trim_start_matches(':').trim(),
        ),
        None => (
            "",
            first
                .split_once("failed: ")
                .or_else(|| first.split_once("unavailable: "))
                .map_or(first, |(_, rest)| rest),
        ),
    };
    let mut place = None;
    if let Some((document, rest)) = cause
        .strip_prefix('[')
        .and_then(|rest| rest.split_once("] "))
    {
        cause = rest;
        place = Some(match cause.rsplit_once(" at /") {
            Some((message, path)) => {
                cause = message;
                format!("In the {document} file, at /{path}.")
            }
            None => format!("In the {document} file."),
        });
    }
    if let Some((message, status)) = cause.split_once(" status=") {
        cause = message;
        details.push(format!("status={status}"));
    }
    let mut cause = cause.to_owned();
    if cause.is_empty() {
        if lines
            .first()
            .is_some_and(|line| !line.starts_with("History progress"))
        {
            cause = lines.remove(0).to_owned();
        } else {
            cause = diagnostic_registry::lookup(code)
                .map_or_else(|| first.to_owned(), |entry| entry.summary.to_owned());
            // What the command's own line said beside the code is kept.
            let own = before.trim_end_matches([' ', ':']);
            if !own.is_empty() && !own.ends_with("failed") && !own.ends_with("unavailable") {
                details.push(first.to_owned());
            }
        }
    }
    details.extend(lines.iter().map(|line| (*line).to_owned()));
    // A host that did not answer is the cause, whatever limit then stopped the run.
    if let Some(at) = details
        .iter()
        .position(|line| line.starts_with("Nothing answers at "))
    {
        let note = details.remove(at);
        details.insert(0, std::mem::replace(&mut cause, note));
        action = Some(clyote_core::execution::UNANSWERED_ACTION.to_owned());
    }
    // A used-up limit is the cause, whatever the status and whatever then stopped the run.
    if let Some(at) = details
        .iter()
        .position(|line| line.starts_with(clyote_core::execution::LIMIT_USED_UP))
    {
        let note = details.remove(at);
        let (used_up, todo) = note.split_once(". ").unwrap_or((&note, ""));
        details.insert(0, std::mem::replace(&mut cause, format!("{used_up}.")));
        action = Some(todo.to_owned());
    }
    // The stream a key may not read says what to do better than the status does.
    if let Some(at) = details
        .iter()
        .position(|line| line.starts_with(clyote_core::execution::MAY_NOT_READ))
    {
        action = Some(details.remove(at));
    }
    let status: Option<u16> = details
        .iter()
        .find_map(|line| line.strip_prefix("status="))
        .and_then(|rest| rest.split(' ').next()?.parse().ok());
    let action = action
        .or_else(|| {
            status
                .filter(|_| ANSWERED.contains(&code))
                .and_then(http_action)
                .map(str::to_owned)
        })
        .or_else(|| diagnostic_registry::hint(code).map(str::to_owned));
    // The line of fields a program reads is shown whole with `--verbose` only.
    if !self::details() {
        for line in &mut details {
            if let Some(words) = in_words(line) {
                *line = words;
            }
        }
    }
    Said {
        cause,
        place,
        details,
        action,
    }
}

/// `status=404 category=... attempts=1 ...` as a person reads it: the status the source answered,
/// if it answered, how often it was asked, and the id it gave the request.
fn in_words(line: &str) -> Option<String> {
    if !line.starts_with("status=") {
        return None;
    }
    let field = |name: &str| {
        line.split(' ')
            .find_map(|part| part.strip_prefix(name)?.strip_prefix('='))
    };
    let attempts = field("attempts")?;
    let asked = if attempts == "1" {
        "1 attempt".to_owned()
    } else {
        format!("{attempts} attempts")
    };
    let answered = field("status")?.parse::<u16>().map_or_else(
        |_| "No answer from the source".to_owned(),
        |status| format!("The source answered HTTP {status}"),
    );
    let id = field("request_id").map_or_else(String::new, |id| format!(" Request id: {id}."));
    Some(format!("{answered} ({asked}).{id}"))
}

/// Every failure of `items` as a person reads it, and the line that says how to read the codes.
fn failure_text(items: &[(&str, String)], label: &str, look: Look) -> String {
    // A line that names no code of its own belongs to the failure above it.
    let mut failures: Vec<(&str, String)> = Vec::new();
    for (word, block) in items {
        let code = Some(*word).filter(|word| {
            clyote_core::product::diagnostic::has_prefix(word)
                || diagnostic_registry::lookup(word).is_some()
        });
        if code.is_none()
            && let Some((_, above)) = failures.last_mut()
        {
            above.push_str(block);
        } else {
            failures.push((code.unwrap_or_default(), block.clone()));
        }
    }
    let mut text = String::new();
    // `explain` prints what a code means and what to do about it: it adds nothing to a failure
    // that has said both.
    let mut to_explain = Vec::new();
    for (code, block) in &failures {
        let said = said(code, block);
        text.push_str(&format!("{label} {}\n", said.cause));
        if let Some(place) = said.place {
            text.push_str(&format!("  {place}\n"));
        }
        for detail in said.details {
            text.push_str(&format!("  {}\n", paint(&detail, Tone::Dim, look)));
        }
        if let Some(action) = said.action {
            text.push_str(&format!("  What to do: {action}\n"));
        } else {
            to_explain.push(*code);
        }
        if !code.is_empty() {
            text.push_str(&format!("  Code: {code}\n"));
        }
    }
    push_explain_line(&mut text, &to_explain);
    text
}

/// `text` with each name in single quotes in backticks. A name is one word of letters, digits and
/// `_./:-`, so an apostrophe and a quoted value of a shell are left as they are.
#[must_use]
pub fn ticked(text: &str) -> String {
    let name = |word: &str| {
        !word.is_empty()
            && word
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_./:-".contains(c))
    };
    let mut parts = text.split('\'');
    let mut out = parts.next().unwrap_or_default().to_owned();
    let mut rest: Vec<&str> = parts.collect();
    rest.reverse();
    while let Some(word) = rest.pop() {
        let opens = out.is_empty() || out.ends_with([' ', '(', '\n']);
        let closes = rest.last().is_some_and(|after| {
            after.is_empty() || after.starts_with([' ', '.', ',', ';', ':', ')', '\n'])
        });
        if opens && closes && name(word) {
            out.push('`');
            out.push_str(word);
            out.push('`');
            out.push_str(rest.pop().unwrap_or_default());
        } else {
            out.push('\'');
            out.push_str(word);
        }
    }
    out
}

/// Says that a step finished: in the step form to a person who reads steps, and as `plain`, the
/// line everyone else gets. Both go to standard error.
pub fn step(label: &str, value: &str, detail: &str, plain: &str) {
    if for_steps() {
        eprintln!("{}", step_line(label, value, detail));
    } else {
        eprintln!("{plain}");
    }
}

/// The command to run next, as the last block of the steps.
#[must_use]
pub fn next_block(next: &str) -> String {
    format!("\n  Next: {next}")
}

/// Events that are one line each, for a person who asked for the logs:
/// `HH:MM:SS [LEVEL] event   key=value key=value`. It says what the JSON line says and nothing
/// more; without `--verbose` the `clyote_` prefix, the trace IDs and most of each hash are left
/// out.
#[must_use]
pub fn log_line(event: &Value) -> String {
    let time = chrono::Local::now().format("%H:%M:%S").to_string();
    log_text(
        event,
        &time,
        VERBOSE.load(Ordering::Relaxed),
        look(std::io::stderr().is_terminal()),
    )
}

/// The keys the start of a log line already says.
const SAID_AT_THE_START: [&str; 4] = ["severity", "level", "event", "message"];

fn log_text(event: &Value, time: &str, verbose: bool, look: Look) -> String {
    let (tag, tone) = match event["severity"].as_str() {
        Some("ERROR") => ("[ERROR]", Tone::Error),
        Some("WARNING") => ("[WARN]", Tone::Warning),
        Some("DEBUG") => ("[DEBUG]", Tone::Dim),
        _ => ("[INFO]", Tone::Info),
    };
    let named = event["event"].as_str();
    let name = named
        .or_else(|| event["message"].as_str())
        .unwrap_or("event");
    let name = name
        .strip_prefix(PREFIX)
        .filter(|_| !verbose)
        .unwrap_or(name);
    let mut fields = String::new();
    for (key, value) in event.as_object().into_iter().flatten() {
        if SAID_AT_THE_START.contains(&key.as_str())
            || value.is_null()
            || (!verbose && (key == "trace_id" || key == "span_id"))
        {
            continue;
        }
        let value = match value {
            Value::String(text) => word(text, verbose),
            other => other.to_string(),
        };
        fields.push_str(&format!(" {key}={value}"));
    }
    if !fields.is_empty() {
        fields.insert_str(0, "  ");
    }
    let line = format!("{}{fields}", crate::table::clean(name));
    if tone == Tone::Dim {
        return paint(&format!("{time} {tag} {line}"), tone, look);
    }
    format!(
        "{} {} {line}",
        paint(time, Tone::Dim, look),
        paint(tag, tone, look)
    )
}

/// A text value of a log line: quoted when it is more than one word.
fn word(text: &str, verbose: bool) -> String {
    let text = crate::table::clean(text);
    let text = if verbose { text } else { short_hash(&text) };
    if text.is_empty() || text.contains([' ', '"', '=']) {
        return Value::String(text).to_string();
    }
    text
}

/// The first eight characters of a text that is a hash, with or without `sha256:`.
fn short_hash(text: &str) -> String {
    let (kind, digits) = match text.strip_prefix("sha256:") {
        Some(digits) => ("sha256:", digits),
        None => ("", text),
    };
    if digits.len() >= 32 && digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return format!("{kind}{}...", &digits[..8]);
    }
    text.to_owned()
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
    // A manifest the command downloaded, what it took from `.env`, or the stream a run began with:
    // one line, whatever its severity.
    if [SOURCE_DOWNLOADED, DOTENV_USED, STREAM_TURN].contains(&name) {
        return text("notice").map(crate::table::clean);
    }
    let severity = text("severity");
    if !matches!(severity, Some("ERROR" | "WARNING")) {
        return None;
    }
    if SAID_BY_THE_COMMAND.contains(&name) {
        return None;
    }
    // Written for a person already.
    if name == SECRET_EXPIRING
        && let Some(notice) = text("notice")
    {
        let label = painted("Warning:", Tone::Warning, std::io::stderr().is_terminal());
        return Some(format!("{label} {}", crate::table::clean(notice)));
    }
    let what = name
        .strip_prefix(PREFIX)
        .unwrap_or(name)
        .replace(['_', '.'], " ");
    let why: Vec<&str> = ["code", "error_code", "reason"]
        .into_iter()
        .filter_map(text)
        .collect();
    let terminal = std::io::stderr().is_terminal();
    let label = match severity {
        Some("ERROR") if for_steps() => error_label(),
        Some("ERROR") => painted("Error:", Tone::Error, terminal),
        _ => painted("Warning:", Tone::Warning, terminal),
    };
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
    let label = error_label();
    let mut text = String::new();
    let mut to_explain = Vec::new();
    for diagnostic in diagnostics {
        text.push_str(&format!("{label} {}\n", diagnostic.message));
        if diagnostic.path.is_empty() {
            if names_a_file(diagnostic.code)
                && (diagnostic.document != "query" || !INLINE_QUERY.get())
            {
                text.push_str(&format!("  In the {} file.\n", diagnostic.document));
            }
        } else {
            text.push_str(&format!(
                "  In the {} file, at {}.\n",
                diagnostic.document, diagnostic.path
            ));
        }
        if let Some(http_error) = &diagnostic.http_error {
            let whole = http_error.to_string();
            let words = (!details())
                .then(|| whole.find("status=").and_then(|at| in_words(&whole[at..])))
                .flatten();
            text.push_str(&format!("  {}\n", words.unwrap_or(whole)));
        }
        if let Some(note) =
            clyote_core::execution::source_message_note(diagnostic.http_error.as_ref())
        {
            text.push_str(&format!("  {note}\n"));
        }
        let unanswered = clyote_core::execution::unanswered_note(diagnostic.http_error.as_ref());
        if let Some(note) = &unanswered {
            text.push_str(&format!("  {note}\n"));
        }
        let action = unanswered
            .map(|_| clyote_core::execution::UNANSWERED_ACTION)
            .or_else(|| diagnostic_registry::hint(diagnostic.code));
        if let Some(action) = action {
            text.push_str(&format!("  What to do: {action}\n"));
        } else {
            to_explain.push(diagnostic.code);
        }
        text.push_str(&format!("  Code: {}\n", diagnostic.code));
    }
    push_explain_line(&mut text, &to_explain);
    text
}

/// Whether a diagnostic with no place in a document is still about one: what the command line or
/// a secret lacks is in no file.
fn names_a_file(code: &str) -> bool {
    let family = code
        .strip_prefix(clyote_core::product::diagnostic::PREFIX)
        .and_then(|rest| rest.split_once('-'))
        .map(|(family, _)| family);
    !(matches!(family, Some("CLI" | "SECRET")) || code == "CLY-EXECUTION-SECRET")
}

/// A failure known by its code alone, in the same order.
#[must_use]
pub fn code_text(code: &str) -> String {
    let label = error_label();
    let Some(entry) = diagnostic_registry::lookup(code) else {
        return format!("{label} {code}\n");
    };
    let mut text = format!("{label} {}\n", entry.summary);
    let action = diagnostic_registry::hint(code);
    if let Some(action) = &action {
        text.push_str(&format!("  What to do: {action}\n"));
    }
    text.push_str(&format!("  Code: {code}\n"));
    if action.is_none() {
        push_explain_line(&mut text, &[code]);
    }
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
