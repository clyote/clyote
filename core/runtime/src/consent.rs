//! Asking the person before a command deletes or rewrites something: the one place that looks for a
//! terminal, asks, and says why nothing happens without one.

use std::io::{BufRead, IsTerminal, Write};

use crate::exit::{EXIT_NOT_STARTED, EXIT_USAGE, Exit};

/// What the person types to agree.
#[derive(Clone, Copy, Debug)]
pub enum Expect<'a> {
    /// `y` or `yes`.
    Yes,
    /// This word, such as the name of what is released.
    Word(&'a str),
}

/// What came of a question.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Agreed,
    Declined,
    /// There is no terminal to ask at, and nothing was asked.
    NoTerminal,
}

/// Writes `question` on standard error and reads the answer from standard input, when both are a
/// terminal.
#[must_use]
pub fn answer(question: &str, expect: Expect<'_>) -> Answer {
    let terminal = std::io::stdin().is_terminal() && std::io::stderr().is_terminal();
    answer_on(
        terminal,
        &mut std::io::stdin().lock(),
        &mut std::io::stderr(),
        question,
        expect,
    )
}

fn answer_on(
    terminal: bool,
    input: &mut impl BufRead,
    output: &mut impl Write,
    question: &str,
    expect: Expect<'_>,
) -> Answer {
    if !terminal {
        return Answer::NoTerminal;
    }
    let choices = match expect {
        Expect::Yes => " [y/N]",
        Expect::Word(_) => "",
    };
    let _ = write!(output, "{question}{choices} ");
    let _ = output.flush();
    let mut typed = String::new();
    if input.read_line(&mut typed).is_err() {
        return Answer::Declined;
    }
    let typed = typed.trim();
    let agreed = match expect {
        Expect::Yes => matches!(typed.to_ascii_lowercase().as_str(), "y" | "yes"),
        Expect::Word(word) => typed == word,
    };
    if agreed {
        Answer::Agreed
    } else {
        Answer::Declined
    }
}

/// Lets `command` go on when `--yes` was given or the person agrees. Otherwise the refusal is
/// printed, as JSON with `json`, and the error is its exit: the usage code without a terminal,
/// "not started" when the person said no.
///
/// `command` is the command's words, such as `ops clean`.
///
/// # Errors
/// The exit of a command that must not go on.
pub fn require(yes: bool, question: &str, command: &str, json: bool) -> Result<(), Exit> {
    if yes {
        return Ok(());
    }
    match answer(question, Expect::Yes) {
        Answer::Agreed => Ok(()),
        refused => {
            let (line, code) = refusal(refused, command, json);
            eprintln!("{line}");
            Err(Exit::code(code))
        }
    }
}

/// The line and exit code of a command that was not agreed to.
fn refusal(answer: Answer, command: &str, json: bool) -> (String, u8) {
    let (error, message, code) = if answer == Answer::NoTerminal {
        (
            "usage",
            format!(
                "`{} {command}` asks first, and there is no terminal to ask at: pass --yes, or \
                 --plan to see what it would do.",
                clyote_core::product::command::CLI
            ),
            EXIT_USAGE,
        )
    } else {
        (
            "refused",
            "Nothing was changed.".to_owned(),
            EXIT_NOT_STARTED,
        )
    };
    let line = if json {
        serde_json::json!({"error": error, "message": message}).to_string()
    } else if answer == Answer::NoTerminal {
        crate::view::refusal(&format!("error: {message}"))
    } else {
        message
    };
    (line, code)
}

#[cfg(test)]
#[path = "../tests/unit/consent/tests.rs"]
mod tests;
