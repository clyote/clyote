//! Questions on a terminal. `create pipeline` asks only for a required value no flag gave (every
//! value with `--interactive`); a secret is asked as a reference, never as the secret. At every
//! question `?` explains it and `<` goes back to the one before ([`Stepping`]).

/// How many times one question is asked before the command gives up.
pub(in crate::commands) const MAX_ATTEMPTS: usize = 3;

/// Where questions go and answers come from. A terminal in production, a script in tests.
pub(in crate::commands) trait Prompter {
    /// Show `question` and return the answer line without its line break, or `None` when input ended.
    fn ask(&mut self, question: &str) -> Option<String>;
    /// Show a line of information; nothing is read.
    fn tell(&mut self, line: &str);
    /// [`Self::ask`] without showing what is typed; `None` also where that cannot be done.
    fn ask_hidden(&mut self, _question: &str) -> Option<String> {
        None
    }
    /// What `?` says of the questions asked from now on.
    fn explain(&mut self, _help: &str) {}
    /// The command that gives the answers so far without questions.
    fn keep(&mut self, _command: String) {}
    /// Whether the person went back: nothing may be written from these answers.
    fn abandoned(&self) -> bool {
        false
    }
}

/// Questions on standard error and answers from standard input, so standard output stays the command.
pub(in crate::commands) struct Terminal;

impl Prompter for Terminal {
    fn ask(&mut self, question: &str) -> Option<String> {
        use std::io::{BufRead, Write};
        eprint!("{question} ");
        let _ = std::io::stderr().flush();
        let mut line = String::new();
        match std::io::stdin().lock().read_line(&mut line) {
            Ok(0) | Err(_) => None,
            Ok(_) => Some(line.trim_end_matches(['\n', '\r']).to_owned()),
        }
    }
    fn tell(&mut self, line: &str) {
        eprintln!("{line}");
    }
    #[cfg(unix)]
    fn ask_hidden(&mut self, question: &str) -> Option<String> {
        use nix::sys::signal::{Signal, raise};
        use nix::sys::termios::{
            LocalFlags, SetArg, SpecialCharacterIndices, tcgetattr, tcsetattr,
        };
        use std::io::Write;
        let stdin = std::io::stdin();
        let before = tcgetattr(&stdin).ok()?;
        let mut quiet = before.clone();
        // The keys are read one at a time and Ctrl-C is one of them: as a signal it would end the
        // command with the terminal still showing nothing that is typed.
        quiet
            .local_flags
            .remove(LocalFlags::ECHO | LocalFlags::ICANON | LocalFlags::ISIG);
        quiet.control_chars[SpecialCharacterIndices::VMIN as usize] = 1;
        quiet.control_chars[SpecialCharacterIndices::VTIME as usize] = 0;
        tcsetattr(&stdin, SetArg::TCSANOW, &quiet).ok()?;
        eprint!("{question} ");
        let _ = std::io::stderr().flush();
        let typed = hidden_line(&mut stdin.lock());
        // The lines of a paste after the first would answer the next questions, in the open.
        quiet.control_chars[SpecialCharacterIndices::VMIN as usize] = 0;
        quiet.control_chars[SpecialCharacterIndices::VTIME as usize] = 1;
        let more =
            tcsetattr(&stdin, SetArg::TCSANOW, &quiet).is_ok() && thrown_away(&mut stdin.lock());
        let _ = tcsetattr(&stdin, SetArg::TCSANOW, &before);
        // The Enter that ended the answer was not shown either.
        self.tell("");
        if more {
            self.tell(
                "  More than one line was pasted: the first was taken and the rest thrown away.",
            );
        }
        match typed {
            Hidden::Line(line) => Some(line),
            Hidden::Ended => None,
            Hidden::Interrupted => {
                // Ends the command as Ctrl-C does at every other question.
                let _ = raise(Signal::SIGINT);
                None
            }
        }
    }
}

/// Reads away what is waiting at a terminal that answers a read with nothing when nothing comes,
/// and says whether it was more than the ends of lines.
#[cfg(unix)]
fn thrown_away(input: &mut dyn std::io::Read) -> bool {
    let mut more = false;
    let mut waiting = [0; 1024];
    while let Ok(read @ 1..) = input.read(&mut waiting) {
        more |= waiting[..read]
            .iter()
            .any(|byte| !matches!(byte, b'\n' | b'\r'));
    }
    more
}

/// How the typing of an answer that is not shown ended.
#[cfg(unix)]
#[derive(Debug, PartialEq, Eq)]
enum Hidden {
    Line(String),
    /// The input ended with nothing typed.
    Ended,
    /// Ctrl-C.
    Interrupted,
}

/// Reads an answer from a terminal that hands over each key as it is pressed, with the keys that
/// edit a line: Backspace takes a character back, Ctrl-U all of them.
#[cfg(unix)]
fn hidden_line(input: &mut dyn std::io::Read) -> Hidden {
    const CTRL_C: u8 = 0x03;
    const CTRL_D: u8 = 0x04;
    const BACKSPACE: u8 = 0x08;
    const CTRL_U: u8 = 0x15;
    const CTRL_BACKSLASH: u8 = 0x1c;
    const DELETE: u8 = 0x7f;
    let mut line = Vec::new();
    let mut key = [0];
    loop {
        if !matches!(input.read(&mut key), Ok(1)) {
            if line.is_empty() {
                return Hidden::Ended;
            }
            break;
        }
        match key[0] {
            b'\n' | b'\r' => break,
            CTRL_C | CTRL_BACKSLASH => return Hidden::Interrupted,
            CTRL_D if line.is_empty() => return Hidden::Ended,
            CTRL_D => break,
            CTRL_U => line.clear(),
            // A character of several bytes goes whole.
            BACKSPACE | DELETE => while line.pop().is_some_and(|byte| byte & 0xc0 == 0x80) {},
            b'\t' => line.push(b'\t'),
            byte if byte < 0x20 => {}
            byte => line.push(byte),
        }
    }
    String::from_utf8(line).map_or(Hidden::Ended, Hidden::Line)
}

/// `message`, and the name of `known` that `written` most likely misspells.
pub(in crate::commands) fn or_near<'a>(
    message: impl Into<String>,
    written: &str,
    known: impl IntoIterator<Item = &'a str>,
) -> String {
    let message = message.into();
    match clyote_core::nearest_name(written, known) {
        Some(near) => format!("{message}. Did you mean {near}?"),
        None => message,
    }
}

/// Questions a person can step back through. `<` ends the run of the command, which starts again
/// and takes the answers before the last without asking; it writes its files only at the end, so
/// nothing is left of the run that was stepped out of. `?` explains the question.
pub(in crate::commands) struct Stepping<'a> {
    inner: &'a mut dyn Prompter,
    /// Each question answered, with its answer.
    answers: Vec<(String, String)>,
    /// How many of `answers` this run of the command has taken.
    taken: usize,
    help: String,
    back: bool,
    greeted: bool,
    command: Option<String>,
}

impl<'a> Stepping<'a> {
    pub(in crate::commands) fn new(inner: &'a mut dyn Prompter) -> Self {
        Self {
            inner,
            answers: Vec::new(),
            taken: 0,
            help: String::new(),
            back: false,
            greeted: false,
            command: None,
        }
    }

    /// Whether the person went back, so the command is to run again.
    pub(in crate::commands) fn again(&mut self) -> bool {
        self.taken = 0;
        std::mem::take(&mut self.back)
    }

    /// The command that gives the answers so far, when a question was answered.
    pub(in crate::commands) fn so_far(&self) -> Option<&str> {
        self.command.as_deref().filter(|_| !self.answers.is_empty())
    }

    fn forget(&mut self, question: &str) {
        while self
            .answers
            .last()
            .is_some_and(|(asked, _)| asked == question)
        {
            self.answers.pop();
        }
    }

    /// Whether there is a question before `question` to go back to, which is then to be asked.
    fn step_back(&mut self, question: &str) -> bool {
        // The answers this question already refused go with it.
        self.forget(question);
        let Some((before, _)) = self.answers.last().cloned() else {
            self.taken = 0;
            self.inner.tell("  There is no question before this one.");
            return false;
        };
        self.forget(&before);
        self.back = true;
        true
    }
}

impl Prompter for Stepping<'_> {
    fn ask(&mut self, question: &str) -> Option<String> {
        if self.back {
            return None;
        }
        match self.answers.get(self.taken) {
            Some((asked, answer)) if asked == question => {
                self.taken += 1;
                return Some(answer.clone());
            }
            // Another question than before: what follows is asked again.
            Some(_) => self.answers.truncate(self.taken),
            None => {}
        }
        if !std::mem::replace(&mut self.greeted, true) {
            self.inner
                .tell("At any question, ? explains it and < goes back to the one before.");
        }
        loop {
            let answer = self.inner.ask(question)?;
            match answer.trim() {
                "?" => {
                    let help = self.help.clone();
                    self.inner.tell(&help);
                }
                "<" => {
                    if self.step_back(question) {
                        return None;
                    }
                }
                _ => {
                    self.answers.push((question.to_owned(), answer.clone()));
                    self.taken = self.answers.len();
                    return Some(answer);
                }
            }
        }
    }

    /// A key typed is not kept: it is in `.env`, so it is not asked for again.
    fn ask_hidden(&mut self, question: &str) -> Option<String> {
        if self.back {
            return None;
        }
        loop {
            let answer = self.inner.ask_hidden(question)?;
            match answer.trim() {
                "?" => {
                    let help = self.help.clone();
                    self.inner.tell(&help);
                }
                "<" => {
                    if self.step_back(question) {
                        return None;
                    }
                }
                _ => return Some(answer),
            }
        }
    }

    fn tell(&mut self, line: &str) {
        // What was told before the questions taken again was read then.
        if !self.back && self.taken >= self.answers.len() {
            self.inner.tell(line);
        }
    }

    fn explain(&mut self, help: &str) {
        help.clone_into(&mut self.help);
    }

    fn keep(&mut self, command: String) {
        self.command = Some(command);
    }

    fn abandoned(&self) -> bool {
        self.back
    }
}

/// A question that gives up on end of input, and after `MAX_ATTEMPTS` answers `check` refused.
/// `help` is what `?` says of it.
pub(in crate::commands) fn ask_with_attempts<T>(
    prompter: &mut dyn Prompter,
    question: &str,
    help: &str,
    eof_message: &str,
    mut check: impl FnMut(&str) -> Result<T, String>,
) -> Result<T, String> {
    prompter.explain(help);
    for _ in 0..MAX_ATTEMPTS {
        let Some(answer) = prompter.ask(question) else {
            return Err(eof_message.to_owned());
        };
        match check(answer.trim()) {
            Ok(value) => return Ok(value),
            Err(reason) => prompter.tell(&format!("  {reason}")),
        }
    }
    Err(format!(
        "no valid answer to {question:?} after {MAX_ATTEMPTS} attempts"
    ))
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/pipeline/interactive/tests.rs"]
mod tests;
