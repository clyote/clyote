//! Standard error, where a command says what it does and why it failed. The reader may close it
//! (`2>&1 | head`) or its file may be on a full disk. `eprintln!` panics then, which would end a run
//! in the middle and leave its lease held; there is also nowhere left to say so. A text that cannot
//! be written is dropped, and the command goes on to the exit code of what it did.
//!
//! The root of each crate that writes messages has an `eprintln!` of its own over [`crate::errln!`], so a
//! message is written the usual way everywhere.
use std::fmt::Arguments;
use std::io::Write;

/// Writes `text` and a line break to standard error.
pub fn line(text: Arguments<'_>) {
    write_to(&mut std::io::stderr().lock(), format!("{text}\n"));
}

/// Writes `text`, which carries its own line breaks, to standard error.
pub fn text(text: Arguments<'_>) {
    write_to(&mut std::io::stderr().lock(), text.to_string());
}

/// One write for the whole text, so that two processes on one terminal do not mix their lines.
fn write_to(out: &mut impl Write, text: String) {
    let _ = out.write_all(text.as_bytes());
}

/// `eprintln!` that drops a line nobody can read: see [`crate::stderr`].
#[macro_export]
macro_rules! errln {
    ($($arg:tt)*) => {
        $crate::stderr::line(::std::format_args!($($arg)*))
    };
}

/// `eprint!` that drops a text nobody can read: see [`crate::stderr`].
#[macro_export]
macro_rules! err {
    ($($arg:tt)*) => {
        $crate::stderr::text(::std::format_args!($($arg)*))
    };
}

#[cfg(test)]
#[path = "../tests/unit/stderr/tests.rs"]
mod tests;
