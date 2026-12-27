//! A word that names no Pipeline may name a source: what the refusal of the word adds, and the
//! commands to type. What knows the sources is above this crate, so a process that has it
//! [`install`]s the question; a process that has not says "if it is a source".

use std::path::Path;
use std::sync::OnceLock;

use crate::pipeline_arg::shell_word;

const CLI: &str = clyote_core::product::command::CLI;

/// What is known of a word as the name of a source.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Known {
    /// A source has the name.
    Source,
    /// The list of published sources could not be read: one may have the name.
    Unsure,
    /// No source has the name.
    Not,
}

/// Whether a source, of the project at the path or published, has the name.
pub type Find = fn(&str, &Path) -> Known;

static FIND: OnceLock<Find> = OnceLock::new();

/// Gives this process the way to tell whether a name is a source. The first one stays.
pub fn install(find: Find) {
    let _ = FIND.set(find);
}

/// Whether `name` is a source, for the project at `project`. `None` where the process cannot
/// tell.
#[must_use]
pub fn find(name: &str, project: &Path) -> Option<Known> {
    FIND.get().map(|find| find(name, project))
}

/// The commands that try the source `asked`, and that load it by a Pipeline called `name`.
#[must_use]
pub fn steps(name: &str, asked: &str) -> String {
    let (name, asked) = (shell_word(name), shell_word(asked));
    format!(
        "Try it:\n  {CLI} run --source {asked} --sample\nOr load it:\n  {CLI} create pipeline {name} --source {asked} --destination local\n  {CLI} run {name}"
    )
}

/// What a refusal of the word `name` adds when it is, or may be, a source; `None` when it is not
/// one, or the process cannot tell.
#[must_use]
pub fn hint(name: &str, project: &Path) -> Option<String> {
    let first = match find(name, project)? {
        Known::Source => format!("`{name}` is a source."),
        Known::Unsure => format!("If `{name}` is a source:"),
        Known::Not => return None,
    };
    Some(format!("{first}\n{}", steps(name, name)))
}
