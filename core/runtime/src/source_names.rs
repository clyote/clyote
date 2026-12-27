//! A word that names no Pipeline may name a source. What knows the sources is above this crate, so
//! a process that has it [`install`]s the question; the refusal of the word then says so, with the
//! commands of [`crate::suggest`].

use std::path::Path;
use std::sync::OnceLock;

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
