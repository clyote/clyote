//! The vocabulary rule of `docs/reference/glossary.md` for the help of every `clyote-transform` command.
//! The rule and the list of terms live in one file, shared by path with the other command-line
//! crates; `clyote/cli/tests/vocabulary.rs` checks the schemas, the diagnostics and the README.

use std::path::Path;

#[path = "../../../clyote/cli/tests/support/vocabulary.rs"]
mod vocabulary;

#[test]
fn help_of_every_command_uses_the_glossary() {
    let violations = vocabulary::help_violations(Path::new(env!("CARGO_BIN_EXE_clyote-transform")));
    vocabulary::assert_none("The help of `clyote-transform`", &violations);
}
