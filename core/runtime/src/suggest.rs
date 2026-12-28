//! The commands that the answer to a first try tells a person to type, written here and nowhere
//! else: a command that gets another name gets it in this one place.

use crate::pipeline_arg::shell_word;

const CLI: &str = clyote_core::product::command::CLI;

/// The commands that try the source `asked`, and that load it by a Pipeline called `name`.
#[must_use]
pub fn source_steps(name: &str, asked: &str) -> String {
    let (name, asked) = (shell_word(name), shell_word(asked));
    format!(
        "Try it:\n  {CLI} run --source {asked} --sample\nOr load it:\n  {CLI} create pipeline {name} --source {asked} --destination local\n  {CLI} run {name}"
    )
}

/// Reads a few rows of the source `asked`, with no Pipeline.
#[must_use]
pub fn sample_source(asked: &str) -> String {
    format!("{CLI} sample --source {}", shell_word(asked))
}

/// Says what the source `name` reads and asks for.
#[must_use]
pub fn show_source(name: &str) -> String {
    format!("{CLI} show manifest {}", shell_word(name))
}

/// Lists the sources.
#[must_use]
pub fn list_sources() -> String {
    format!("{CLI} list manifests")
}

/// Runs the Pipeline `name`, or takes a sample of it.
#[must_use]
pub fn run_pipeline(name: &str, sample: bool) -> String {
    let sample = if sample { " --sample" } else { "" };
    format!("{CLI} run {}{sample}", shell_word(name))
}

/// Asks `select`, already quoted, of `asked`: the words that name a Pipeline or a sample.
#[must_use]
pub fn query(asked: &str, select: &str) -> String {
    format!("{CLI} query {asked} {select}")
}

/// The commands there are.
#[must_use]
pub fn help() -> String {
    format!("{CLI} help")
}

/// What an MCP client does with the source `name`, in the words of the tools.
#[must_use]
pub fn source_tool_steps(name: &str) -> String {
    format!(
        "Try it: call `sample` with `source`: \"{name}\". Or load it: call `create_pipeline` with `name`, `source` and `destination`, then `run`."
    )
}
