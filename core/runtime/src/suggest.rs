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

/// What `query` and `export` are asked about: a Pipeline, or the sample of a source. Every
/// command that names one of them again is written here.
#[derive(Clone, Copy, Debug)]
pub enum Asked<'a> {
    /// The Pipeline `name`, a name or a file, or its sample.
    Pipeline { name: &'a str, sample: bool },
    /// The sample of the source, which no Pipeline names.
    Source(&'a str),
}

impl Asked<'_> {
    /// The words after `query`.
    #[must_use]
    pub fn words(self) -> String {
        match self {
            Self::Pipeline { name, sample } => {
                let sample = if sample { " --sample" } else { "" };
                format!("{}{sample}", shell_word(name))
            }
            Self::Source(source) => format!("--source {} --sample", shell_word(source)),
        }
    }

    /// The command that makes these rows: the extraction, or the stage `stage`, which calls a
    /// model when it `enriches`.
    #[must_use]
    pub fn run(self, stage: Option<&str>, enriches: bool) -> String {
        match self {
            Self::Pipeline { name, sample } => {
                let part = stage.map_or_else(|| name.to_owned(), |stage| format!("{name}.{stage}"));
                let sample = if sample { " --sample" } else { "" };
                let model = if enriches { " --with-enrich" } else { "" };
                format!("{CLI} run {}{sample}{model}", shell_word(&part))
            }
            Self::Source(source) => format!("{CLI} run --source {} --sample", shell_word(source)),
        }
    }

    /// The command that lists the tables.
    #[must_use]
    pub fn list(self) -> String {
        format!("{CLI} query {}", self.words())
    }

    /// The command that reads a few rows of the table SQL calls `table`.
    #[must_use]
    pub fn rows_of(self, table: &str) -> String {
        let sql = format!("SELECT * FROM {table} LIMIT 10");
        let select = if sql.contains(['"', '$', '`', '\\', '!']) {
            shell_word(&sql)
        } else {
            format!("\"{sql}\"")
        };
        query(&self.words(), &select)
    }

    /// The command that exports the tables `part` names: `transformed`, `raw.orders`.
    #[must_use]
    pub fn export(self, part: &str) -> String {
        match self {
            Self::Pipeline { name, sample } => {
                let sample = if sample { " --sample" } else { "" };
                format!(
                    "{CLI} export {}{sample}",
                    shell_word(&format!("{name}.{part}"))
                )
            }
            Self::Source(source) => {
                format!("{CLI} export --source {} --sample", shell_word(source))
            }
        }
    }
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
