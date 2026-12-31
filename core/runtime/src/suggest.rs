//! The commands that the answer to a first try tells a person to type, written here and nowhere
//! else: a command that gets another name gets it in this one place.

use crate::config_location;
use crate::pipeline_arg::shell_word;

const CLI: &str = clyote_core::product::command::CLI;

/// The words that name the Pipeline or the source `name`, or a part of it, in a command: with the
/// `--config-location` of this one, where the name is not found without it.
#[must_use]
pub fn named(name: &str) -> String {
    format!("{}{}", shell_word(name), config_location::repeated())
}

/// The commands that try the source `asked`, and that load it: by `run source` when the source
/// gives the Pipeline its name, else by a Pipeline called `name`.
#[must_use]
pub fn source_steps(name: &str, asked: &str) -> String {
    let load = if named_after_itself(name, asked) {
        format!("  {CLI} run source {}", shell_word(asked))
    } else {
        format!(
            "  {CLI} create pipeline {} --source {} --destination local\n  {CLI} run pipeline {}",
            shell_word(name),
            shell_word(asked),
            shell_word(name)
        )
    };
    format!("Try it:\n  {}\nOr load it:\n{load}", sample_source(asked))
}

/// Whether `run source asked` makes the Pipeline `name`: an id or a published source does, an
/// address or a file does not say a name.
fn named_after_itself(name: &str, asked: &str) -> bool {
    !asked.contains("://") && clyote_core::official::id_of(asked) == name
}

/// The answer to a command written with no kind, about a word that is a source and no Pipeline:
/// which of the two it could mean, and the two commands that work.
#[must_use]
pub fn name_the_kind(asked: &str, looked_in: &str) -> String {
    let asked_word = shell_word(asked);
    format!(
        "write what `{asked}` is: a source or a pipeline.\n  Try the source:     {}\n  Load the source:    {CLI} run source {asked_word}\nThere is no pipeline named `{asked}` {looked_in}.",
        sample_source(asked)
    )
}

/// Reads a few rows of the source `asked`, with no Pipeline.
#[must_use]
pub fn sample_source(asked: &str) -> String {
    format!("{CLI} run source {} --sample", named(asked))
}

/// Says what the source `name` reads and asks for.
#[must_use]
pub fn show_source(name: &str) -> String {
    format!("{CLI} show source {}", shell_word(name))
}

/// Lists the sources.
#[must_use]
pub fn list_sources() -> String {
    format!("{CLI} list sources")
}

/// Runs the Pipeline `name`, or takes a sample of it.
#[must_use]
pub fn run_pipeline(name: &str, sample: bool) -> String {
    let sample = if sample { " --sample" } else { "" };
    format!("{CLI} run pipeline {}{sample}", named(name))
}

/// Asks `select`, already quoted, of `asked`: the words that name a Pipeline or a sample.
#[must_use]
pub fn query(asked: &str, select: &str) -> String {
    format!("{CLI} query {asked} {select}")
}

/// The command that reads a few rows of the table SQL calls `table`, of what the words `asked`
/// name.
#[must_use]
pub fn rows_of(asked: &str, table: &str) -> String {
    let sql = format!("SELECT * FROM {table} LIMIT 10");
    let select = if sql.contains(['"', '$', '`', '\\', '!']) {
        shell_word(&sql)
    } else {
        format!("\"{sql}\"")
    };
    query(asked, &select)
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
                format!("pipeline {}{sample}", named(name))
            }
            Self::Source(source) => format!("source {} --sample", named(source)),
        }
    }

    /// The command that makes these rows: the extraction, or the stage `stage`, which calls a
    /// model when it `enriches`. A sample is made of the whole Pipeline: a stage alone is shown
    /// and not kept.
    #[must_use]
    pub fn run(self, stage: Option<&str>, enriches: bool) -> String {
        match self {
            Self::Pipeline { name, sample } => {
                let part = stage
                    .filter(|_| !sample)
                    .map_or_else(|| name.to_owned(), |stage| format!("{name}.{stage}"));
                let sample = if sample { " --sample" } else { "" };
                let model = if enriches { " --with-enrich" } else { "" };
                format!("{CLI} run pipeline {}{sample}{model}", named(&part))
            }
            Self::Source(source) => sample_source(source),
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
        rows_of(&self.words(), table)
    }

    /// The command that exports the tables `part` names: `transformed`, `raw.orders`.
    #[must_use]
    pub fn export(self, part: &str) -> String {
        match self {
            Self::Pipeline { name, sample } => {
                let sample = if sample { " --sample" } else { "" };
                format!(
                    "{CLI} export pipeline {}{sample}",
                    named(&format!("{name}.{part}"))
                )
            }
            Self::Source(source) => {
                format!("{CLI} export source {} --sample", named(source))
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
