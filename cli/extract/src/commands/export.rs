//! `clyote export`: the committed records of a pipeline, as files or as JSON Lines. The operator
//! surface does the work; this reads the arguments, names the pipeline and starts it.
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::ExitCode;

use clyote_runtime::companion::{self, CLYOTE_OPS, forward};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_USAGE};
use clyote_runtime::{pipeline_arg, table};

#[derive(clap::Args)]
pub(crate) struct ExportArgs {
    /// The Pipeline document, as `run` takes it.
    #[arg(long, value_name = "PATH", hide = true)]
    pub(crate) pipeline: Option<PathBuf>,
    /// One table of a stage, beside PIPELINE.STAGE; alone, the same as PIPELINE.STREAM.
    #[arg(long, value_name = "STREAM")]
    pub(crate) stream: Option<String>,
    /// Export the tables a transform or enrich stage wrote, instead of the Pipeline's own streams.
    #[arg(long, value_name = "ID", hide = true)]
    pub(crate) stage: Option<String>,
    /// Write each committed part as a plain file, in its own format, under this directory,
    /// grouped in one folder per stream. Refuses to overwrite an existing file.
    #[arg(long, value_name = "DIR", conflicts_with = "jsonl")]
    out: Option<PathBuf>,
    /// Decode committed records and print them as JSON Lines on standard output. A terminal
    /// without --jsonl or --out prints a table; a pipe or a file needs one of the two.
    #[arg(long, conflicts_with = "out")]
    jsonl: bool,
    /// The most records `--jsonl` prints (default: 100). In a terminal's table, the most of each
    /// stream (default: 10).
    #[arg(long, value_name = "N", conflicts_with = "out")]
    max_records: Option<NonZeroUsize>,
    /// Export the rows `run --sample` kept of the pipeline, not what its runs committed.
    #[arg(long)]
    sample: bool,
    /// With --sample: export the sample of a source read with no Pipeline, as `run --source` named it.
    #[arg(long, value_name = "SOURCE")]
    pub(crate) source: Option<String>,
}

impl ExportArgs {
    /// `export NAME --sample` of a source that no Pipeline is named for exports the source's
    /// sample.
    pub(crate) fn mean_a_source(&mut self, name: &mut pipeline_arg::PipelineName, json: bool) {
        if self.sample
            && self.source.is_none()
            && self.pipeline.is_none()
            && self.stage.is_none()
            && let Some(source) =
                super::first_use::source_meant(name, "reading the sample of", json)
        {
            self.source = Some(source);
            *name = pipeline_arg::PipelineName::default();
        }
    }
}

/// The global options the operator surface takes too.
pub(crate) struct Globals<'a> {
    pub(crate) json: bool,
    pub(crate) log_level: Option<&'a str>,
    pub(crate) quiet: bool,
}

/// What `export` was asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Wanted {
    /// The rows as JSON Lines.
    Lines,
    /// The rows as the table a person reads, without the columns the writer adds.
    Table,
    /// The committed parts as files.
    Files,
}

/// `--jsonl` and `--out` say what is wanted. A person at a terminal who gives neither gets a
/// table, or the rows with `--json`. `None` when a pipe or a file was told neither.
fn wanted(jsonl: bool, out: bool, terminal: bool, json: bool) -> Option<Wanted> {
    match (jsonl, out) {
        (true, _) => Some(Wanted::Lines),
        (false, true) => Some(Wanted::Files),
        (false, false) => terminal.then_some(if json { Wanted::Lines } else { Wanted::Table }),
    }
}

fn refuse_neither(json: bool) -> ExitCode {
    let message = format!(
        "`{} export` needs --jsonl to print the rows, or --out DIR to write the files.",
        clyote_core::product::command::CLI
    );
    if json {
        eprintln!(
            "{}",
            serde_json::json!({"error": "usage", "message": message})
        );
    } else {
        eprintln!(
            "{}",
            clyote_runtime::view::refusal(&format!("error: {message}"))
        );
    }
    ExitCode::from(EXIT_USAGE)
}

/// `export --source`: over the sample of a source, which no Pipeline names.
pub(crate) fn run_source(
    name: &pipeline_arg::PipelineName,
    mut args: ExportArgs,
    globals: &Globals<'_>,
) -> ExitCode {
    use super::samples::source;
    let asked = args.source.clone().unwrap_or_default();
    if source::names_a_pipeline(name, args.pipeline.as_deref()) {
        return pipeline_arg::Refused::Said(
            "`--source` reads no Pipeline: leave the name out.".to_owned(),
        )
        .print(globals.json);
    }
    if !args.sample {
        return source::needs_pipeline(&asked, globals.json);
    }
    let (folder, pipeline) = match source::folder_of(&asked, globals.json) {
        Ok(found) => found,
        Err(code) => return code,
    };
    args.pipeline = Some(pipeline);
    forward_to_ops(args, Some(folder), globals)
}

pub(crate) fn run(args: ExportArgs, globals: &Globals<'_>) -> ExitCode {
    forward_to_ops(args, None, globals)
}

/// Starts the operator surface over the Pipeline of `args`. `of_source` is the sample already
/// found for `--source`.
fn forward_to_ops(args: ExportArgs, of_source: Option<PathBuf>, globals: &Globals<'_>) -> ExitCode {
    let Some(wanted) = wanted(
        args.jsonl,
        args.out.is_some(),
        table::at_terminal(),
        globals.json,
    ) else {
        return refuse_neither(globals.json);
    };
    let pipeline = match pipeline_arg::require(args.pipeline, "export") {
        Ok(path) => path,
        Err(code) => return code,
    };
    // Before the tool is looked for: that there is no sample needs none to be said.
    let mut pipeline = pipeline;
    let sample = match of_source {
        Some(folder) => Some(folder),
        None if args.sample => match super::samples::folder_of(&pipeline, globals.json) {
            Ok((folder, held)) => {
                pipeline = held.unwrap_or(pipeline);
                Some(folder)
            }
            Err(code) => return code,
        },
        None => None,
    };
    let located = match companion::installed(&CLYOTE_OPS)
        .and_then(|located| companion::verify(&CLYOTE_OPS, &located).map(|_| located))
    {
        Ok(located) => located,
        Err(message) => {
            eprintln!("{}", message.trim_end());
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let mut command = located.command();
    command.arg("export").arg("--pipeline").arg(pipeline);
    if let Some(folder) = sample {
        command.arg(clyote_runtime::samples::OPTION).arg(folder);
    }
    if let Some(stream) = args.stream {
        command.arg(format!("--stream={stream}"));
    }
    if let Some(stage) = args.stage {
        command.arg(format!("--stage={stage}"));
    }
    if let Some(out) = args.out {
        command.arg("--out").arg(out);
    }
    match wanted {
        Wanted::Lines => {
            command.arg("--jsonl");
        }
        Wanted::Table => {
            command.arg("--table");
        }
        Wanted::Files => {}
    }
    if let Some(max) = args.max_records {
        command.arg(format!("--max-records={max}"));
    }
    if globals.json {
        command.arg("--json");
    }
    if let Some(level) = globals.log_level {
        command.arg(format!("--log-level={level}"));
    }
    if globals.quiet {
        command.arg("--quiet");
    }
    forward::become_command(command)
}

#[cfg(test)]
mod tests {
    use super::{Wanted, wanted};

    #[test]
    fn a_terminal_gets_a_table_and_a_pipe_has_to_say_what_it_wants() {
        assert_eq!(wanted(false, false, true, false), Some(Wanted::Table));
        assert_eq!(wanted(false, false, true, true), Some(Wanted::Lines));
        assert_eq!(wanted(false, false, false, false), None);
        assert_eq!(wanted(true, false, true, false), Some(Wanted::Lines));
        assert_eq!(wanted(false, true, true, false), Some(Wanted::Files));
    }
}
