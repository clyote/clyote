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
    /// Limit the export to one committed stream: its name, `namespace/name`, or raw stream key.
    /// With `--stage`, to one table the stage writes.
    #[arg(long, value_name = "STREAM")]
    stream: Option<String>,
    /// Export the tables a transform or enrich stage wrote, instead of the Pipeline's own streams.
    #[arg(long, value_name = "ID")]
    stage: Option<String>,
    /// Write each committed part as a plain file, in its own format, under this directory,
    /// grouped in one folder per stream. Refuses to overwrite an existing file.
    #[arg(long, value_name = "DIR", conflicts_with = "jsonl")]
    out: Option<PathBuf>,
    /// Decode committed records and print them as JSON Lines on standard output. A terminal that is
    /// given neither gets the first rows as a table; a pipe or a file needs one of the two.
    #[arg(long, conflicts_with = "out")]
    jsonl: bool,
    /// Maximum number of records to print (default: 100).
    #[arg(long, value_name = "N", conflicts_with = "out")]
    max_records: Option<NonZeroUsize>,
}

/// The global options the operator surface takes too.
pub(crate) struct Globals<'a> {
    pub(crate) json: bool,
    pub(crate) log_level: Option<&'a str>,
    pub(crate) quiet: bool,
}

/// Whether the rows are printed: asked for with `--jsonl`, or what a person gets at a terminal
/// who names no directory. `None` when a pipe or a file was told neither.
fn prints_rows(jsonl: bool, out: bool, terminal: bool) -> Option<bool> {
    match (jsonl, out) {
        (true, _) => Some(true),
        (false, true) => Some(false),
        (false, false) => terminal.then_some(true),
    }
}

/// How the operator surface prints the rows: the table a person reads when neither `--jsonl` nor
/// `--json` asked for the records.
fn rows_option(jsonl: bool, json: bool) -> &'static str {
    if jsonl || json { "--jsonl" } else { "--table" }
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
        eprintln!("error: {message}");
    }
    ExitCode::from(EXIT_USAGE)
}

pub(crate) fn run(args: ExportArgs, globals: &Globals<'_>) -> ExitCode {
    let Some(jsonl) = prints_rows(args.jsonl, args.out.is_some(), table::at_terminal()) else {
        return refuse_neither(globals.json);
    };
    let pipeline = match pipeline_arg::require(args.pipeline, "export") {
        Ok(path) => path,
        Err(code) => return code,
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
    if let Some(stream) = args.stream {
        command.arg(format!("--stream={stream}"));
    }
    if let Some(stage) = args.stage {
        command.arg(format!("--stage={stage}"));
    }
    if let Some(out) = args.out {
        command.arg("--out").arg(out);
    }
    if jsonl {
        command.arg(rows_option(args.jsonl, globals.json));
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
    use super::{prints_rows, rows_option};

    #[test]
    fn a_terminal_gets_rows_and_a_pipe_has_to_say_what_it_wants() {
        assert_eq!(prints_rows(false, false, true), Some(true));
        assert_eq!(prints_rows(false, false, false), None);
        assert_eq!(prints_rows(true, false, false), Some(true));
        assert_eq!(prints_rows(false, true, true), Some(false));
    }

    #[test]
    fn a_terminal_that_names_no_form_gets_a_table() {
        assert_eq!(rows_option(false, false), "--table");
        assert_eq!(rows_option(true, false), "--jsonl");
        assert_eq!(rows_option(false, true), "--jsonl");
    }
}
