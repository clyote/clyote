//! `clyote export`: the committed records of a pipeline, as files or as JSON Lines. The operator
//! surface does the work; this reads the arguments, names the pipeline and starts it.
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::ExitCode;

use clyote_runtime::companion::{self, CLYOTE_OPS, forward};
use clyote_runtime::exit::EXIT_NOT_STARTED;
use clyote_runtime::pipeline_arg;

#[derive(clap::Args)]
pub(crate) struct ExportArgs {
    /// The Pipeline document, as `run` takes it.
    #[arg(long, value_name = "PATH")]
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
    #[arg(
        long,
        value_name = "DIR",
        conflicts_with = "jsonl",
        required_unless_present = "jsonl"
    )]
    out: Option<PathBuf>,
    /// Decode committed records and print them as JSON Lines on standard output.
    #[arg(long, conflicts_with = "out", required_unless_present = "out")]
    jsonl: bool,
    /// Maximum number of JSON Lines records to print with `--jsonl` (default: 100).
    #[arg(long, value_name = "N", requires = "jsonl", conflicts_with = "out")]
    max_records: Option<NonZeroUsize>,
}

/// The global options the operator surface takes too.
pub(crate) struct Globals<'a> {
    pub(crate) json: bool,
    pub(crate) log_level: Option<&'a str>,
    pub(crate) quiet: bool,
}

pub(crate) fn run(args: ExportArgs, globals: &Globals<'_>) -> ExitCode {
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
    if args.jsonl {
        command.arg("--jsonl");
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
