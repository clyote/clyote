//! `clyote repair`: extract a named period of one stream again and add what is missing behind the
//! live cursor, with its own state (`docs/reference/repair.md`).
//!
//! `repair --plan` reads and resolves every default, `repair` takes the resolved arguments and
//! commits one window at a time, `list repairs` reads the repairs of the pipeline and
//! `repair --abandon` ends one. What a repair is made of (range, windows, filter, commit) lives in the
//! core; the destination's runtime says whether it takes part and opens the state the commands read.
use std::path::PathBuf;
use std::process::ExitCode;

use clyote_core::commit::RepairDedup;
use clyote_runtime::consent;
use clyote_runtime::pipeline_arg::{self, PipelineName, Refused, Takes};
use clyote_runtime::resources::ResourceArgs;

mod abandon;
mod list;
mod plan;
mod report;
mod run;
mod shared;

#[derive(clap::Args)]
pub(crate) struct RepairArgs {
    #[command(flatten)]
    name: PipelineName,
    #[command(flatten)]
    target: PipelineArgs,
    /// The stream: its name, or `namespace/name`.
    #[arg(long, hide = true)]
    stream: Option<String>,
    /// First instant of the range, included [with --plan, default the stream's start date].
    #[arg(long, required_unless_present_any = ["plan", "abandon"])]
    from: Option<String>,
    /// Instant the range ends before, excluded [with --plan, default the live cursor].
    #[arg(long, required_unless_present_any = ["plan", "abandon"])]
    to: Option<String>,
    /// Which rows of a window are written [default `skip_existing` with a primary key, else `replace`; an append_deduped stream takes no value, and its own rule decides].
    #[arg(long, value_enum, conflicts_with = "abandon")]
    dedup: Option<DedupArg>,
    /// Length of one window, an ISO 8601 duration; it may change between runs of one repair [with --plan, default the manifest's step, else `P1D`].
    #[arg(long, required_unless_present_any = ["plan", "abandon"])]
    step: Option<String>,
    /// Allow a range that starts before the stream's start date.
    #[arg(long, conflicts_with = "abandon")]
    allow_before_start_date: bool,
    /// For an API that takes no window start or end: read each partition to the present in one
    /// window and keep only the rows of the range.
    #[arg(long, conflicts_with = "abandon")]
    client_side_range: bool,
    /// Run again, up to this many runs in all (1 to 1000), while each run succeeds and windows
    /// remain. Each run has its own deadline and limits.
    #[arg(long, default_value_t = 1, conflicts_with_all = ["plan", "abandon"])]
    max_runs: u32,
    /// Resolve the range and every default, print them with the command that runs it, and write
    /// nothing. With --abandon: say which repair would end, and write nothing.
    #[arg(long)]
    plan: bool,
    /// Repair, or end a repair, without asking. Needed without a terminal.
    #[arg(long, conflicts_with = "plan")]
    yes: bool,
    /// With --plan: where the counts per day come from.
    #[arg(
        long,
        value_enum,
        default_value = "metadata",
        requires = "plan",
        conflicts_with = "abandon"
    )]
    count: plan::CountArg,
    /// With --plan: a day with rows is `low` under this fraction of the median of the days that
    /// have rows.
    #[arg(
        long,
        default_value_t = 0.5,
        requires = "plan",
        conflicts_with = "abandon"
    )]
    low_ratio: f64,
    /// End the repair ID instead: its committed windows stay, its range is released.
    #[arg(long, value_name = "ID", conflicts_with_all = ["stream", "from", "to", "step"])]
    abandon: Option<String>,
    /// Print the result as JSON.
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    resources: ResourceArgs,
}

/// `--dedup`: which rows of a window are written.
#[derive(Clone, Copy, clap::ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum DedupArg {
    Replace,
    SkipExisting,
    WhenChanged,
}

impl DedupArg {
    fn dedup(self) -> RepairDedup {
        match self {
            Self::Replace => RepairDedup::Replace,
            Self::SkipExisting => RepairDedup::SkipExisting,
            Self::WhenChanged => RepairDedup::WhenChanged,
        }
    }
}

/// The arguments every repair command shares.
#[derive(clap::Args, Clone)]
pub(crate) struct PipelineArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long, hide = true)]
    pub(crate) pipeline: Option<PathBuf>,
}

pub(crate) use list::ListArgs;

/// `clyote list repairs`.
pub(crate) fn list(args: ListArgs) -> ExitCode {
    list::run(args)
}

/// `clyote repair`: the repair itself, `--plan` or `--abandon`. The spans (`clyote.repair`), the
/// counter and the start-failure count belong to the wrapper in `main`, which starts the process
/// telemetry once (`COMMAND_TELEMETRY`); nothing here starts it again, or a repair would be counted
/// twice.
pub(crate) fn repair(args: RepairArgs) -> ExitCode {
    clyote_runtime::pipeline_arg::say_project_above();
    let RepairArgs {
        name,
        mut target,
        mut stream,
        from,
        to,
        dedup,
        step,
        allow_before_start_date,
        client_side_range,
        max_runs,
        plan,
        yes,
        count,
        low_ratio,
        abandon,
        json,
        resources,
    } = args;
    let taken = Takes::Stream(&mut stream);
    if let Err(code) = name.apply_to(&mut target.pipeline, taken, "repair", json) {
        return code;
    }
    // `-s` and the position name the stream where clap cannot see it.
    if abandon.is_some() == stream.is_some() {
        let message = if abandon.is_some() {
            "`--abandon` ends a repair by its ID: name the pipeline alone.".to_owned()
        } else {
            match pipeline_arg::require(target.pipeline.clone(), "repair") {
                Ok(path) => super::reset::needs_stream("repair", &name, &path),
                Err(code) => return code,
            }
        };
        return Refused::Said(message).print(json);
    }
    if let Some(id) = abandon {
        if !plan && let Err(exit) = consent::require(yes, &abandon_question(&id), "repair", json) {
            return exit.0;
        }
        return abandon::run(abandon::AbandonArgs {
            target,
            id,
            plan,
            json,
        });
    }
    // Clap requires the stream without `--abandon`, and the range without `--plan`.
    let stream = stream.unwrap_or_default();
    if plan {
        return plan::run(plan::PlanArgs {
            target,
            stream,
            from,
            to,
            dedup,
            step,
            allow_before_start_date,
            client_side_range,
            count,
            low_ratio,
            json,
            resources,
        });
    }
    let range = (from.unwrap_or_default(), to.unwrap_or_default());
    let question = run_question(&stream, &range.0, &range.1, dedup);
    if let Err(exit) = consent::require(yes, &question, "repair", json) {
        return exit.0;
    }
    run::run(run::RunArgs {
        target,
        stream,
        from: range.0,
        to: range.1,
        dedup,
        step: step.unwrap_or_default(),
        allow_before_start_date,
        client_side_range,
        max_runs,
        json,
        resources,
    })
}

/// What a person is asked before a repair runs.
fn run_question(stream: &str, from: &str, to: &str, dedup: Option<DedupArg>) -> String {
    let rows = match dedup {
        Some(DedupArg::SkipExisting) => "It adds the rows that are missing",
        _ => "Rows of that range can be replaced",
    };
    format!("Repair {stream} from {from} to {to}? {rows}. --plan shows the windows first.")
}

/// What a person is asked before a repair is ended.
fn abandon_question(id: &str) -> String {
    format!(
        "End the repair {id}? The windows it committed stay, and what it staged and did not \
         commit is deleted."
    )
}

#[cfg(test)]
#[path = "../../tests/unit/commands/repair/tests.rs"]
mod tests;
