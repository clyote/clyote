//! `clyote ops clean`: remove what nothing references any more, for one pipeline: the staged
//! objects of failed or replaced runs, with `--files` the landed raw files too, or with `--cache`
//! the result cache entries of the analysis fields. `--plan` lists and removes nothing; otherwise
//! the person is asked, or `--yes` given.
use std::{path::PathBuf, process::ExitCode};

use clyote_runtime::companion::{self, ENRICH};
use clyote_runtime::consent;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{self, PipelineName};

use super::gc::{self, GcArgs};

#[derive(clap::Args)]
pub(crate) struct CleanArgs {
    #[command(flatten)]
    name: PipelineName,
    /// The Pipeline document, as `run` takes it: the pipeline ID, bucket and prefix
    /// cleaned come from it and the documents it links.
    #[arg(long, hide = true)]
    pipeline: Option<PathBuf>,
    /// List what would be removed, and remove nothing.
    #[arg(long, conflicts_with = "yes")]
    plan: bool,
    /// Remove without asking. Needed without a terminal.
    #[arg(long)]
    yes: bool,
    /// Only objects last written at least this many hours ago are considered (1 to 8760).
    #[arg(long, default_value_t = 24)]
    min_age_hours: u64,
    /// The longest the whole collection may take: the listing, the history reads and every
    /// deletion share this one budget (1 to 86400). Interrupting stops it before the next call.
    #[arg(long, default_value_t = 900)]
    timeout_seconds: u64,
    /// The most staged objects one run may list (1 to 5000000); more fails before any
    /// deletion, because the unused ones could not be told apart. Each listing costs about
    /// 250 bytes of memory.
    #[arg(long, default_value_t = 200_000)]
    max_objects: usize,
    /// Also collect landed raw files (`raw/<raw_path>/_files/`) that no committed row of the
    /// pipeline references. Only files last updated at least 7 days ago (or `--min-age-hours`
    /// when that is longer) are considered, and nothing is removed unless every committed part
    /// was read to the end.
    #[arg(long)]
    files: bool,
    /// Instead, remove the cached answers of analysis fields that neither this pipeline nor a
    /// `--keep` one names, stored more than 30 days ago (see `--retention-days`). Every other
    /// cached answer stays. Name every pipeline that shares the destination; a project pipeline
    /// that shares it and is not named refuses the command.
    #[arg(
        long,
        conflicts_with_all = ["files", "min_age_hours", "timeout_seconds", "max_objects"]
    )]
    cache: bool,
    /// With --cache: another pipeline of the same destination, whose entries stay. Repeatable.
    #[arg(long, value_name = "PIPELINE", requires = "cache")]
    keep: Vec<PathBuf>,
    /// With --cache: an unreferenced entry is removed only when it was stored more than this many
    /// days ago (30 by default).
    #[arg(long, value_name = "DAYS", requires = "cache")]
    retention_days: Option<u32>,
    /// Print the result as JSON.
    #[arg(long)]
    json: bool,
}

/// The global options the child that cleans the cache takes too.
pub(crate) struct Globals<'a> {
    pub(crate) log_level: Option<&'a str>,
    pub(crate) quiet: bool,
}

const COMMAND: &str = "ops clean";
/// The default of `enrich cache prune --retention-days`, said in the question.
const RETENTION_DAYS: u32 = 30;

pub(crate) fn clean(args: CleanArgs, globals: &Globals<'_>) -> ExitCode {
    clyote_runtime::pipeline_arg::say_project_above();
    let mut pipeline = args.pipeline.clone();
    let pipeline = match args
        .name
        .apply(&mut pipeline, COMMAND, args.json)
        .and_then(|()| pipeline_arg::require(pipeline, COMMAND))
    {
        Ok(path) => path,
        Err(code) => return code,
    };
    let mut keep = Vec::with_capacity(args.keep.len());
    for named in &args.keep {
        let mut path = Some(named.clone());
        if let Err(code) = pipeline_arg::resolve_flag(&mut path, COMMAND, args.json) {
            return code;
        }
        keep.extend(path);
    }
    if args.cache {
        keep.insert(0, pipeline);
        return clean_cache(&args, &keep, globals);
    }
    if !args.plan {
        let removes_files = args.files && gc::removes_files(Some(&pipeline));
        let what = if removes_files {
            "staged objects and raw files"
        } else {
            "staged objects"
        };
        let files = if removes_files {
            " A raw file that only a table of another Pipeline names is removed too."
        } else if args.files {
            " Raw files are only listed: this Pipeline has a stage."
        } else {
            ""
        };
        let question = format!(
            "This removes the {what} that no commit of {} references; --plan lists them first.{files} \
             Continue?",
            pipeline.display()
        );
        if let Err(exit) = consent::require(args.yes, &question, COMMAND, args.json) {
            return exit.0;
        }
    }
    gc::gc(GcArgs {
        pipeline: Some(pipeline),
        min_age_hours: args.min_age_hours,
        timeout_seconds: args.timeout_seconds,
        max_objects: args.max_objects,
        files: args.files,
        delete: !args.plan,
        json: args.json,
    })
}

/// What is asked before cache entries are removed. Only the answers of analysis fields are ever
/// removed, and the cache is the destination's, not one pipeline's: the question says both, and
/// names whose entries stay.
fn cache_question(retention_days: Option<u32>, pipelines: &[PathBuf]) -> String {
    let kept: Vec<String> = pipelines
        .iter()
        .map(|path| path.display().to_string())
        .collect();
    format!(
        "This removes cached answers of analysis fields, stored more than {} days ago, that none \
         of these pipelines names: {}. Cached answers of other operations stay. Analysis answers \
         of any other pipeline of this destination go, and would be paid for again. Continue?",
        retention_days.unwrap_or(RETENTION_DAYS),
        kept.join(", ")
    )
}

/// What the child that holds the result cache is asked to do.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CacheStep {
    /// Only whether another pipeline of the project shares the destination.
    Check,
    Plan,
    Delete,
}

/// The arguments of the child that holds the result cache: every pipeline whose entries stay.
fn cache_arguments(
    args: &CleanArgs,
    pipelines: &[PathBuf],
    globals: &Globals<'_>,
    step: CacheStep,
) -> Vec<String> {
    let mut arguments = vec!["cache".to_owned(), "prune".to_owned()];
    for pipeline in pipelines {
        arguments.push(format!("--pipeline={}", pipeline.display()));
    }
    match step {
        CacheStep::Check => arguments.push("--check".to_owned()),
        CacheStep::Plan => {}
        CacheStep::Delete => arguments.push("--delete".to_owned()),
    }
    if let Some(days) = args.retention_days {
        arguments.push(format!("--retention-days={days}"));
    }
    if args.json {
        arguments.push("--json".to_owned());
    }
    if let Some(level) = globals.log_level {
        arguments.push(format!("--log-level={level}"));
    }
    if globals.quiet {
        arguments.push("--quiet".to_owned());
    }
    arguments
}

fn clean_cache(args: &CleanArgs, pipelines: &[PathBuf], globals: &Globals<'_>) -> ExitCode {
    let located = match companion::installed(&ENRICH)
        .and_then(|located| companion::verify(&ENRICH, &located).map(|_| located))
    {
        Ok(located) => located,
        Err(message) => {
            eprintln!("{}", message.trim_end());
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let child = |step| {
        let mut command = located.command();
        command.args(cache_arguments(args, pipelines, globals, step));
        match command.status() {
            Ok(status) => status
                .code()
                .and_then(|code| u8::try_from(code).ok())
                .unwrap_or(1),
            Err(error) => {
                eprintln!("could not clean the cache: {error}");
                EXIT_NOT_STARTED
            }
        }
    };
    if args.plan {
        return ExitCode::from(child(CacheStep::Plan));
    }
    if !args.yes {
        // A command that will be refused is refused before the person is asked.
        let code = child(CacheStep::Check);
        if code != EXIT_SUCCESS {
            return ExitCode::from(code);
        }
    }
    let question = cache_question(args.retention_days, pipelines);
    if let Err(exit) = consent::require(args.yes, &question, COMMAND, args.json) {
        return exit.0;
    }
    ExitCode::from(child(CacheStep::Delete))
}

#[cfg(test)]
#[path = "../../tests/unit/commands/clean/tests.rs"]
mod tests;
