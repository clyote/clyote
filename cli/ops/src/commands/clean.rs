//! `clyote ops clean`: remove what nothing references any more, for one pipeline: the staged
//! objects of failed or replaced runs, with `--files` the landed raw files too, or with `--cache`
//! the result cache entries of the analysis fields. `--plan` lists and removes nothing; otherwise
//! the person is asked, or `--yes` given.
use std::{
    io::{BufRead, IsTerminal, Write},
    path::PathBuf,
    process::ExitCode,
};

use clyote_runtime::companion::{self, ENRICH};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_USAGE};
use clyote_runtime::pipeline_arg::{self, PipelineName};

use super::gc::{self, GcArgs};

#[derive(clap::Args)]
pub(crate) struct CleanArgs {
    #[command(flatten)]
    name: PipelineName,
    /// The Pipeline document, as `run` takes it: the pipeline ID, bucket and prefix
    /// cleaned come from it and the documents it links.
    #[arg(long)]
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
    /// Clean the result cache of the analysis fields instead: the entries that neither this
    /// pipeline nor a `--keep` one references. Name every pipeline that shares the destination.
    #[arg(
        long,
        conflicts_with_all = ["files", "min_age_hours", "timeout_seconds", "max_objects"]
    )]
    cache: bool,
    /// With --cache: another pipeline of the same destination, whose entries stay. Repeatable.
    #[arg(long, value_name = "PIPELINE", requires = "cache")]
    keep: Vec<PathBuf>,
    /// With --cache: days an unreferenced entry is kept before it may be removed (30 by default).
    #[arg(long, value_name = "DAYS", requires = "cache")]
    retention_days: Option<u32>,
    #[arg(long)]
    json: bool,
}

/// The global options the child that cleans the cache takes too.
pub(crate) struct Globals<'a> {
    pub(crate) log_level: Option<&'a str>,
    pub(crate) quiet: bool,
}

const COMMAND: &str = "ops clean";

pub(crate) fn clean(args: CleanArgs, globals: &Globals<'_>) -> ExitCode {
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
    if !args.plan && !args.yes {
        let what = if args.cache {
            "cache entries"
        } else if args.files {
            "staged objects and raw files"
        } else {
            "staged objects"
        };
        match ask(&format!(
            "This removes the {what} that no commit of {} references; --plan lists them first. \
             Continue?",
            pipeline.display()
        )) {
            Some(true) => {}
            Some(false) => {
                eprintln!("Nothing was removed.");
                return ExitCode::from(EXIT_NOT_STARTED);
            }
            None => {
                eprintln!(
                    "error: `{} {COMMAND}` asks before it removes, and there is no terminal to \
                     ask at: pass --yes, or --plan to see what would go.",
                    clyote_core::product::command::CLI
                );
                return ExitCode::from(EXIT_USAGE);
            }
        }
    }
    if args.cache {
        keep.insert(0, pipeline);
        return clean_cache(&args, &keep, globals);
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

/// Whether the person at the terminal agreed; `None` without a terminal.
fn ask(question: &str) -> Option<bool> {
    if !std::io::stdin().is_terminal() || !std::io::stderr().is_terminal() {
        return None;
    }
    eprint!("{question} [y/N] ");
    let _ = std::io::stderr().flush();
    let mut answer = String::new();
    std::io::stdin().lock().read_line(&mut answer).ok()?;
    Some(matches!(
        answer.trim().to_ascii_lowercase().as_str(),
        "y" | "yes"
    ))
}

/// The arguments of the child that holds the result cache: every pipeline whose entries stay.
fn cache_arguments(args: &CleanArgs, pipelines: &[PathBuf], globals: &Globals<'_>) -> Vec<String> {
    let mut arguments = vec!["cache".to_owned(), "prune".to_owned()];
    for pipeline in pipelines {
        arguments.push(format!("--pipeline={}", pipeline.display()));
    }
    if !args.plan {
        arguments.push("--delete".to_owned());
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
    let mut command = located.command();
    command.args(cache_arguments(args, pipelines, globals));
    match command.status() {
        Ok(status) => ExitCode::from(
            status
                .code()
                .and_then(|code| u8::try_from(code).ok())
                .unwrap_or(1),
        ),
        Err(error) => {
            eprintln!("could not clean the cache: {error}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}
