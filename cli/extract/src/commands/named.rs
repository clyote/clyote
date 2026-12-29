//! The commands whose name has a kind in front of it: `check`, `sample`, `run`, `serve`,
//! `status`, `export`, `query` and `repair`, each with the kinds it takes. What a command does is
//! in its own module; this is how its arguments are read and where they go.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::Subcommand;
use clyote_core::execution::CancellationPort;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::pipeline_arg::{
    PipelineName, Places, Refused, Selector, Takes, shell_word, split,
};
use clyote_runtime::result::Process;

use super::check::CheckArgs;
use super::execute::{ExecutionArgs, SampleArgs, Trial, TrialArgs};
use super::export::ExportArgs;
use super::query::QueryArgs;
use super::read::ReadArgs;
use super::repair::RepairArgs;
use super::resources::ResourceArgs;
use super::run::RunArgs;
use super::samples::source::{SourceArgs, SourceValues};
use super::serve::ServeArgs;
use super::status::StatusArgs;

const CLI: &str = clyote_core::product::command::CLI;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct CheckVerb {
    #[command(subcommand)]
    pub(crate) kind: CheckKind,
}

#[derive(Subcommand)]
pub(crate) enum CheckKind {
    /// Reach a pipeline's source and destination, writing no data.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: CheckArgs,
    },
    /// Reach a source with no pipeline, writing no data.
    #[command(alias = "manifest")]
    Source {
        /// A source id `list sources` shows, `official:id@x.y.z`, an OpenAPI document or the
        /// URL of one list of an API.
        #[arg(value_name = "SOURCE")]
        source: String,
        #[command(flatten)]
        values: SourceValues,
        /// Never ask for a value.
        #[arg(long)]
        yes: bool,
        #[command(flatten)]
        execution: ExecutionArgs,
    },
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct SampleVerb {
    #[command(subcommand)]
    pub(crate) kind: SampleKind,
}

#[derive(Subcommand)]
pub(crate) enum SampleKind {
    /// Show the rows a pipeline reads, and keep them to ask on this machine.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: Box<SampleArgs>,
    },
    /// Show the rows of a source with no pipeline, and keep them to ask on this machine.
    #[command(alias = "manifest")]
    Source {
        /// A source id `list sources` shows, `official:id@x.y.z`, an OpenAPI document or the
        /// URL of one list of an API.
        #[arg(value_name = "SOURCE")]
        source: String,
        #[command(flatten)]
        values: SourceValues,
        #[command(flatten)]
        args: Box<SampleArgs>,
    },
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct RunVerb {
    #[command(subcommand)]
    pub(crate) kind: RunKind,
}

impl RunVerb {
    /// Whether this is a sample, which starts no exporter.
    pub(crate) fn of_a_sample(&self) -> bool {
        match &self.kind {
            RunKind::Pipeline { args, .. } => args.of_a_sample(),
            RunKind::Source(args) => args.sample,
        }
    }
}

#[derive(Subcommand)]
pub(crate) enum RunKind {
    /// Read a pipeline's streams and commit them to its destination.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: Box<RunArgs>,
    },
    /// Make a pipeline that loads a source into this machine, and run it.
    #[command(alias = "manifest")]
    Source(Box<RunSourceArgs>),
}

#[derive(clap::Args)]
pub(crate) struct RunSourceArgs {
    /// A source id `list sources` shows, `official:id@x.y.z` or an OpenAPI document. The
    /// pipeline takes its name.
    #[arg(value_name = "SOURCE")]
    source: String,
    #[command(flatten)]
    values: SourceValues,
    /// A stream to read, or a table of a database. Repeatable; a database needs one.
    #[arg(long, value_name = "NAME")]
    stream: Vec<String>,
    /// Never ask for a value: a missing one is refused.
    #[arg(long)]
    yes: bool,
    /// Print the result of the run as JSON.
    #[arg(long)]
    json: bool,
    /// Read a few pages of each stream and keep the rows on this machine; make no pipeline.
    #[arg(long)]
    sample: bool,
    /// With --sample: the pages to read from each stream [default: 1].
    #[arg(
        long,
        value_name = "N",
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..),
    )]
    pages: Option<usize>,
    #[command(flatten)]
    trial: TrialArgs,
    /// Make up to this many requests to the source at once, and write this many files at once.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..=32))]
    parallel: Option<u32>,
    #[command(flatten)]
    resources: ResourceArgs,
    // Refused in words of their own where they go with `--source`.
    #[arg(long, hide = true)]
    all: bool,
    #[arg(long, hide = true)]
    with_enrich: bool,
    #[arg(long, value_name = "NAME", hide = true)]
    stage: Option<String>,
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct ServeVerb {
    #[command(subcommand)]
    pub(crate) kind: ServeKind,
}

#[derive(Subcommand)]
pub(crate) enum ServeKind {
    /// Run one pipeline on requests over HTTP.
    ///
    /// It starts no run on a timer: a scheduler outside, such as cron or an orchestrator, calls
    /// `POST /run`. With `--rules FILE` it runs a transform stage when an upstream pipeline
    /// commits.
    Pipeline {
        /// Its name or its file; not needed when there is only one pipeline.
        #[arg(id = "name", value_name = "PIPELINE", conflicts_with = "pipeline")]
        name: Option<String>,
        #[command(flatten)]
        selector: Selector,
        #[command(flatten)]
        args: Box<ServeArgs>,
        #[command(flatten)]
        events: super::serve::events::CommitEvents,
    },
    /// Host the pipelines of a serve project and start their runs on its schedules.
    ///
    /// The project is a file of `kind: serve`. Its `limits` replace `--max-active-runs`, and each
    /// pipeline runs from its `schedule` or `interval_seconds`.
    Project {
        /// The serve project file.
        #[arg(value_name = "FILE")]
        file: PathBuf,
        #[command(flatten)]
        args: Box<ServeArgs>,
    },
    /// Print the digest form of a serve token read from standard input, for the serve token digest
    /// variables.
    TokenDigest(super::serve_token_digest::ServeTokenDigestArgs),
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct StatusVerb {
    #[command(subcommand)]
    pub(crate) kind: StatusKind,
}

#[derive(Subcommand)]
pub(crate) enum StatusKind {
    /// Show the last run of a pipeline, for a monitor.
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: StatusArgs,
    },
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct ExportVerb {
    #[command(subcommand)]
    pub(crate) kind: ExportKind,
}

#[derive(Subcommand)]
pub(crate) enum ExportKind {
    /// Write a pipeline's committed records to files, or print them.
    ///
    /// NAME alone writes the raw records and names the tables it left out. NAME.raw,
    /// NAME.transformed and NAME.enriched name tables, whole or one: NAME.transformed.TABLE.
    // A stream of a pipeline is written NAME.STREAM.
    #[command(mut_arg("stream", |arg| arg.hide(true)))]
    Pipeline {
        #[command(flatten)]
        name: PipelineName,
        #[command(flatten)]
        args: ExportArgs,
    },
    /// Write the rows kept of a source with no pipeline to files, or print them.
    #[command(alias = "manifest")]
    Source {
        /// The source, as `run source --sample` named it.
        #[arg(value_name = "SOURCE")]
        source: String,
        #[command(flatten)]
        args: ExportArgs,
    },
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct QueryVerb {
    #[command(subcommand)]
    pub(crate) kind: QueryKind,
}

#[derive(Subcommand)]
pub(crate) enum QueryKind {
    /// Ask a pipeline's committed tables in SQL, writing nothing.
    ///
    /// Experimental: one SELECT over raw.TABLE, transformed.TABLE and enriched.TABLE; with no
    /// SQL the tables are listed. It reads all of each table it names, or refuses.
    Pipeline(QueryArgs),
    /// Ask the rows kept of a source with no pipeline in SQL, writing nothing.
    #[command(alias = "manifest")]
    Source(super::query::QuerySourceArgs),
}

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct RepairVerb {
    #[command(subcommand)]
    pub(crate) kind: RepairKind,
}

#[derive(Subcommand)]
pub(crate) enum RepairKind {
    /// Extract a past period of a stream again.
    ///
    /// It needs the stream, as PIPELINE.STREAM; only `--abandon` takes the pipeline alone.
    Pipeline(Box<RepairArgs>),
}

/// `check pipeline` and `check source`; `json` is `--json` before the command.
pub(crate) fn check(verb: CheckVerb, json: bool) -> ExitCode {
    match verb.kind {
        CheckKind::Pipeline { name, mut args } => {
            args.execution.json |= json;
            let json = args.execution.json;
            match name.apply(&mut args.execution.pipeline, "check", json) {
                Ok(()) => super::check::run(args),
                Err(code) => code,
            }
        }
        CheckKind::Source {
            source,
            values,
            yes,
            mut execution,
        } => {
            execution.json |= json;
            let json = execution.json;
            let from = SourceArgs::of(source, values);
            let found = match super::samples::source::held(&from, &[], yes, json) {
                Ok(found) => found,
                Err(code) => return code,
            };
            execution.pipeline = Some(found.pipeline.clone());
            let code = super::check::run(CheckArgs::source_only(execution));
            if found.keyed && !json && code == ExitCode::from(EXIT_SUCCESS) {
                clyote_runtime::outln!("The key works.");
            }
            code
        }
    }
}

/// The hidden `sample` command; `global` is `--json` before the command.
pub(crate) fn sample(verb: SampleVerb, global: bool) -> ExitCode {
    match verb.kind {
        SampleKind::Source {
            source,
            values,
            mut args,
        } => {
            let json = args.execution.json || global;
            args.execution.json = json;
            args.from = SourceArgs::of(source, values);
            if args.looks_only() {
                return super::samples::source::look(*args, json);
            }
            sample_source_kept(*args, json)
        }
        SampleKind::Pipeline { name, mut args } => {
            let json = args.execution.json || global;
            args.execution.json = json;
            let mut keeping = RunArgs::of_look(json, args.pages(), args.shown_rows());
            keeping.trial.show = args.show;
            sample_of_pipeline(&name, *args, keeping)
        }
    }
}

/// The command the sample of a pipeline is named by in what is said of it.
const SAMPLED: &str = "run pipeline --sample";

/// The sample of the pipeline `name` names; `keeping` is the run that keeps its rows.
fn sample_of_pipeline(name: &PipelineName, mut args: SampleArgs, keeping: RunArgs) -> ExitCode {
    let json = args.execution.json;
    let taken = Takes::StageOrStream(&mut args.stage, &mut args.stream, None);
    if let Err(code) = name.apply_to(&mut args.execution.pipeline, taken, SAMPLED, json) {
        return code;
    }
    if let Some(message) = args.stage_refusal() {
        return Refused::Said(message.to_owned()).print(json);
    }
    // A part that is no stage and no stream is the extraction.
    let extraction_alone = match names_a_part(name, json) {
        Ok(part) => part && args.stage.is_none() && args.stream.is_none(),
        Err(code) => return code,
    };
    if args.all {
        return super::read::read(ReadArgs {
            pipeline: args.execution.pipeline,
            state: args.state,
        });
    }
    if args.execution.pipeline.is_none()
        && !json
        && let Some(code) = super::first_use::nothing_to_sample()
    {
        return code;
    }
    sample_pipeline(args, keeping, extraction_alone, json)
}

/// The look at a pipeline: its rows kept, but where an option, one stream alone or the extraction
/// alone only shows them.
/// Rows that cannot be kept are refused by the run that would keep them, never shown instead: the
/// refusal is what holds a sample to its area.
fn sample_pipeline(
    args: SampleArgs,
    keeping: RunArgs,
    extraction_alone: bool,
    json: bool,
) -> ExitCode {
    let Some(path) = args.execution.pipeline.clone() else {
        // The refusal says which pipelines there are.
        return super::execute::sample(args, json);
    };
    if args.looks_only() {
        return super::execute::sample(args, json);
    }
    if args.stream.is_some() {
        if !json {
            eprintln!("One stream alone is read, so these rows are not kept.");
        }
        return super::execute::sample(args, json);
    }
    // No stage runs: a kept sample holds what every stage gives.
    if extraction_alone {
        if !json {
            eprintln!("The extraction alone is read, so these rows are not kept.");
        }
        return super::execute::sample(args, json);
    }
    let mut run = keeping;
    run.pipeline = Some(path);
    super::run::run(PipelineName::default(), run)
}

/// The look at a source whose rows are kept.
fn sample_source_kept(args: SampleArgs, json: bool) -> ExitCode {
    let mut run = RunArgs::of_look(json, args.pages(), args.shown_rows());
    run.yes = args.yes;
    run.stream = args.stream.clone().into_iter().collect();
    run.from = args.from;
    run.trial.show = args.show;
    super::run::run(PipelineName::default(), run)
}

/// `run pipeline` and `run source`.
pub(crate) fn run(verb: RunVerb, global: bool) -> ExitCode {
    match verb.kind {
        RunKind::Pipeline { name, args } => run_pipeline(name, *args),
        RunKind::Source(mut args) => {
            args.json |= global;
            run_source(*args)
        }
    }
}

/// `run pipeline`. With `--sample` it is what `sample` did: the rows are kept where
/// that can be done, and a part, or an option that only shows rows, shows them and keeps none.
fn run_pipeline(name: PipelineName, mut args: RunArgs) -> ExitCode {
    // A run, a sample of every pipeline, and `run NAME --sample` as it was written before the
    // kind was part of it are the run's own.
    let as_before = clyote_runtime::grammar::was_old() && args.trial.without_sample().is_none();
    if !args.sample || args.all || name.values().len() > 1 || as_before {
        return super::run::run(name, args);
    }
    let json = args.json;
    let part = match names_a_part(&name, json) {
        Ok(part) => part,
        Err(code) => return code,
    };
    let only_shown =
        args.trial.looks_only() || args.stage.is_some() || part || !args.stream.is_empty();
    if only_shown && let Some(message) = args.only_shown_refusal() {
        return super::parallel::usage(&mut Process, json, message);
    }
    let sample: SampleArgs = Trial {
        pipeline: args.pipeline.take(),
        json,
        pages: args.pages,
        yes: args.yes,
        stream: args.stream.pop(),
        stage: args.stage.take(),
        from: SourceArgs::default(),
        args: args.trial.clone(),
    }
    .into();
    // `--yes` answers nothing here, as it answered nothing to `sample`.
    args.yes = false;
    sample_of_pipeline(&name, sample, args)
}

/// Whether the word that names the pipeline names a part of it too. `raw`, `transformed` and
/// `enriched` name tables and no part a sample takes: the step that writes them is said.
fn names_a_part(name: &PipelineName, json: bool) -> Result<bool, ExitCode> {
    let values = name.values();
    let [value] = values.as_slice() else {
        return Ok(false);
    };
    let places = Places::of_values(&values, json)?;
    let known = places.pipelines();
    let (pipeline, part) = split(&places, &known, value);
    let Some(part) = part else {
        return Ok(false);
    };
    let path = known
        .get(pipeline)
        .map_or_else(|| places.project.join(pipeline), PathBuf::clone);
    if let Ok(document) = clyote_core::documents::read_document_value(&path, "pipeline")
        && !reads_stream(&document, part)
        && let Some(message) = super::run_select::tables_for_step(pipeline, &document, part, true)
    {
        return Err(Refused::Said(message).print(json));
    }
    Ok(true)
}

/// Whether a stream the Pipeline selects is named `name` or, with its namespace, `namespace/name`.
fn reads_stream(document: &serde_json::Value, name: &str) -> bool {
    let streams = document
        .pointer("/extract/streams")
        .or_else(|| document.get("streams"))
        .and_then(serde_json::Value::as_array);
    streams.into_iter().flatten().any(|stream| {
        let held = |key: &str| stream.get(key).and_then(serde_json::Value::as_str);
        held("name") == Some(name)
            || name.split_once('/').is_some_and(|(namespace, bare)| {
                held("namespace") == Some(namespace) && held("name") == Some(bare)
            })
    })
}

/// `run source NAME --sample` with an option that keeps nothing: the rows are only shown.
fn look_at_source(args: RunSourceArgs) -> ExitCode {
    let json = args.json;
    if args.all || args.with_enrich || args.stage.is_some() || args.parallel.is_some() {
        let message = "rows of a source that are only shown take no `--all`, `--stage`, \
                       `--parallel` or `--with-enrich`.";
        return super::parallel::usage(&mut Process, json, message);
    }
    if args.stream.len() > 1 {
        let message = "rows that are only shown come from one stream or from all: give one \
                       `--stream`.";
        return super::parallel::usage(&mut Process, json, message);
    }
    let mut stream = args.stream;
    let sample: SampleArgs = Trial {
        pipeline: None,
        json,
        pages: args.pages,
        yes: args.yes,
        stream: stream.pop(),
        stage: None,
        from: SourceArgs::of(args.source, args.values),
        args: args.trial,
    }
    .into();
    super::samples::source::look(sample, json)
}

/// `run source NAME`: the pipeline of that name that loads it into this machine, made when there
/// is none, and then run.
fn run_source(args: RunSourceArgs) -> ExitCode {
    let json = args.json;
    if !args.sample
        && let Some(message) = args.trial.without_sample()
    {
        return Refused::Said(message.to_owned()).print(json);
    }
    if args.sample && args.trial.looks_only() {
        return look_at_source(args);
    }
    let mut run = RunArgs::unasked(json);
    run.trial = args.trial.clone();
    run.sample = args.sample;
    run.pages = args.pages;
    run.parallel = args.parallel;
    run.resources = args.resources;
    run.yes = args.yes;
    run.all = args.all;
    run.with_enrich = args.with_enrich;
    run.stage = args.stage.clone();
    run.stream = args.stream.clone();
    // A sample makes no pipeline, and `--source` before the kind was part of the command read
    // nothing without it.
    if args.sample || clyote_runtime::grammar::was_old() {
        run.from = SourceArgs::of(args.source, args.values);
        return super::run::run(PipelineName::default(), run);
    }
    if args.pages.is_some() {
        return Refused::Said("`--pages` goes with `--sample`: a run reads everything.".to_owned())
            .print(json);
    }
    if args.all || args.with_enrich || args.stage.is_some() {
        return Refused::Said(format!(
            "`{CLI} run source` takes no `--all`, `--stage` or `--with-enrich`: run the pipeline \
             for those."
        ))
        .print(json);
    }
    run.stream = Vec::new();
    run.yes = false;
    match super::run_source::pipeline_of(&args.source, &args.values, &args.stream, args.yes, json) {
        Ok(made) => {
            run.pipeline = Some(made.path);
            let code = super::run::run(PipelineName::default(), run);
            let cancelled = clyote_runtime::cancellation::SignalCancellation.is_cancelled();
            if code != ExitCode::from(EXIT_SUCCESS)
                && code != ExitCode::from(EXIT_NOT_STARTED)
                && !cancelled
                && !json
                && let Some(hint) = made.on_failure
            {
                eprintln!("{hint}");
            } else if code == ExitCode::from(EXIT_SUCCESS)
                && !json
                && let Some(again) = made.again
            {
                clyote_runtime::outln!("{again}");
            }
            code
        }
        Err(code) => code,
    }
}

/// `export pipeline` and `export source`.
pub(crate) fn export(verb: ExportVerb, globals: &super::export::Globals<'_>) -> ExitCode {
    match verb.kind {
        ExportKind::Source { source, mut args } => {
            args.source = Some(source);
            super::export::run_source(&PipelineName::default(), args, globals)
        }
        ExportKind::Pipeline { mut name, mut args } => {
            match tables_named(&mut name, &args, globals.json) {
                Ok(tables) => args.tables = args.tables.or(tables),
                Err(code) => return code,
            }
            let options = kept_options(&args);
            let taken = Takes::StageOrStream(&mut args.stage, &mut args.stream, Some(&options));
            match name.apply_to(&mut args.pipeline, taken, "export", globals.json) {
                Ok(()) => super::export::run(args, globals),
                Err(code) => code,
            }
        }
    }
}

/// The options of this `export` that a command offered in its place keeps: the sample it reads
/// and where it writes.
fn kept_options(args: &ExportArgs) -> String {
    let mut kept = String::new();
    if args.sample {
        kept.push_str(" --sample");
    }
    if let Some(out) = &args.out {
        kept.push_str(&format!(
            " --out {}",
            shell_word(&out.display().to_string())
        ));
    } else if args.jsonl {
        kept.push_str(" --jsonl");
    }
    kept
}

/// Takes the part of `name` that names tables, `raw`, `transformed` or `enriched`, whole or one
/// table of it, off the word that has it: the Pipeline is then named as a whole, and the part
/// is what to export. A stage or a stream of that very name is read as before, and so is a part
/// beside `--stage` or `--stream`.
fn tables_named(
    name: &mut PipelineName,
    args: &ExportArgs,
    json: bool,
) -> Result<Option<String>, ExitCode> {
    let values = name.values();
    let [value] = values.as_slice() else {
        return Ok(None);
    };
    if args.pipeline.is_some() || args.stage.is_some() || args.stream.is_some() {
        return Ok(None);
    }
    let places = Places::of_values(&values, json)?;
    let known = places.pipelines();
    let (written, part) = split(&places, &known, value);
    let Some(part) = part.filter(|part| {
        let word = part.split('.').next();
        matches!(word, Some("raw" | "transformed" | "enriched"))
    }) else {
        return Ok(None);
    };
    let path = known
        .get(written)
        .cloned()
        .unwrap_or_else(|| PathBuf::from(written));
    // A Pipeline that cannot be read is refused where its name is resolved.
    let document = clyote_core::read_document_value(&path, "pipeline").unwrap_or_default();
    let taken = ["transform", "enrich"]
        .iter()
        .any(|step| document[step].get(part).is_some())
        || document["streams"]
            .as_array()
            .is_some_and(|streams| streams.iter().any(|stream| stream["name"] == part));
    if taken {
        return Ok(None);
    }
    let (written, part) = (written.to_owned(), part.to_owned());
    if name.name.is_some() {
        name.name = Some(written);
    } else {
        name.selector.select = vec![written];
    }
    Ok(Some(part))
}

/// `query pipeline` and `query source`.
pub(crate) fn query(verb: QueryVerb, globals: &super::query::Globals<'_>) -> ExitCode {
    match verb.kind {
        QueryKind::Pipeline(args) => super::query::run(args, globals),
        QueryKind::Source(args) => super::query::run(args.into(), globals),
    }
}
