//! `clyote run`: execute and publish one complete run through the configured
//! destination adapter.
//!
//! Run, recovery, and publication outcomes are decided by the core
//! (`clyote_core::commit`) and by the destination's runtime
//! (`clyote_core::destinations::DestinationRuntime`). This module selects the
//! runtime by destination type, composes its ports, and projects the outcome to
//! output, lifecycle logs, and the exit code.
#[cfg(test)]
use clyote_runtime::cloud_execution::cloud_run_execution_reference_from;
use clyote_runtime::cloud_execution::{attach_cloud_run_execution, cloud_run_execution_reference};

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clyote_core::commit::RunFailure;
use clyote_core::destinations::RunInvocation;
use clyote_core::execution::{CancellationPort, ExecutionError, RequestObserver};
use clyote_core::transform::Tool;
use clyote_runtime::cancellation::{self, SignalCancellation};
use clyote_runtime::config_location;
use clyote_runtime::exit::{
    EXIT_NOT_STARTED, EXIT_RUN_CANCELLED, EXIT_SUCCESS, failed_exit_code, run_failure_exit_code,
};
#[cfg(test)]
pub(super) use clyote_runtime::invocation::logical_run_id;
use clyote_runtime::invocation::{chained_run_id, runs_again};
use clyote_runtime::result::{
    self, Console, Process, RunLogEvent, RunTerminalEvent, StreamCount, committed_attempt,
    emit_run_log_events, emit_run_terminal_event, idle_published, mark_merged_by_file,
    run_resources_event, take_merged_by_file,
};
#[cfg(test)]
use clyote_runtime::result::{run_error_value, run_lifecycle_event};
use uuid::Uuid;

use super::log;
use super::resources::{self, ResourceArgs};
use super::telemetry::{Telemetry, Timeline};
use super::{configured_pipeline_digest, valid_idempotency_key};
use clyote_runtime::pipeline_arg::{Part, PipelineName};
use clyote_runtime::view;
use std::collections::BTreeMap;

mod ending;
#[cfg(test)]
use ending::from_here;
use ending::{database_file, loaded_table, summary_lines, summary_steps, tables_folder};
pub(super) use ending::{next_command, queries, query_command, shown_place, status_argument};

#[derive(clap::Args)]
pub(crate) struct RunArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long, hide = true)]
    pub(super) pipeline: Option<PathBuf>,
    /// Names this run: a run started again with the same key returns the outcome of the first
    /// instead of running twice.
    #[arg(long)]
    pub(super) idempotency_key: Option<String>,
    /// Print the result of the run as JSON.
    #[arg(long)]
    pub(crate) json: bool,
    #[command(flatten)]
    pub(super) resources: ResourceArgs,
    /// Run again, up to this many runs in all (1 to 1000), while each succeeds leaving
    /// windows for the next (`windows_remaining`): a backfill continues in this process, each
    /// run committing what it read. Each run has its own deadline and limits.
    #[arg(long, default_value_t = 1)]
    pub(super) max_runs: u32,
    /// Make up to this many requests to the source at once, and write this many files at once
    /// (1 to 32), in place of the Pipeline's `extract.parallel`. 1 does one at a time.
    #[arg(long, value_name = "N", value_parser = clap::value_parser!(u32).range(1..=32))]
    pub(super) parallel: Option<u32>,
    /// Also run the enrich stages, which call a model and cost money.
    #[arg(long)]
    pub(super) with_enrich: bool,
    /// Read a few pages of each stream and keep the rows in a private folder of this machine, to
    /// ask with `query pipeline NAME --sample`. The destination, the cursors and the history are
    /// not touched.
    #[arg(long)]
    pub(super) sample: bool,
    /// With --sample: the pages to read from each stream [default: 1].
    #[arg(
        long,
        value_name = "N",
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..),
    )]
    pub(super) pages: Option<usize>,
    #[command(flatten)]
    pub(super) trial: super::execute::TrialArgs,
    /// The folder of the sample being made, which the stages' children are given.
    #[arg(skip)]
    pub(super) sample_folder: Option<PathBuf>,
    /// The source `run source --sample` named; none for a Pipeline.
    #[arg(skip)]
    pub(super) from: super::samples::source::SourceArgs,
    /// The rows of each stream `sample` shows of those it keeps.
    #[arg(skip)]
    pub(super) look: Option<usize>,
    /// Run one stage alone, over what is committed: no extraction.
    #[arg(long, value_name = "NAME", hide = true)]
    pub(super) stage: Option<String>,
    /// With --sample: show this one stream alone, NAME or NAMESPACE/NAME, and keep nothing. A run
    /// reads every stream the Pipeline selects.
    #[arg(long, value_name = "NAME", hide = true)]
    pub(super) stream: Vec<String>,
    /// Run every pipeline of the project, one after the other. Asks at a terminal and needs --yes
    /// elsewhere.
    #[arg(long, conflicts_with_all = ["name", "select", "pipeline"])]
    pub(super) all: bool,
    /// With --all: run without asking.
    #[arg(long)]
    pub(super) yes: bool,
    /// The parts `-s` or `--stage` named; none is the whole pipeline.
    #[arg(skip)]
    pub(super) parts: Vec<Part>,
    /// Say what would run and the most the enrich stages may cost. Nothing is written and no
    /// model is called.
    #[arg(long, conflicts_with = "idempotency_key")]
    pub(super) plan: bool,
    /// For one enrich stage, fill these analysis fields or classifications (comma-separated),
    /// from the start of its input.
    #[arg(long, value_name = "FIELDS", value_delimiter = ',')]
    pub(super) backfill: Vec<String>,
    /// Set by `clyote serve`: run the enrich stages that say `serve: true`, and take a stage
    /// that another run holds as no failure.
    #[arg(long, hide = true)]
    pub(super) serve_stages: bool,
    /// The stages `clyote serve` runs as entries of their own.
    #[arg(skip)]
    pub(super) skip_stages: Vec<String>,
    /// The Pipeline as it was given, when the run reads a copy of it.
    #[arg(skip)]
    pub(super) shown_pipeline: Option<PathBuf>,
    #[command(flatten)]
    webhook: super::webhook::WebhookArgs,
}

pub(crate) fn run(name: PipelineName, mut args: RunArgs) -> ExitCode {
    // First, so a SIGTERM that arrives while the run is still loading (a stopping `serve` hands
    // its own on at once) cancels it instead of killing it.
    cancellation::reset();
    // A sample sends no telemetry and marks its events: those of the Pipeline are of its runs.
    if args.sample {
        clyote_runtime::log::mark_sample();
    }
    let telemetry = if args.sample || args.from.source.is_some() {
        Telemetry::disabled()
    } else {
        Telemetry::from_environment()
    };
    if cancellation::install_signal_handler().is_err() {
        let code = start_failed(
            &mut Process,
            &telemetry,
            args.json,
            None,
            None,
            "signal_handler_unavailable",
            None,
        );
        telemetry.shutdown();
        return ExitCode::from(code);
    }
    // A source read alone names no Pipeline, so none is looked for.
    if args.from.source.is_some() {
        let code = super::samples::source::run(&name, args, &telemetry);
        telemetry.shutdown();
        return code;
    }
    if let Err(code) = super::run_select::settle(&name, &mut args) {
        telemetry.shutdown();
        return code;
    }
    if let Some(message) = args.usage_refusal() {
        telemetry.shutdown();
        return super::parallel::usage(&mut Process, args.json, message);
    }
    if let Some(message) = super::run_select::yes_of_one(&args) {
        telemetry.shutdown();
        return super::parallel::usage(&mut Process, args.json, &message);
    }
    if let Some(pipeline) = args.pipeline.as_deref() {
        args.pipeline = Some(super::config_dir::resolve_pipeline(pipeline));
    }
    // It protects a temporary folder, and a sample is never in one.
    if !args.sample
        && let Some(refusal) = args
            .pipeline
            .as_deref()
            .and_then(config_location::local_state_refusal)
    {
        telemetry.shutdown();
        return refusal.exit(args.json);
    }
    let _snapshot = match args
        .pipeline
        .as_deref()
        .map(super::config_snapshot::load)
        .transpose()
    {
        Ok(snapshot) => snapshot.flatten(),
        Err(error) => {
            eprintln!("clyote run configuration: {error}");
            telemetry.shutdown();
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    if let Some(snapshot) = &_snapshot {
        args.shown_pipeline = args.pipeline.replace(snapshot.pipeline.clone());
    }
    // The log and the collector of `settings.yaml`, known only now that the Pipeline is.
    clyote_runtime::cli::take_settings_log(args.pipeline.as_deref());
    if args.sample {
        let code = super::samples::run(args, &telemetry);
        telemetry.shutdown();
        return ExitCode::from(code);
    }
    // A Pipeline of a config location has its samples in the user's own folder, not beside it.
    if !args.plan
        && args.shown_pipeline.is_none()
        && let Ok(path) = super::selected_pipeline(args.pipeline.as_deref())
    {
        super::samples::sweep_project(&path);
    }
    let settings_logs = Telemetry::take_settings(args.pipeline.as_deref());
    let telemetry = if settings_logs.is_some() {
        Telemetry::from_environment()
    } else {
        telemetry
    };
    let host = RunHost {
        cancellation: &SignalCancellation,
        telemetry: &telemetry,
        pipeline_pin: configured_pipeline_digest(),
        runs_sharing: 1,
        request_observer: None,
        process_context: true,
        service: None,
    };
    let code = execute(&args, &mut Process, &host);
    telemetry.shutdown();
    ExitCode::from(code)
}

/// What the process that runs a run supplies: `clyote run` gives its own signal flag, telemetry and
/// pin, and a `clyote serve` that hosts several pipelines gives its stop flag, its one telemetry,
/// each pipeline's pin and its share of the memory.
pub(crate) struct RunHost<'a> {
    pub(crate) cancellation: &'a dyn CancellationPort,
    pub(crate) telemetry: &'a Telemetry,
    /// The SHA-256 the Pipeline document must have, when one is pinned.
    pub(crate) pipeline_pin: Option<String>,
    /// The runs that share the process's memory budget: each takes `1 / runs_sharing` of it.
    pub(crate) runs_sharing: u32,
    /// Observes the run's requests in place of the telemetry's own observer.
    pub(crate) request_observer: Option<Arc<dyn RequestObserver>>,
    /// Whether this run is the only one of its process, so the panic hook may name it.
    pub(crate) process_context: bool,
    /// What a `clyote serve` that runs this in its own process gives the stages' children.
    pub(crate) service: Option<ServedStages<'a>>,
}

/// The process a hosted run's stages are children of.
#[derive(Clone, Copy)]
pub(crate) struct ServedStages<'a> {
    /// Where the children are registered, so that a stopping service tells them.
    pub(crate) children: &'a super::serve::Children,
    /// The environment that gives a child one run's share of the memory.
    pub(crate) environment: &'a [(String, String)],
}

/// One `clyote run` with arguments built by a host: the pipeline document and the idempotency
/// key. Its answer is the JSON `clyote run --json` prints, captured in `console`.
pub(crate) fn hosted_run_args(
    pipeline: PathBuf,
    idempotency_key: String,
    resources: ResourceArgs,
) -> RunArgs {
    RunArgs {
        pipeline: Some(pipeline),
        idempotency_key: Some(idempotency_key),
        resources,
        serve_stages: true,
        ..RunArgs::unasked(true)
    }
}

impl RunArgs {
    /// A run that was asked nothing: each option as it is when it is not written.
    pub(super) fn unasked(json: bool) -> Self {
        Self {
            pipeline: None,
            idempotency_key: None,
            json,
            resources: ResourceArgs::default(),
            max_runs: 1,
            parallel: None,
            with_enrich: false,
            sample: false,
            pages: None,
            trial: super::execute::TrialArgs::default(),
            sample_folder: None,
            from: super::samples::source::SourceArgs::default(),
            look: None,
            stage: None,
            stream: Vec::new(),
            all: false,
            yes: false,
            parts: Vec::new(),
            plan: false,
            backfill: Vec::new(),
            serve_stages: false,
            skip_stages: Vec::new(),
            shown_pipeline: None,
            webhook: super::webhook::WebhookArgs::default(),
        }
    }

    /// The run behind `sample`: the rows are kept and shown.
    pub(super) fn of_look(json: bool, pages: usize, shown: usize) -> Self {
        Self {
            sample: true,
            pages: Some(pages),
            look: Some(shown),
            ..Self::unasked(json)
        }
    }

    /// Whether this is a sample, which starts no exporter.
    pub(crate) fn of_a_sample(&self) -> bool {
        self.sample
    }

    /// Why these options do not go together, when they do not.
    pub(super) fn usage_refusal(&self) -> Option<&'static str> {
        let extracts = self.parts.is_empty() || self.parts.contains(&Part::Extract);
        let enriches = !self
            .parts
            .iter()
            .all(|part| matches!(part, Part::Extract | Part::Tool(Tool::Transform)));
        let from_source = self.from.source.is_some();
        if !self.sample
            && let Some(why) = self.trial.without_sample()
        {
            Some(why)
        } else if self.all && self.trial.looks_only() {
            Some(
                "`--no-keep`, `--all-records`, `--input`, `--record` and `--replay` are for one pipeline: leave `--all` out.",
            )
        } else if from_source && (self.all || self.stage.is_some() || self.with_enrich) {
            Some("a source read with no Pipeline takes no `--all`, `--stage` or `--with-enrich`.")
        } else if !self.stream.is_empty() && !from_source {
            Some(
                "`run` cannot run one stream alone yet: it reads every stream the Pipeline selects. `run pipeline NAME.STREAM --sample` reads one.",
            )
        } else if self.pages.is_some() && !self.sample {
            Some("`--pages` goes with `--sample`: a run reads everything.")
        } else if self.sample && !self.parts.is_empty() {
            Some("`--sample` runs the whole Pipeline: leave the part out.")
        } else if self.sample
            && (self.plan
                || self.idempotency_key.is_some()
                || self.max_runs != 1
                || !self.backfill.is_empty())
        {
            Some(
                "`--sample` is one trial of the whole Pipeline: it takes no `--plan`, `--idempotency-key`, `--max-runs` or `--backfill`.",
            )
        } else if self.parallel.is_some() && !extracts {
            Some(
                "`--parallel` sets how the extraction runs: a transform or enrich part alone extracts nothing.",
            )
        } else if self.with_enrich && !self.parts.is_empty() && !enriches {
            Some(
                "`--with-enrich` goes with a whole run or with an enrich part: the other parts call no model.",
            )
        } else if !self.backfill.is_empty() && !matches!(self.parts.as_slice(), [Part::Stage(_)]) {
            Some("`--backfill` fills fields of one enrich stage: name it as PIPELINE.STAGE.")
        } else {
            None
        }
    }

    /// Why rows that are only shown, not kept, cannot be asked together with these options.
    pub(super) fn only_shown_refusal(&self) -> Option<&'static str> {
        let of_a_run = self.plan
            || self.idempotency_key.is_some()
            || self.max_runs != 1
            || !self.backfill.is_empty()
            || self.parallel.is_some()
            || self.with_enrich;
        if self.stream.len() > 1 {
            Some("rows that are only shown come from one stream or from all: give one `--stream`.")
        } else if of_a_run {
            Some(
                "rows that are only shown, as with `--no-keep`, `--record`, `--stream` or a stage, take no `--plan`, `--idempotency-key`, `--max-runs`, `--backfill`, `--parallel` or `--with-enrich`.",
            )
        } else {
            None
        }
    }

    /// The same run, leaving the stages named to whoever else runs them.
    pub(crate) fn without_stages(mut self, stages: Vec<String>) -> Self {
        self.skip_stages = stages;
        self
    }
}

/// The body of `clyote run`, for the process or a host: its exit code, with every line of output in
/// `console`. The Pipeline's stages run after the extraction.
pub(crate) fn execute(args: &RunArgs, console: &mut dyn Console, host: &RunHost<'_>) -> u8 {
    super::expiry::warn(args.pipeline.as_deref());
    // A sample tells nobody.
    if args.plan || args.sample {
        return dispatch(args, console, host);
    }
    // `notify`: what the run came to is sent after everything of it is printed.
    super::notify::begin(args.pipeline.as_deref(), host.pipeline_pin.as_deref());
    let code = dispatch(args, console, host);
    super::notify::finish(code == EXIT_RUN_CANCELLED || host.cancellation.is_cancelled());
    code
}

fn dispatch(args: &RunArgs, console: &mut dyn Console, host: &RunHost<'_>) -> u8 {
    if args.plan || !args.parts.is_empty() {
        return match super::stages::of(args) {
            Some(stages) => super::stages::asked(&stages, args, console, host),
            None => super::stages::unreadable(args, console, host),
        };
    }
    match super::stages::of(args) {
        Some(stages) => super::stages::run(&stages, args, console, host),
        None => extract_alone(args, console, host),
    }
}

/// An extraction with no stages after it, ended as such a run ends.
pub(super) fn extract_alone(args: &RunArgs, console: &mut dyn Console, host: &RunHost<'_>) -> u8 {
    let mut tail = Tail::default();
    let code = extract(args, console, host, &mut None, &mut tail);
    let readable = tail.summary.as_ref().map(Summary::readable);
    // A sample says its own next command.
    let next = args
        .pipeline
        .as_deref()
        .filter(|_| !args.sample)
        .and_then(|path| match (&tail.query, readable) {
            (Some(table), _) => Some(query_command(path, table)),
            (None, readable) => readable.map(|readable| next_command(path, readable, queries())),
        });
    tail.print(console, next);
    code
}

/// What an extraction leaves for its caller to print after everything else of the run.
#[derive(Default)]
pub(super) struct Tail {
    /// How the run ends for a person at a terminal, when the extraction succeeded.
    pub(super) summary: Option<Summary>,
    /// Printed last, so a person sees them.
    pub(super) warnings: Vec<String>,
    /// A table the run loaded into a database, which the next command reads.
    pub(super) query: Option<String>,
    /// The span of the last run of the chain, which the stages that follow take as their parent.
    #[cfg(feature = "otel")]
    pub(super) run_span: Option<opentelemetry::Context>,
}

pub(super) struct Summary {
    /// The rows of each stream over the chain of runs.
    pub(super) rows: BTreeMap<String, StreamCount>,
    /// Where each incremental stream began to read.
    pub(super) since: BTreeMap<String, String>,
    pub(super) elapsed: std::time::Duration,
    /// The type and the place of the destination.
    pub(super) destination: (String, String),
}

impl Summary {
    /// Whether `export` can show what the run wrote: see [`exports`].
    pub(super) fn readable(&self) -> bool {
        !self.rows.is_empty() && exports(&self.destination.0)
    }
}

/// Whether `export` and `query` read what a destination of type `kind` holds.
pub(super) fn exports(kind: &str) -> bool {
    [
        #[cfg(feature = "localfs")]
        clyote_local::LOCAL_DESTINATION_TYPE,
        #[cfg(feature = "gcs")]
        clyote_gcs::GCS_DESTINATION_TYPE,
        #[cfg(feature = "s3")]
        clyote_s3::S3_DESTINATION_TYPE,
        #[cfg(feature = "azure")]
        clyote_azure_blob::AZURE_BLOB_DESTINATION_TYPE,
    ]
    .contains(&kind)
        || clyote_core::destinations::runtime(kind).is_some_and(|runtime| runtime.reads_tables())
}

impl Tail {
    /// Prints the summary, with the command `next` as its last line, then the warnings.
    pub(super) fn print(self, console: &mut dyn Console, next: Option<String>) {
        if let Some(Summary {
            rows,
            since,
            elapsed,
            destination: (kind, place),
        }) = self.summary
        {
            let steps = view::steps_on_stdout();
            let lines = summary_lines((&rows, &since), elapsed, (&kind, &place), next);
            for line in if steps {
                summary_steps((&rows, &since), lines)
            } else {
                lines
            } {
                console.out(&line);
            }
        } else if let Some(next) = next {
            // Output that is not read at a terminal has no summary, and still names the command.
            console.out(&format!("Next: {next}"));
        }
        for warning in self.warnings {
            console.err(&warning);
        }
    }
}

/// Whether the line a component kept explains the failure the run reports: it starts with the
/// code of the failed step, or it says which stream an empty overwrite was refused for, a failure
/// whose outcome code is not a diagnostic code.
fn explains(line: &str, code: &str, error_code: Option<&str>) -> bool {
    line.starts_with(code)
        || (error_code == Some("empty_overwrite_rejected")
            && line.starts_with("CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED"))
}

/// The extraction of one `clyote run`. `key` receives the run's idempotency key, and `tail` what
/// the caller prints after everything else and the span of the run.
pub(super) fn extract(
    args: &RunArgs,
    console: &mut dyn Console,
    host: &RunHost<'_>,
    key: &mut Option<String>,
    tail: &mut Tail,
) -> u8 {
    let mut timeline = Timeline::start();
    let telemetry = host.telemetry;
    let opened = super::open::open_pipeline(&super::open::Open {
        pipeline: args.pipeline.as_deref(),
        control_database: None,
        resources: &args.resources,
        stream: None,
        repair: false,
        pipeline_pin: host.pipeline_pin.as_deref(),
        runs_sharing: host.runs_sharing,
    });
    // A manifest this run had to download is in its telemetry, whether the load then worked.
    for pull in super::official::take_pulls() {
        telemetry.record_source_pull(pull.started, pull.failed);
    }
    let super::open::Opened {
        mut loaded,
        runtime,
        prepared,
        mut http,
        mut secrets,
        mut clock,
        limits,
        control_database,
        control_bucket,
    } = match opened {
        Ok(opened) => opened,
        Err(super::open::OpenFailure::Start { code, details }) => {
            return start_failed(console, telemetry, args.json, None, None, &code, details);
        }
        Err(super::open::OpenFailure::Resources(resources)) => {
            telemetry.record_start_failure("resources");
            return result::resources_invalid(console, args.json, &resources);
        }
        Err(super::open::OpenFailure::Refused { code, .. }) => {
            return start_failed(console, telemetry, args.json, None, None, code, None);
        }
    };
    let deadline_seconds = limits.elapsed.as_secs();
    // The version of the config the Pipeline came from, which the report says.
    let config = args.pipeline.as_deref().and_then(config_location::stamp_of);
    let generated_idempotency_key = args
        .idempotency_key
        .is_none()
        .then(|| Uuid::new_v4().to_string());
    let idempotency_key = args
        .idempotency_key
        .clone()
        .or_else(|| generated_idempotency_key.clone())
        .expect("one idempotency key was selected");
    *key = Some(idempotency_key.clone());
    let display_idempotency_key = generated_idempotency_key.as_deref();
    if !valid_idempotency_key(&idempotency_key) {
        return start_failed(
            console,
            telemetry,
            args.json,
            None,
            None,
            "CLY-RUN-IDEMPOTENCY-KEY-INVALID",
            None,
        );
    }
    if !clyote_core::commit::valid_run_deadline(deadline_seconds) {
        return start_failed(
            console,
            telemetry,
            args.json,
            None,
            display_idempotency_key,
            "deadline_invalid",
            None,
        );
    }
    if !(1..=1000).contains(&args.max_runs) {
        return start_failed(
            console,
            telemetry,
            args.json,
            None,
            display_idempotency_key,
            "CLY-RUN-MAX-RUNS-INVALID",
            None,
        );
    }
    super::notify::before_extraction(&mut loaded, host.cancellation);
    if args.sample {
        loaded.plan.set_sample_pages(args.pages.unwrap_or(1));
    }
    let execution_reference = cloud_run_execution_reference();
    attach_cloud_run_execution(&mut loaded, execution_reference.clone());
    // `--parallel`, or the Pipeline's `extract.parallel`: requests and writes at once.
    if let Some(asked) = super::parallel::asked(args.pipeline.as_deref(), args.parallel)
        && let Some(held) = super::parallel::apply(&mut loaded, asked)
    {
        super::parallel::say(console, &held, host.process_context, &loaded.pipeline_id);
    }
    // The hosts the source may reach over plain HTTP. Not empty only when the pipeline opted in.
    let insecure_hosts = loaded.plan.insecure_http_hosts().entries();
    let insecure = !insecure_hosts.is_empty();
    if host.process_context {
        super::panic_hook::set_pipeline(&loaded.pipeline_id);
    }
    timeline.mark_loaded();
    // The listener of a webhook stream (none for any other pipeline) lives as long as the
    // chain of runs, and answers what it still owes when the chain ends.
    // A sample opens no port: it reads one batch.
    let listening = if args.sample {
        Ok(None)
    } else {
        super::webhook::start(&loaded.plan, &mut secrets, &args.webhook)
    };
    let _webhook = match listening {
        Ok(listener) => listener,
        Err(error) => {
            return start_failed(
                console,
                telemetry,
                args.json,
                None,
                display_idempotency_key,
                error.code(),
                None,
            );
        }
    };
    // A streaming plan runs one micro-batch per run for as long as its session lasts: the stream's
    // own maximum duration, its end or a signal stops the chain, not the run count.
    let max_runs = if loaded.plan.reads_streams() && !args.sample {
        u32::MAX
    } else {
        args.max_runs
    };
    // A database file this command makes is said to be new: a missing folder is made too, such as
    // that of a disk that is not mounted, and a new file holds no state of an earlier run.
    let new_database = database_file(&loaded).filter(|path| !std::path::Path::new(path).exists());
    let mut runs = 0;
    // What a person is told at the end: the rows of each stream over the chain, and how long the
    // command took.
    let started = std::time::Instant::now();
    let mut rows = BTreeMap::new();
    // Where each incremental stream began to read, in the first run of the chain that says it.
    let mut since = BTreeMap::new();
    // Every run of the chain, in order: `--json` prints one object for the chain, which lists them.
    let mut run_ids: Vec<String> = Vec::new();
    loop {
        runs += 1;
        let run_id = chained_run_id(&loaded.pipeline_id, &idempotency_key, runs);
        run_ids.push(run_id.clone());
        if host.process_context {
            super::panic_hook::set_run(&run_id);
        }
        let attempt_id = Uuid::new_v4().to_string();
        // The instance is read only when the event is printed.
        if log::enabled("DEBUG") {
            let mut event = run_resources_event(
                &run_id,
                resources::instance_limits(),
                loaded.plan.resources(),
            );
            event["pipeline_id"] = serde_json::json!(loaded.pipeline_id);
            log::emit(&event);
        }
        // Said once per run, before anything is sent: plain HTTP is in use for these hosts.
        if insecure {
            log::emit(&super::insecure_transport::run_event(
                &run_id,
                &loaded.pipeline_id,
                &insecure_hosts,
            ));
        }
        emit_run_log_events(
            &loaded,
            RunLogEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id: None,
                phase: "invocation",
                state: "started",
                error_code: None,
                http_error: None,
                execution_failure: None,
                step_failure: None,
                history_error: None,
                execution_reference: execution_reference.as_deref(),
                published: None,
            },
        );
        let times = timeline.for_run(runs);
        let observer = match &host.request_observer {
            Some(observer) => Some(Arc::clone(observer)),
            None => telemetry.request_observer_for(&loaded.pipeline_id),
        };
        loaded.plan.set_request_observer(Some(Arc::new(
            super::credential_log::CredentialLog::new(observer, &run_id, &loaded.pipeline_id),
        )));
        loaded
            .plan
            .set_freshness_observer(telemetry.freshness_observer());
        #[cfg(feature = "otel")]
        let run_trace = if host.process_context {
            telemetry.begin_run(&loaded.pipeline_id, &idempotency_key, times.started)
        } else {
            telemetry.begin_run_with_parent(
                &loaded.pipeline_id,
                &idempotency_key,
                times.started,
                &opentelemetry::Context::current(),
            )
        };
        #[cfg(not(feature = "otel"))]
        let run_trace = telemetry.begin_run(&loaded.pipeline_id, &idempotency_key, times.started);
        let run_started = std::time::Instant::now();
        #[allow(clippy::redundant_closure_call)]
        // A note left by an earlier run of this process is not this run's.
        let _ = clyote_core::sources::failure::take_failure();
        let _ = clyote_core::sources::failure::take_refused_host();
        let _ = clyote_core::sources::failure::take_refused_source();
        let _ = clyote_core::sources::failure::take_source_message();
        let _ = clyote_core::schema_drift::take_applied();
        let _ = clyote_core::schema_drift::take_refused();
        let _ = clyote_core::schema_drift::take_undeclared();
        let _ = clyote_core::schema_drift::take_coerced();
        let _ = clyote_core::commit::identity_change::take_changed();
        let _ = clyote_core::run_progress::take();
        let _ = clyote_core::run_progress::take_read();
        let _ = clyote_core::run_progress::take_since();
        let _ = clyote_core::more_pages::take();
        let _ = clyote_core::sources::warnings::take();
        let _ = clyote_core::cursor_notes::take();
        let _ = clyote_core::dedup::take_by_object();
        let result = (|| {
            // Validation rejects a destination this build left out, so this fails closed only if
            // that guarantee is ever broken.
            let runtime = runtime.as_ref().ok_or(RunFailure::Adapter)?;
            let owner = format!("local-{attempt_id}");
            runtime.run(
                RunInvocation {
                    loaded: &loaded,
                    run_id: &run_id,
                    attempt_id: &attempt_id,
                    owner: &owner,
                    limits: &limits,
                    deadline_seconds,
                    instance: resources::instance_limits(),
                    control_bucket: &control_bucket,
                    control_database,
                    http: &mut *http,
                    secrets: &mut secrets,
                    clock: &mut clock,
                    cancellation: host.cancellation,
                },
                prepared.as_ref(),
            )
        })();
        let step_failure = clyote_core::sources::failure::take_failure();
        let refused_host = clyote_core::sources::failure::take_refused_host();
        let refused_source = clyote_core::sources::failure::take_refused_source();
        // What the retry rule that ended the run says, for the person who ran it.
        let source_message = clyote_core::sources::failure::take_source_message();
        // What the schema drift check decided for this run: a refusal is printed with the field
        // and the types it names, and an applied change goes into the run's status output.
        let drift_applied = clyote_core::schema_drift::take_applied();
        // The fields the records carried that no column holds (`schema_drift.undeclared`): each
        // report is an event, and the ones the run went on from are warnings in its output.
        let drift_undeclared = clyote_core::schema_drift::take_undeclared();
        super::telemetry::emit_schema_undeclared(&run_id, &loaded.pipeline_id, &drift_undeclared);
        super::telemetry::emit_schema_coerced(
            &run_id,
            &loaded.pipeline_id,
            &clyote_core::schema_drift::take_coerced(),
        );
        super::telemetry::emit_stream_definition_changes(
            &run_id,
            &loaded.pipeline_id,
            &clyote_core::commit::identity_change::take_changed(),
        );
        // Streams whose read ended although their response said there is more.
        let more_pages = clyote_core::more_pages::take();
        // The Pipeline as the command named it, not the snapshot the run reads.
        let detect_subject = if more_pages.is_empty() {
            String::new()
        } else {
            crate::commands::manifest::subject::detect_words(
                args.shown_pipeline.as_deref().or(args.pipeline.as_deref()),
            )
        };
        super::telemetry::emit_more_pages(
            &run_id,
            &loaded.pipeline_id,
            &detect_subject,
            &more_pages,
        );
        // Cursor values that cannot be read, or that lose or repeat records.
        let cursor_notes = clyote_core::cursor_notes::take();
        // What a database or `files` source warned about while the run read it. A person at a
        // terminal reads these as `Warning:` lines at the end of the run. Anything else, the log
        // of `serve` among it, has them as events.
        let source_warnings = clyote_core::sources::warnings::take();
        let logged: &[String] = if view::for_steps() {
            &[]
        } else {
            &source_warnings
        };
        super::telemetry::emit_read_warnings(&run_id, &loaded.pipeline_id, &cursor_notes, logged);
        // Said at the end of the run: the streams with more pages, what the cursor values showed,
        // and what a database source warned about. What the manifest warns is said with it.
        let in_manifest: &[String] = match &result {
            Ok((manifest, _)) => &manifest.publication_warnings,
            Err(_) => &[],
        };
        let page_warnings: Vec<String> = more_pages
            .iter()
            .map(|stream| stream.message(&detect_subject))
            .chain(cursor_notes.iter().map(|note| note.message()))
            .chain(
                source_warnings
                    .into_iter()
                    .filter(|warning| !in_manifest.contains(warning)),
            )
            .collect();
        let undeclared_warnings = drift_undeclared
            .into_iter()
            .filter(|report| report.outcome == "reported")
            .collect::<Vec<_>>();
        // The streams that answered `304 Not Modified`: the run read nothing of them.
        let not_modified = clyote_core::execution::take_not_modified();
        // Whether the run moved a cursor or wrote a record: reported only for a run that did the
        // work and succeeded, never for a stored outcome returned for the same key.
        let progress = clyote_core::run_progress::take().filter(|_| {
            matches!(
                &result,
                Ok((manifest, false))
                    if manifest.status == clyote_core::commit::TerminalStatus::Succeeded
            )
        });
        let read = clyote_core::run_progress::take_read();
        for (stream, from) in clyote_core::run_progress::take_since() {
            since.entry(stream).or_insert(from);
        }
        // The tables merged one committed file at a time, of a run that committed.
        let merged_by_file = take_merged_by_file(&run_id, &loaded.pipeline_id, &result);
        if let Some(progress) = &progress {
            super::telemetry::emit_no_progress(&run_id, &loaded.pipeline_id, progress);
            telemetry.record_no_progress(&run_trace, &loaded.pipeline_id, progress);
        }
        print_schema_drift_refusals(console, args.json);
        let (terminal_state, error_code) = clyote_core::commit::run_outcome_state(&result);
        let is_reused = matches!(&result, Ok((_, true)));
        let quality = super::quality::last_report(&loaded, is_reused);
        let schema_validation = super::schema_validation::last(&loaded, is_reused);
        let nulls = super::nulls::RunNulls::of(
            &loaded,
            &schema_validation,
            args.shown_pipeline.as_deref().or(args.pipeline.as_deref()),
            &run_id,
        );
        let emitted_step_failure = result::is_failure_state(terminal_state).then(|| {
            step_failure
                .clone()
                .unwrap_or_else(|| clyote_core::sources::failure::unrecorded(error_code))
        });
        if args.json
            && !is_reused
            && let Some(failure) = &emitted_step_failure
            && let Some(line) = refused_source
                .as_ref()
                .filter(|line| explains(line, &failure.code, error_code))
        {
            // Standard output holds the code; what it is about is a line of the log.
            console.err(line);
        }
        if !args.json
            && !is_reused
            && let Some(failure) = &emitted_step_failure
        {
            let said: Vec<String> = refused_host_line(&failure.code, refused_host.as_deref())
                .into_iter()
                .chain(refused_source.filter(|line| explains(line, &failure.code, error_code)))
                .chain(
                    source_message
                        .as_ref()
                        .map(|message| format!("Source message: {message}")),
                )
                .collect();
            let recorded_failure = matches!(
                &result,
                Ok((manifest, _))
                    if manifest.status == clyote_core::commit::TerminalStatus::Failed
            );
            // A person at a terminal reads these with the failure, after the run's status.
            if view::errors_for_people() && recorded_failure {
                result::note_failed_at(Some(failure.clone()), said);
            } else {
                console.err(&failure.to_string());
                for line in said {
                    console.err(&line);
                }
            }
        }
        let committed_attempt_id = committed_attempt(&result);
        emit_run_log_events(
            &loaded,
            RunLogEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id,
                phase: "run",
                state: terminal_state,
                error_code,
                http_error: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.http_error.as_ref()),
                execution_failure: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.execution_failure.as_ref()),
                step_failure: emitted_step_failure.as_ref(),
                history_error: result
                    .as_ref()
                    .err()
                    .and_then(RunFailure::history_diagnostic),
                execution_reference: execution_reference.as_deref(),
                published: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| idle_published(manifest)),
            },
        );
        let duration_ms = run_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        let (records, output_objects, idle) = match &result {
            Ok((manifest, _)) => (
                manifest.counts.records,
                manifest.counts.output_objects,
                manifest.idle.is_some(),
            ),
            Err(_) => (0, 0, false),
        };
        emit_run_terminal_event(
            &loaded,
            RunTerminalEvent {
                run_id: &run_id,
                invocation_id: &attempt_id,
                committed_attempt_id,
                state: terminal_state,
                reused: is_reused,
                idle,
                streams_selected: loaded.plan.selected_stream_descriptors().len(),
                records,
                output_objects,
                duration_ms,
                error_code,
                http_error: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.http_error.as_ref()),
                execution_failure: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| manifest.execution_failure.as_ref()),
                step_failure: emitted_step_failure.as_ref(),
                history_error: result
                    .as_ref()
                    .err()
                    .and_then(RunFailure::history_diagnostic),
                execution_reference: execution_reference.as_deref(),
                published: result
                    .as_ref()
                    .ok()
                    .and_then(|(manifest, _)| idle_published(manifest)),
            },
        );
        #[cfg(feature = "otel")]
        {
            tail.run_span = run_trace.as_parent();
        }
        telemetry.record_result(&loaded, &run_id, &result, times, run_trace);
        // The code of a failed run borrows from the result, which the match below takes apart.
        let failure_exit = run_failure_exit_code(terminal_state, error_code);
        super::notify::schema_changes(&drift_applied);
        super::notify::schema_changes(&undeclared_warnings);
        super::notify::extraction(
            &run_id,
            terminal_state,
            emitted_step_failure
                .as_ref()
                .map(|failure| &*failure.code)
                .or(error_code),
            is_reused,
            records,
            idle,
        );
        match result {
            Ok((manifest, reused)) => {
                let counts = result::stream_counts(&manifest, &read);
                if args.sample {
                    super::samples::note_read(&loaded.plan, &counts);
                }
                for (stream, count) in counts {
                    rows.entry(stream)
                        .and_modify(|held: &mut StreamCount| held.then(count))
                        .or_insert(count);
                }
                let database = database_file(&loaded);
                if runs_again(&manifest, runs, max_runs, host.cancellation.is_cancelled()) {
                    if !args.json {
                        print_run_result(
                            console,
                            &manifest,
                            false,
                            reused,
                            display_idempotency_key,
                            insecure,
                            ResultNotes {
                                quality: quality.as_ref(),
                                schema_validation: &schema_validation,
                                nulls: &nulls,
                                schema_changes: &drift_applied,
                                schema_undeclared: &undeclared_warnings,
                                not_modified: &not_modified,
                                progress: progress.as_ref(),
                                merged_by_file: &merged_by_file,
                                read: &read,
                                since: &since,
                                warnings: &page_warnings,
                                config: config.as_ref(),
                                source_message: source_message.as_deref(),
                                database: database.as_deref(),
                                new_database: runs == 1 && new_database == database,
                            },
                        );
                    }
                    continue;
                }
                if args.json && runs > 1 {
                    let mut value = run_result_value(&manifest, reused, display_idempotency_key);
                    super::insecure_transport::mark_result(&mut value, insecure);
                    super::quality::mark_result(&mut value, quality.as_ref());
                    super::schema_validation::mark_result(&mut value, &schema_validation);
                    if manifest.status == clyote_core::commit::TerminalStatus::Succeeded {
                        nulls.mark_result(&mut value);
                    }
                    mark_not_modified(&mut value, &manifest, &not_modified);
                    mark_progress(&mut value, &manifest, progress.as_ref());
                    mark_merged_by_file(&mut value, &merged_by_file);
                    mark_warnings(&mut value, &page_warnings);
                    mark_since(&mut value, &manifest, &since);
                    mark_config(&mut value, config.as_ref());
                    mark_source_message(&mut value, &manifest, source_message.as_deref());
                    mark_new_database(
                        &mut value,
                        new_database.is_some() && new_database == database,
                    );
                    value["runs"] = serde_json::json!(runs);
                    value["run_ids"] = serde_json::json!(run_ids);
                    console.out(&value.to_string());
                } else {
                    print_run_result(
                        console,
                        &manifest,
                        args.json,
                        reused,
                        display_idempotency_key,
                        insecure,
                        ResultNotes {
                            quality: quality.as_ref(),
                            schema_validation: &schema_validation,
                            nulls: &nulls,
                            schema_changes: &drift_applied,
                            schema_undeclared: &undeclared_warnings,
                            not_modified: &not_modified,
                            progress: progress.as_ref(),
                            merged_by_file: &merged_by_file,
                            read: &read,
                            since: &since,
                            warnings: &page_warnings,
                            config: config.as_ref(),
                            source_message: source_message.as_deref(),
                            database: database.as_deref(),
                            new_database: new_database == database,
                        },
                    );
                }
                // Printed last, so it is not one line in the middle of the run's output.
                if !args.json {
                    tail.warnings.extend(
                        page_warnings
                            .iter()
                            .map(|warning| format!("Warning: {warning}")),
                    );
                }
                // A stored outcome returned for the same key keeps its own status.
                let outcome = match manifest.status {
                    clyote_core::commit::TerminalStatus::Succeeded => "succeeded",
                    clyote_core::commit::TerminalStatus::Failed => "failed",
                    clyote_core::commit::TerminalStatus::Cancelled => "cancelled",
                };
                if let Some(code) = failed_exit_code(outcome) {
                    return code;
                }
                if !args.json && outcome == "succeeded" {
                    tail.query = loaded_table(&manifest, &loaded);
                }
                if view::for_people() && !args.json && outcome == "succeeded" {
                    tail.summary = Some(Summary {
                        rows: std::mem::take(&mut rows),
                        since: std::mem::take(&mut since),
                        elapsed: started.elapsed(),
                        // The folder of a sample is no destination of the person's.
                        destination: if args.sample_folder.is_some() {
                            (String::new(), String::new())
                        } else {
                            (
                                manifest.configuration.destination_type.as_str().to_owned(),
                                tables_folder(&loaded).unwrap_or_else(|| {
                                    manifest
                                        .configuration
                                        .destination_bucket
                                        .as_str()
                                        .to_owned()
                                }),
                            )
                        },
                    });
                }
            }
            Err(failure) => {
                let cause = super::destination::cause(&loaded, failure.safe_code());
                print_run_error_with_history(
                    console,
                    args.json,
                    Some(&run_id),
                    display_idempotency_key,
                    failure.safe_code(),
                    clyote_core::execution::quality_failure(&loaded.plan)
                        .filter(|_| failure.safe_code() == clyote_core::quality::CODE_CHECK_FAILED)
                        .or(cause),
                    failure.history_diagnostic(),
                    &run_ids,
                    source_message.as_deref(),
                );
                return failure_exit;
            }
        }
        break;
    }
    EXIT_SUCCESS
}

/// The exit code of a run that could not start: `2`, after its failure is printed, logged as an
/// event and counted by its closed class. Exit code `2` stays reserved for input or configuration the
/// run could not start from.
fn start_failed(
    console: &mut dyn Console,
    telemetry: &Telemetry,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<clyote_core::ValidationFailure>,
) -> u8 {
    super::notify::not_started(code);
    telemetry.record_start_failure(result::start_failure_class(code, details.is_some()));
    result::start_failed(console, json, run_id, idempotency_key, code, details)
}

/// What a run reports beyond its manifest: the quality results, what it validated of each stream's
/// records, the schema changes it applied and the streams that answered `304 Not Modified`.
struct ResultNotes<'a> {
    quality: Option<&'a clyote_core::quality::QualityReport>,
    schema_validation:
        &'a std::collections::BTreeMap<String, clyote_core::execution::SchemaValidation>,
    /// Which values were written as null, and how to find their rows.
    nulls: &'a super::nulls::RunNulls,
    schema_changes: &'a [clyote_core::schema_drift::DriftDiagnostic],
    /// The fields the records carried that the schema does not declare, under `warn`.
    schema_undeclared: &'a [clyote_core::schema_drift::DriftDiagnostic],
    not_modified: &'a [String],
    /// What the run moved, when it did the work and succeeded.
    progress: Option<&'a clyote_core::run_progress::RunProgress>,
    /// The tables merged one committed file at a time.
    merged_by_file: &'a [clyote_core::dedup::ByObjectReport],
    /// The streams whose read ended although their response said there is more.
    warnings: &'a [String],
    /// What the run read of each stream, by stream key.
    read: &'a BTreeMap<String, u64>,
    /// Where each incremental stream began to read, by stream label.
    since: &'a BTreeMap<String, String>,
    /// The published version of the config the Pipeline came from.
    config: Option<&'a config_location::Stamp>,
    /// The message of the retry rule that ended the run.
    source_message: Option<&'a str>,
    /// The database file that holds the tables.
    database: Option<&'a str>,
    /// This command made that file.
    new_database: bool,
}

/// Add `new_database_file` when the command made the database file.
fn mark_new_database(value: &mut serde_json::Value, made: bool) {
    if made {
        value["new_database_file"] = serde_json::json!(true);
    }
}

/// Add `config`, the published version the run read: where, which number and its digest.
pub(super) fn mark_config(value: &mut serde_json::Value, config: Option<&config_location::Stamp>) {
    if let Some(config) = config {
        value["config"] = config.to_json();
    }
}

/// Add `source_message`, the message of the retry rule that ended a failed run.
fn mark_source_message(
    value: &mut serde_json::Value,
    manifest: &clyote_core::commit::RunManifest,
    message: Option<&str>,
) {
    if manifest.status == clyote_core::commit::TerminalStatus::Failed
        && let Some(message) = message
    {
        value["source_message"] = serde_json::json!(message);
    }
}

/// Add the streams of a succeeded run that answered `304 Not Modified` as `not_modified`: the
/// source had nothing new, which is why the run is idle.
fn mark_not_modified(
    value: &mut serde_json::Value,
    manifest: &clyote_core::commit::RunManifest,
    not_modified: &[String],
) {
    if manifest.status == clyote_core::commit::TerminalStatus::Succeeded && !not_modified.is_empty()
    {
        value["not_modified"] = serde_json::json!(not_modified);
    }
}

/// Add what a run that succeeded moved: `progress: false` with each stream's reason and the
/// warning (`CLY-RUN-NO-PROGRESS`) when a stream could have moved, and the full-refresh streams
/// that read no row as `empty_streams`.
fn mark_progress(
    value: &mut serde_json::Value,
    manifest: &clyote_core::commit::RunManifest,
    progress: Option<&clyote_core::run_progress::RunProgress>,
) {
    // A run that did the work reports what it assessed; a stored outcome returned for the same key
    // reports what its record kept, and says nothing when the record predates the field.
    if manifest.status == clyote_core::commit::TerminalStatus::Succeeded
        && let Some(progress) = progress.or(manifest.run_progress.as_ref())
    {
        progress.mark_result(value);
    }
}

/// Add `read_since`, where each incremental stream of a run that succeeded began to read.
fn mark_since(
    value: &mut serde_json::Value,
    manifest: &clyote_core::commit::RunManifest,
    since: &BTreeMap<String, String>,
) {
    if manifest.status == clyote_core::commit::TerminalStatus::Succeeded && !since.is_empty() {
        value["read_since"] = serde_json::json!(since);
    }
}

/// Add `warnings`, in the words a person is told, when there is one.
fn mark_warnings(value: &mut serde_json::Value, warnings: &[String]) {
    if !warnings.is_empty() {
        value["warnings"] = serde_json::json!(warnings);
    }
}

fn print_run_result(
    console: &mut dyn Console,
    manifest: &clyote_core::commit::RunManifest,
    json: bool,
    reused: bool,
    idempotency_key: Option<&str>,
    insecure: bool,
    notes: ResultNotes<'_>,
) {
    let ResultNotes {
        quality,
        schema_validation,
        nulls,
        schema_changes,
        schema_undeclared,
        not_modified,
        progress,
        merged_by_file,
        warnings,
        read,
        since,
        config,
        source_message,
        database,
        new_database,
    } = notes;
    let new_database = new_database && database.is_some();
    result::print_run_result_with(
        console,
        manifest,
        json,
        reused,
        idempotency_key,
        insecure,
        read,
        since,
        |_| None,
        |manifest| {
            let mut lines = result::describe_outputs(manifest).lines;
            let made = if new_database { " (new file)" } else { "" };
            lines.extend(database.map(|path| {
                let path = clyote_core::home::shown(std::path::Path::new(path));
                format!("DuckDB file: {path}{made}")
            }));
            lines.extend(schema_changes.iter().map(|change| {
                format!(
                    "Schema change applied ({}): {}",
                    change.code, change.message
                )
            }));
            lines.extend(
                schema_undeclared
                    .iter()
                    .map(|report| format!("Schema warning ({}): {}", report.code, report.message)),
            );
            lines
        },
        |value| {
            super::insecure_transport::mark_result(value, insecure);
            super::quality::mark_result(value, quality);
            super::schema_validation::mark_result(value, schema_validation);
            // The rows of a run that did not commit cannot be read.
            if manifest.status == clyote_core::commit::TerminalStatus::Succeeded {
                nulls.mark_result(value);
            }
            mark_not_modified(value, manifest, not_modified);
            mark_progress(value, manifest, progress);
            mark_merged_by_file(value, merged_by_file);
            mark_warnings(value, warnings);
            mark_since(value, manifest, since);
            mark_config(value, config);
            mark_source_message(value, manifest, source_message);
            mark_new_database(value, new_database);
            if manifest.status == clyote_core::commit::TerminalStatus::Succeeded
                && !schema_changes.is_empty()
            {
                value["schema_changes"] = serde_json::json!(schema_changes);
            }
            if manifest.status == clyote_core::commit::TerminalStatus::Succeeded
                && !schema_undeclared.is_empty()
            {
                value["schema_undeclared"] = serde_json::json!(schema_undeclared);
            }
        },
    );
    // After the result, so an idle run (which prints no output lines) names the stream too.
    if !json && manifest.status == clyote_core::commit::TerminalStatus::Succeeded {
        for table in merged_by_file {
            console.out(&table.sentence());
        }
        for stream in not_modified {
            console.out(&format!("Not modified at the source: {stream}"));
        }
    }
    if !json
        && manifest.status == clyote_core::commit::TerminalStatus::Succeeded
        && let Some(progress) = progress
    {
        for stream in &progress.empty {
            console.out(&format!("Empty at the source: {stream}"));
        }
        // The warning goes to stderr: the result stays what a script reads from stdout.
        for line in progress.lines() {
            console.err(&line);
        }
    }
    if let Some(report) = quality.filter(|_| !json) {
        super::quality::print_lines(console, report);
    }
    if !json {
        let succeeded = manifest.status == clyote_core::commit::TerminalStatus::Succeeded;
        super::schema_validation::print_lines(console, schema_validation, &|stream| {
            if succeeded {
                nulls.lines(stream)
            } else {
                Vec::new()
            }
        });
    }
}

/// The line under the failure of a run whose egress rules refused a host: the code alone does not
/// say which one. `None` for any other failure.
pub(super) fn refused_host_line(code: &str, host: Option<&str>) -> Option<String> {
    let host = host.filter(|_| code == "CLY-EXECUTION-EGRESS-REFUSED")?;
    Some(ExecutionError::EgressRefused(host.to_owned()).to_string())
}

/// Print the schema drift changes the run refused, one line of JSON each with `--json`, and the
/// message and what to do about it otherwise. They are noted by the check that ended the run.
fn print_schema_drift_refusals(console: &mut dyn Console, json: bool) {
    let refusals = clyote_core::schema_drift::take_refused();
    super::notify::schema_changes(&refusals);
    for refusal in refusals {
        if json {
            if let Ok(line) = serde_json::to_string(&refusal) {
                console.err(&line);
            }
        } else {
            console.err(&format!("{}: {}", refusal.code, refusal.message));
            if !refusal.action.is_empty() {
                console.err(&format!("What to do: {}", refusal.action));
            }
        }
    }
}

fn run_result_value(
    manifest: &clyote_core::commit::RunManifest,
    reused: bool,
    idempotency_key: Option<&str>,
) -> serde_json::Value {
    result::run_result_value_with(manifest, reused, idempotency_key, |_| None)
}

#[allow(clippy::too_many_arguments)]
fn print_run_error_with_history(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<clyote_core::ValidationFailure>,
    history_error: Option<&clyote_core::commit::HistoryReadDiagnostic>,
    run_ids: &[String],
    source_message: Option<&str>,
) {
    result::print_run_error_in_chain(
        console,
        json,
        run_id,
        idempotency_key,
        code,
        details,
        history_error,
        run_ids,
        source_message,
    );
}

#[cfg(test)]
#[path = "../../tests/unit/commands/run/tests.rs"]
mod tests;
#[cfg(all(test, feature = "gcs", feature = "http"))]
use clyote_runtime::object::run_with_ports;

#[cfg(test)]
#[path = "../../tests/unit/commands/run/event_tests.rs"]
mod event_tests;
