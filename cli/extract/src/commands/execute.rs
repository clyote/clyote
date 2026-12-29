//! `clyote run --sample` and `clyote check`: exercise the source without destination or state writes.
//! `sample` reads a bounded number of pages and can print the first records; `check` runs the check
//! the manifest declares.
use crate::commands::manifest::subject::detect_words;
use clyote_core::commit::stream_label;
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use clyote_runtime::{table, view};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    process::ExitCode,
};

use clyote_core::execution::{
    Clock, ExecutionError, ExecutionReport, HttpPort, Limits, Mode, RecordSink, SecretPort,
};
use serde_json::{Value, json};

use super::limits;
use super::recording::{self, Failure};
use super::samples::SHOWN_ROWS;
use super::source_client;
use clyote_core::recording::{Recorder, RecordingError, RecordingSecrets, ReplaySecrets};

#[derive(clap::Args)]
pub(crate) struct ExecutionArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long, hide = true)]
    pub(crate) pipeline: Option<PathBuf>,
    /// Print the report as JSON.
    #[arg(long)]
    pub(crate) json: bool,
    /// Write the requests and answers of this run to a new folder, without a credential in them.
    /// The folder holds the records the source returned: use a test account.
    #[arg(long, value_name = "DIR", conflicts_with = "replay")]
    record: Option<PathBuf>,
    /// Serve this run from a folder made with `--record`, with no network; an unmatched request fails.
    #[arg(long, value_name = "DIR")]
    pub(crate) replay: Option<PathBuf>,
}

impl ExecutionArgs {
    /// The last line of a command that made a recording: what the folder holds.
    pub(crate) fn recording_note(&self) -> Option<String> {
        let folder = self.record.as_ref()?;
        Some(format!(
            "The folder {} holds the records the source returned.",
            folder.display()
        ))
    }
}

/// What `run --sample` takes of a sample, beside the pages: each goes with `--sample`.
#[derive(clap::Args, Clone, Debug, Default)]
pub(crate) struct TrialArgs {
    /// With --sample: show this many of the first rows of each stream. Records can hold personal
    /// data.
    #[arg(long = "limit", value_name = "N")]
    pub(crate) show: Option<usize>,
    /// With --sample: keep no rows, only show them.
    #[arg(long)]
    pub(crate) no_keep: bool,
    /// With --sample: read every record of every selected stream and print them with the state
    /// reached. Nothing is kept.
    #[arg(long, conflicts_with_all = ["pages", "show", "record", "replay"])]
    pub(crate) all_records: bool,
    /// With --sample --all-records: the state an earlier full read printed, to read on from it.
    #[arg(long, value_name = "FILE", requires = "all_records")]
    pub(crate) state: Option<PathBuf>,
    /// With --sample, for a stage: run its SQL over this local file instead of the committed rows.
    #[arg(long, value_name = "FILE")]
    pub(crate) input: Option<PathBuf>,
    /// With --sample: write the requests and answers to a new folder, without a credential in
    /// them. The folder holds the records the source returned: use a test account.
    #[arg(long, value_name = "DIR", conflicts_with = "replay")]
    pub(crate) record: Option<PathBuf>,
    /// With --sample: serve it from a folder made with `--record`, with no network; an unmatched
    /// request fails.
    #[arg(long, value_name = "DIR")]
    pub(crate) replay: Option<PathBuf>,
}

impl TrialArgs {
    /// Why the first of these options that was written cannot be taken without `--sample`.
    pub(crate) fn without_sample(&self) -> Option<&'static str> {
        [
            (
                self.show.is_some(),
                "`--limit` goes with `--sample`: a run shows no rows.",
            ),
            (
                self.no_keep,
                "`--no-keep` goes with `--sample`: a run writes to the destination.",
            ),
            (
                self.all_records,
                "`--all-records` goes with `--sample`: a run writes what it reads.",
            ),
            (
                self.state.is_some(),
                "`--state` goes with `--sample --all-records`.",
            ),
            (
                self.input.is_some(),
                "`--input` goes with `--sample`, for a stage.",
            ),
            (
                self.record.is_some(),
                "`--record` goes with `--sample`: a run is not recorded.",
            ),
            (
                self.replay.is_some(),
                "`--replay` goes with `--sample`: a run reads its source.",
            ),
        ]
        .into_iter()
        .find_map(|(written, why)| written.then_some(why))
    }

    /// Whether one of these asks for rows that are shown and not kept.
    pub(crate) fn looks_only(&self) -> bool {
        self.no_keep
            || self.all_records
            || self.input.is_some()
            || self.record.is_some()
            || self.replay.is_some()
    }
}

/// What `run --sample` was asked, as `sample` reads it.
pub(crate) struct Trial {
    pub(crate) pipeline: Option<PathBuf>,
    pub(crate) json: bool,
    pub(crate) pages: Option<usize>,
    pub(crate) yes: bool,
    pub(crate) stream: Option<String>,
    pub(crate) stage: Option<String>,
    pub(crate) from: super::samples::source::SourceArgs,
    pub(crate) args: TrialArgs,
}

impl From<Trial> for SampleArgs {
    fn from(trial: Trial) -> Self {
        Self {
            execution: ExecutionArgs {
                pipeline: trial.pipeline,
                json: trial.json,
                record: trial.args.record,
                replay: trial.args.replay,
            },
            pages: trial.pages.unwrap_or(1),
            from: trial.from,
            yes: trial.yes,
            show: trial.args.show,
            no_keep: trial.args.no_keep,
            all: trial.args.all_records,
            state: trial.args.state,
            stream: trial.stream,
            stage: trial.stage,
            input: trial.args.input,
        }
    }
}

#[derive(clap::Args)]
pub(crate) struct SampleArgs {
    #[command(flatten)]
    pub(crate) execution: ExecutionArgs,
    /// Pages to read from each stream.
    #[arg(
        long,
        value_name = "N",
        default_value_t = 1,
        value_parser = clap::builder::RangedU64ValueParser::<usize>::new().range(1..),
    )]
    pages: usize,
    /// The source of `run source --sample`; none for a Pipeline.
    #[arg(skip)]
    pub(crate) from: super::samples::source::SourceArgs,
    /// Never ask for a value.
    #[arg(long)]
    pub(crate) yes: bool,
    /// Show this many of the first rows of each stream. Records can hold personal data.
    #[arg(long = "limit", value_name = "N")]
    pub(crate) show: Option<usize>,
    /// Keep no rows: only show them.
    #[arg(long)]
    pub(crate) no_keep: bool,
    /// Read every record of every selected stream and print them with the state reached. Nothing
    /// is kept.
    #[arg(long = "all-records", alias = "all", conflicts_with_all = ["pages", "show", "record", "replay"])]
    pub(crate) all: bool,
    /// With --all-records: the state an earlier full read printed, to read on from it.
    #[arg(long, value_name = "FILE", requires = "all")]
    pub(crate) state: Option<std::path::PathBuf>,
    /// Read this one stream alone: NAME or NAMESPACE/NAME.
    #[arg(long, value_name = "NAME", conflicts_with_all = ["all", "stage"])]
    pub(crate) stream: Option<String>,
    /// Sample one stage instead of the source: what its SQL gives over the rows committed now.
    #[arg(long, value_name = "NAME", hide = true, conflicts_with_all = ["pages", "all", "record", "replay"])]
    pub(crate) stage: Option<String>,
    /// For a stage, run its SQL over this local file instead of the committed rows.
    #[arg(long, value_name = "FILE")]
    pub(crate) input: Option<std::path::PathBuf>,
}

impl SampleArgs {
    /// Why what was asked does not go with the stage it names, or with none: `-s` names a stage
    /// where clap cannot see it.
    pub(crate) fn stage_refusal(&self) -> Option<&'static str> {
        let source = self.all || self.pages != 1;
        let recorded = self.execution.record.is_some() || self.execution.replay.is_some();
        if self.stage.is_none() {
            return self
                .input
                .is_some()
                .then_some("`--input` goes with a stage: name it as PIPELINE.STAGE.");
        }
        (source || recorded).then_some(
            "`--pages`, `--all-records`, `--record` and `--replay` read the source: leave them \
             out for a stage.",
        )
    }

    /// Whether what was asked keeps no rows: a look and nothing else.
    pub(crate) fn looks_only(&self) -> bool {
        self.no_keep
            || self.all
            || self.stage.is_some()
            || self.input.is_some()
            || self.execution.record.is_some()
            || self.execution.replay.is_some()
    }

    pub(crate) fn pages(&self) -> usize {
        self.pages
    }

    /// The first rows of each stream to show: `--limit`, else a few for a person.
    pub(crate) fn shown_rows(&self) -> usize {
        self.show.unwrap_or(SHOWN_ROWS)
    }
}

/// What the two commands differ in once their arguments are read.
struct Exercise<'a> {
    args: &'a ExecutionArgs,
    check: bool,
    pages: usize,
    /// The one stream of `run --sample --stream`.
    stream: Option<&'a str>,
}

/// A report, the records kept to be shown and the names of the streams by source index.
struct Exercised {
    report: ExecutionReport,
    shown: Vec<(usize, Value)>,
    streams: BTreeMap<usize, String>,
    /// What the Pipeline protects: the rows read and shown are already without it.
    protected: Vec<clyote_core::protect::ProtectedStream>,
    /// Whether `--record` wrote what the source returned to a folder.
    recorded: bool,
}

/// Keeps the first `limit` records it is given, of all streams or of each, and discards the rest.
struct ShowSink {
    limit: usize,
    /// Whether `limit` is of each stream.
    per_stream: bool,
    records: Vec<(usize, Value)>,
    /// The streams that handed a page over, by source index.
    streams: BTreeSet<usize>,
}

impl ShowSink {
    /// Add to the streams `report` says were read the ones that handed a page over: every source
    /// does that here, while only the HTTP runner fills the report by itself.
    fn name_streams(&self, report: &mut ExecutionReport) {
        report.sampled_streams.extend(&self.streams);
    }
}

impl RecordSink for ShowSink {
    fn page(&mut self, stream_index: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.streams.insert(stream_index);
        let kept = if self.per_stream {
            self.records
                .iter()
                .filter(|(index, _)| *index == stream_index)
                .count()
        } else {
            self.records.len()
        };
        let room = self.limit.saturating_sub(kept);
        self.records.extend(
            records
                .iter()
                .take(room)
                .map(|record| (stream_index, record.clone())),
        );
        Ok(())
    }
}

pub(crate) fn sample(args: SampleArgs, json: bool) -> ExitCode {
    super::expiry::warn(args.execution.pipeline.as_deref());
    if let (Some(stage), Some(pipeline)) = (&args.stage, &args.execution.pipeline) {
        return ExitCode::from(super::stages::sample(
            pipeline,
            stage,
            args.input.as_deref(),
            args.show,
            json,
        ));
    }
    let exercise = Exercise {
        args: &args.execution,
        check: false,
        pages: args.pages,
        stream: args.stream.as_deref(),
    };
    finish(&exercise, args.show)
}

/// The source half of `check`: its report, or the exit code of a refusal already printed.
pub(crate) fn check(args: &ExecutionArgs) -> Result<String, ExitCode> {
    let exercise = Exercise {
        args,
        check: true,
        pages: 1,
        stream: None,
    };
    let _ = clyote_core::more_pages::take();
    let _ = clyote_core::sources::warnings::take();
    match execute_report(&exercise, Show::default()) {
        Ok(outcome) => {
            super::protected::print_noted(args.json);
            let report =
                format_check_report(&outcome.report, args.json, view::reader(), outcome.recorded);
            Ok(with_warnings(
                naming_checked(report, &outcome, args.json),
                args,
            ))
        }
        Err(failure) => Err(refuse(failure, args.json)),
    }
}

/// The report of a check with the streams it read, where the source says which.
fn naming_checked(report: String, outcome: &Exercised, json: bool) -> String {
    let names: Vec<String> = streams_read(outcome)
        .map(|name| table::clean(&stream_label(name)))
        .collect();
    if names.is_empty() {
        return report;
    }
    if json {
        let Ok(Value::Object(mut value)) = serde_json::from_str(&report) else {
            return report;
        };
        let read: Vec<&String> = streams_read(outcome).collect();
        value.insert("streams_read".to_owned(), json!(read));
        return Value::Object(value).to_string();
    }
    if view::steps_on_stdout() {
        let line = view::step_line_out("Stream", &names.join(", "), "");
        return format!("{report}\n{line}");
    }
    let names: Vec<String> = names.iter().map(|name| format!("`{name}`")).collect();
    let noun = if names.len() == 1 {
        "Stream"
    } else {
        "Streams"
    };
    format!("{report}\n{noun} checked: {}.", names.join(", "))
}

/// How many records a run keeps to be shown.
#[derive(Clone, Copy, Default)]
struct Show {
    limit: usize,
    per_stream: bool,
}

fn finish(exercise: &Exercise<'_>, show: Option<usize>) -> ExitCode {
    let json = exercise.args.json;
    let _ = clyote_core::more_pages::take();
    let _ = clyote_core::sources::warnings::take();
    // A person at a terminal sees the first rows of each stream without asking for them.
    let table = !json && table::at_terminal();
    let kept = Show {
        limit: show.unwrap_or(if table { SHOWN_ROWS } else { 0 }),
        per_stream: table && show.is_none(),
    };
    match execute_report(exercise, kept) {
        Ok(outcome) => {
            let report = if table {
                table_sample_report(&outcome, table::width())
            } else {
                format_sample_report(&outcome, json, show)
            };
            clyote_runtime::result::print_line(&with_warnings(report, exercise.args));
            super::protected::print_noted(json);
            if let Some(note) = exercise.args.recording_note() {
                // Beside `--json`, standard output stays one JSON document.
                if json {
                    eprintln!("{note}");
                } else {
                    clyote_runtime::result::print_line(&note);
                }
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        Err(failure) => refuse(failure, json),
    }
}

/// Prints a refusal made before anything was sent, as a source that could not be exercised prints
/// its own.
pub(super) fn refuse_validation(failure: clyote_core::ValidationFailure, json: bool) -> ExitCode {
    refuse(ExecutionFailure::Validation(failure), json)
}

/// Prints why a source could not be exercised.
fn refuse(failure: ExecutionFailure, json: bool) -> ExitCode {
    match failure {
        ExecutionFailure::Validation(failure) => {
            if json {
                eprintln!(
                    "{}",
                    serde_json::to_string(&failure.0).expect("diagnostics serialize")
                );
            } else if view::for_people() {
                eprint!("{}", view::diagnostics_text(&failure.0));
            } else {
                eprint!("{}", failure.stderr_text());
            }
        }
        ExecutionFailure::Recording(failure) => {
            eprintln!("{}", recording::render(&failure, json));
        }
        ExecutionFailure::Runtime(error) => {
            if json {
                eprintln!(
                    "{}",
                    super::source_failure::SourceOperationError::from(error).structured_json()
                );
            } else {
                eprint!(
                    "{}",
                    super::source_failure::SourceOperationError::from(error).stderr_text()
                );
            }
        }
    }
    ExitCode::from(EXIT_NOT_STARTED)
}

fn execute_report(exercise: &Exercise<'_>, show: Show) -> Result<Exercised, ExecutionFailure> {
    let args = exercise.args;
    if let Some(dir) = &args.replay {
        return replay_report(exercise, show, dir);
    }
    // Every secret with no value is named at once, before the first request.
    if let Some(failure) = super::needed::to_read(args.pipeline.as_deref()) {
        return Err(ExecutionFailure::Validation(failure));
    }
    let live = source_client(clyote_core::read_pipeline_transport(
        args.pipeline.as_deref(),
    ))
    .map_err(ExecutionFailure::Runtime)?;
    let secrets = super::composition::secrets().map_err(ExecutionFailure::Runtime)?;
    let Some(dir) = &args.record else {
        let (mut http, mut secrets) = (live, secrets);
        return exercise_pipeline(exercise, show, &mut http, &mut secrets);
    };
    let mut http = Recorder::new(live);
    let mut secrets = RecordingSecrets::new(secrets);
    let mut outcome = exercise_pipeline(exercise, show, &mut http, &mut secrets)?;
    write_recording(exercise, dir, http, secrets.seen())?;
    outcome.recorded = true;
    Ok(outcome)
}

/// The run served from the recording in `dir`: no network, and every secret reference answers the
/// word the recording holds in place of a secret. A request the recording does not hold ends the
/// run with `CLY-RECORDING-UNMATCHED`, and a recorded exchange the run did not ask for with
/// `CLY-RECORDING-UNUSED`.
fn replay_report(
    exercise: &Exercise<'_>,
    show: Show,
    dir: &std::path::Path,
) -> Result<Exercised, ExecutionFailure> {
    let mut http = recording::open(dir).map_err(ExecutionFailure::Recording)?;
    let outcome = exercise_pipeline(exercise, show, &mut http, &mut ReplaySecrets);
    match (outcome, http.finish()) {
        (Ok(outcome), Ok(())) => Ok(outcome),
        (Ok(_), Err(error)) | (Err(_), Err(error @ RecordingError::Unmatched(_))) => {
            Err(ExecutionFailure::Recording(Failure::from(&error)))
        }
        (Err(failure), Err(_)) | (Err(failure), Ok(())) => Err(failure),
    }
}

/// Write the recording of the run that just succeeded to `dir`, with the pipeline document beside
/// it. Nothing is written when the recording is refused.
fn write_recording<H: HttpPort>(
    exercise: &Exercise<'_>,
    dir: &std::path::Path,
    http: Recorder<H>,
    secrets: &[String],
) -> Result<(), ExecutionFailure> {
    let pipeline = exercise
        .args
        .pipeline
        .as_deref()
        // A source read with no Pipeline has its document held, not written.
        .map(clyote_core::candidate::read)
        .transpose()
        .map_err(|_| {
            ExecutionFailure::Recording(Failure {
                code: "CLY-RECORDING-IO",
                message: "the pipeline document cannot be read to copy it beside the recording"
                    .to_owned(),
            })
        })?;
    let scanned: Vec<&[u8]> = pipeline.iter().map(Vec::as_slice).collect();
    let command = if exercise.check { "check" } else { "sample" };
    let mut files = http
        .finish(secrets, command, exercise.pages, &scanned)
        .map_err(|error| ExecutionFailure::Recording(Failure::from(&error)))?;
    if let Some(bytes) = pipeline {
        files.push(("pipeline.yaml".to_owned(), bytes));
    }
    recording::write(dir, &files).map_err(ExecutionFailure::Recording)
}

/// Load the pipeline over these ports and exercise its source.
fn exercise_pipeline<H: HttpPort, S: SecretPort>(
    exercise: &Exercise<'_>,
    show: Show,
    http: &mut H,
    secrets: &mut S,
) -> Result<Exercised, ExecutionFailure> {
    use clyote_core::execution::SystemClock;
    let args = exercise.args;
    let limits = limits::probe_limits(&clyote_core::read_pipeline_limits(args.pipeline.as_deref()));
    let mut clock = SystemClock::default();
    let mut loaded = super::load_executable_source_pipeline_with_ports(
        args.pipeline.as_deref(),
        exercise.stream,
        clyote_core::LoadScope::All,
        http,
        secrets,
        &mut clock,
        &limits,
    )
    .map_err(ExecutionFailure::Validation)?;
    // A recording keeps the bytes as the source sent them, before anything is protected.
    if args.record.is_some() && !loaded.plan.protection().is_empty() {
        return Err(ExecutionFailure::Recording(Failure {
            code: clyote_core::protect::CODE_RECORDING,
            message: "A recording keeps what the source sent, before protect. Run without --record, or record test data with a Pipeline without protect.".to_owned(),
        }));
    }
    super::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());
    // A check reads a stream the Pipeline selects, and says which.
    let checked = exercise.check.then(|| loaded.plan.check_selected_streams());
    let mut sink = ShowSink {
        limit: show.limit,
        per_stream: show.per_stream,
        records: Vec::new(),
        streams: BTreeSet::new(),
    };
    let mut report = exercise_loaded_with_pins(
        &loaded,
        http,
        secrets,
        &mut clock,
        &limits,
        mode(exercise.check, exercise.pages),
        &loaded.resolver_secret_pins,
        &mut sink,
    )
    .map_err(|error| {
        // A secret read from the environment is refused by its name, not only by its code.
        if matches!(error.primary_error(), ExecutionError::Secret)
            && let Some(failure) =
                super::composition::unset_env_secret(&loaded.plan, "CLY-EXECUTION-SECRET")
        {
            return ExecutionFailure::Validation(failure);
        }
        ExecutionFailure::Runtime(error)
    })?;
    sink.name_streams(&mut report);
    if let Some(checked) = checked {
        report.sampled_streams = checked;
    }
    let streams = loaded
        .plan
        .selected_stream_descriptors()
        .into_iter()
        .map(|stream| (stream.source_index, stream.stream_key))
        .collect();
    Ok(Exercised {
        report,
        shown: sink.records,
        streams,
        protected: super::protected::streams(&loaded),
        recorded: false,
    })
}

enum ExecutionFailure {
    Validation(clyote_core::ValidationFailure),
    Runtime(ExecutionError),
    Recording(Failure),
}

pub(super) fn mode(check: bool, pages: usize) -> Mode {
    if check {
        Mode::Check
    } else {
        Mode::Sample { pages }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn exercise_loaded_with_pins(
    loaded: &clyote_core::ValidatedConfiguration,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    limits: &Limits,
    mode: Mode,
    pins: &std::collections::BTreeMap<String, String>,
    sink: &mut dyn RecordSink,
) -> Result<ExecutionReport, ExecutionError> {
    let remaining = loaded.remaining_execution_limits(limits);
    let outcome = clyote_core::sources::execute_selected(
        &loaded.plan,
        &loaded.source_type,
        clyote_core::sources::SourceRunContext {
            config: loaded.plan.source_config(),
            secret_references: loaded.plan.secret_references(),
            selected_streams: loaded.plan.selected_stream_descriptors(),
            adapter_plan: loaded.plan.source_adapter_plan(),
            committed_cursor_states: Default::default(),
            limits: &remaining,
            mode,
            allow_incremental: false,
            pins,
            http,
            secrets,
            clock,
            sink: clyote_core::protect::SourceSink::new(sink, loaded.plan.protection()),
            lease_supervisor: None,
            cancellation: None,
        },
    )?;
    // A run records the version of each secret it read before it reads any record, and refuses
    // what it cannot record. Nothing is recorded here, so refuse the same thing the same way.
    if !clyote_core::commit::secret_versions_are_safe(&outcome.secret_pins) {
        return Err(ExecutionError::Lease);
    }
    let mut report = outcome.report;
    report.requests = report
        .requests
        .saturating_add(loaded.resolver_report.requests);
    report.pages = report.pages.saturating_add(loaded.resolver_report.pages);
    report.records = report
        .records
        .saturating_add(loaded.resolver_report.records);
    report.response_bytes = report
        .response_bytes
        .saturating_add(loaded.resolver_report.response_bytes);
    report.partitions = report
        .partitions
        .saturating_add(loaded.resolver_report.partitions);
    report.retries = report
        .retries
        .saturating_add(loaded.resolver_report.retries);
    Ok(report)
}

fn format_check_report(
    report: &ExecutionReport,
    json: bool,
    reader: view::Reader,
    recorded: bool,
) -> String {
    if json {
        return serde_json::to_string(report).expect("report serializes");
    }
    let mut summary = if view::steps_on_stdout() {
        let counts = [
            view::counted(report.requests as u64, "request"),
            view::counted(report.pages as u64, "page"),
            view::counted(report.records as u64, "record"),
        ]
        .join(", ");
        let kept = if recorded { "" } else { "(no data persisted)" };
        view::step_line_out("Check", &format!("source passed: {counts}"), kept)
    } else {
        format!(
            "Source check passed: {} request(s), {} page(s), {} record(s), {} schema validation(s).",
            report.requests, report.pages, report.records, report.schemas_validated
        )
    };
    // A recording keeps what the source returned.
    if !recorded && !view::steps_on_stdout() {
        summary.push_str(" No data persisted.");
    }
    if reader.verbose && !report.source_schema_observations.is_empty() {
        summary.push_str("\nSource schema observations by source index: ");
        summary.push_str(
            &serde_json::to_string(&report.source_schema_observations)
                .expect("safe counters serialize"),
        );
    }
    let mismatching: usize = report
        .source_schema_observations
        .values()
        .map(|seen| seen.mismatching)
        .sum();
    if reader.people && mismatching > 0 {
        let examined: usize = report
            .source_schema_observations
            .values()
            .map(|seen| seen.examined)
            .sum();
        summary.push_str(&format!(
            "\nWarning: {mismatching} of {examined} records did not match the stream's schema."
        ));
    }
    summary
}

/// `report` with its warnings: the streams that do not paginate and whose response said there is
/// more, a limit a run would meet, and what a database source noted. They are lines after it, or
/// its `warnings` with `--json`.
fn with_warnings(report: String, args: &ExecutionArgs) -> String {
    let found = clyote_core::more_pages::take();
    let mut warnings = Vec::new();
    if !found.is_empty() {
        let subject = detect_words(args.pipeline.as_deref());
        warnings.extend(found.iter().map(|one| one.message(&subject)));
    }
    warnings.extend(clyote_core::more_pages::take_over_limit());
    warnings.extend(clyote_core::sources::warnings::take());
    if warnings.is_empty() {
        return report;
    }
    if args.json
        && let Ok(mut value) = serde_json::from_str::<Value>(&report)
    {
        value["warnings"] = json!(warnings);
        return value.to_string();
    }
    warnings.iter().fold(report, |report, warning| {
        format!("{report}\nWarning: {warning}")
    })
}

/// The answer of a sample that is only shown. With `--json`, the report, and the records of `--limit` as
/// `shown_records`. Without it, those records one JSON object per line, then what was read.
fn format_sample_report(outcome: &Exercised, json: bool, show: Option<usize>) -> String {
    let report = &outcome.report;
    let shown = outcome.shown.iter().map(|(index, record)| {
        json!({
            "stream": outcome.streams.get(index),
            "record": record,
        })
    });
    if json {
        let mut value = serde_json::to_value(report).expect("report serializes");
        // Left out rather than empty where no stream is known to have been read.
        let read: Vec<&String> = streams_read(outcome).collect();
        if !read.is_empty() {
            value["streams_read"] = json!(read);
        }
        if show.is_some() {
            value["shown_records"] = Value::Array(shown.collect());
        }
        if !outcome.protected.is_empty() {
            value["protected"] = json!(outcome.protected);
        }
        return value.to_string();
    }
    let mut lines: Vec<String> = shown.map(|line| line.to_string()).collect();
    lines.extend(sample_summary(outcome));
    lines.join("\n")
}

/// The rows of a sample as a person reads them: a table for each stream, no wider than `width`,
/// then what was read.
fn table_sample_report(outcome: &Exercised, width: usize) -> String {
    let mut lines = Vec::new();
    let mut indexes: Vec<usize> = outcome.shown.iter().map(|(index, _)| *index).collect();
    indexes.sort_unstable();
    indexes.dedup();
    for index in indexes {
        let records: Vec<&Value> = outcome
            .shown
            .iter()
            .filter(|(of, _)| *of == index)
            .map(|(_, record)| record)
            .collect();
        if outcome.streams.len() > 1
            && let Some(stream) = outcome.streams.get(&index)
        {
            lines.push(format!("Stream {}:", table::clean(&stream_label(stream))));
        }
        let (columns, rows) = table::of_records(&records);
        lines.extend(table::boxed(&columns, &rows, width));
    }
    let mut summary = sample_summary(outcome);
    if view::steps_on_stdout()
        && let Some(first) = summary.first_mut()
    {
        let read = first.strip_prefix("Read ").unwrap_or(first);
        *first = view::step_line_out("Read", read.trim_end_matches('.'), "");
    }
    lines.extend(summary);
    lines.join("\n")
}

/// The streams the sample read pages of, as the source names them, in source order.
fn streams_read(outcome: &Exercised) -> impl Iterator<Item = &String> {
    outcome
        .report
        .sampled_streams
        .iter()
        .filter_map(|index| outcome.streams.get(index))
}

fn sample_summary(outcome: &Exercised) -> Vec<String> {
    let report = &outcome.report;
    let names: Vec<String> = streams_read(outcome)
        .map(|name| format!("`{}`", table::clean(&stream_label(name))))
        .collect();
    let of_streams = match names.as_slice() {
        [] => String::new(),
        [name] => format!(" of stream {name}"),
        names => format!(" of streams {}", names.join(", ")),
    };
    let mut summary = format!(
        "Read {} from {}{of_streams}.",
        counted(report.records, "record"),
        counted(report.pages, "page")
    );
    if let Some(schema) = schema_sentence(report, &outcome.streams) {
        summary.push(' ');
        summary.push_str(&schema);
    }
    let dates = dates_lines(report, &outcome.streams);
    let closing = if outcome.recorded {
        "The destination was not written or checked."
    } else {
        "Nothing was written. The destination was not checked."
    };
    let mut lines = super::protected::stream_lines(&outcome.protected);
    lines.push(summary);
    lines.extend(dates);
    lines.push(closing.to_owned());
    lines
}

/// Where a sample left date windows unread, the dates it did read: one line when every stream
/// read the same ones.
fn dates_lines(report: &ExecutionReport, streams: &BTreeMap<usize, String>) -> Vec<String> {
    if !report.windows_remaining {
        return Vec::new();
    }
    let sentence = |from: &str, to: &str| {
        format!("Only {from} to {to} was read; later dates were not. `--pages N` reads more.")
    };
    let mut ranges = report.dates_read.values();
    let Some(first) = ranges.next() else {
        return Vec::new();
    };
    if ranges.all(|range| range == first) {
        return vec![sentence(&first.from, &first.to)];
    }
    report
        .dates_read
        .iter()
        .filter_map(|(index, range)| {
            let name = table::clean(&stream_label(streams.get(index)?));
            Some(format!("`{name}`: {}", sentence(&range.from, &range.to)))
        })
        .collect()
}

fn counted(count: usize, noun: &str) -> String {
    if count == 1 {
        format!("1 {noun}")
    } else {
        format!("{count} {noun}s")
    }
}

/// What the records read say about the schemas their streams declare; `None` when none was read.
fn schema_sentence(report: &ExecutionReport, streams: &BTreeMap<usize, String>) -> Option<String> {
    if report.records == 0 {
        return None;
    }
    let observations = &report.source_schema_observations;
    let examined: usize = observations.values().map(|seen| seen.examined).sum();
    let mismatching: usize = observations.values().map(|seen| seen.mismatching).sum();
    Some(if examined == 0 {
        "No record was compared with a schema.".to_owned()
    } else if mismatching > 0 {
        let by_stream: Vec<String> = observations
            .iter()
            .filter(|(_, seen)| seen.mismatching > 0)
            .map(|(index, seen)| match streams.get(index) {
                Some(name) => format!(
                    "{} in stream `{}`",
                    seen.mismatching,
                    table::clean(&stream_label(name))
                ),
                None => seen.mismatching.to_string(),
            })
            .collect();
        format!(
            "{mismatching} of {examined} compared did not match the schema: {}.",
            by_stream.join(", ")
        )
    } else if examined < report.records {
        format!("The {examined} compared with a schema match it.")
    } else if examined == 1 {
        "It matches the schema.".to_owned()
    } else {
        "All match the schema.".to_owned()
    })
}

#[cfg(test)]
#[path = "../../tests/unit/commands/execute/tests.rs"]
mod tests;
