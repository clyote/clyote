//! The `transform` and `enrich` stages of a Pipeline, and what each verb does with them: `run`
//! here, `run --plan` in [`plan`], `sample` and `status` of one stage in [`verbs`]. A verb asks
//! the [`kind`] of a stage and names none.
//!
//! The extract-and-load runtime holds no transform and no model code. Each stage runs as a child,
//! a command of its surface found by the companion lookup (the surface of this executable, else a
//! file beside it, else `CLYOTE_<TOOL>_BIN`). A stage takes its own lease and commits its own
//! outputs, so a failed stage never undoes the extraction, and `run PIPELINE.STAGE` runs it again alone.
//!
//! - **Order.** `clyote_core::transform::run_order`: a stage follows the stages it reads.
//! - **Before the extraction.** Every stage that will run is checked with the tool's own offline
//!   `validate`, so a build without the tool, or a stage the tool refuses, sends no request.
//! - **Key.** A stage's run key is `<run key>:<stage>`, so a run started again with the same key
//!   returns what finished and runs only what did not.
//! - **Models.** An enrich stage runs only with `--with-enrich`, or in `clyote serve` when it says
//!   `serve: true`. Otherwise the run names it and the command that counts its calls.
//! - **Serve.** At its start `clyote serve` checks every stage it will run, as a run does, and says
//!   once which enrich stages it will not run. A stage that another run holds when the service's
//!   run reaches it is busy, which is no failure of that run.

mod kind;
mod plan;
mod verbs;

pub(crate) use verbs::{missing, sample, show, status};

/// The surface that runs a stage of `tool`.
pub(crate) fn surface_of(tool: Tool) -> &'static companion::Tool {
    kind::of(tool).surface
}

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use clyote_core::execution::CancellationPort;
use clyote_core::product::binary::CLI;
use clyote_core::transform::{Step, Tool, unlabelled};
use clyote_runtime::companion::{self, Located};
use clyote_runtime::exit::{
    EXIT_NOT_STARTED, EXIT_RETRY_LATER, EXIT_RUN_CANCELLED, EXIT_RUN_FAILED, EXIT_SUCCESS,
    PIPELINE_ACTIVE,
};
use clyote_runtime::invocation::logical_run_id;
use clyote_runtime::pipeline_arg::{Part, in_project, shown, stage_word_at};
use clyote_runtime::result::{self, Console};
use clyote_runtime::suggest::named;
use clyote_runtime::{config_location, view};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::log;
use super::run::{RunArgs, RunHost, Tail};

/// The code of a run whose extraction committed and a stage failed.
const STAGE_FAILED: &str = "CLY-RUN-STAGE-FAILED";
/// The code of an enrich stage, or the part `enrich`, named without `--with-enrich`.
const ENRICH_NOT_ALLOWED: &str = "CLY-RUN-ENRICH-NOT-ALLOWED";
/// The code of the part `extract` on a source that only the stages read.
const NO_EXTRACTION: &str = "CLY-RUN-NO-EXTRACTION";
/// The code of a part naming a step the Pipeline does not have.
const STEP_ABSENT: &str = "CLY-RUN-STEP-ABSENT";

/// The stages of one Pipeline, as one `clyote run` applies them.
pub(crate) struct Stages {
    /// The stages in the order they run.
    steps: Vec<Step>,
    /// The enrich stages that say `serve: true`.
    served: BTreeSet<String>,
    /// A `view` or `files` source: nothing is extracted, the stages read it as it is.
    in_place: bool,
}

/// The ids of the stages that cost money and `clyote serve` runs all the same: those that say
/// `serve: true`.
pub(crate) fn served(document: &Value) -> BTreeSet<String> {
    Tool::ALL
        .into_iter()
        .filter(|tool| kind::of(*tool).costs_money)
        .flat_map(|tool| clyote_core::transform::stages(document, tool))
        .filter(|entry| entry.value.get("serve") == Some(&Value::Bool(true)))
        .map(|entry| entry.id.to_owned())
        .collect()
}

/// Whether the Pipeline `document` holds a stage.
pub(crate) fn has_stages(document: &Value) -> bool {
    Tool::ALL
        .iter()
        .any(|tool| !clyote_core::transform::stages(document, *tool).is_empty())
}

/// What `clyote serve` does at its start with the stages of the Pipeline at `pipeline`, but those
/// in `listed`, which a serve project runs as entries of their own. Each stage the service will
/// run is checked as `run` checks it, so a stage its tool refuses stops the start and not the
/// first request. Returns the enrich stages the service will not run.
pub(crate) fn check_served(pipeline: &Path, listed: &[String]) -> Result<Vec<String>, String> {
    let Ok(document) = clyote_core::read_document_value(pipeline, "pipeline") else {
        // The load of the service reports a document that cannot be read.
        return Ok(Vec::new());
    };
    let served = served(&document);
    let mut left = Vec::new();
    for tool in Tool::ALL {
        for entry in clyote_core::transform::stages(&document, tool) {
            let id = entry.id.to_owned();
            if listed.contains(&id) {
                continue;
            }
            if kind::of(tool).costs_money && !served.contains(&id) {
                left.push(id);
                continue;
            }
            let step = Step {
                id,
                tool,
                after: Vec::new(),
            };
            check(&step, pipeline, false)
                .map_err(|(code, message)| format!("{message}\n{code}"))?;
        }
    }
    Ok(left)
}

/// The stages the run of `args` has to think about, or `None` for a Pipeline without any. A
/// Pipeline that does not load is `None` too: the run's own load reports it. With `--plan` or a
/// part named, which must not fall back to a whole run, a Pipeline that loads is `Some` with or
/// without stages.
pub(crate) fn of(args: &RunArgs) -> Option<Stages> {
    let path = args.pipeline.as_deref()?;
    let document = clyote_core::read_document_value(path, "pipeline").ok()?;
    let asked = args.plan || !args.parts.is_empty();
    if !asked && !has_stages(&document) {
        return None;
    }
    let loaded = super::load_selected_pipeline(Some(path)).ok()?;
    let in_place = matches!(loaded.source_type.as_str(), "view" | "files");
    Some(Stages {
        steps: clyote_core::transform::run_order(&document).ok()?,
        served: served(&document),
        in_place,
    })
}

/// The refusal of `--plan` or of a part named on a Pipeline that does not load. Neither falls back
/// to the run, which would extract and write.
pub(crate) fn unreadable(args: &RunArgs, console: &mut dyn Console, host: &RunHost<'_>) -> u8 {
    let failure = super::load_selected_pipeline(args.pipeline.as_deref()).err();
    let code = "configuration_invalid";
    host.telemetry
        .record_start_failure(result::start_failure_class(code, failure.is_some()));
    result::start_failed(
        console,
        args.json,
        None,
        args.idempotency_key.as_deref(),
        code,
        failure,
    )
}

/// What `--plan` and a part named do with a Pipeline that loaded.
pub(crate) fn asked(
    stages: &Stages,
    args: &RunArgs,
    console: &mut dyn Console,
    host: &RunHost<'_>,
) -> u8 {
    for part in &args.parts {
        if let Err(code) = check_part(stages, part, args, console) {
            return refuse(console, args, host, code);
        }
    }
    if args.plan {
        plan::plan(stages, args, console, host)
    } else {
        run(stages, args, console, host)
    }
}

/// Whether this Pipeline and these options can run the part named; else the code of the refusal,
/// after what a code alone does not say is printed.
fn check_part(
    stages: &Stages,
    part: &Part,
    args: &RunArgs,
    console: &mut dyn Console,
) -> Result<(), &'static str> {
    match part {
        Part::Stage(stage) | Part::Word(stage) | Part::Stream(stage) => {
            let Some(step) = stages.steps.iter().find(|step| step.id == *stage) else {
                let ids: Vec<String> = stages.steps.iter().map(|step| step.id.clone()).collect();
                console.err(&verbs::missing(stage, &ids));
                return Err("configuration_invalid");
            };
            if !args.backfill.is_empty() && !kind::of(step.tool).costs_money {
                console.err(&format!(
                    "--backfill fills analysis fields and classifications of an enrich stage; {} has none.",
                    name(step)
                ));
                return Err("configuration_invalid");
            }
            if !args.plan && !stages.runs(step, args) {
                // A person reads the coded refusal alone, which says the same.
                if args.json {
                    console.err(&format!(
                        "{} calls a model, which costs money: add --with-enrich, or --plan to see what it would call.",
                        name(step)
                    ));
                }
                return Err(ENRICH_NOT_ALLOWED);
            }
        }
        Part::Extract => {
            if stages.in_place {
                return Err(NO_EXTRACTION);
            }
        }
        Part::Tool(tool) => {
            if !stages.steps.iter().any(|step| step.tool == *tool) {
                console.err(&format!(
                    "This Pipeline has no {} step. It has: {}.",
                    tool.key(),
                    stages.step_names().join(", ")
                ));
                return Err(STEP_ABSENT);
            }
            let mut of_tool = stages.listed(args).filter(|step| step.tool == *tool);
            if !args.plan && of_tool.any(|step| !stages.runs(step, args)) {
                // A person reads the coded refusal alone, which says the same.
                if args.json {
                    console.err(&format!(
                        "The {} step calls a model, which costs money: add --with-enrich, or --plan to see what it would call.",
                        tool.key()
                    ));
                }
                return Err(ENRICH_NOT_ALLOWED);
            }
        }
    }
    Ok(())
}

impl Stages {
    /// Whether this run runs `step`.
    fn runs(&self, step: &Step, args: &RunArgs) -> bool {
        !kind::of(step.tool).costs_money
            || args.with_enrich
            || (args.serve_stages && self.served.contains(&step.id))
    }

    /// The stages left to run here: those `clyote serve` runs as entries of their own are not,
    /// and a run of parts leaves the stages they name.
    fn listed<'a>(&'a self, args: &'a RunArgs) -> impl Iterator<Item = &'a Step> {
        self.steps.iter().filter(|step| {
            !args.skip_stages.contains(&step.id)
                && (args.parts.is_empty()
                    || args.parts.iter().any(|part| match part {
                        Part::Stage(id) => *id == step.id,
                        Part::Tool(tool) => *tool == step.tool,
                        Part::Extract | Part::Stream(_) | Part::Word(_) => false,
                    }))
        })
    }

    /// Whether the run of `args` has an extraction.
    fn extracts(&self, args: &RunArgs) -> bool {
        !self.in_place && (args.parts.is_empty() || args.parts.contains(&Part::Extract))
    }

    /// The steps the Pipeline has, as `-s` names them.
    fn step_names(&self) -> Vec<&'static str> {
        let extract = (!self.in_place).then_some("extract");
        let tools = Tool::ALL
            .into_iter()
            .filter(|tool| self.steps.iter().any(|step| step.tool == *tool))
            .map(Tool::key);
        extract.into_iter().chain(tools).collect()
    }

    /// The step that commits what `step` reads: that of a stage of another tool it reads, else
    /// the extraction.
    fn step_before(&self, step: &Step) -> Option<&'static str> {
        step.after
            .iter()
            .filter_map(|id| self.steps.iter().find(|other| other.id == *id))
            .find(|other| other.tool != step.tool)
            .map(|other| other.tool.key())
            .or_else(|| (!self.in_place).then_some("extract"))
    }
}

/// A stage as it is shown in messages.
fn name(step: &Step) -> String {
    format!("Stage {} ({})", step.id, step.tool.key())
}

/// What the process of a stage of a sample is given: no exporter starts in it, and none reads
/// the headers of a collector.
const NO_TELEMETRY: (&str, &str) = ("OTEL_SDK_DISABLED", "true");

/// Finds the tool of `step` and has it check the stage offline; `sample` when the run is one.
fn check(step: &Step, pipeline: &Path, sample: bool) -> Result<Located, (&'static str, String)> {
    let located = verbs::surface(step)?;
    let arguments = [
        OsString::from("--pipeline"),
        pipeline.as_os_str().to_owned(),
        OsString::from("--stage"),
        OsString::from(&step.id),
    ];
    let variables: &[_] = if sample { &[NO_TELEMETRY] } else { &[] };
    match companion::validate_program(&located, &arguments, variables) {
        companion::ToolValidation::Passed => Ok(located),
        companion::ToolValidation::Skipped(why) => Err((
            companion::START_FAILED,
            format!("{} cannot be checked: {why}", name(step)),
        )),
        companion::ToolValidation::Failed(output) => Err((
            "configuration_invalid",
            format!("{} is not valid:\n{output}", name(step)),
        )),
    }
}

/// The run key of the stage `stage` of the run keyed `key`.
fn stage_key(key: &str, stage: &str) -> String {
    let derived = format!("{key}:{stage}");
    if super::valid_idempotency_key(&derived) {
        derived
    } else {
        format!("stage:{}", logical_run_id(stage, key))
    }
}

/// The exit code of a run with stages that could not start, after its refusal is printed.
fn refuse(console: &mut dyn Console, args: &RunArgs, host: &RunHost<'_>, code: &str) -> u8 {
    host.telemetry
        .record_start_failure(result::start_failure_class(code, false));
    result::start_failed(
        console,
        args.json,
        None,
        args.idempotency_key.as_deref(),
        code,
        None,
    )
}

/// Holds the standard output of the extraction when the run prints JSON, so that the run prints
/// one object, with the stages in it.
struct Held<'a> {
    console: &'a mut dyn Console,
    hold: bool,
    lines: Vec<String>,
}

impl Console for Held<'_> {
    fn out(&mut self, line: &str) {
        if self.hold {
            self.lines.push(line.to_owned());
        } else {
            self.console.out(line);
        }
    }

    fn err(&mut self, line: &str) {
        self.console.err(line);
    }

    fn err_raw(&mut self, text: &str) {
        self.console.err_raw(text);
    }
}

/// `clyote run` of a Pipeline with stages: the checks, the extraction, then the stages.
pub(crate) fn run(
    stages: &Stages,
    args: &RunArgs,
    console: &mut dyn Console,
    host: &RunHost<'_>,
) -> u8 {
    let pipeline = args
        .pipeline
        .as_deref()
        .expect("stages were read from a Pipeline");
    if args.parts == [Part::Extract] {
        return super::run::extract_alone(args, console, host);
    }
    // A view or files source has no extraction for `parallel` to set.
    if stages.in_place && args.parallel.is_some() {
        return super::parallel::usage_code(
            console,
            args.json,
            "`--parallel` sets how the extraction runs: a view or files source has none.",
        );
    }
    let started = Instant::now();
    // Every tool this run needs is found and accepts its stage before anything is sent.
    let mut programs = Vec::new();
    for step in stages.listed(args).filter(|step| stages.runs(step, args)) {
        match check(step, pipeline, args.sample) {
            Ok(located) => programs.push((step.id.clone(), located)),
            Err((code, message)) => {
                console.err(&message);
                // A tool that is missing fails the run; a stage that is not valid is a file to fix.
                if code == companion::START_FAILED {
                    crate::commands::notify::not_started(code);
                }
                return refuse(console, args, host, code);
            }
        }
    }
    // Every secret the run and its stages read is looked at before the first request, so that a
    // stage's missing key does not stop the run after the extraction has committed. A run of a
    // part reads the committed rows and not the source.
    let running: Vec<(Tool, &str)> = stages
        .listed(args)
        .filter(|step| stages.runs(step, args))
        .map(|step| (step.tool, step.id.as_str()))
        .collect();
    let reads_source = stages.extracts(args) || stages.in_place;
    if let Some(failure) = super::needed::to_run(Some(pipeline), reads_source, &running) {
        let code = "CLY-SECRET-BACKEND-UNAVAILABLE";
        crate::commands::notify::not_started(code);
        host.telemetry
            .record_start_failure(result::start_failure_class(code, true));
        return result::start_failed(
            console,
            args.json,
            None,
            args.idempotency_key.as_deref(),
            code,
            Some(failure),
        );
    }
    let mut key = None;
    let mut extraction = None;
    let mut tail = Tail::default();
    // A part named without `extract` runs stages over what is committed, and a `view` or `files`
    // source has no extraction.
    let alone = !stages.extracts(args);
    if alone {
        let generated = args
            .idempotency_key
            .is_none()
            .then(|| Uuid::new_v4().to_string());
        key = args.idempotency_key.clone().or_else(|| generated.clone());
        if !key.as_deref().is_some_and(super::valid_idempotency_key) {
            return refuse(console, args, host, "CLY-RUN-IDEMPOTENCY-KEY-INVALID");
        }
        if let Some(generated) = &generated
            && !args.json
            && view::details()
        {
            console.out(&format!("Idempotency key: {generated}"));
        }
        if args.json {
            let mut value = json!({});
            if let Some(generated) = generated {
                value["idempotency_key"] = json!(generated);
            }
            extraction = Some(value);
        }
    } else {
        let mut held = Held {
            console: &mut *console,
            hold: args.json,
            lines: Vec::new(),
        };
        let code = super::run::extract(args, &mut held, host, &mut key, &mut tail);
        let mut lines = held.lines;
        if code != EXIT_SUCCESS {
            for line in lines {
                console.out(&line);
            }
            tail.print(console, None);
            return code;
        }
        if args.json {
            let last = lines.pop();
            for line in lines {
                console.out(&line);
            }
            extraction = last.and_then(|line| serde_json::from_str(&line).ok());
        }
    }
    let extracted = Extracted {
        key: key.expect("a run that succeeded has a key"),
        alone,
        value: extraction,
        tail,
        started,
    };
    finish(stages, args, &programs, extracted, console, host)
}

/// What the stages follow: the run's key, what `--json` prints of the extraction and what a
/// person reads at the end of it.
struct Extracted {
    key: String,
    /// No extraction ran: the stages are the whole run.
    alone: bool,
    value: Option<Value>,
    tail: Tail,
    /// When the run began.
    started: Instant,
}

/// Runs the stages, then ends the run: the object of `--json`, or the summary of a person after
/// the last stage line, and the warnings last.
fn finish(
    stages: &Stages,
    args: &RunArgs,
    programs: &[(String, Located)],
    extracted: Extracted,
    console: &mut dyn Console,
    host: &RunHost<'_>,
) -> u8 {
    let Extracted {
        key,
        alone,
        value,
        mut tail,
        started,
    } = extracted;
    let mut outcome = {
        // One trace for the run and its stages: each stage's child takes this context.
        #[cfg(feature = "otel")]
        let _trace = {
            use super::telemetry::trace_context::{child_parent, stage_parent};
            stage_parent(
                tail.run_span.take(),
                host.process_context.then(child_parent),
                opentelemetry::Context::current(),
            )
            .attach()
        };
        apply(stages, args, programs, &key, console, host)
    };
    if let Some(mut value) = value {
        if alone {
            value["status"] = json!(match outcome.exit {
                EXIT_SUCCESS => "succeeded",
                EXIT_RUN_CANCELLED => "cancelled",
                _ => "failed",
            });
        }
        value["stages"] = Value::Array(std::mem::take(&mut outcome.entries));
        // The extraction's report says it already; a run of stages alone has it from here.
        let config = args
            .pipeline
            .as_deref()
            .and_then(clyote_runtime::config_location::stamp_of);
        super::run::mark_config(&mut value, config.as_ref());
        match outcome.exit {
            EXIT_SUCCESS | EXIT_RUN_CANCELLED => {}
            // Nothing failed: a stage is held by another run.
            EXIT_RETRY_LATER => value["code"] = json!(PIPELINE_ACTIVE),
            _ => value["code"] = json!(STAGE_FAILED),
        }
        console.out(&value.to_string());
    }
    let mut next = None;
    if let Some(summary) = &mut tail.summary {
        summary.elapsed = started.elapsed();
        next = args
            .shown_pipeline
            .as_deref()
            .or(args.pipeline.as_deref())
            .filter(|_| !args.sample)
            .map(|path| outcome.next_command(path, summary.readable(), tail.query.as_deref()));
    }
    tail.print(console, next);
    outcome.exit
}

/// What the stages of one run came to.
struct Outcome<'a> {
    /// The file the stages were read from.
    pipeline: &'a Path,
    /// One object for each stage, as `--json` lists them.
    entries: Vec<Value>,
    exit: u8,
    /// The first stage that failed.
    failed: Option<&'a Step>,
    /// Whether an enrich stage waits for `--with-enrich`.
    waiting: bool,
}

impl Outcome<'_> {
    /// What a person does next with the pipeline at `path`: run the stage that failed again, see
    /// what the waiting stages would cost, or look at what was written.
    fn next_command(&self, path: &Path, readable: bool, query: Option<&str>) -> String {
        match self.failed {
            Some(step) => stage_command(&shown(path), self.pipeline, step, false),
            None if self.waiting => format!("{CLI} run pipeline {} --plan", named(&shown(path))),
            None => match query {
                Some(table) => super::run::query_command(path, table),
                None => super::run::next_command(path, readable, super::run::queries()),
            },
        }
    }
}

/// The command that runs `step` alone or, with `plan`, says what it would call: `name` is what the
/// Pipeline at `pipeline` is called.
fn stage_command(name: &str, pipeline: &Path, step: &Step, plan: bool) -> String {
    let option = match (plan, kind::of(step.tool).costs_money) {
        (true, _) => " --plan",
        (false, true) => " --with-enrich",
        (false, false) => "",
    };
    let stage = stage_word_at(pipeline, &step.id);
    format!(
        "{CLI} run pipeline {}{option}",
        named(&format!("{name}.{stage}"))
    )
}

/// The line that says the labels of `operation` of the stage `id` come first, with the command.
fn label_step(pipeline: &Path, id: &str, operation: &str) -> String {
    // The draft is a file of the project, and a published version is a copy of one.
    let there = if config_location::stamp_of(pipeline).is_some() {
        ", in the project it was published from"
    } else {
        ""
    };
    format!(
        "Stage {id} needs approved labels for {operation}{there}: {CLI} enrich propose taxonomy pipeline {} --operation {operation} (it ends with the approve command).",
        in_project(pipeline, Some(&stage_word_at(pipeline, id)))
    )
}

/// [`label_step`] for each classification of the stage `id` that has no labels yet; nothing for
/// another stage, or a Pipeline that cannot be read.
pub(crate) fn label_steps_of(pipeline: &Path, id: &str) -> Vec<String> {
    let Ok(document) = clyote_core::read_document_value(pipeline, "pipeline") else {
        return Vec::new();
    };
    let directory = pipeline.parent().unwrap_or_else(|| Path::new(""));
    unlabelled(&document, directory, id)
        .into_iter()
        .map(|operation| label_step(pipeline, id, operation))
        .collect()
}

/// Runs the stages in order and says what each did.
fn apply<'a>(
    stages: &'a Stages,
    args: &'a RunArgs,
    programs: &[(String, Located)],
    key: &str,
    console: &mut dyn Console,
    host: &RunHost<'_>,
) -> Outcome<'a> {
    let pipeline = args
        .pipeline
        .as_deref()
        .expect("stages were read from a Pipeline");
    let shown = shown(args.shown_pipeline.as_deref().unwrap_or(pipeline));
    let mut entries = Vec::new();
    // The stages that did not finish: what reads them is not run.
    let mut unfinished: BTreeSet<&str> = BTreeSet::new();
    let mut pending: Vec<&str> = Vec::new();
    // The stages whose tables no run has written, because a taxonomy is not approved: what reads
    // them waits too.
    let mut unwritten: BTreeSet<&str> = BTreeSet::new();
    // The enrich stages this run leaves that have committed nothing yet, and what reads them.
    let mut never_ran: BTreeSet<&str> = BTreeSet::new();
    let mut failed: Option<&Step> = None;
    let (mut busy, mut cancelled) = (false, false);
    for step in stages.listed(args) {
        let mut entry = Map::new();
        entry.insert("stage".to_owned(), json!(step.id));
        entry.insert("tool".to_owned(), json!(step.tool.key()));
        let blocked: Vec<&str> = step
            .after
            .iter()
            .map(String::as_str)
            .filter(|id| unfinished.contains(id))
            .collect();
        // In a sample there is no stage to run alone: the sample is run again.
        let command = |plan| {
            if args.sample {
                format!("{CLI} run pipeline {} --sample", named(&shown))
            } else {
                stage_command(&shown, pipeline, step, plan)
            }
        };
        let Some((_, program)) = programs.iter().find(|(id, _)| *id == step.id) else {
            // Asked only where a stage of this run reads it.
            if stages
                .listed(args)
                .any(|other| other.after.contains(&step.id))
                && super::status::stage_never_committed(pipeline, step, host.cancellation)
            {
                never_ran.insert(&step.id);
            }
            pending.push(&step.id);
            entry.insert("status".to_owned(), json!("pending"));
            entry.insert("command".to_owned(), json!(command(true)));
            entries.push(Value::Object(entry));
            continue;
        };
        if host.cancellation.is_cancelled() {
            cancelled = true;
            unfinished.insert(&step.id);
            entry.insert("status".to_owned(), json!("cancelled"));
            entries.push(Value::Object(entry));
            continue;
        }
        if !blocked.is_empty() {
            unfinished.insert(&step.id);
            if !args.json {
                console.out(&format!(
                    "{}: not run, because stage {} did not finish.",
                    name(step),
                    blocked.join(", ")
                ));
            }
            entry.insert("status".to_owned(), json!("skipped"));
            entry.insert("after".to_owned(), json!(blocked));
            entries.push(Value::Object(entry));
            continue;
        }
        let waits: Vec<&str> = step
            .after
            .iter()
            .map(String::as_str)
            .filter(|id| unwritten.contains(id))
            .collect();
        if !waits.is_empty() {
            unwritten.insert(&step.id);
            if !args.json {
                console.out(&format!(
                    "{}: not run: it reads stage {}, which waits for a taxonomy and has written nothing yet.",
                    name(step),
                    waits.join(", ")
                ));
            }
            entry.insert("status".to_owned(), json!("waiting"));
            entry.insert("after".to_owned(), json!(waits));
            entries.push(Value::Object(entry));
            continue;
        }
        // Its input was never written: a run of it would find nothing and say it succeeded.
        let empty: Vec<&str> = step
            .after
            .iter()
            .map(String::as_str)
            .filter(|id| never_ran.contains(id))
            .collect();
        if !empty.is_empty() {
            never_ran.insert(&step.id);
            if !args.json {
                console.out(&format!(
                    "{}: not run: it reads stage {}, which has written nothing yet.",
                    name(step),
                    empty.join(", ")
                ));
            }
            entry.insert("status".to_owned(), json!("waiting"));
            entry.insert("after".to_owned(), json!(empty));
            entries.push(Value::Object(entry));
            continue;
        }
        crate::commands::notify::before_stage(pipeline, step, host.cancellation);
        let began = chrono::Utc::now();
        let ran = execute(
            step,
            program,
            pipeline,
            &stage_key(key, &step.id),
            args,
            host,
        );
        let (code, mut answer) = match &ran {
            Ok(output) => (output.status.code(), answer(&output.stdout)),
            Err(error) => {
                console.err(&format!("{} could not be started: {error}", name(step)));
                (Some(i32::from(EXIT_NOT_STARTED)), Value::Null)
            }
        };
        copy(&answer, &mut entry);
        if code == Some(i32::from(EXIT_SUCCESS)) {
            if answer["outputs_written"] == false {
                unwritten.insert(&step.id);
            }
            // The stage's own run commits no row: its tables do, each by a run of its own. An
            // `overwrite` stage writes them again on a run that read nothing new.
            let mut wrote = false;
            if answer["reused"] != true {
                let outputs = super::status::stage_outputs(
                    pipeline,
                    step,
                    began,
                    chrono::Utc::now(),
                    host.cancellation,
                );
                if !outputs.is_empty() {
                    wrote = true;
                    entry.insert("outputs".to_owned(), Value::Array(outputs.clone()));
                    answer["outputs"] = Value::Array(outputs);
                }
            }
            if !args.json {
                console.out(&format!("{}: {}", name(step), summary(&answer)));
                for table in merged_by_file(&answer) {
                    console.out(&format!("  {}", table.sentence()));
                }
                for operation in answer["waiting_operations"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    console.out(&label_step(pipeline, &step.id, operation));
                }
                // A step run alone that read nothing may run before the step it reads.
                if !args.parts.is_empty()
                    && answer["idle"] == true
                    && !wrote
                    && answer["reused"] != true
                    && let Some(before) = stages.step_before(step)
                {
                    let paid = if before == Tool::Enrich.key() {
                        " --with-enrich"
                    } else {
                        ""
                    };
                    console.out(&format!(
                        "  If the {before} step has not committed yet, run it first: {CLI} run pipeline {}{paid}",
                        named(&format!("{shown}.{before}"))
                    ));
                }
            }
            entry.entry("status").or_insert_with(|| json!("succeeded"));
            crate::commands::notify::stage(step.tool.key(), &step.id, "succeeded", &answer);
            entries.push(Value::Object(entry));
            continue;
        }
        unfinished.insert(&step.id);
        let stopped =
            code == Some(i32::from(EXIT_RUN_CANCELLED)) || host.cancellation.is_cancelled();
        cancelled |= stopped;
        let held = !stopped && code == Some(i32::from(EXIT_RETRY_LATER));
        busy |= held;
        if !stopped && !held {
            failed.get_or_insert(step);
        }
        let status = match (stopped, held) {
            (true, _) => "cancelled",
            (_, true) => "busy",
            _ => "failed",
        };
        crate::commands::notify::stage(step.tool.key(), &step.id, status, &answer);
        entry.insert("status".to_owned(), json!(status));
        if let Some(code) = code {
            entry.insert("exit_code".to_owned(), json!(code));
        }
        entry.insert("command".to_owned(), json!(command(false)));
        let failure = answer["code"]
            .as_str()
            .or_else(|| answer["error_code"].as_str());
        let cause = match (failure, answer["limit"].as_str()) {
            (Some(code), Some(limit)) => format!(" ({code}, limit {limit})"),
            (Some(code), None) => format!(" ({code})"),
            (None, _) => String::new(),
        };
        let extraction = if stages.extracts(args) && !args.sample {
            " The extraction committed and is not undone."
        } else {
            ""
        };
        // A repeat is offered only where it can end differently.
        let next = if args.sample {
            "Run the sample again:".to_owned()
        } else if stopped || held || answer["retryable"] != false {
            "Run this stage again alone:".to_owned()
        } else {
            let explain = failure
                .filter(|code| {
                    clyote_core::product::diagnostic::has_prefix(code) || code.starts_with("ENR-")
                })
                .map_or_else(
                    || "Fix what it reports".to_owned(),
                    |code| format!("`{CLI} explain {code}` says what to change"),
                );
            format!("Running it again as it is fails the same way. {explain}; then run the stage:")
        };
        console.err(&format!(
            "{} {}{cause}.{extraction} {next} {}",
            name(step),
            match (stopped, held) {
                (true, _) => "was cancelled",
                (_, true) => "is busy: another run holds it",
                _ => "failed",
            },
            command(false)
        ));
        entries.push(Value::Object(entry));
    }
    if let Some(first) = pending.first()
        && !args.json
    {
        console.out(&format!(
            "Not run: enrich stage {} calls a model, which costs money. See the calls and the cost with `{CLI} run pipeline {} --plan`, then run with --with-enrich.",
            pending.join(", "),
            named(&format!("{shown}.{}", stage_word_at(pipeline, first)))
        ));
        for id in &pending {
            for line in label_steps_of(pipeline, id) {
                console.out(&line);
            }
        }
    }
    let exit = if failed.is_some() {
        EXIT_RUN_FAILED
    } else if cancelled {
        EXIT_RUN_CANCELLED
    } else if busy && !args.serve_stages {
        // The service's run did its own work: the run that holds the stage, or the next one,
        // does the stage's.
        EXIT_RETRY_LATER
    } else {
        EXIT_SUCCESS
    };
    Outcome {
        pipeline,
        entries,
        exit,
        failed,
        waiting: !pending.is_empty(),
    }
}

/// `text` as one word of a command line a person copies.
pub(crate) fn quoted_text(text: &str) -> String {
    let plain = text
        .chars()
        .all(|c| c.is_alphanumeric() || matches!(c, '.' | '_' | '-' | '/' | ':'));
    if plain {
        text.to_owned()
    } else {
        format!("'{}'", text.replace('\'', r"'\''"))
    }
}

/// The JSON object a stage's `run --json` printed, or `Null` when it printed none.
fn answer(stdout: &[u8]) -> Value {
    String::from_utf8_lossy(stdout)
        .lines()
        .rev()
        .find_map(|line| {
            serde_json::from_str::<Value>(line)
                .ok()
                .filter(Value::is_object)
        })
        .unwrap_or(Value::Null)
}

/// The fields of a stage's result that its entry carries.
fn copy(answer: &Value, entry: &mut Map<String, Value>) {
    for field in [
        "status",
        "waiting_operations",
        "rows_waiting",
        "run_id",
        "reused",
        "idle",
        "error_code",
        "code",
        "retryable",
        "retry_class",
        "limit",
        "message",
        "rows_failed",
        "provider_calls",
        "cache_hits",
        "cost_usd",
        "cost_unknown",
        "merged_by_file",
    ] {
        if let Some(value) = answer.get(field).filter(|value| !value.is_null()) {
            entry.insert(field.to_owned(), value.clone());
        }
    }
}

/// The output tables a stage's result says it merged one file at a time.
fn merged_by_file(answer: &Value) -> Vec<clyote_core::dedup::ByObjectReport> {
    serde_json::from_value(answer["merged_by_file"].clone()).unwrap_or_default()
}

/// The folders that hold the folders of the tables a stage wrote, as a person reads them; `None`
/// for a destination without data folders, and when a table is still waiting to be published.
fn folders_written(answer: &Value) -> Option<String> {
    if answer["publication_warnings"]
        .as_array()
        .is_some_and(|warnings| !warnings.is_empty())
    {
        return None;
    }
    let folders: std::collections::BTreeSet<String> = answer["table_folders"]
        .as_object()?
        .values()
        .filter_map(Value::as_str)
        .filter_map(|table| table.trim_end_matches('/').rsplit_once('/'))
        .map(|(above, _)| format!("{}/", super::run::shown_place(above)))
        .collect();
    (!folders.is_empty()).then(|| Vec::from_iter(folders).join(" and "))
}

/// One line about a stage that ended with exit code 0.
fn summary(answer: &Value) -> String {
    // A stage none of whose operations can run says `outputs_written`: it read and wrote nothing.
    if answer["outputs_written"].is_boolean() {
        let waiting: Vec<&str> = answer["waiting_operations"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        return format!(
            "waiting for a taxonomy: {}. Nothing was read or written.",
            waiting.join(", ")
        );
    }
    let mut text = if answer["reused"] == true {
        "already done with this idempotency key.".to_owned()
    } else if answer["idle"] == true && answer["outputs"].as_array().is_none_or(Vec::is_empty) {
        "nothing new to read.".to_owned()
    } else {
        let status = answer["status"].as_str().unwrap_or("succeeded");
        let rows: Option<u64> = answer["outputs"]
            .as_array()
            .filter(|outputs| !outputs.is_empty())
            .map(|outputs| {
                outputs
                    .iter()
                    .filter_map(|output| output["records"].as_u64())
                    .sum()
            });
        match rows {
            // Not the number of new rows: a merge writes the earlier rows of a table again.
            Some(rows) => match folders_written(answer) {
                Some(folders) => format!("{status}, {rows} row(s) written to {folders}."),
                None => format!("{status}, tables written with {rows} row(s) in all."),
            },
            None => format!("{status}."),
        }
    };
    if let (Some(failed), Some(items)) = (answer["rows_failed"].as_u64(), answer["items"].as_u64())
    {
        text.push_str(&format!(" {failed} of {items} rows failed."));
    }
    if let (Some(calls), Some(cost)) = (
        answer["provider_calls"].as_u64(),
        answer["cost_usd"].as_f64(),
    ) {
        // Without `model.pricing` the number is zero whatever was paid.
        let cost = if answer["cost_unknown"] == true {
            "cost unknown: no model.pricing".to_owned()
        } else {
            format!("${cost:.6}")
        };
        text.push_str(&format!(" {calls} model call(s), {cost}."));
    }
    text
}

/// Runs one stage as a child and returns what it printed.
fn execute(
    step: &Step,
    program: &Located,
    pipeline: &Path,
    key: &str,
    args: &RunArgs,
    host: &RunHost<'_>,
) -> std::io::Result<Output> {
    let mut command = verbs::child(step, program, kind::of(step.tool).run, pipeline);
    command
        .arg(format!("--idempotency-key={key}"))
        .arg("--json");
    if !args.backfill.is_empty() {
        command.arg("--backfill").arg(args.backfill.join(","));
    }
    // The child reads the derived Pipeline from the folder, and sends no telemetry of it.
    if let Some(folder) = &args.sample_folder {
        command
            .arg(clyote_runtime::samples::OPTION)
            .arg(folder)
            .env(NO_TELEMETRY.0, NO_TELEMETRY.1);
    }
    if args.max_runs != 1 {
        command.arg("--max-runs").arg(args.max_runs.to_string());
    }
    command.args(args.resources.child_args(host.runs_sharing));
    // A stage that calls a model can run for minutes: for a person it says how far it is.
    if view::for_people() && kind::of(step.tool).costs_money {
        command.arg("--progress");
    }
    match &host.pipeline_pin {
        Some(pin) => command.env(clyote_core::product::env::PIPELINE_CONFIG_SHA256, pin),
        None => command.env_remove(clyote_core::product::env::PIPELINE_CONFIG_SHA256),
    };
    #[cfg(feature = "otel")]
    super::telemetry::trace_context::configure_child(&mut command);
    match host.service {
        Some(service) => {
            command.envs(service.environment.iter().cloned());
            super::serve::service_child_output(&mut command, service.children, |event| {
                log::emit_relayed(&event);
            })
        }
        None => wait(&mut command, host.cancellation),
    }
}

/// A line the child of a stage wrote on standard error, as a person reads it: an event as this
/// process words it, or not at all when it says nothing to a person, and any other text as it is.
/// How each table of the stage went is left to the line the parent writes for the stage.
fn for_a_person(line: &str) -> Option<String> {
    match serde_json::from_str::<Value>(line) {
        Ok(event) if event["severity"].is_string() => {
            if view::for_logs() {
                return Some(view::log_line(&event));
            }
            let name = event["event"]
                .as_str()
                .or_else(|| event["message"].as_str());
            if name == Some(clyote_core::product::event::RUN_PROGRESS) {
                return None;
            }
            // The files of a sample are its own: a person reads its rows.
            if name == Some(clyote_core::product::event::TABLE_FOLDER)
                && event["severity"] == "INFO"
                && event["object"]
                    .as_str()
                    .is_some_and(|object| clyote_runtime::samples::in_area(Path::new(object)))
            {
                return None;
            }
            view::line_of(&event)
        }
        _ if ["transform output ", "enrich output "]
            .iter()
            .any(|start| line.starts_with(start))
            && (line.contains(": committed by run ")
                || line.contains(": already committed by run ")) =>
        {
            None
        }
        _ => Some(line.to_owned()),
    }
}

/// Runs `command` and passes a cancellation on to it. Its standard error is this process's; for a
/// person, this process writes it, since a child writes its events as a program reads them.
fn wait(command: &mut Command, cancellation: &dyn CancellationPort) -> std::io::Result<Output> {
    let people = view::for_people();
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(if people {
            Stdio::piped()
        } else {
            Stdio::inherit()
        })
        .spawn()?;
    let relay = child.stderr.take().map(|stderr| {
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).split(b'\n').map_while(Result::ok) {
                if let Some(line) = for_a_person(&String::from_utf8_lossy(&line)) {
                    eprintln!("{line}");
                }
            }
        })
    });
    let mut stdout = child.stdout.take().expect("stdout is piped");
    let reader = std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = stdout.read_to_end(&mut bytes);
        bytes
    });
    let mut told = false;
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if !told && cancellation.is_cancelled() {
            super::serve::terminate(child.id());
            told = true;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    if let Some(relay) = relay {
        let _ = relay.join();
    }
    Ok(Output {
        status,
        stdout: reader.join().unwrap_or_default(),
        stderr: Vec::new(),
    })
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/stages/tests.rs"]
mod tests;
