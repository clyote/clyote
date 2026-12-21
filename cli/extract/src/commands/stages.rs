//! The `transform` and `enrich` stages of the Pipeline `clyote run` extracts.
//!
//! The extract-and-load runtime holds no transform and no model code. Each stage runs as a child,
//! `run --stage` of Clyote Transform or Clyote Enrich, found by the companion lookup (the surface
//! of this executable, else a file beside it, else `CLYOTE_<TOOL>_BIN`). A stage takes its own
//! lease and commits its own outputs, so a failed stage never undoes the extraction, and
//! `run --stage` runs it again alone.
//!
//! - **Order.** `clyote_core::transform::run_order`: a stage follows the stages it reads.
//! - **Before the extraction.** Every stage that will run is checked with the tool's own offline
//!   `validate`, so a build without the tool, or a stage the tool refuses, sends no request.
//! - **Key.** A stage's run key is `<run key>:<stage>`, so a run started again with the same key
//!   returns what finished and runs only what did not.
//! - **Models.** An enrich stage runs only with `--with-enrich`, or in `clyote serve` when it says
//!   `serve: true`. Otherwise the run names it and the command that counts its calls.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::io::Read;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use clyote_core::execution::CancellationPort;
use clyote_core::product::binary::CLI;
use clyote_core::transform::{Step, Tool};
use clyote_runtime::companion::{self, Located};
use clyote_runtime::exit::{
    EXIT_NOT_STARTED, EXIT_RETRY_LATER, EXIT_RUN_CANCELLED, EXIT_RUN_FAILED, EXIT_SUCCESS,
};
use clyote_runtime::invocation::logical_run_id;
use clyote_runtime::result::{self, Console};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use super::log;
use super::run::{RunArgs, RunHost};

/// The code of a run whose extraction committed and a stage failed.
const STAGE_FAILED: &str = "CLY-RUN-STAGE-FAILED";
/// The code of `--no-stages` on a source that only the stages read.
const NO_EXTRACTION: &str = "CLY-RUN-NO-EXTRACTION";

/// The stages of one Pipeline, as one `clyote run` applies them.
pub(crate) struct Stages {
    /// The stages in the order they run.
    steps: Vec<Step>,
    /// The enrich stages that say `serve: true`.
    served: BTreeSet<String>,
    /// A `view` or `files` source: nothing is extracted, the stages read it as it is.
    in_place: bool,
}

/// The ids of the enrich stages of `document` that `clyote serve` runs.
pub(crate) fn served(document: &Value) -> BTreeSet<String> {
    clyote_core::transform::stages(document, Tool::Enrich)
        .into_iter()
        .filter(|entry| entry.value.get("serve") == Some(&Value::Bool(true)))
        .map(|entry| entry.id.to_owned())
        .collect()
}

/// The stages the run of `args` has to think about, or `None` for a Pipeline without any. A
/// Pipeline that does not load is `None` too: the run's own load reports it.
pub(crate) fn of(args: &RunArgs) -> Option<Stages> {
    let path = args.pipeline.as_deref()?;
    let document = clyote_core::read_document_value(path, "pipeline").ok()?;
    if Tool::ALL
        .iter()
        .all(|tool| clyote_core::transform::stages(&document, *tool).is_empty())
    {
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

fn tool_of(tool: Tool) -> &'static companion::Tool {
    match tool {
        Tool::Transform => &companion::TRANSFORM,
        Tool::Enrich => &companion::ENRICH,
    }
}

impl Stages {
    /// Whether this run runs `step`.
    fn runs(&self, step: &Step, args: &RunArgs) -> bool {
        match step.tool {
            Tool::Transform => true,
            Tool::Enrich => {
                args.with_enrich || (args.serve_stages && self.served.contains(&step.id))
            }
        }
    }

    /// The stages left to run here: those `clyote serve` runs as entries of their own are not.
    fn listed<'a>(&'a self, args: &'a RunArgs) -> impl Iterator<Item = &'a Step> {
        self.steps
            .iter()
            .filter(|step| !args.skip_stages.contains(&step.id))
    }
}

/// A stage as it is shown in messages.
fn name(step: &Step) -> String {
    format!("Stage {} ({})", step.id, step.tool.key())
}

/// Finds the tool of `step` and has it check the stage offline.
fn check(step: &Step, pipeline: &Path) -> Result<Located, (&'static str, String)> {
    let tool = tool_of(step.tool);
    let located = companion::installed(tool).map_err(|why| {
        (
            companion::NOT_FOUND,
            format!("{} cannot run: {}", name(step), why.trim_end()),
        )
    })?;
    companion::verify(tool, &located).map_err(|message| (companion::INCOMPATIBLE, message))?;
    let arguments = [
        OsString::from("--pipeline"),
        pipeline.as_os_str().to_owned(),
        OsString::from("--stage"),
        OsString::from(&step.id),
    ];
    match companion::validate_program(&located, &arguments) {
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
    if args.no_stages {
        if stages.in_place {
            return refuse(console, args, host, NO_EXTRACTION);
        }
        return super::run::extract(args, console, host, &mut None);
    }
    // Every tool this run needs is found and accepts its stage before anything is sent.
    let mut programs = Vec::new();
    for step in stages.listed(args).filter(|step| stages.runs(step, args)) {
        match check(step, pipeline) {
            Ok(located) => programs.push((step.id.clone(), located)),
            Err((code, message)) => {
                console.err(&message);
                return refuse(console, args, host, code);
            }
        }
    }
    let mut key = None;
    let mut extraction = None;
    if stages.in_place {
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
        let code = super::run::extract(args, &mut held, host, &mut key);
        let mut lines = held.lines;
        if code != EXIT_SUCCESS {
            for line in lines {
                console.out(&line);
            }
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
    let key = key.expect("a run that succeeded has a key");
    let outcome = apply(stages, args, &programs, &key, console, host);
    if let Some(mut value) = extraction {
        if stages.in_place {
            value["status"] = json!(match outcome.exit {
                EXIT_SUCCESS => "succeeded",
                EXIT_RUN_CANCELLED => "cancelled",
                _ => "failed",
            });
        }
        value["stages"] = Value::Array(outcome.entries);
        if outcome.exit != EXIT_SUCCESS && outcome.exit != EXIT_RUN_CANCELLED {
            value["code"] = json!(STAGE_FAILED);
        }
        console.out(&value.to_string());
    }
    outcome.exit
}

/// What the stages of one run came to.
struct Outcome {
    /// One object for each stage, as `--json` lists them.
    entries: Vec<Value>,
    exit: u8,
}

/// Runs the stages in order and says what each did.
fn apply(
    stages: &Stages,
    args: &RunArgs,
    programs: &[(String, Located)],
    key: &str,
    console: &mut dyn Console,
    host: &RunHost<'_>,
) -> Outcome {
    let pipeline = args
        .pipeline
        .as_deref()
        .expect("stages were read from a Pipeline");
    let shown = quoted(args.shown_pipeline.as_deref().unwrap_or(pipeline));
    let mut entries = Vec::new();
    // The stages that did not finish: what reads them is not run.
    let mut unfinished: BTreeSet<&str> = BTreeSet::new();
    let mut pending: Vec<&str> = Vec::new();
    let (mut failed, mut busy, mut cancelled) = (false, false, false);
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
        let command = |verb: &str| {
            format!(
                "{CLI} {} {verb} --pipeline {shown} --stage {}",
                step.tool.key(),
                step.id
            )
        };
        let Some((_, program)) = programs.iter().find(|(id, _)| *id == step.id) else {
            pending.push(&step.id);
            entry.insert("status".to_owned(), json!("pending"));
            entry.insert("command".to_owned(), json!(command("plan")));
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
        let ran = execute(
            step,
            program,
            pipeline,
            &stage_key(key, &step.id),
            args,
            host,
        );
        let (code, answer) = match &ran {
            Ok(output) => (output.status.code(), answer(&output.stdout)),
            Err(error) => {
                console.err(&format!("{} could not be started: {error}", name(step)));
                (Some(i32::from(EXIT_NOT_STARTED)), Value::Null)
            }
        };
        copy(&answer, &mut entry);
        if code == Some(i32::from(EXIT_SUCCESS)) {
            if !args.json {
                console.out(&format!("{}: {}", name(step), summary(&answer)));
            }
            entry.entry("status").or_insert_with(|| json!("succeeded"));
            entries.push(Value::Object(entry));
            continue;
        }
        unfinished.insert(&step.id);
        let stopped =
            code == Some(i32::from(EXIT_RUN_CANCELLED)) || host.cancellation.is_cancelled();
        cancelled |= stopped;
        busy |= code == Some(i32::from(EXIT_RETRY_LATER));
        failed |= !stopped && code != Some(i32::from(EXIT_RETRY_LATER));
        entry.insert(
            "status".to_owned(),
            json!(if stopped { "cancelled" } else { "failed" }),
        );
        if let Some(code) = code {
            entry.insert("exit_code".to_owned(), json!(code));
        }
        entry.insert("command".to_owned(), json!(command("run")));
        let cause = answer["code"]
            .as_str()
            .or_else(|| answer["error_code"].as_str())
            .map(|code| format!(" ({code})"))
            .unwrap_or_default();
        let extraction = if stages.in_place {
            ""
        } else {
            " The extraction committed and is not undone."
        };
        console.err(&format!(
            "{} {}{cause}.{extraction} Run this stage again alone: {}",
            name(step),
            if stopped { "was cancelled" } else { "failed" },
            command("run")
        ));
        entries.push(Value::Object(entry));
    }
    if let Some(first) = pending.first()
        && !args.json
    {
        console.out(&format!(
            "Not run: enrich stage {} calls a model, which costs money. See the calls and the cost with `{CLI} enrich plan --pipeline {shown} --stage {first}`, then run with --with-enrich.",
            pending.join(", ")
        ));
    }
    let exit = if failed {
        EXIT_RUN_FAILED
    } else if cancelled {
        EXIT_RUN_CANCELLED
    } else if busy {
        EXIT_RETRY_LATER
    } else {
        EXIT_SUCCESS
    };
    Outcome { entries, exit }
}

/// `path` as it can be pasted into a shell command.
fn quoted(path: &Path) -> String {
    let text = path.display().to_string();
    let plain = text
        .chars()
        .all(|c| c.is_alphanumeric() || matches!(c, '.' | '_' | '-' | '/' | ':'));
    if plain {
        text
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
        "run_id",
        "reused",
        "idle",
        "error_code",
        "code",
        "provider_calls",
        "cache_hits",
        "cost_usd",
    ] {
        if let Some(value) = answer.get(field).filter(|value| !value.is_null()) {
            entry.insert(field.to_owned(), value.clone());
        }
    }
}

/// One line about a stage that ended with exit code 0.
fn summary(answer: &Value) -> String {
    let mut text = if answer["reused"] == true {
        "already done with this idempotency key.".to_owned()
    } else if answer["idle"] == true {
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
            Some(rows) => format!("{status}, {rows} row(s) written."),
            None => format!("{status}."),
        }
    };
    if let (Some(calls), Some(cost)) = (
        answer["provider_calls"].as_u64(),
        answer["cost_usd"].as_f64(),
    ) {
        text.push_str(&format!(" {calls} model call(s), ${cost:.6}."));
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
    let mut command = program.command();
    command
        .arg("run")
        .arg("--pipeline")
        .arg(pipeline)
        .arg("--stage")
        .arg(&step.id)
        .arg(format!("--idempotency-key={key}"))
        .arg("--json");
    if args.max_runs != 1 {
        command.arg("--max-runs").arg(args.max_runs.to_string());
    }
    command
        .args(args.resources.child_args(host.runs_sharing))
        .stdin(Stdio::null());
    let level = match step.tool {
        Tool::Transform => clyote_core::product::env::TRANSFORM_LOG_LEVEL,
        Tool::Enrich => clyote_core::product::env::ENRICH_LOG_LEVEL,
    };
    if std::env::var_os(level).is_none() {
        command.env(level, log::level().as_str());
    }
    match &host.pipeline_pin {
        Some(pin) => command.env(clyote_core::product::env::PIPELINE_CONFIG_SHA256, pin),
        None => command.env_remove(clyote_core::product::env::PIPELINE_CONFIG_SHA256),
    };
    clyote_core::serve_auth::remove_serve_variables(&mut command);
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

/// Runs `command` with its standard error on this process's, and passes a cancellation on to it.
fn wait(command: &mut Command, cancellation: &dyn CancellationPort) -> std::io::Result<Output> {
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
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
    Ok(Output {
        status,
        stdout: reader.join().unwrap_or_default(),
        stderr: Vec::new(),
    })
}

#[cfg(test)]
#[path = "../../tests/unit/commands/stages/tests.rs"]
mod tests;
