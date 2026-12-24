//! Sending what `notify` asks for. A command that runs a Pipeline collects what each step came to,
//! and once everything is printed posts one notice for each event to each target that asks for it.
//! Nothing here changes an exit code, an output or committed data: a notice that is not delivered
//! is one log line. The address is resolved just before it is used and is never printed.
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use clyote_core::ValidatedConfiguration;
use clyote_core::execution::{
    CancellationPort, ExecutionError, HttpMethod, HttpPort, HttpRequest, SecretPort,
};
use clyote_core::notify::{Event, Target};
use clyote_core::product;
use clyote_core::schema_drift::{self, DriftDiagnostic};
use serde_json::{Value, json};

use super::log;

const NOT_DELIVERED: &str = "CLY-NOTIFY-NOT-DELIVERED";
/// The version of the body.
const BODY_VERSION: u64 = 1;
const TRY_TIMEOUT: Duration = Duration::from_secs(5);
const TRIES: u32 = 2;
/// The receiver's answer is not read: its status is all that counts.
const MAX_REPLY_BYTES: usize = 65_536;
/// How far back the run history is read for the last run that was not cancelled.
pub(super) const HISTORY_RUNS: usize = 10;

thread_local! {
    /// The command this thread runs, when its Pipeline has `notify`. A service runs several
    /// Pipelines at once, each on a thread of its own.
    static WATCH: RefCell<Option<Watch>> = const { RefCell::new(None) };
}

struct Watch {
    pipeline: PathBuf,
    pipeline_id: String,
    targets: Vec<Target>,
    started: DateTime<Utc>,
    /// Whether the last run of the step that runs now had failed.
    failed_before: bool,
    facts: Facts,
}

/// What the steps of one command came to.
#[derive(Default)]
struct Facts {
    parts: Vec<Part>,
    /// Each changed field once: code, stream and field. Only the code leaves the process.
    changes: BTreeSet<(String, String, String)>,
    cancelled: bool,
}

/// One run of the extraction or of a stage.
struct Part {
    step: &'static str,
    stage: Option<String>,
    run_id: Option<String>,
    outcome: Outcome,
}

enum Outcome {
    Failed(Option<String>),
    /// `recovered`: it left a record, and the run recorded before it had failed.
    Succeeded {
        rows: u64,
        recovered: bool,
    },
}

/// The notice for a destination where no run can know that the one before it failed.
pub(super) fn unrecorded(document: &Value, loaded: &ValidatedConfiguration) -> Option<String> {
    let kind = &loaded.destination_type;
    (clyote_core::notify::targets(document)
        .iter()
        .any(|target| target.wants(Event::Recovery))
        && !clyote_core::destinations::has_control_store(
            &loaded.destination_type,
            &loaded.destination_bytes,
        ))
    .then(|| {
        format!(
            "recovery is not sent for the extraction: a {kind} destination keeps no run history."
        )
    })
}

/// What `validate`, `show pipeline` and `run --plan` say of `notify`: the events and the secret
/// reference of each target, then the notice.
pub(super) fn lines(document: &Value, loaded: Option<&ValidatedConfiguration>) -> Vec<String> {
    let mut lines = clyote_core::notify::lines(document);
    lines.extend(
        loaded
            .and_then(|loaded| unrecorded(document, loaded))
            .map(|notice| format!("Notice: {notice}")),
    );
    lines
}

/// Add `notify`, and `notify_notice` when there is one, to a JSON report.
pub(super) fn mark(report: &mut Value, document: &Value, loaded: Option<&ValidatedConfiguration>) {
    let Some(targets) = clyote_core::notify::described(document) else {
        return;
    };
    report["notify"] = targets;
    if let Some(notice) = loaded.and_then(|loaded| unrecorded(document, loaded)) {
        report["notify_notice"] = json!(notice);
    }
}

/// The targets of the Pipeline at `path`, with its id. None for a file that is not the pinned
/// one: nothing is taken from such a file, an address least of all.
fn targets_of(path: &Path, pin: Option<&str>) -> Option<(String, Vec<Target>)> {
    let document = clyote_core::read_document_value(path, "pipeline").ok()?;
    let document = clyote_core::settings::written_beside(path, document);
    let targets = clyote_core::notify::targets(&document);
    if targets.is_empty()
        || pin.is_some_and(|pin| {
            clyote_core::read_pipeline_transport(Some(path))
                .pipeline_sha256
                .is_none_or(|sha256| !sha256.eq_ignore_ascii_case(pin))
        })
    {
        return None;
    }
    let id = document.get("id").and_then(Value::as_str)?.to_owned();
    Some((id, targets))
}

/// Start watching a command that runs the Pipeline at `pipeline`.
pub(super) fn begin(pipeline: Option<&Path>, pin: Option<&str>) {
    let watch = pipeline.and_then(|path| {
        let (pipeline_id, targets) = targets_of(path, pin)?;
        Some(Watch {
            pipeline: path.to_path_buf(),
            pipeline_id,
            targets,
            started: Utc::now(),
            failed_before: false,
            facts: Facts::default(),
        })
    });
    WATCH.with(|current| *current.borrow_mut() = watch);
}

fn watched<T>(act: impl FnOnce(&mut Watch) -> T) -> Option<T> {
    WATCH.with(|current| current.borrow_mut().as_mut().map(act))
}

fn asks_for_recovery() -> bool {
    watched(|watch| {
        watch
            .targets
            .iter()
            .any(|target| target.wants(Event::Recovery))
    })
    .unwrap_or(false)
}

/// Whether the newest run of `runs` (newest first) that was not cancelled had failed.
pub(super) fn last_failed(runs: &[clyote_core::commit::RunSummary]) -> bool {
    runs.iter()
        .find(|run| run.state != "cancelled")
        .is_some_and(|run| run.state == "failed")
}

/// Before the extraction runs: read how its last run ended, and after a failure have an idle run
/// keep its record, or the history would still end in the failure the next time.
pub(super) fn before_extraction(
    loaded: &mut ValidatedConfiguration,
    cancellation: &dyn CancellationPort,
) {
    if !asks_for_recovery() {
        return;
    }
    let failed = extraction_failed(loaded, cancellation).unwrap_or_else(|()| {
        history_unavailable();
        false
    });
    if failed {
        loaded.plan.set_keep_idle_record();
    }
    watched(|watch| watch.failed_before = failed);
}

/// `Ok(false)` also for a destination that keeps no run history, and before its first run.
fn extraction_failed(
    loaded: &ValidatedConfiguration,
    cancellation: &dyn CancellationPort,
) -> Result<bool, ()> {
    if !clyote_core::destinations::has_control_store(
        &loaded.destination_type,
        &loaded.destination_bytes,
    ) {
        return Ok(false);
    }
    let mut secrets = clyote_runtime::composition::LazySecrets::default();
    let request = clyote_core::destinations::ControlRequest {
        loaded,
        secrets: &mut secrets,
        configured_bucket: std::env::var(clyote_core::product::env::CONTROL_BUCKET).ok(),
        access: clyote_core::destinations::ControlAccess::ReadOnly,
    };
    let Some(mut control) = clyote_core::destinations::open_control(request).map_err(|_| ())?
    else {
        return Ok(false);
    };
    let mut history =
        clyote_core::commit::HistoryReadContext::new(Duration::from_secs(30), Some(cancellation));
    let list = clyote_core::commit::list_recent_runs(
        &mut control,
        &loaded.pipeline_id,
        HISTORY_RUNS,
        Duration::from_secs(10),
        &mut history,
    )
    .map_err(|_| ())?;
    Ok(list.is_some_and(|list| last_failed(&list.runs)))
}

/// Before a stage runs: read how its last run ended.
pub(super) fn before_stage(
    pipeline: &Path,
    step: &clyote_core::transform::Step,
    cancellation: &dyn CancellationPort,
) {
    if !asks_for_recovery() {
        return;
    }
    let failed =
        super::status::stage_last_failed(pipeline, step, cancellation).unwrap_or_else(|_| {
            history_unavailable();
            false
        });
    watched(|watch| watch.failed_before = failed);
}

fn history_unavailable() {
    watched(|watch| {
        not_delivered(
            &watch.pipeline_id,
            None,
            Event::Recovery.name(),
            "history_unavailable",
        );
    });
}

/// How one run of the extraction ended. A stored outcome returned for the same key was told of
/// by the run that made it, and a run another run holds back is not a failure.
pub(super) fn extraction(
    run_id: &str,
    state: &str,
    code: Option<&str>,
    reused: bool,
    rows: u64,
    idle: bool,
) {
    watched(|watch| {
        record_extraction(
            &mut watch.facts,
            watch.failed_before,
            (run_id, state, code),
            reused,
            rows,
            idle,
        );
    });
}

/// `state` is the lifecycle state of the run: one that found nothing new ends `idle`, which is no
/// failure.
fn record_extraction(
    facts: &mut Facts,
    failed_before: bool,
    (run_id, state, code): (&str, &str, Option<&str>),
    reused: bool,
    rows: u64,
    idle: bool,
) {
    if reused || code == Some("pipeline_active") {
        return;
    }
    let outcome = if state == "cancelled" {
        facts.cancelled = true;
        return;
    } else if clyote_runtime::result::is_failure_state(state) {
        Outcome::Failed(code.map(str::to_owned))
    } else {
        Outcome::Succeeded {
            rows,
            recovered: !idle && failed_before,
        }
    };
    facts.parts.push(Part {
        step: "extract",
        stage: None,
        run_id: Some(run_id.to_owned()),
        outcome,
    });
}

/// How one stage ended: the status `--json` lists it with, and what its tool answered.
pub(super) fn stage(tool: &'static str, id: &str, status: &str, answer: &Value) {
    watched(|watch| {
        record_stage(
            &mut watch.facts,
            watch.failed_before,
            tool,
            id,
            status,
            answer,
        )
    });
}

fn record_stage(
    facts: &mut Facts,
    failed_before: bool,
    tool: &'static str,
    id: &str,
    status: &str,
    answer: &Value,
) {
    for list in ["schema_changes", "schema_undeclared"] {
        for change in answer[list].as_array().into_iter().flatten() {
            let text = |key: &str| change[key].as_str().unwrap_or_default();
            note_change(facts, text("code"), text("stream"), text("field"));
        }
    }
    if answer["reused"] == true {
        return;
    }
    let outcome = match status {
        "failed" => Outcome::Failed(
            answer["code"]
                .as_str()
                .or_else(|| answer["error_code"].as_str())
                .or(Some("CLY-RUN-STAGE-FAILED"))
                .map(str::to_owned),
        ),
        "succeeded" => Outcome::Succeeded {
            rows: answer["outputs"]
                .as_array()
                .map_or(0, |outputs| super::status::records_of(outputs)),
            recovered: failed_before && answer["idle"] != true,
        },
        "cancelled" => {
            facts.cancelled = true;
            return;
        }
        _ => return,
    };
    facts.parts.push(Part {
        step: tool,
        stage: Some(id.to_owned()),
        run_id: answer["run_id"].as_str().map(str::to_owned),
        outcome,
    });
}

/// A stage that a service runs as an entry of its own: `run` gives the answer of `POST /run`.
pub(super) fn hosted_stage(
    pipeline: &Path,
    stage: Option<&str>,
    pin: Option<&str>,
    cancellation: &dyn CancellationPort,
    run: impl FnOnce() -> (u16, Vec<u8>),
) -> (u16, Vec<u8>) {
    begin(Some(pipeline), pin);
    let step = watched(|_| ()).and(stage).and_then(|stage| {
        let document = clyote_core::read_document_value(pipeline, "pipeline").ok()?;
        let steps = clyote_core::transform::run_order(&document).ok()?;
        steps.into_iter().find(|step| step.id == stage)
    });
    if let Some(step) = &step {
        before_stage(pipeline, step, cancellation);
    }
    let answer = run();
    if let Some(step) = step {
        let body: Value = serde_json::from_slice(&answer.1).unwrap_or_default();
        stage_answered(step.tool.key(), &step.id, answer.0, &body);
    }
    finish(cancellation.is_cancelled());
    answer
}

fn stage_answered(tool: &'static str, id: &str, http_status: u16, body: &Value) {
    let status = match http_status {
        200 => "succeeded",
        _ if body["code"] == "pipeline_active" => "busy",
        _ if body["status"] == "cancelled" => "cancelled",
        _ => "failed",
    };
    stage(tool, id, status, body);
}

/// The command could not start its run. A file that does not load as a Pipeline, a wrong option
/// or a pin that does not match is the caller's to see; anything else is a run that failed.
pub(super) fn not_started(code: &str) {
    watched(|watch| {
        if matches!(
            code,
            "deadline_invalid"
                | "CLY-RUN-IDEMPOTENCY-KEY-INVALID"
                | "CLY-RUN-MAX-RUNS-INVALID"
                | "CLY-RUN-PIPELINE-CONFIG-MISMATCH"
        ) || (code == "configuration_invalid"
            && super::load_selected_pipeline(Some(&watch.pipeline)).is_err())
        {
            return;
        }
        watch.facts.parts.push(Part {
            step: "extract",
            stage: None,
            run_id: None,
            outcome: Outcome::Failed(Some(code.to_owned())),
        });
    });
}

/// The schema changes a run raised: accepted, reported or refused.
pub(super) fn schema_changes(changes: &[DriftDiagnostic]) {
    watched(|watch| {
        for change in changes {
            note_change(
                &mut watch.facts,
                &change.code,
                &change.stream,
                &change.field,
            );
        }
    });
}

fn note_change(facts: &mut Facts, code: &str, stream: &str, field: &str) {
    let change = [
        schema_drift::CODE_ADDITIVE,
        schema_drift::CODE_REMOVAL,
        schema_drift::CODE_WIDENING,
        schema_drift::CODE_BREAKING,
        schema_drift::CODE_UNDECLARED,
    ];
    if change.contains(&code) {
        facts
            .changes
            .insert((code.to_owned(), stream.to_owned(), field.to_owned()));
    }
}

/// The command ended, and printed what it had to: send what it came to. A command an operator
/// stopped sends nothing.
pub(super) fn finish(cancelled: bool) {
    let Some(watch) = WATCH.with(|current| current.borrow_mut().take()) else {
        return;
    };
    if cancelled || watch.facts.cancelled {
        return;
    }
    for (event, part) in events(&watch.facts) {
        let wanting: Vec<&Target> = watch
            .targets
            .iter()
            .filter(|target| target.wants(event))
            .collect();
        if wanting.is_empty() {
            continue;
        }
        let notice = notice(
            event,
            &watch.pipeline_id,
            &watch.facts,
            part,
            watch.started,
            Utc::now(),
        );
        for target in wanting {
            if let Err(reason) = deliver(&watch.pipeline, &target.url, &notice) {
                not_delivered(
                    &watch.pipeline_id,
                    part.and_then(|part| part.run_id.as_deref()),
                    event.name(),
                    reason,
                );
            }
        }
    }
}

/// The events of a command, each once, with the step it is about.
fn events(facts: &Facts) -> Vec<(Event, Option<&Part>)> {
    let mut events = Vec::new();
    let failed = facts
        .parts
        .iter()
        .find(|part| matches!(part.outcome, Outcome::Failed(_)));
    let recovered = facts.parts.iter().find(|part| {
        matches!(
            part.outcome,
            Outcome::Succeeded {
                recovered: true,
                ..
            }
        )
    });
    match (failed, recovered) {
        (Some(part), _) => events.push((Event::Failure, Some(part))),
        (None, Some(part)) => events.push((Event::Recovery, Some(part))),
        (None, None) => {}
    }
    if !facts.changes.is_empty() {
        events.push((Event::SchemaChange, failed.or_else(|| facts.parts.last())));
    }
    events
}

/// The body of a notice. Its keys are fixed. It holds names the Pipeline gives, codes, the public
/// action of a code, counts and times: no row, field, value, address or error text.
fn notice(
    event: Event,
    pipeline: &str,
    facts: &Facts,
    part: Option<&Part>,
    started: DateTime<Utc>,
    finished: DateTime<Utc>,
) -> Value {
    let rows: u64 = facts
        .parts
        .iter()
        .map(|part| match part.outcome {
            Outcome::Succeeded { rows, .. } => rows,
            Outcome::Failed(_) => 0,
        })
        .sum();
    let stages_failed = facts
        .parts
        .iter()
        .filter(|part| part.stage.is_some() && matches!(part.outcome, Outcome::Failed(_)))
        .count();
    // A refused change is the one to act on, so its code is named first.
    let change = facts
        .changes
        .iter()
        .map(|(code, ..)| code.as_str())
        .max_by_key(|code| {
            [schema_drift::CODE_BREAKING, schema_drift::CODE_REMOVAL].contains(code)
        });
    let code = match (event, part.map(|part| &part.outcome)) {
        (Event::SchemaChange, _) => change,
        (Event::Failure, Some(Outcome::Failed(code))) => code.as_deref(),
        _ => None,
    }
    .filter(|code| plain(code));
    let action = code.and_then(clyote_core::diagnostic_registry::hint);
    let step = part.map(|part| part.step);
    let stage = part.and_then(|part| part.stage.as_deref());
    let run_id = part.and_then(|part| part.run_id.as_deref());
    let at = match (step, stage) {
        (Some(step), Some(stage)) => format!(" at stage {stage} ({step})"),
        (Some(step), None) => format!(" at {step}"),
        (None, _) => String::new(),
    };
    let with = code.map_or_else(String::new, |code| format!(" with {code}"));
    let what = match event {
        Event::Failure => format!("failed{at}{with}"),
        Event::Recovery => format!("succeeded again after a failure{at}"),
        Event::SchemaChange => {
            format!("met a schema change{at}: {}", code.unwrap_or("see the run"))
        }
    };
    let mut text = format!("{}: pipeline {pipeline} {what}.", product::DISPLAY_NAME);
    if let Some(run_id) = run_id {
        text.push_str(&format!(" Run {run_id}."));
    }
    if let Some(action) = action {
        text.push_str(&format!(" What to do: {action}"));
    }
    let outcome = part.map(|part| match part.outcome {
        Outcome::Failed(_) => "failed",
        Outcome::Succeeded { .. } => "succeeded",
    });
    body(
        event.name(),
        false,
        &text,
        pipeline,
        json!({"run_id": run_id, "step": step, "stage": stage, "outcome": outcome,
            "code": code, "action": action}),
        json!({"rows": rows, "stages_failed": stages_failed,
            "schema_changes": facts.changes.len()}),
        (started, finished),
    )
}

/// The marked notice of `check --notify`.
fn test_body(pipeline: &str, now: DateTime<Utc>) -> Value {
    body(
        "test",
        true,
        &format!(
            "{}: test notice for pipeline {pipeline}. No run happened.",
            product::DISPLAY_NAME
        ),
        pipeline,
        json!({"run_id": null, "step": null, "stage": null, "outcome": null,
            "code": null, "action": null}),
        json!({"rows": 0, "stages_failed": 0, "schema_changes": 0}),
        (now, now),
    )
}

fn body(
    event: &str,
    test: bool,
    text: &str,
    pipeline: &str,
    mut about: Value,
    counts: Value,
    (started, finished): (DateTime<Utc>, DateTime<Utc>),
) -> Value {
    let at = |time: DateTime<Utc>| time.to_rfc3339_opts(SecondsFormat::Secs, true);
    about["version"] = json!(BODY_VERSION);
    about["event"] = json!(event);
    about["test"] = json!(test);
    about["text"] = json!(text);
    about["pipeline"] = json!(pipeline);
    about["counts"] = counts;
    about["started_at"] = json!(at(started));
    about["finished_at"] = json!(at(finished));
    about
}

/// Whether `code` is written as a code is, and not as a message.
fn plain(code: &str) -> bool {
    (1..=80).contains(&code.len())
        && code
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

/// Send one marked test to every target of the Pipeline at `path`. `Err` holds the reason of the
/// first one that did not accept it.
pub(super) fn test(path: &Path) -> Result<(), &'static str> {
    let (pipeline, targets) = targets_of(path, None).ok_or("no_target")?;
    let body = test_body(&pipeline, Utc::now());
    let mut first = Ok(());
    for target in targets {
        if let Err(reason) = deliver(path, &target.url, &body) {
            not_delivered(&pipeline, None, "test", reason);
            first = first.and(Err(reason));
        }
    }
    first
}

/// Resolve `reference` and post `body` under the network rules of the Pipeline's source, over
/// https alone. The error is a closed word that holds nothing of the address.
fn deliver(pipeline: &Path, reference: &str, body: &Value) -> Result<(), &'static str> {
    let secret = clyote_runtime::composition::LazySecrets::default()
        .access(reference, TRY_TIMEOUT)
        .map_err(|_| "secret_unavailable")?;
    let address = secret.value.trim();
    clyote_core::execution::safe_https_url(address).map_err(|_| "url_not_https")?;
    let mut settings = clyote_core::read_pipeline_transport(Some(pipeline));
    settings.insecure_http_hosts = Default::default();
    let mut client = super::source_client(settings).map_err(|_| "network_settings_invalid")?;
    post(&mut client, address, body, TRY_TIMEOUT)
}

/// POST `body`, and once more when the receiver gave no answer or asked for another try.
fn post(
    client: &mut impl HttpPort,
    address: &str,
    body: &Value,
    timeout: Duration,
) -> Result<(), &'static str> {
    let request = HttpRequest {
        url: address.to_owned(),
        method: HttpMethod::Post,
        headers: [
            ("Accept-Encoding", "identity"),
            ("Content-Type", "application/json"),
        ]
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.to_owned()))
        .collect(),
        body: Some(body.to_string().into_bytes()),
        json_rpc_id: None,
        transport: Default::default(),
    };
    let mut reason = "no_answer";
    for _ in 0..TRIES {
        let status = match client.send_streaming(&request, MAX_REPLY_BYTES, timeout) {
            Ok(response) => response.status,
            Err(ExecutionError::HttpResponseBudget { status }) => status,
            Err(ExecutionError::Http | ExecutionError::Budget) => {
                reason = "no_answer";
                continue;
            }
            // Only a success answers with a body encoding the client refuses.
            Err(ExecutionError::Response) => return Ok(()),
            Err(ExecutionError::HttpCertificate) => return Err("certificate_refused"),
            Err(_) => return Err("address_refused"),
        };
        match status {
            200..=299 => return Ok(()),
            300..=399 => return Err("redirect_refused"),
            429 | 500..=599 => reason = "server_error",
            _ => return Err("status_refused"),
        }
    }
    Err(reason)
}

fn not_delivered(pipeline: &str, run_id: Option<&str>, operation: &str, reason: &str) {
    let mut event = json!({
        "severity": "WARNING",
        "message": product::event::NOTIFY_NOT_DELIVERED,
        "pipeline_id": pipeline,
        "operation": operation,
        "code": NOT_DELIVERED,
        "reason": reason,
    });
    if let Some(run_id) = run_id {
        event["run_id"] = json!(run_id);
    }
    if let Some(remedy) = clyote_core::diagnostic_registry::hint(NOT_DELIVERED) {
        event["remedy"] = json!(remedy);
    }
    log::emit(&event);
}

#[cfg(all(test, feature = "http"))]
#[path = "../../tests/unit/commands/notify_tests.rs"]
mod tests;
