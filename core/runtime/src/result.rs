//! Structured run lifecycle/resource log events, console output, JSON run results, and error
//! formatting shared by `clyote run` and `clyote-transform run`.
use clyote_core::commit::{HistoryReadDiagnostic, RunFailure, RunManifest, TerminalStatus};
use clyote_core::dedup::ByObjectReport;
use clyote_core::destinations::RunOutputs;
use clyote_core::digest::sha256_hex;
use clyote_core::execution::{
    ExecutionError, ExecutionFailure, InstanceLimits, PARTITION_STATE_EVICTION_WARNING,
    ResourceLimits, SourceHttpDiagnostic,
};
use clyote_core::sources::failure::StepFailure;
use clyote_core::{ValidatedConfiguration, ValidationFailure};
use serde_json::Value;
use std::cell::RefCell;
use std::io::{IsTerminal, Write as _};

use crate::{log, resources, view};

/// Where command output and error messages are written. The process writes to stdout and stderr;
/// tests capture both in [`Collect`].
pub trait Console {
    /// One line on standard output.
    fn out(&mut self, line: &str);
    /// One line on standard error.
    fn err(&mut self, line: &str);
    /// Text on standard error that carries its own line breaks.
    fn err_raw(&mut self, text: &str);
}

/// The process's standard output and standard error.
pub struct Process;

impl Console for Process {
    fn out(&mut self, line: &str) {
        print_line(line);
    }

    fn err(&mut self, line: &str) {
        eprintln!("{line}");
    }

    fn err_raw(&mut self, text: &str) {
        eprint!("{text}");
    }
}

/// Writes one line to standard output as `println!` does, except that a reader that closed the pipe
/// (`| head`) is not a failure: the line is dropped, and the command ends with the exit code of what
/// it did. Any other failure to write panics, as with `println!`.
pub fn print_line(line: &str) {
    if let Err(error) = write_line(&mut std::io::stdout().lock(), line) {
        panic!("failed printing to stdout: {error}");
    }
}

/// `println!` for what a person reads or pipes: a closed pipe is not a failure ([`print_line`]).
#[macro_export]
macro_rules! outln {
    ($($arg:tt)*) => {
        $crate::result::print_line(&format!($($arg)*))
    };
}

/// [`print_line`] for a text that carries its own line breaks: nothing is added to it.
pub fn print_text(text: &str) {
    let mut out = std::io::stdout().lock();
    if let Err(error) = write!(out, "{text}")
        && !reader_closed(&error)
    {
        panic!("failed printing to stdout: {error}");
    }
}

/// `print!` for what a person reads or pipes: a closed pipe is not a failure ([`print_text`]).
#[macro_export]
macro_rules! out {
    ($($arg:tt)*) => {
        $crate::result::print_text(&format!($($arg)*))
    };
}

/// Whether `error` says that the reader of standard output closed it: it asked for no more.
#[must_use]
pub fn reader_closed(error: &std::io::Error) -> bool {
    error.kind() == std::io::ErrorKind::BrokenPipe
}

fn write_line(out: &mut impl std::io::Write, line: &str) -> std::io::Result<()> {
    match writeln!(out, "{line}") {
        Err(error) if reader_closed(&error) => Ok(()),
        written => written,
    }
}

/// An in-memory console that records stdout and stderr for tests.
#[derive(Default)]
pub struct Collect {
    pub stdout: String,
    pub stderr: String,
}

impl Console for Collect {
    fn out(&mut self, line: &str) {
        self.stdout.push_str(line);
        self.stdout.push('\n');
    }

    fn err(&mut self, line: &str) {
        self.stderr.push_str(line);
        self.stderr.push('\n');
    }

    fn err_raw(&mut self, text: &str) {
        self.stderr.push_str(text);
    }
}

/// Payload fields for emitting one `clyote_run_lifecycle` log event per selected stream.
pub struct RunLogEvent<'a> {
    pub run_id: &'a str,
    pub invocation_id: &'a str,
    pub committed_attempt_id: Option<&'a str>,
    pub phase: &'static str,
    pub state: &'static str,
    pub error_code: Option<&'a str>,
    pub http_error: Option<&'a SourceHttpDiagnostic>,
    pub execution_failure: Option<&'a ExecutionFailure>,
    pub step_failure: Option<&'a clyote_core::sources::failure::StepFailure>,
    pub history_error: Option<&'a HistoryReadDiagnostic>,
    pub execution_reference: Option<&'a str>,
    /// What an idle run published for earlier runs (see [`idle_published`]).
    pub published: Option<Value>,
}

/// The attempt a run's terminal lifecycle event names: the one that committed. An idle run and a
/// failure that stored nothing name none.
pub fn committed_attempt(result: &Result<(RunManifest, bool), RunFailure>) -> Option<&str> {
    match result {
        Ok((manifest, _)) if manifest.idle.is_none() => Some(manifest.attempt_id.as_str()),
        _ => None,
    }
}

/// What an idle run published that earlier runs had left pending: `iceberg_snapshots` and `events`,
/// counts only. `None` for a committed run and for an idle run that published nothing.
pub fn idle_published(manifest: &RunManifest) -> Option<Value> {
    manifest
        .idle
        .as_ref()
        .filter(|idle| idle.table_snapshots > 0 || idle.events_published > 0)
        .map(|idle| {
            serde_json::json!({
                "iceberg_snapshots": idle.table_snapshots,
                "events": idle.events_published,
            })
        })
}

/// The tables the run that just ended merged one committed file at a time, each also written as its
/// `clyote_run_merged_by_file` event: the stream's name and the counts of rows and files. Only a run
/// that committed says so: empty for a stored outcome and for a run that failed.
pub fn take_merged_by_file(
    run_id: &str,
    pipeline_id: &str,
    result: &Result<(RunManifest, bool), RunFailure>,
) -> Vec<ByObjectReport> {
    let merged = clyote_core::dedup::take_by_object();
    if !matches!(result, Ok((manifest, false)) if manifest.status == TerminalStatus::Succeeded) {
        return Vec::new();
    }
    for table in &merged {
        log::emit(&serde_json::json!({
            "severity": "INFO",
            "message": clyote_core::product::event::RUN_MERGED_BY_FILE,
            "run_id": run_id,
            "pipeline_id": pipeline_id,
            "stream": table.stream,
            "rows_read": table.rows_read,
            "files_read": table.files_read,
            "files_replaced": table.files_replaced,
            "files_kept": table.files_kept,
            "files_written": table.files_written,
        }));
    }
    merged
}

/// Adds `merged_by_file`, what the run read and wrote of each table merged one file at a time.
pub fn mark_merged_by_file(value: &mut Value, merged: &[ByObjectReport]) {
    if !merged.is_empty() {
        value["merged_by_file"] = serde_json::json!(merged);
    }
}

/// Emits one `clyote_run_lifecycle` structured log event per selected stream key.
pub fn emit_run_log_events(loaded: &ValidatedConfiguration, event: RunLogEvent<'_>) {
    let raw_names = loaded.raw_names();
    let raw_path = loaded.raw_path();
    let discovered = loaded.plan.discover_streams_by_index();
    for descriptor in loaded.plan.selected_stream_descriptors() {
        let stream = &descriptor.stream_key;
        let mut value = run_lifecycle_event(
            &loaded.pipeline_id,
            &loaded.report.source_sha256,
            &sha256_hex(stream.as_bytes()),
            event.run_id,
            event.invocation_id,
            event.committed_attempt_id,
            event.phase,
            event.state,
            event.error_code,
            event.execution_reference,
            event.http_error,
            event.execution_failure,
            event.step_failure,
        );
        value["pipeline_id"] = serde_json::json!(loaded.pipeline_id);
        value["stream_index"] = serde_json::json!(descriptor.source_index);
        if let Some(stream_desc) = discovered.get(&descriptor.source_index) {
            value["stream"] = serde_json::json!(stream_desc.name);
        }
        value["raw_path"] = serde_json::json!(raw_path);
        value["raw_name"] = serde_json::json!(raw_names.get(stream));
        if let Some(diagnostic) = event.history_error {
            value["history_error"] = serde_json::json!(diagnostic);
        }
        if let Some(published) = &event.published {
            value["published"] = published.clone();
        }
        // What the kernel counted for this process, to read beside the run's heap estimates.
        if event.phase == "run"
            && let Some(kib) = resources::peak_rss_kib()
        {
            value["process_peak_rss_kib"] = serde_json::json!(kib);
        }
        log::emit(&value);
    }
}

/// Whether a lifecycle `state` is a failure the event describes with its closed `component`,
/// `step` and `diagnostic`: `failed`, and `unknown`, where the commit pointer write may or may not
/// have applied. A cancellation is not an error and carries no object.
pub fn is_failure_state(state: &str) -> bool {
    matches!(state, "failed" | "unknown")
}

/// The severity of a lifecycle `state`: ERROR for `failed`, `cancelled` and `unknown` (an operator
/// must look at an `unknown` outcome: re-run with the same idempotency key to converge), INFO for
/// every other state (`succeeded`, `reused`, `idle`).
fn state_severity(state: &str) -> &'static str {
    if is_failure_state(state) || state == "cancelled" {
        "ERROR"
    } else {
        "INFO"
    }
}

/// Builds a `clyote_run_lifecycle` JSON log event.
#[allow(clippy::too_many_arguments)]
pub fn run_lifecycle_event(
    pipeline_id: &str,
    source_sha256: &str,
    stream_sha256: &str,
    run_id: &str,
    invocation_id: &str,
    committed_attempt_id: Option<&str>,
    phase: &str,
    state: &str,
    error_code: Option<&str>,
    execution_reference: Option<&str>,
    http_error: Option<&SourceHttpDiagnostic>,
    execution_failure: Option<&ExecutionFailure>,
    step_failure: Option<&clyote_core::sources::failure::StepFailure>,
) -> Value {
    let mut event = serde_json::json!({
        "severity": state_severity(state),
        "message": "clyote_run_lifecycle",
        "run_id": run_id,
        "invocation_id": invocation_id,
        "attempt_id": committed_attempt_id,
        "pipeline_id": pipeline_id,
        "source_sha256": source_sha256,
        "stream_sha256": stream_sha256,
        "phase": phase,
        "state": state,
        "error_code": error_code,
        "execution_reference": execution_reference,
    });
    if let Some(diagnostic) = http_error {
        event["http_error"] = serde_json::json!(diagnostic);
    }
    if let Some(failure) = execution_failure {
        event["execution_failure"] = serde_json::json!(failure);
    }
    // A failure, and an `unknown` outcome, names its class for monitors, plus the closed component,
    // step, and diagnostic code where it stopped (no record, URL, or provider text). A cancellation
    // is not an error and carries no object.
    if is_failure_state(state) {
        let kind = http_error.map_or("other", SourceHttpDiagnostic::kind);
        let class = clyote_core::execution::retry_class(http_error, error_code);
        event["error"] = serde_json::json!({
            "kind": kind,
            "retryable": clyote_core::execution::is_retryable(class),
            "retry_class": class,
        });
        let fallback;
        let failure = match step_failure {
            Some(failure) => failure,
            None => {
                fallback = clyote_core::sources::failure::unrecorded(error_code);
                &fallback
            }
        };
        event["component"] = serde_json::json!(failure.component);
        event["step"] = serde_json::json!(failure.step);
        event["diagnostic"] = serde_json::json!(failure.code);
        add_landing_fault(&mut event, failure);
        add_record_location(&mut event, failure);
    }
    event
}

/// Adds what a raw-file landing refusal noted to a failed run's event: its closed `reason`, and the
/// `file_key` of its object when the key is short printable ASCII (see
/// [`clyote_core::sources::failure::is_forwardable_file_key`]), the `storage_class` of the store's
/// answer when the sink could tell, and `worker_errors`, how many file workers of the page ended in
/// an error. Nothing is added for any other
/// failure. No provider text, URL or header is ever held in either.
fn add_landing_fault(event: &mut Value, failure: &clyote_core::sources::failure::StepFailure) {
    use clyote_core::sources::failure::{is_forwardable_file_key, is_safe_token};
    if let Some(reason) = failure.reason.filter(|reason| is_safe_token(reason)) {
        event["reason"] = serde_json::json!(reason);
    }
    if let Some(key) = failure
        .file_key
        .as_deref()
        .filter(|key| is_forwardable_file_key(key))
    {
        event["file_key"] = serde_json::json!(key);
    }
    if let Some(class) = failure.storage_class.filter(|class| is_safe_token(class)) {
        event["storage_class"] = serde_json::json!(class);
    }
    if failure.worker_errors > 0 {
        event["worker_errors"] = serde_json::json!(failure.worker_errors);
    }
}

/// Adds where the mapper refused a record to a failed run's event: the `stream` by name, the
/// `field` as a JSON pointer (left out when the whole record is refused), and the zero-based
/// `record_ordinal` in its stream. Nothing is added for any other failure, and never a value.
fn add_record_location(event: &mut Value, failure: &clyote_core::sources::failure::StepFailure) {
    let Some(record) = &failure.record else {
        return;
    };
    event["stream"] = serde_json::json!(record.stream);
    if !record.field.is_empty() {
        event["field"] = serde_json::json!(record.field);
    }
    event["record_ordinal"] = serde_json::json!(record.ordinal);
}

/// Payload fields for emitting one `clyote_run_terminal` log event per run.
pub struct RunTerminalEvent<'a> {
    pub run_id: &'a str,
    pub invocation_id: &'a str,
    pub committed_attempt_id: Option<&'a str>,
    pub state: &'static str,
    pub reused: bool,
    pub idle: bool,
    pub streams_selected: usize,
    pub records: u64,
    pub output_objects: usize,
    pub duration_ms: u64,
    pub error_code: Option<&'a str>,
    pub http_error: Option<&'a SourceHttpDiagnostic>,
    pub execution_failure: Option<&'a ExecutionFailure>,
    pub step_failure: Option<&'a clyote_core::sources::failure::StepFailure>,
    pub history_error: Option<&'a HistoryReadDiagnostic>,
    pub execution_reference: Option<&'a str>,
    pub published: Option<Value>,
}

/// Classifies a run failure into a closed, secret-safe `transport_kind` token.
pub fn classify_transport_kind(
    error_code: Option<&str>,
    http_error: Option<&SourceHttpDiagnostic>,
    step_failure: Option<&clyote_core::sources::failure::StepFailure>,
) -> &'static str {
    if let Some(diagnostic) = http_error {
        return diagnostic.kind();
    }
    if matches!(error_code, Some("cancelled")) {
        return "cancelled";
    }
    if let Some(failure) = step_failure {
        return match failure.component {
            "http" => "transport",
            "storage" | "control" => "storage",
            "sink" | "destination" => "sink",
            "budget" | "memory" => "budget",
            "configuration" | "validation" => "configuration",
            _ => "other",
        };
    }
    match error_code {
        Some("budget_exceeded" | "deadline_exceeded") => "budget",
        Some("configuration_invalid") => "configuration",
        Some("storage_failed" | "commit_concurrent_modification") => "storage",
        _ => "other",
    }
}

/// Builds a single run-level `clyote_run_terminal` JSON log event.
pub fn run_terminal_event(
    pipeline_id: &str,
    source_sha256: &str,
    event: &RunTerminalEvent<'_>,
) -> Value {
    let mut payload = serde_json::json!({
        "severity": state_severity(event.state),
        "message": "clyote_run_terminal",
        "run_id": event.run_id,
        "invocation_id": event.invocation_id,
        "attempt_id": event.committed_attempt_id,
        "pipeline_id": pipeline_id,
        "source_sha256": source_sha256,
        "state": event.state,
        "reused": event.reused,
        "idle": event.idle,
        "streams_selected": event.streams_selected,
        "records": event.records,
        "output_objects": event.output_objects,
        "duration_ms": event.duration_ms,
        "error_code": event.error_code,
        "execution_reference": event.execution_reference,
    });
    if let Some(diagnostic) = event.http_error {
        payload["http_error"] = serde_json::json!(diagnostic);
    }
    if let Some(failure) = event.execution_failure {
        payload["execution_failure"] = serde_json::json!(failure);
    }
    if let Some(diagnostic) = event.history_error {
        payload["history_error"] = serde_json::json!(diagnostic);
    }
    if let Some(published) = &event.published {
        payload["published"] = published.clone();
    }
    if let Some(kib) = resources::peak_rss_kib() {
        payload["process_peak_rss_kib"] = serde_json::json!(kib);
    }
    if is_failure_state(event.state) {
        let kind = event.http_error.map_or("other", SourceHttpDiagnostic::kind);
        let class = clyote_core::execution::retry_class(event.http_error, event.error_code);
        payload["error"] = serde_json::json!({
            "kind": kind,
            "retryable": clyote_core::execution::is_retryable(class),
            "retry_class": class,
        });
        let fallback;
        let failure = match event.step_failure {
            Some(failure) => failure,
            None => {
                fallback = clyote_core::sources::failure::unrecorded(event.error_code);
                &fallback
            }
        };
        payload["component"] = serde_json::json!(failure.component);
        payload["step"] = serde_json::json!(failure.step);
        payload["diagnostic"] = serde_json::json!(failure.code);
        add_landing_fault(&mut payload, failure);
        add_record_location(&mut payload, failure);
        payload["transport_kind"] = serde_json::json!(classify_transport_kind(
            event.error_code,
            event.http_error,
            Some(failure),
        ));
    }
    payload
}

/// Emits exactly one `clyote_run_terminal` structured log event for the run.
pub fn emit_run_terminal_event(loaded: &ValidatedConfiguration, event: RunTerminalEvent<'_>) {
    let payload = run_terminal_event(&loaded.pipeline_id, &loaded.report.source_sha256, &event);
    log::emit(&payload);
}

/// The DEBUG event that names the memory envelope a run runs under, in bytes: the instance's
/// memory when a limit is known, and the run's limits. Estimates of retained heap, not process
/// memory.
pub fn run_resources_event(
    run_id: &str,
    instance: Option<InstanceLimits>,
    limits: ResourceLimits,
) -> Value {
    serde_json::json!({
        "severity": "DEBUG",
        "message": "clyote_run_resources",
        "run_id": run_id,
        "instance_memory_bytes": instance.map(|instance| instance.memory_bytes),
        "run_memory_bytes": limits.memory_bytes,
        "batch_bytes": limits.batch_bytes,
        "record_bytes": limits.record_bytes,
        "parent_cache_bytes": limits.parent_cache_bytes,
    })
}

/// What the runtime of the manifest's destination prints, and adds to `--json`. A destination
/// without a runtime in this build prints and adds nothing.
pub fn describe_outputs(manifest: &RunManifest) -> RunOutputs {
    match clyote_core::destinations::runtime(&manifest.configuration.destination_type) {
        Some(runtime) => runtime.describe_outputs(manifest),
        None => RunOutputs {
            lines: Vec::new(),
            json: Vec::new(),
        },
    }
}

/// The manifest URI of the manifest's destination, `null` when its runtime keeps none. Uses
/// `fallback` if no runtime is registered in the process.
pub fn manifest_uri_of_with(
    manifest: &RunManifest,
    fallback: impl FnOnce(&RunManifest) -> Option<String>,
) -> Value {
    // An idle run stores no manifest.
    if manifest.idle.is_some() {
        return Value::Null;
    }
    clyote_core::destinations::runtime(&manifest.configuration.destination_type)
        .and_then(|runtime| {
            runtime.manifest_uri(
                &manifest.configuration.destination_bucket,
                &manifest.pipeline_id,
                &manifest.run_id,
            )
        })
        .or_else(|| fallback(manifest))
        .map_or(Value::Null, Value::String)
}

/// Formats the `--json` result value of a completed run, using `manifest_uri_fallback` when the
/// binary registers no `DestinationRuntime` for the destination.
pub fn run_result_value_with(
    manifest: &RunManifest,
    reused: bool,
    idempotency_key: Option<&str>,
    manifest_uri_fallback: impl FnOnce(&RunManifest) -> Option<String>,
) -> Value {
    let object = |output: &clyote_core::commit::ManifestOutput| {
        // Rows of a database table: there is no object to name.
        if output.uri.is_empty() {
            let mut rows = serde_json::json!({
                "stream": output.stream,
                "records": output.records,
            });
            if let Some(cursor) = &output.cursor {
                rows["cursor"] = cursor.clone();
            }
            return rows;
        }
        serde_json::json!({
            "stream": output.stream,
            "uri": output.uri,
            "generation": output.generation,
            "sha256": output.sha256,
            "bytes": output.bytes,
            "records": output.records,
        })
    };
    let mut result = serde_json::json!({
        "run_id": manifest.run_id,
        "status": format!("{:?}", manifest.status).to_lowercase(),
        "reused": reused,
        "run_record": manifest_uri_of_with(manifest, manifest_uri_fallback),
        "outputs": if manifest.status == TerminalStatus::Succeeded {
            Value::Array(manifest.outputs.iter().map(object).collect())
        } else {
            serde_json::json!([])
        },
        "error_code": manifest.safe_error_code,
    });
    // A stored failure answered again for the same key names the code the first run registered,
    // in the same `code` field a failure printed at run time uses.
    if manifest.status == TerminalStatus::Failed
        && let Some(code) = &manifest.safe_error_code
    {
        result["code"] = serde_json::json!(code);
    }
    if manifest.idle.is_some() {
        result["idle"] = serde_json::json!(true);
        if let Some(published) = idle_published(manifest) {
            result["published"] = published;
        }
    }
    // The list of the destination that ran, under `<type>_outputs`, and of no other. A destination
    // that writes objects adds none: `outputs` names them.
    for (key, value) in describe_outputs(manifest).json {
        result[key] = value;
    }
    if let Some(diagnostic) = &manifest.http_error {
        result["http_error"] = serde_json::json!(diagnostic);
    }
    if let Some(note) = clyote_core::execution::credential_note(manifest.http_error.as_ref()) {
        result["credentials"] = serde_json::json!(note);
    }
    if manifest.status == TerminalStatus::Failed {
        add_retry_class(
            &mut result,
            manifest.http_error.as_ref(),
            refused_with(manifest).or(manifest.safe_error_code.as_deref()),
        );
    }
    if let Some(failure) = &manifest.execution_failure {
        result["execution_failure"] = serde_json::json!(failure);
    }
    if let Some(failure) = &manifest.step_failure
        && !failure.schema_changes.is_empty()
    {
        result["schema_changes"] = serde_json::json!(failure.schema_changes);
    }
    if let Some(key) = idempotency_key {
        result["idempotency_key"] = serde_json::json!(key);
    }
    if manifest.windows_remaining {
        result["windows_remaining"] = serde_json::json!(true);
    }
    if let Some(bytes) = manifest.destination_buffer_peak_bytes {
        result["destination_buffer_peak_bytes"] = serde_json::json!(bytes);
    }
    if let Some(memory) = &manifest.memory_estimate {
        result["memory_estimate"] = serde_json::json!(memory);
    }
    if !manifest.continuation.is_empty() {
        result["continuation"] = serde_json::json!(manifest.continuation);
    }
    if !manifest.source_schema_observations.is_empty() {
        result["source_schema_observations"] =
            serde_json::json!(manifest.source_schema_observations);
    }
    if manifest.partition_states_evicted > 0 {
        result["partition_states_evicted"] = serde_json::json!(manifest.partition_states_evicted);
        result["partition_state_warning"] = serde_json::json!(PARTITION_STATE_EVICTION_WARNING);
    }
    if manifest.dedup_deltas {
        result["dedup_deltas"] = serde_json::json!(true);
    }
    if !manifest.partition_retries.is_empty() {
        result["partition_retries"] = serde_json::json!(manifest.partition_retries);
    }
    if !manifest.publication_warnings.is_empty() {
        result["publication_warnings"] = serde_json::json!(manifest.publication_warnings);
    }
    if !manifest.table_folders.is_empty() {
        result["table_folders"] = serde_json::json!(manifest.table_folders);
    }
    // Published at checkpoints, so visible whatever the run's status.
    if !manifest.checkpoint_outputs.is_empty() {
        result["checkpoint_outputs"] = manifest.checkpoint_outputs.iter().map(object).collect();
    }
    result
}

/// Prints a run's result to `console`, either as JSON (with `mark_json` applied) or human text
/// (using `output_lines` for succeeded non-idle runs). `read` is what the run read of each stream,
/// by stream key, empty when not known (see [`stream_counts`]); `since` is where each incremental
/// stream began to read, by stream label.
#[allow(clippy::too_many_arguments)]
pub fn print_run_result_with(
    console: &mut dyn Console,
    manifest: &RunManifest,
    json: bool,
    reused: bool,
    idempotency_key: Option<&str>,
    insecure: bool,
    read: &std::collections::BTreeMap<String, u64>,
    since: &std::collections::BTreeMap<String, String>,
    manifest_uri_fallback: impl FnOnce(&RunManifest) -> Option<String>,
    output_lines: impl FnOnce(&RunManifest) -> Vec<String>,
    mark_json: impl FnOnce(&mut Value),
) {
    print_run_result_to(
        view::reader(),
        console,
        manifest,
        json,
        reused,
        idempotency_key,
        insecure,
        read,
        since,
        manifest_uri_fallback,
        output_lines,
        mark_json,
    );
}

/// Where a run's files are, which a person asks for with `--verbose`.
fn names_a_file(line: &str) -> bool {
    line.starts_with("Run record: ") || line.starts_with("Committed output: ")
}

/// A `file://` URI that names no file: the local store's objects are not files by these names.
fn names_no_file(line: &str) -> bool {
    names_a_file(line)
        && line
            .split_once(": file://")
            .is_some_and(|(_, path)| !std::path::Path::new(path).exists())
}

/// Whether `folder` holds the folder of a table: its landed files are not one.
pub(crate) fn holds_tables(folder: &std::path::Path) -> bool {
    std::fs::read_dir(folder)
        .into_iter()
        .flatten()
        .filter_map(|entry| Some(entry.ok()?.path()))
        .any(|path| path.is_dir() && !path.ends_with("_files"))
}

/// The line that says where the rows of a run are, for a destination whose store is at `place`:
/// the `data/` folder beside that store when a `local` destination without a `path` published
/// there, else the store. A folder named as `pipeline_id` is named; tables in the folder of their
/// source are under `data/` as a whole.
fn stored_in(place: &str, pipeline_id: &str) -> String {
    let published = std::path::Path::new(place)
        .parent()
        .filter(|control| control.ends_with("control"))
        .and_then(std::path::Path::parent)
        // The store lies in the hidden area of the root, or at the root itself as an earlier
        // release put it.
        .map(|above| match above.parent() {
            Some(root) if above.ends_with(clyote_core::commit::hidden_area::HIDDEN_AREA) => root,
            _ => above,
        })
        .map(|root| root.join("data"))
        .and_then(|data| {
            let own = data.join(pipeline_id);
            if holds_tables(&own) {
                Some(own)
            } else {
                data.is_dir().then_some(data)
            }
        });
    match published {
        Some(folder) => format!("Stored in: {}", clyote_core::home::shown(&folder)),
        None => format!(
            "Stored in: {} (`{} export` writes the rows out as files)",
            clyote_core::home::shown(std::path::Path::new(place)),
            clyote_core::product::binary::CLI
        ),
    }
}

/// What the line of one stream of a succeeded run counts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StreamCount {
    /// The rows of the run's outputs.
    pub records: u64,
    /// The rows the run read, when known.
    pub read: Option<u64>,
    /// Where `records` counts the rows of earlier runs too: what holds them.
    pub holder: Option<&'static str>,
}

impl StreamCount {
    /// The count in words: `3 rows`, or `1 row read, 755 in the table`.
    #[must_use]
    pub fn said(&self, noun: &str) -> String {
        self.said_since(noun, None)
    }

    /// [`Self::said`], naming where an incremental stream began to read: `89 rows read since
    /// 2026-12-19, 485 in the table`.
    #[must_use]
    pub fn said_since(&self, noun: &str, since: Option<&str>) -> String {
        let from = since.map_or_else(String::new, |since| {
            format!(" since {}", crate::table::clean(since))
        });
        match (self.read, self.holder) {
            (Some(read), Some(holder)) => format!(
                "{} read{from}, {} in {holder}",
                view::counted(read, noun),
                self.records
            ),
            (read, _) if since.is_some() => format!(
                "{} read{from}",
                view::counted(read.unwrap_or(self.records), noun)
            ),
            _ => view::counted(self.records, noun),
        }
    }

    /// Adds a later run of the same command (`--max-runs`). What holds the rows of earlier runs
    /// counts them in the later number already.
    pub fn then(&mut self, later: Self) {
        let holder = later.holder.or(self.holder);
        self.records = if holder.is_some() {
            later.records
        } else {
            self.records.saturating_add(later.records)
        };
        self.read = self
            .read
            .zip(later.read)
            .map(|(one, other)| one.saturating_add(other));
        self.holder = holder;
    }
}

/// The count of each stream of a succeeded run, from its outputs and from `read`, what it read by
/// stream key. A table kept by a deduplicating write mode counts all it holds, and files merged
/// with earlier ones hold their rows: there the outputs count more than the run read.
#[must_use]
pub fn stream_counts(
    manifest: &RunManifest,
    read: &std::collections::BTreeMap<String, u64>,
) -> std::collections::BTreeMap<String, StreamCount> {
    use clyote_core::commit::{WriteMode, stream_label};
    let mut counts = std::collections::BTreeMap::<String, StreamCount>::new();
    for output in &manifest.outputs {
        counts
            .entry(stream_label(&output.stream))
            .or_default()
            .records += output.records;
    }
    // A table destination writes no object: its rows are what its tables took.
    let tables = manifest
        .external_outputs
        .iter()
        .filter(|_| manifest.outputs.is_empty());
    let mut merged_tables = std::collections::BTreeSet::new();
    for output in tables {
        let stream = stream_label(&output.stream);
        if matches!(
            output.mode,
            WriteMode::AppendDeduped | WriteMode::OverwriteDeduped
        ) {
            merged_tables.insert(stream.clone());
        }
        counts.entry(stream).or_default().records += output.records;
    }
    for (key, rows) in read {
        let stream = stream_label(key);
        let holder = if !manifest.outputs.is_empty() {
            Some("the files written")
        } else {
            merged_tables.contains(&stream).then_some("the table")
        };
        if let Some(count) = counts.get_mut(&stream) {
            count.read = Some(*rows);
            count.holder = holder.filter(|_| count.records > *rows);
        }
    }
    counts
}

thread_local! {
    /// What the run printed next stopped at, which its record does not hold.
    static FAILED_AT: RefCell<Option<FailedAt>> = const { RefCell::new(None) };
}

/// Where a run of this process stopped, and what a component said about it.
#[derive(Default)]
struct FailedAt {
    step: Option<StepFailure>,
    said: Vec<String>,
}

/// Keeps what a person at a terminal is told of the failed run whose result is printed next: the
/// step a component noted and the lines it said, which a program gets as lines of their own.
pub fn note_failed_at(step: Option<StepFailure>, said: Vec<String>) {
    FAILED_AT.with(|at| *at.borrow_mut() = Some(FailedAt { step, said }));
}

/// The failure of `manifest` as a person reads it: the cause, what to do and the code, with the
/// outcome code and the step as details.
fn failed_run_text(manifest: &RunManifest) -> String {
    let at = FAILED_AT
        .with(|at| at.borrow_mut().take())
        .unwrap_or_default();
    let outcome = manifest
        .safe_error_code
        .as_deref()
        .unwrap_or("execution_failed");
    let http = manifest.http_error.as_ref();
    let code = at
        .step
        .as_ref()
        .map(|step| step.code.as_str())
        .filter(|code| clyote_core::product::diagnostic::has_prefix(code))
        .unwrap_or(match (outcome, http) {
            ("empty_overwrite_rejected", _) => "CLY-EXECUTION-EMPTY-OVERWRITE-REJECTED",
            (_, Some(_)) => "CLY-SOURCE-HTTP",
            _ => outcome,
        });
    let mut said = at.said;
    let own = said
        .iter()
        .position(|line| line.starts_with(code))
        .map(|position| said.remove(position));
    let mut action = None;
    let cause = if outcome == "empty_overwrite_rejected" {
        action = Some(empty_overwrite_action(manifest));
        // The destination's own line names the stream; without one the cause is said in general.
        own.map_or_else(
            || "A selected stream gave no row, so the overwrite was refused and the destination was left as it was."
                .to_owned(),
            |line| line[code.len()..].trim_start_matches(':').trim().to_owned(),
        )
    } else if let Some(line) = own {
        line[code.len()..].trim_start_matches(':').trim().to_owned()
    } else if let Some(diagnostic) = http {
        diagnostic.to_string()
    } else {
        clyote_core::diagnostic_registry::lookup(code)
            .map_or("The run failed.", |entry| entry.summary.as_str())
            .to_owned()
    };
    let mut block = format!("{code}: {cause}\n");
    said.extend(clyote_core::execution::unanswered_note(http));
    said.extend(clyote_core::execution::credential_note(http));
    if let Some(step) = at.step.as_ref().filter(|step| step.step != "unrecorded") {
        said.push(format!("Stopped in: {} step={}", step.component, step.step));
        if let Some(record) = &step.record {
            said.push(format!(
                "Record: stream={} field={} record={}",
                record.stream, record.field, record.ordinal
            ));
        }
    }
    if let Some(failure) = &manifest.execution_failure {
        said.push(format!(
            "Execution failure: step={} kind={}",
            failure.step.as_str(),
            failure.kind.as_str()
        ));
    }
    said.push(format!("Outcome code: {outcome}"));
    for line in said {
        block.push_str(&line);
        block.push('\n');
    }
    if let Some(action) = action {
        block.push_str(&format!("Action: {action}\n"));
    }
    view::failure_lines(code, block)
}

/// What to do about an overwrite of nothing, by whether the destination can allow it.
fn empty_overwrite_action(manifest: &RunManifest) -> String {
    let sample = format!(
        "See why no row came (`{} run pipeline {} --sample`)",
        clyote_core::product::command::CLI,
        crate::suggest::named(&manifest.pipeline_id)
    );
    match manifest.configuration.destination_type.as_str() {
        "sheets" | "redshift" | "snowflake" | "clickhouse" => {
            format!("{sample}, then run again.")
        }
        _ => format!(
            "{sample}. To let an empty result replace the data, set `reject_empty_overwrite: false` in `destination.config`."
        ),
    }
}

/// [`print_run_result_with`] for the reader named.
#[allow(clippy::too_many_arguments)]
fn print_run_result_to(
    reader: view::Reader,
    console: &mut dyn Console,
    manifest: &RunManifest,
    json: bool,
    reused: bool,
    idempotency_key: Option<&str>,
    insecure: bool,
    read: &std::collections::BTreeMap<String, u64>,
    since: &std::collections::BTreeMap<String, String>,
    manifest_uri_fallback: impl FnOnce(&RunManifest) -> Option<String>,
    output_lines: impl FnOnce(&RunManifest) -> Vec<String>,
    mark_json: impl FnOnce(&mut Value),
) {
    let status = format!("{:?}", manifest.status).to_lowercase();
    if json {
        let mut value =
            run_result_value_with(manifest, reused, idempotency_key, manifest_uri_fallback);
        mark_json(&mut value);
        console.out(&value.to_string());
    } else {
        let tone = match manifest.status {
            TerminalStatus::Succeeded => view::Tone::Success,
            TerminalStatus::Cancelled => view::Tone::Warning,
            TerminalStatus::Failed => view::Tone::Error,
        };
        let status = view::painted(&status, tone, std::io::stdout().is_terminal());
        // A run that did not succeed is looked up by its whole ID and retried with its key.
        let succeeded = manifest.status == TerminalStatus::Succeeded;
        let run_id = if reader.details || !succeeded {
            manifest.run_id.as_str()
        } else {
            view::short_id(&manifest.run_id)
        };
        console.out(&format!("Run {run_id}: {status}"));
        if let Some(key) = idempotency_key.filter(|_| reader.details || !succeeded) {
            console.out(&format!("Idempotency key: {key}"));
        }
        if manifest.idle.is_some() {
            console.out("Nothing new: the run released its lease and stored no record.");
            if let Some(idle) = manifest
                .idle
                .as_ref()
                .filter(|_| idle_published(manifest).is_some())
            {
                console.out(&format!(
                    "Published what earlier runs left pending: {} Iceberg snapshots, {} events.",
                    idle.table_snapshots, idle.events_published
                ));
            }
        } else if manifest.status == TerminalStatus::Succeeded {
            // A terminal shows these counts in its own summary; a pipe gets them here.
            if !reader.people {
                for (stream, count) in stream_counts(manifest, read) {
                    let since = since.get(&stream).map(String::as_str);
                    console.out(&format!(
                        "Stream {stream}: {}",
                        count.said_since("record", since)
                    ));
                }
            }
            let mut unnamed = false;
            for line in output_lines(manifest) {
                if names_no_file(&line) {
                    unnamed = true;
                } else if reader.details || !names_a_file(&line) {
                    console.out(&line);
                }
            }
            if unnamed && reader.details {
                console.out(&stored_in(
                    &manifest.configuration.destination_bucket,
                    &manifest.pipeline_id,
                ));
            }
        }
        // A person at a terminal reads a failure in the one shape of every failure.
        let worded = manifest.status == TerminalStatus::Failed && view::errors_for_people();
        if worded {
            console.err(&failed_run_text(manifest));
        } else if manifest.idle.is_none()
            && manifest.status != TerminalStatus::Succeeded
            && let Some(code) = &manifest.safe_error_code
        {
            console.err(&format!("Outcome code: {code}"));
        }
        if let Some(diagnostic) = manifest.http_error.as_ref().filter(|_| !worded) {
            console.err(&ExecutionError::SourceHttp(diagnostic.clone()).to_string());
            if let Some(note) = clyote_core::execution::unanswered_note(Some(diagnostic)) {
                console.err(&note);
                console.err(&format!(
                    "  Action: {}",
                    clyote_core::execution::UNANSWERED_ACTION
                ));
            }
            if let Some(note) = clyote_core::execution::credential_note(Some(diagnostic)) {
                console.err(&note);
            }
        }
        if let Some(failure) = manifest.execution_failure.as_ref().filter(|_| !worded) {
            console.err(&format!(
                "Execution failure: step={} kind={}",
                failure.step.as_str(),
                failure.kind.as_str()
            ));
        }
        if manifest.windows_remaining {
            console.out("More to read: the next run goes on from here.");
        }
        if let Some(bytes) = manifest
            .destination_buffer_peak_bytes
            .filter(|_| reader.details)
        {
            console.out(&format!("Peak destination buffer estimate: {bytes} bytes"));
        }
        // A run that estimated nothing, such as a transform stage, has no line about it.
        if let Some(memory) = manifest
            .memory_estimate
            .as_ref()
            .filter(|memory| reader.verbose && memory.limit_bytes > 0)
        {
            console.out(&format!(
                "Peak memory estimate: {} bytes of {} (an estimate; process peak RSS is measured separately)",
                memory.peak_bytes, memory.limit_bytes
            ));
        }
        for (stream, summary) in manifest.continuation.iter().filter(|_| reader.details) {
            console.out(&format!(
                "Continuation {}: resumed {}, carried pages {}, carried records {}, confirmed pages {}, attempts {}",
                clyote_core::commit::stream_label(stream),
                summary.resumed,
                summary.carried_pages,
                summary.carried_records,
                summary.confirmed_pages,
                summary.attempts
            ));
        }
        if !manifest.source_schema_observations.is_empty() {
            let observations =
                clyote_core::commit::labelled_by_stream(&manifest.source_schema_observations);
            if reader.verbose {
                console.out(&format!(
                    "Source schema observations: {}",
                    serde_json::to_string(&observations).expect("safe counters serialize")
                ));
            }
            if reader.people {
                for sentence in view::mismatch_sentences(
                    observations
                        .iter()
                        .map(|(stream, seen)| (stream.as_str(), seen.examined, seen.mismatching)),
                ) {
                    console.out(&sentence);
                }
            }
        }
        if manifest.partition_states_evicted > 0 {
            console.err(&format!(
                "Warning: {} ({} states)",
                PARTITION_STATE_EVICTION_WARNING, manifest.partition_states_evicted
            ));
        }
        for warning in &manifest.publication_warnings {
            console.err(&format!("Warning: {warning}"));
        }
        if reused {
            console.out("Returned the existing terminal outcome for this idempotency key.");
            if manifest.status == TerminalStatus::Failed {
                console.out(
                    "This key already ended in a failure, and a retry with it returns that failure without running again. Fix the cause the failure names, then start the run with a new idempotency key.",
                );
            }
        }
        if insecure {
            console.out(
                "Insecure transport: plain HTTP was enabled for this run (insecure_http_hosts). Credentials and data sent to those hosts travel unencrypted.",
            );
        }
    }
}

/// The publication status only when the failure code carries that evidence.
fn commit_failure_outcome(code: &str) -> Option<(&'static str, &'static str)> {
    match code {
        "CLY-COMMIT-STORE-FAILURE" => {
            Some(("not_applied", "The commit pointer write was not applied."))
        }
        "commit_outcome_unknown" | "CLY-COMMIT-OUTCOME-UNKNOWN" => Some((
            "unknown",
            "The commit outcome is unknown. Run again with the same idempotency key to converge.",
        )),
        _ => None,
    }
}

/// The code a source refused the recorded run with. The record of such a run has the outcome code
/// `execution_failed`, which says nothing of whether another attempt can succeed.
fn refused_with(manifest: &RunManifest) -> Option<&str> {
    let failure = manifest.step_failure.as_ref()?;
    (manifest.safe_error_code.as_deref() == Some("execution_failed"))
        .then_some(failure.diagnostic_code.as_deref())?
}

/// Adds `retryable` and `retry_class` to a failed run's JSON, so a scheduler reads one field
/// instead of inferring from the exit code. Output only: nothing is stored.
fn add_retry_class(
    value: &mut Value,
    http_error: Option<&SourceHttpDiagnostic>,
    error_code: Option<&str>,
) {
    let class = clyote_core::execution::retry_class(http_error, error_code);
    value["retryable"] = serde_json::json!(clyote_core::execution::is_retryable(class));
    value["retry_class"] = serde_json::json!(class);
}

/// Builds the structured JSON value for a run failure or startup error.
pub fn run_error_value(
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
    history_error: Option<&HistoryReadDiagnostic>,
) -> Value {
    let mut value = clyote_core::diagnostic_registry::with_hint(serde_json::json!({"code": code}));
    if let Some((outcome, message)) = commit_failure_outcome(code) {
        value["commit_outcome"] = serde_json::json!(outcome);
        value["hint"] = serde_json::json!(message);
    }
    if let Some(id) = run_id {
        value["run_id"] = serde_json::json!(id);
    }
    if let Some(key) = idempotency_key {
        value["idempotency_key"] = serde_json::json!(key);
    }
    let mut http_error = None;
    if let Some(details) = details {
        if let Some(diagnostic) = details.source_http_diagnostic() {
            value["http_error"] = serde_json::json!(diagnostic);
            http_error = Some(diagnostic.clone());
        }
        value["diagnostics"] = serde_json::to_value(details.0).unwrap_or_default();
    }
    add_retry_class(&mut value, http_error.as_ref(), Some(code));
    if let Some(diagnostic) = history_error {
        value["history_error"] = serde_json::json!(diagnostic);
    }
    value
}

/// Prints a run error without history diagnostics to `console`.
pub fn print_run_error(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
) {
    print_run_error_with_history(console, json, run_id, idempotency_key, code, details, None);
}

/// Prints a run failure or startup error with optional history-read diagnostics to `console`.
///
/// The text diagnostic, with its code, is always written to standard error. Under the code it
/// carries the registry action of the code and the command that explains it (`clyote explain`).
/// With `json`, standard output also carries the one JSON error object, so a wrapper reads one
/// document from standard output for every outcome of a run and finds the code on standard error
/// without parsing; the object is not changed by the text lines.
pub fn print_run_error_with_history(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
    history_error: Option<&HistoryReadDiagnostic>,
) {
    print_run_error_in_chain(
        console,
        json,
        run_id,
        idempotency_key,
        code,
        details,
        history_error,
        &[],
        None,
    );
}

/// [`print_run_error_with_history`] for the last run of a chain (`--max-runs`): with `json` and
/// more than one id in `run_ids`, the error object also lists every run of the chain, so the runs
/// before the failed one are not hidden. `source_message` is the message of the retry rule that
/// ended the run: the object carries it, and the caller prints its text line.
#[allow(clippy::too_many_arguments)]
pub fn print_run_error_in_chain(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
    history_error: Option<&HistoryReadDiagnostic>,
    run_ids: &[String],
    source_message: Option<&str>,
) {
    // The text form is written from this copy: the JSON object takes the failure itself. It keeps
    // the diagnostic lines and adds the registry action of each code and the `explain` command.
    // A person reads the cause first, then what to do, then the code.
    let people = view::for_people();
    // A failure whose diagnostics carry its own code says it in them, so it is not said twice.
    let said = details
        .as_ref()
        .is_some_and(|failure| failure.0.iter().any(|diagnostic| diagnostic.code == code));
    // A command that was given no Pipeline has one thing to say, and the diagnostic says it. With
    // `json` the code of the run stays beside it, as the object on standard output holds it.
    let unnamed = details.as_ref().is_some_and(|failure| {
        !failure.0.is_empty()
            && failure
                .0
                .iter()
                .all(|diagnostic| diagnostic.code == "CLY-CLI-PIPELINE-REQUIRED")
    });
    let details_text = details.as_ref().map(|failure| {
        if people {
            view::diagnostics_text(&failure.0)
        } else {
            failure.stderr_text()
        }
    });
    if json {
        let mut value = run_error_value(run_id, idempotency_key, code, details, history_error);
        if run_ids.len() > 1 {
            value["run_ids"] = serde_json::json!(run_ids);
        }
        if let Some(message) = source_message {
            value["source_message"] = serde_json::json!(message);
        }
        console.out(&value.to_string());
    }
    if people {
        console.err_raw(&details_text.unwrap_or_else(|| view::code_text(code)));
        if let Some((_, message)) = commit_failure_outcome(code) {
            console.err(message);
        }
        if let Some(id) = run_id {
            console.err(&format!("Run: {id}"));
        }
        if let Some(key) = idempotency_key {
            console.err(&format!("Idempotency key: {key}"));
        }
        return;
    }
    if let Some(id) = run_id {
        console.err(&format!("Run {id}: {code}"));
    } else if !said && (json || !unnamed) {
        console.err(code);
    }
    // The registry action of the code and the command that explains it, under the code. A commit
    // failure has its own sentence, which is its hint in the JSON form too.
    if let Some((_, message)) = commit_failure_outcome(code) {
        console.err(message);
        if let Some(line) = clyote_core::diagnostic_explain_line(&[code]) {
            console.err(&line);
        }
    } else if !said && !unnamed {
        for line in clyote_core::diagnostic_hint_lines(code) {
            console.err(&line);
        }
    }
    if let Some(key) = idempotency_key {
        console.err(&format!("Idempotency key: {key}"));
    }
    if let Some(text) = details_text {
        console.err_raw(&text);
    }
    if let Some(diagnostic) = history_error {
        console.err(&format!(
            "History: {:?}; segment={:?}; verified={}; elapsed_ms={}",
            diagnostic.failure,
            diagnostic.segment_sequence,
            diagnostic.segments_verified,
            diagnostic.elapsed_ms,
        ));
    }
}

/// The closed classes of a start failure (exit code `2`): the `reason` of the
/// `clyote_run_start_failed` event and the `class` label of the start-failure counter.
pub const START_FAILURE_CLASSES: [&str; 8] = [
    "validation",
    "configuration",
    "arguments",
    "secrets",
    "webhook",
    "resources",
    "environment",
    "other",
];

/// The class of a start failure by its stable `code`. A failure that carries diagnostics of the
/// document (`has_details`) is `validation`. Any code not listed is `other`.
pub fn start_failure_class(code: &str, has_details: bool) -> &'static str {
    // A secret that cannot be read is named in a diagnostic, and is still its own class.
    if has_details && code != "CLY-SECRET-BACKEND-UNAVAILABLE" {
        return "validation";
    }
    match code {
        "configuration_invalid"
        | "manifest_config_mismatch"
        | "CLY-RUN-PIPELINE-CONFIG-MISMATCH" => "configuration",
        "CLY-RUN-IDEMPOTENCY-KEY-INVALID"
        | "deadline_invalid"
        | "CLY-RUN-ENRICH-NOT-ALLOWED"
        | "CLY-RUN-MAX-RUNS-INVALID" => "arguments",
        "CLY-SECRET-BACKEND-UNAVAILABLE" | "CLY-RUN-WEBHOOK-SECRET-UNAVAILABLE" => "secrets",
        "CLY-RUN-WEBHOOK-NOT-CONFIGURED" | "CLY-RUN-WEBHOOK-LISTENER-FAILED" => "webhook",
        "resources_invalid" => "resources",
        "signal_handler_unavailable" => "environment",
        _ => "other",
    }
}

/// The ERROR event of a command that could not start: closed `reason` (the class), the stable
/// `error_code` when it is a safe token, `component` `run`, `step` `start`, and `exit_code` `2`.
/// No path, URL, or document text.
pub fn start_failed_event(run_id: Option<&str>, code: &str, class: &'static str) -> Value {
    let mut event = serde_json::json!({
        "severity": "ERROR",
        "message": "clyote_run_start_failed",
        "component": "run",
        "step": "start",
        "reason": class,
        "exit_code": crate::exit::EXIT_NOT_STARTED,
    });
    if clyote_core::sources::failure::is_safe_token(code) {
        event["error_code"] = serde_json::json!(code);
    }
    if let Some(id) = run_id {
        event["run_id"] = serde_json::json!(id);
    }
    event
}

/// Emits the event of a start failure and counts it by class (nothing is counted in a process
/// without a metrics exporter). A host that keeps its own telemetry counts it there as well.
fn report_start_failure(run_id: Option<&str>, code: &str, class: &'static str) {
    let mut event = start_failed_event(run_id, code, class);
    if let Some(pipeline_id) = crate::panic_hook::pipeline() {
        event["pipeline_id"] = serde_json::json!(pipeline_id);
    }
    log::emit(&event);
    crate::telemetry::record_start_failure(class);
}

/// Prints a pre-start error and returns exit code `2` (`EXIT_NOT_STARTED`). The failure is also an
/// ERROR event (`clyote_run_start_failed`) and a count by its closed class.
pub fn start_failed(
    console: &mut dyn Console,
    json: bool,
    run_id: Option<&str>,
    idempotency_key: Option<&str>,
    code: &str,
    details: Option<ValidationFailure>,
) -> u8 {
    let class = start_failure_class(code, details.is_some());
    print_run_error(console, json, run_id, idempotency_key, code, details);
    report_start_failure(run_id, code, class);
    crate::exit::EXIT_NOT_STARTED
}

/// Refuses an unusable combination of resource options: prints `resources_invalid` and, when one
/// can be named, the sentence naming the setting to change, on standard error, and with `json` the
/// one JSON object on standard output as well. Returns `EXIT_NOT_STARTED` (`2`).
pub fn resources_invalid(
    console: &mut dyn Console,
    json: bool,
    options: &resources::ResourceArgs,
) -> u8 {
    let message = options.invalid_message(1);
    if json {
        let mut value = serde_json::json!({"code": "resources_invalid"});
        if let Some(message) = &message {
            value["message"] = serde_json::json!(message);
        }
        console.out(&value.to_string());
    }
    console.err("resources_invalid");
    if let Some(message) = &message {
        console.err(message);
    }
    report_start_failure(None, "resources_invalid", "resources");
    crate::exit::EXIT_NOT_STARTED
}

#[cfg(test)]
#[path = "../tests/unit/result/tests.rs"]
mod tests;
