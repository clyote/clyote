//! What a run prints: its result, with what the run learned beyond its manifest, and its errors.

use std::collections::BTreeMap;

use clyote_core::execution::ExecutionError;
use clyote_runtime::config_location;
use clyote_runtime::result::{self, Console, mark_merged_by_file};

/// What a run reports beyond its manifest: the quality results, what it validated of each stream's
/// records, the schema changes it applied and the streams that answered `304 Not Modified`.
pub(super) struct ResultNotes<'a> {
    pub(super) quality: Option<&'a clyote_core::quality::QualityReport>,
    pub(super) schema_validation:
        &'a std::collections::BTreeMap<String, clyote_core::execution::SchemaValidation>,
    /// Which values were written as null, and how to find their rows.
    pub(super) nulls: &'a crate::commands::nulls::RunNulls,
    pub(super) schema_changes: &'a [clyote_core::schema_drift::DriftDiagnostic],
    /// The fields the records carried that the schema does not declare, under `warn`.
    pub(super) schema_undeclared: &'a [clyote_core::schema_drift::DriftDiagnostic],
    pub(super) not_modified: &'a [String],
    /// What the run moved, when it did the work and succeeded.
    pub(super) progress: Option<&'a clyote_core::run_progress::RunProgress>,
    /// The tables merged one committed file at a time.
    pub(super) merged_by_file: &'a [clyote_core::dedup::ByObjectReport],
    /// The streams whose read ended although their response said there is more.
    pub(super) warnings: &'a [String],
    /// What the run read of each stream, by stream key.
    pub(super) read: &'a BTreeMap<String, u64>,
    /// Where each incremental stream began to read, by stream label.
    pub(super) since: &'a BTreeMap<String, String>,
    /// The published version of the config the Pipeline came from.
    pub(super) config: Option<&'a config_location::Stamp>,
    /// The message of the retry rule that ended the run.
    pub(super) source_message: Option<&'a str>,
    /// The database file that holds the tables.
    pub(super) database: Option<&'a str>,
    /// This command made that file.
    pub(super) new_database: bool,
}

/// Add `new_database_file` when the command made the database file.
pub(super) fn mark_new_database(value: &mut serde_json::Value, made: bool) {
    if made {
        value["new_database_file"] = serde_json::json!(true);
    }
}

/// Add `config`, the published version the run read: where, which number and its digest.
pub(in crate::commands) fn mark_config(
    value: &mut serde_json::Value,
    config: Option<&config_location::Stamp>,
) {
    if let Some(config) = config {
        value["config"] = config.to_json();
    }
}

/// Add `source_message`, the message of the retry rule that ended a failed run.
pub(super) fn mark_source_message(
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
pub(super) fn mark_not_modified(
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
pub(super) fn mark_progress(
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
pub(super) fn mark_since(
    value: &mut serde_json::Value,
    manifest: &clyote_core::commit::RunManifest,
    since: &BTreeMap<String, String>,
) {
    if manifest.status == clyote_core::commit::TerminalStatus::Succeeded && !since.is_empty() {
        value["read_since"] = serde_json::json!(since);
    }
}

/// Add `warnings`, in the words a person is told, when there is one.
pub(super) fn mark_warnings(value: &mut serde_json::Value, warnings: &[String]) {
    if !warnings.is_empty() {
        value["warnings"] = serde_json::json!(warnings);
    }
}

pub(super) fn print_run_result(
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
            crate::commands::insecure_transport::mark_result(value, insecure);
            crate::commands::quality::mark_result(value, quality);
            crate::commands::schema_validation::mark_result(value, schema_validation);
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
        crate::commands::quality::print_lines(console, report);
    }
    if !json {
        let succeeded = manifest.status == clyote_core::commit::TerminalStatus::Succeeded;
        crate::commands::schema_validation::print_lines(console, schema_validation, &|stream| {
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
pub(in crate::commands) fn refused_host_line(code: &str, host: Option<&str>) -> Option<String> {
    let host = host.filter(|_| code == "CLY-EXECUTION-EGRESS-REFUSED")?;
    Some(ExecutionError::EgressRefused(host.to_owned()).to_string())
}

/// Print the schema drift changes the run refused, one line of JSON each with `--json`, and the
/// message and what to do about it otherwise. They are noted by the check that ended the run.
pub(super) fn print_schema_drift_refusals(console: &mut dyn Console, json: bool) {
    let refusals = clyote_core::schema_drift::take_refused();
    crate::commands::notify::schema_changes(&refusals);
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

pub(super) fn run_result_value(
    manifest: &clyote_core::commit::RunManifest,
    reused: bool,
    idempotency_key: Option<&str>,
) -> serde_json::Value {
    result::run_result_value_with(manifest, reused, idempotency_key, |_| None)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn print_run_error_with_history(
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
