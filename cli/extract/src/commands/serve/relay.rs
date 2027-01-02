//! What `clyote serve` forwards of the events a `run` child writes on stderr. The service keeps a
//! closed list of event names and, for each, a closed set of fields whose values it checks: a safe
//! token, an unsigned count, a flag, a printable key or a bounded line of advice. A field or a value
//! of another shape is dropped, so no free text, record value, URL or credential of the child
//! reaches the service log.
use clyote_runtime::log::HTTP_ERROR_FIELDS;

use crate::commands::telemetry::SOURCE_WARNING_EVENT;

/// The structured events a `run` child writes that the service forwards to its own log. Every other
/// event of the child is dropped, so a child's free text never reaches the service log.
pub(super) const FORWARDED_EVENTS: [&str; 52] = [
    "clyote_run_lifecycle",
    clyote_core::product::event::RUN_TERMINAL,
    clyote_core::product::event::RUN_START_FAILED,
    "clyote_serve_backoff_skipped",
    "clyote_insecure_transport",
    clyote_core::product::event::NOTIFY_NOT_DELIVERED,
    "clyote_run_progress",
    "clyote_partition_retries",
    "clyote_quality_checks",
    "clyote_schema_validation",
    "clyote_schema_undeclared",
    "clyote_schema_coerced",
    "clyote_stream_definition_changed",
    "clyote_run_budget_refused",
    clyote_core::product::event::RUN_DEDUP_REFUSED,
    "clyote_run_soft_stop",
    "clyote_run_no_progress",
    clyote_core::product::event::RUN_MERGED_BY_FILE,
    clyote_core::product::event::TABLE_FOLDER,
    "clyote_child_window_partial",
    "clyote_iceberg_full_listing",
    "clyote_iceberg_publication_pending",
    "clyote_events_publication",
    "clyote_panic",
    "clyote_webhook_listening",
    "clyote_webhook_counters",
    "clyote_run_index_collection",
    "clyote_raw_folder_refused",
    "clyote_flat_parts_publication_pending",
    "clyote_store_etag_unreadable",
    "clyote_partition_states_evicted",
    "clyote_partition_state_budget_exceeded",
    "clyote_cursor_beyond_ceiling",
    "clyote_response_ignored",
    clyote_core::product::event::MORE_PAGES,
    clyote_core::product::event::CURSOR_WARNING,
    clyote_core::product::event::STREAM_TURN,
    SOURCE_WARNING_EVENT,
    clyote_core::product::event::PARALLEL_ADJUSTED,
    clyote_core::product::event::SECRET_EXPIRING,
    "clyote_file_retry",
    "clyote_secret_rotation_failed",
    "clyote_telemetry_exporter_failed",
    "clyote_destination_retry",
    "clyote_destination_cleanup_failed",
    "clyote_step_failed",
    "clyote_enrich_stopped",
    "clyote_enrich_warning",
    "clyote_enrich_ledger_entry",
    "clyote_transform_serve_unauthorized",
    "clyote_transform_serve_rejected",
    "clyote_transform_serve_receive_failed",
];

/// The fields only the two partition-state eviction events carry. Every other forwarded event drops
/// them, so a field of another event never passes as one of these.
pub(super) const EVICTION_EVENT_FIELDS: [&str; 5] = [
    "unresolved",
    "oldest",
    "state_bytes",
    "limit_bytes",
    "warning",
];

/// The fields only `clyote_response_ignored` carries (`count` is checked with the other counts).
/// Every other forwarded event drops them.
pub(super) const IGNORED_RESPONSE_FIELDS: [&str; 3] = ["status_class", "position", "count"];

/// The fields only `clyote_stream_definition_changed` carries beyond the shared ones: the
/// manifest version and the first digits of the manifest digest before and after, what the stored
/// cursor did (`unchanged`, `compatible`, `changed_continued` or `changed_restarted`) and the
/// names of the parts of its meaning that changed. Every other forwarded event drops them.
pub(super) const DEFINITION_CHANGE_FIELDS: [&str; 6] = [
    "previous_manifest_version",
    "current_manifest_version",
    "previous_manifest_sha256",
    "current_manifest_sha256",
    "cursor",
    "changed_parts",
];

/// The names of the parts of a cursor's meaning an event may say changed.
const CURSOR_PART_NAMES: [&str; 7] = [
    "stream",
    "cursor kind",
    "cursor field",
    "cursor value format",
    "cursor scope",
    "start_offset",
    "partitions",
];

/// The fields only `clyote_telemetry_exporter_failed` carries beyond the shared ones: the signal
/// that failed and the counts since the child started. Every other forwarded event drops them.
pub(super) const TELEMETRY_EVENT_FIELDS: [&str; 5] =
    ["signal", "failures", "items_lost", "dropped", "suppressed"];

/// The fields only the notice of an expiring secret carries: names, a date and its words, never a
/// reference or a value. Every other forwarded event drops them.
const EXPIRING_FIELDS: [&str; 5] = ["owner", "secret_name", "expires_on", "days_left", "notice"];

/// The fields only `clyote_enrich_stopped` carries beyond the shared ones, for a stop that says
/// what it concerns: the JSON pointer of the pipeline value, a column name, the two types of a
/// value that does not fit it and two counts. (`limit` is shared with other events and checked
/// with them.) Every other forwarded event drops them.
pub(super) const ENRICH_STOP_FIELDS: [&str; 6] = [
    "pointer",
    "column",
    "declared_type",
    "found_type",
    "count",
    "needed",
];

/// The longest pointer and the longest column name an enrich stop forwards, in bytes.
const POINTER_MAX_BYTES: usize = 256;
const COLUMN_MAX_BYTES: usize = 128;

/// The longest advice text (`remedy`, `operator_action`, `warning`) an event forwards, in bytes.
const ADVICE_TEXT_MAX_BYTES: usize = 512;

/// The longest warning of a source an event forwards, in bytes.
const SOURCE_WARNING_MAX_BYTES: usize = 4096;

/// The event `line`, one line of a child's stderr, becomes in the service log, or `None` when the
/// line is not JSON or is not one of the [`FORWARDED_EVENTS`].
pub(super) fn forwarded_event(line: &str) -> Option<serde_json::Value> {
    let mut event = serde_json::from_str::<serde_json::Value>(line).ok()?;
    let event_name = event["event"]
        .as_str()
        .or_else(|| event["message"].as_str())
        .unwrap_or_default();
    if !FORWARDED_EVENTS.contains(&event_name) {
        return None;
    }
    let eviction_event = matches!(
        event_name,
        "clyote_partition_states_evicted" | "clyote_partition_state_budget_exceeded"
    );
    let ignored_event = event_name == "clyote_response_ignored";
    let more_pages = event_name == clyote_core::product::event::MORE_PAGES;
    let cursor_warning = event_name == clyote_core::product::event::CURSOR_WARNING;
    let etag_event = event_name == "clyote_store_etag_unreadable";
    let beyond_event = event_name == "clyote_cursor_beyond_ceiling";
    let telemetry_event = event_name == "clyote_telemetry_exporter_failed";
    let enrich_stop = event_name == "clyote_enrich_stopped";
    let definition_change = event_name == "clyote_stream_definition_changed";
    let secret_expiring = event_name == clyote_core::product::event::SECRET_EXPIRING;
    let source_warned = event_name == SOURCE_WARNING_EVENT;
    if let Some(fields) = event.as_object_mut() {
        // The warning of a source names tables, columns and files in any letters, and is longer
        // than advice, so it has a rule of its own.
        let source_warning = source_warned
            .then(|| fields.remove("warning"))
            .flatten()
            .filter(|warning| warning.as_str().is_some_and(is_source_warning));
        // The etag refusal names `unknown form` with a space, which the closed-token check
        // below would drop, so the three values the producer writes are kept apart.
        let etag_reason = etag_event
            .then(|| fields.get("reason").cloned())
            .flatten()
            .filter(|reason| matches!(reason.as_str(), Some("missing" | "weak" | "unknown form")));
        fields.retain(|key, _| {
            matches!(
                key.as_str(),
                "severity"
                    | "level"
                    | "event"
                    | "message"
                    | "run_id"
                    | "invocation_id"
                    | "attempt_id"
                    | "pipeline_id"
                    | "stream_index"
                    | "raw_path"
                    | "raw_name"
                    | "source_sha256"
                    | "stream_sha256"
                    | "phase"
                    | "state"
                    | "error_code"
                    | "error"
                    | "component"
                    | "step"
                    | "diagnostic"
                    | "transport_kind"
                    | "streams_selected"
                    | "output_objects"
                    | "duration_ms"
                    | "reused"
                    | "idle"
                    | "start_index"
                    | "failure_streak"
                    | "backoff_seconds"
                    | "execution_failure"
                    | "http_error"
                    | "panic_message"
                    | "panic_payload"
                    | "location"
                    | "execution_reference"
                    | "records"
                    | "pages"
                    | "checkpoints"
                    | "elapsed_seconds"
                    | "dt_partition_count"
                    | "dt_min"
                    | "dt_max"
                    | "dt_partitions"
                    | "dt_partitions_truncated"
                    | "files_reused"
                    | "files_stored"
                    | "files_skipped"
                    | "files_deferred"
                    | "files_failed"
                    | "files_expired"
                    | "windows_remaining"
                    | "partition_states_evicted"
                    | "partition_retries"
                    | "process_peak_rss_kib"
                    | "table"
                    | "reason"
                    | "file_key"
                    | "published"
                    | "skipped"
                    | "skip_reason"
                    | "pending_runs"
                    | "pending_rows"
                    | "cursor_run_id"
                    | "resumed_from"
                    | "error_object"
                    | "pending"
                    | "insecure_http_hosts"
                    | "insecure_transport_warning"
                    | "webhook"
                    | "stream"
                    | "history_error"
                    | "code"
                    | "limit"
                    | "remedy"
                    | "dedup_buffer_limit_bytes"
                    | "spill_configured"
                    | "rows_read"
                    | "files_read"
                    | "files_replaced"
                    | "files_kept"
                    | "files_written"
                    | "deleted"
                    | "failed"
                    | "operator_action"
                    | "provider"
                    | "operation"
                    | "object"
                    | "storage_class"
                    | "stage"
                    | "attempt"
                    | "max_attempts"
                    | "worker_errors"
                    | "windows_left"
                    | "waited_runs"
                    | "failed_runs"
                    | "partitions_committed"
                    | "partitions_remaining"
                    | "field"
                    | "record_ordinal"
                    | "examined"
                    | "matching"
                    | "mismatching"
                    | "rows_with_nulled_values"
                    | "nulled_values"
                    | "nulled_in_other_fields"
                    | "coerced_values"
            ) || (eviction_event && EVICTION_EVENT_FIELDS.contains(&key.as_str()))
                || (beyond_event && key == "action")
                || (ignored_event && IGNORED_RESPONSE_FIELDS.contains(&key.as_str()))
                || (more_pages && key == "warning")
                || (cursor_warning && matches!(key.as_str(), "warning" | "cursor_field"))
                || (telemetry_event && TELEMETRY_EVENT_FIELDS.contains(&key.as_str()))
                || (enrich_stop && ENRICH_STOP_FIELDS.contains(&key.as_str()))
                || (definition_change && DEFINITION_CHANGE_FIELDS.contains(&key.as_str()))
                || (secret_expiring && EXPIRING_FIELDS.contains(&key.as_str()))
        });
        if definition_change {
            project_definition_change(fields);
        }
        if secret_expiring {
            project_expiring(fields);
        }
        project_partition_warning(fields, "warning");
        project_error_fields(fields);
        project_relay_fields(fields);
        if let Some(reason) = etag_reason {
            fields.insert("reason".into(), reason);
        }
        if let Some(warning) = source_warning {
            fields.insert("warning".into(), warning);
        }
        // The one thing the event says about what the stream did: one of its three closed names.
        if beyond_event
            && !matches!(
                fields.get("action").and_then(serde_json::Value::as_str),
                Some("clamp" | "drop" | "fail")
            )
        {
            fields.remove("action");
        }
        project_partition_retry_fields(fields);
        return Some(event);
    }
    None
}

/// The notice of an expiring secret keeps its names and date as short printable text and its days
/// as a whole number. It never carries a value or a reference.
fn project_expiring(fields: &mut serde_json::Map<String, serde_json::Value>) {
    for key in EXPIRING_FIELDS {
        let valid = fields.get(key).is_none_or(|value| {
            value.is_i64() && key == "days_left" || value.as_str().is_some_and(is_advice_text)
        });
        if !valid {
            fields.remove(key);
        }
    }
}

/// A definition-change event keeps its two versions as bounded printable names, its two digest
/// prefixes as hex, `cursor` as one of its closed words, and `changed_parts` as names of the
/// parts of the cursor's meaning, joined with `, `.
fn project_definition_change(fields: &mut serde_json::Map<String, serde_json::Value>) {
    for key in ["previous_manifest_version", "current_manifest_version"] {
        if fields.get(key).is_some_and(|value| {
            !value
                .as_str()
                .is_some_and(|text| is_plain_name(text, COLUMN_MAX_BYTES))
        }) {
            fields.remove(key);
        }
    }
    for key in ["previous_manifest_sha256", "current_manifest_sha256"] {
        if fields.get(key).is_some_and(|value| {
            !value.as_str().is_some_and(|text| {
                text.len() <= 12 && text.bytes().all(|byte| byte.is_ascii_hexdigit())
            })
        }) {
            fields.remove(key);
        }
    }
    if fields.get("cursor").is_some_and(|value| {
        !matches!(
            value.as_str(),
            Some("unchanged" | "compatible" | "changed_continued" | "changed_restarted")
        )
    }) {
        fields.remove("cursor");
    }
    if fields.get("changed_parts").is_some_and(|value| {
        !value.as_str().is_some_and(|text| {
            text.is_empty()
                || text
                    .split(", ")
                    .all(|part| CURSOR_PART_NAMES.contains(&part) || part == "cursor")
        })
    }) {
        fields.remove("changed_parts");
    }
}

/// The names of a `history_error` object that leave the process: the failure class and three
/// counters.
const HISTORY_ERROR_FIELDS: [&str; 4] = [
    "failure",
    "segment_sequence",
    "segments_verified",
    "elapsed_ms",
];

/// The fields a forwarded event carries beyond those `project_error_fields` checks. Each value is
/// kept only in its closed shape: `code`, `provider`, `operation`, `storage_class`, `stage`,
/// `signal` and the two types of an enrich stop as safe tokens, `limit` as a safe token or a count, `pointer` and `column` of an enrich
/// stop as bounded printable names,
/// counts as unsigned numbers, `spill_configured` as a flag, `object` and `stream` as a printable key, the
/// advice texts (`remedy`, `operator_action`, `warning`) as bounded printable ASCII, and
/// `history_error` as its failure class and counters. A value of another shape is dropped.
fn project_relay_fields(fields: &mut serde_json::Map<String, serde_json::Value>) {
    for key in [
        "code",
        "provider",
        "operation",
        "storage_class",
        "stage",
        "signal",
        "status_class",
        "position",
        "declared_type",
        "found_type",
    ] {
        let valid = fields
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(clyote_core::sources::failure::is_safe_token);
        if !valid {
            fields.remove(key);
        }
    }
    // `limit` is a safe token on the budget events and a count on the enrich stop.
    if fields.get("limit").is_some_and(|value| {
        !(value.is_u64()
            || value
                .as_str()
                .is_some_and(clyote_core::sources::failure::is_safe_token))
    }) {
        fields.remove("limit");
    }
    if fields.get("field").is_some_and(|value| {
        !value
            .as_str()
            .is_some_and(|text| text.starts_with('/') && is_plain_name(text, POINTER_MAX_BYTES))
    }) {
        fields.remove("field");
    }
    if fields.get("pointer").is_some_and(|value| {
        !value
            .as_str()
            .is_some_and(|text| text.starts_with('/') && is_plain_name(text, POINTER_MAX_BYTES))
    }) {
        fields.remove("pointer");
    }
    if fields.get("cursor_field").is_some_and(|value| {
        !value
            .as_str()
            .is_some_and(|text| is_plain_name(text, COLUMN_MAX_BYTES))
    }) {
        fields.remove("cursor_field");
    }
    if fields.get("column").is_some_and(|value| {
        !value
            .as_str()
            .is_some_and(|text| is_plain_name(text, COLUMN_MAX_BYTES))
    }) {
        fields.remove("column");
    }
    for key in [
        "dedup_buffer_limit_bytes",
        "count",
        "needed",
        "deleted",
        "failed",
        "attempt",
        "max_attempts",
        "worker_errors",
        "windows_left",
        "waited_runs",
        "failed_runs",
        "partitions_committed",
        "partitions_remaining",
        "record_ordinal",
        "examined",
        "matching",
        "mismatching",
        "rows_with_nulled_values",
        "nulled_values",
        "nulled_in_other_fields",
        "coerced_values",
        "unresolved",
        "oldest",
        "state_bytes",
        "limit_bytes",
        "failures",
        "items_lost",
        "dropped",
        "suppressed",
    ] {
        if fields.get(key).is_some_and(|value| !value.is_u64()) {
            fields.remove(key);
        }
    }
    if fields
        .get("spill_configured")
        .is_some_and(|value| !value.is_boolean())
    {
        fields.remove("spill_configured");
    }
    for key in ["object", "stream"] {
        if fields.get(key).is_some_and(|value| {
            !value
                .as_str()
                .is_some_and(clyote_core::sources::failure::is_forwardable_file_key)
        }) {
            fields.remove(key);
        }
    }
    for key in ["remedy", "operator_action", "warning"] {
        if fields
            .get(key)
            .is_some_and(|value| !value.as_str().is_some_and(is_advice_text))
        {
            fields.remove(key);
        }
    }
    if let Some(value) = fields.remove("history_error")
        && let serde_json::Value::Object(object) = value
    {
        let kept: serde_json::Map<String, serde_json::Value> = object
            .into_iter()
            .filter(|(name, value)| {
                HISTORY_ERROR_FIELDS.contains(&name.as_str())
                    && match name.as_str() {
                        "failure" => value
                            .as_str()
                            .is_some_and(clyote_core::sources::failure::is_safe_token),
                        _ => value.is_u64(),
                    }
            })
            .collect();
        if !kept.is_empty() {
            fields.insert("history_error".into(), serde_json::Value::Object(kept));
        }
    }
}

/// Whether `text` is 1 to `max` bytes of printable ASCII with no space, so a pointer or a column
/// name leaves as one token and nothing else does.
fn is_plain_name(text: &str, max: usize) -> bool {
    !text.is_empty() && text.len() <= max && text.bytes().all(|byte| byte.is_ascii_graphic())
}

/// Whether `text` may be forwarded as advice: 1 to [`ADVICE_TEXT_MAX_BYTES`] bytes, every byte
/// printable ASCII, so no control character, line break or non-ASCII text reaches a log.
fn is_advice_text(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= ADVICE_TEXT_MAX_BYTES
        && text.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
}

/// Whether `text` may be forwarded as the warning of a source: at most
/// [`SOURCE_WARNING_MAX_BYTES`] bytes and no control character.
fn is_source_warning(text: &str) -> bool {
    text.len() <= SOURCE_WARNING_MAX_BYTES && !text.chars().any(char::is_control)
}

/// Retry telemetry forwards only the closed counter names and unsigned counts, never partition
/// values or arbitrary fields a child might include alongside them.
fn project_partition_retry_fields(fields: &mut serde_json::Map<String, serde_json::Value>) {
    let Some(serde_json::Value::Object(mut report)) = fields.remove("partition_retries") else {
        return;
    };
    let dropped = report.remove("dropped");
    report.retain(|key, value| {
        matches!(
            key.as_str(),
            "retried" | "landed_late" | "owed" | "postponed" | "pending"
        ) && value.as_u64().is_some()
    });
    if let Some(serde_json::Value::Object(mut dropped)) = dropped {
        dropped.retain(|key, value| {
            matches!(key.as_str(), "retention" | "overflow" | "gone" | "disabled")
                && value.as_u64().is_some()
        });
        if !dropped.is_empty() {
            report.insert("dropped".into(), serde_json::Value::Object(dropped));
        }
    }
    fields.insert(
        "partition_retries".into(),
        serde_json::Value::Object(report),
    );
}

/// Reduces `http_error` and `error` to their forwarded keys, and keeps `component`, `step`,
/// `diagnostic`, `transport_kind` and `reason` only when they are closed safe tokens. `file_key`,
/// the key of the object a file-landing refusal names, is kept only when it is 1 to 256 bytes of
/// printable ASCII with no control character. Values of another shape are dropped.
fn project_error_fields(fields: &mut serde_json::Map<String, serde_json::Value>) {
    for (key, keep) in [
        ("http_error", &HTTP_ERROR_FIELDS[..]),
        ("error", &["kind", "retryable", "retry_class"][..]),
    ] {
        if let Some(serde_json::Value::Object(object)) = fields.remove(key) {
            let kept = object
                .into_iter()
                .filter(|(name, _)| keep.contains(&name.as_str()))
                .collect();
            fields.insert(key.into(), serde_json::Value::Object(kept));
        }
    }
    for key in [
        "component",
        "step",
        "diagnostic",
        "transport_kind",
        "reason",
    ] {
        let valid = fields
            .get(key)
            .and_then(serde_json::Value::as_str)
            .is_some_and(clyote_core::sources::failure::is_safe_token);
        if !valid {
            fields.remove(key);
        }
    }
    let forwardable_key = fields
        .get("file_key")
        .and_then(serde_json::Value::as_str)
        .is_some_and(clyote_core::sources::failure::is_forwardable_file_key);
    if !forwardable_key {
        fields.remove("file_key");
    }
}

pub(super) fn project_partition_warning(
    fields: &mut serde_json::Map<String, serde_json::Value>,
    warning_key: &str,
) {
    if fields
        .get("partition_states_evicted")
        .and_then(serde_json::Value::as_u64)
        .is_some_and(|count| count > 0)
    {
        fields.insert(
            warning_key.into(),
            serde_json::json!(clyote_core::execution::PARTITION_STATE_EVICTION_WARNING),
        );
    } else {
        fields.remove("partition_states_evicted");
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/serve/relay_tests.rs"]
mod tests;
