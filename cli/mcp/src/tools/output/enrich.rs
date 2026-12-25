//! The results of the `clyote enrich` tools. Each shape is written from the serializer of its
//! command in `cli/enrich/src/`, and describes what the command prints with `--json` when it
//! succeeds.
//!
//! - `ops_clean` with `cache`: `cache_prune.rs`;
//! - the three taxonomy commands: `taxonomy/propose.rs`, `approve.rs` and `drift.rs`;
//! - a stage in `show pipeline --stage`: `describe.rs` (`stage_value`), `cost.rs` and `limits.rs`.
use serde_json::{Value, json};

use super::{Success, counter, document, object};

/// The tools this file describes: the unit tests of `output.rs` hold it to the catalog.
#[cfg(test)]
pub(super) const NAMES: &[&str] = &[
    "enrich_taxonomy_propose",
    "enrich_taxonomy_approve",
    "enrich_taxonomy_drift",
];

fn string() -> Value {
    json!({"type": "string"})
}

fn nullable_string() -> Value {
    json!({"type": ["string", "null"]})
}

fn nullable_counter() -> Value {
    json!({"type": ["integer", "null"], "minimum": 0})
}

fn number() -> Value {
    json!({"type": "number", "minimum": 0})
}

fn boolean() -> Value {
    json!({"type": "boolean"})
}

/// The rate of one price list, per million tokens: `OperationCost::to_json` in `cost.rs`.
fn rate() -> Value {
    object(
        json!({
            "input_text_per_million": number(),
            "input_audio_per_million": number(),
            "output_per_million": number()
        }),
        &[
            "input_text_per_million",
            "input_audio_per_million",
            "output_per_million",
        ],
    )
}

/// The cost line of one operation: `OperationCost::to_json` in `cost.rs`.
fn cost() -> Value {
    json!({
        "type": "object",
        "description": "The price per million tokens that applies to the operation's model, online and batch apart; `null` for a mode without a declared price.",
        "properties": {
            "model": string(),
            "model_overridden": boolean(),
            "mode": string(),
            "online": {"oneOf": [rate(), {"type": "null"}]},
            "batch": {"oneOf": [rate(), {"type": "null"}]},
            "price_source": nullable_string()
        },
        "required": ["model", "model_overridden", "mode", "online", "batch", "price_source"]
    })
}

/// The three token limits: `View::to_json` in `limits.rs`.
fn limits() -> Value {
    object(
        json!({
            "call": object(
                json!({
                    "max_input_tokens_per_item": nullable_counter(),
                    "max_output_tokens_per_item": counter()
                }),
                &["max_input_tokens_per_item", "max_output_tokens_per_item"],
            ),
            "pipeline": object(
                json!({
                    "key": string(),
                    "max_tokens": nullable_counter(),
                    "period": nullable_string(),
                    "used": nullable_counter(),
                    "remaining": nullable_counter(),
                    "used_usd": number()
                }),
                &["key", "max_tokens", "period", "used", "remaining"],
            ),
            "global": {
                "type": ["object", "null"],
                "properties": {
                    "key": string(),
                    "limit": counter(),
                    "period": nullable_string(),
                    "ledger": string(),
                    "used": nullable_counter(),
                    "remaining": nullable_counter()
                },
                "required": ["key", "limit", "period", "ledger", "used", "remaining"]
            }
        }),
        &["call", "pipeline", "global"],
    )
}

/// What `clyote enrich describe --json` prints: `describe_value` in `describe.rs`.
pub(super) fn describe() -> Value {
    let operation = object(
        json!({
            "name": string(),
            "kind": string(),
            "reads": {"type": "string", "description": "What the operation reads: `audio`, `input.<column>` or `operation.<name>`."},
            "model": string(),
            "cost": cost(),
            "prompt": nullable_string(),
            "instructions": {"type": ["array", "null"], "items": string()}
        }),
        &[
            "name",
            "kind",
            "reads",
            "model",
            "cost",
            "prompt",
            "instructions",
        ],
    );
    let output = object(
        json!({
            "table": string(),
            "pipeline_id": string(),
            "primary_key": {"type": "array", "items": string()},
            "order_by": nullable_string(),
            "operations": {"type": "array", "items": operation},
            "schema": {"type": "object", "description": "The complete schema of the output table."}
        }),
        &[
            "table",
            "pipeline_id",
            "primary_key",
            "operations",
            "schema",
        ],
    );
    let stage = object(
        json!({
            "id": string(),
            "input": object(json!({"stream": string()}), &["stream"]),
            "mode": string(),
            "audio": {"type": "object"},
            "model": object(
                json!({
                    "provider": string(),
                    "project": string(),
                    "location": string(),
                    "name": string(),
                    "thinking_budget": {},
                    "pricing": {
                        "type": ["object", "null"],
                        "properties": {
                            "input_text": number(),
                            "input_audio": number(),
                            "output": number()
                        }
                    }
                }),
                &["provider", "name", "pricing"],
            ),
            "limits": limits(),
            "sends": {"type": "array", "items": string(), "description": "What of an input row goes to the model: column names, `every column`, `the audio file`."},
            "outputs": {"type": "array", "items": output}
        }),
        &["id", "input", "mode", "model", "limits", "outputs"],
    );
    let mut shape = object(
        json!({
            "schema_version": {"const": 1},
            "tool": string(),
            "stages": {"type": "array", "items": stage}
        }),
        &["schema_version", "tool", "stages"],
    );
    shape["description"] =
        json!("What each `clyote enrich` stage reads, calls and writes, and its token limits.");
    shape
}

/// What `clyote ops clean --cache --json` prints: `summary` in `cache_prune.rs`.
pub(super) fn cache_prune() -> Value {
    object(
        json!({
            "pipeline": string(),
            "entries": counter(),
            "live_digests": counter(),
            "unreferenced": counter(),
            "unreferenced_bytes": counter(),
            "retention_days": counter(),
            "deletable": counter(),
            "deleted": counter(),
            "deleting": boolean()
        }),
        &[
            "pipeline",
            "entries",
            "live_digests",
            "unreferenced",
            "unreferenced_bytes",
            "retention_days",
            "deletable",
            "deleted",
            "deleting",
        ],
    )
}

/// What `clyote enrich taxonomy propose --json` prints: `taxonomy/propose.rs`. A draft that
/// exists already (`status` `exists`) is answered with the first five keys and `calls` 0. A plan
/// (`status` `plan`) has no `labels` and no `cost_usd`, and the keys of an estimate.
fn propose() -> Value {
    object(
        json!({
            "pipeline": string(),
            "operation": string(),
            "name": string(),
            "version": counter(),
            "store_object": string(),
            "status": {"type": "string", "description": "`plan` for an answer that called nothing, `proposed` for a new draft, `exists` for one that was there."},
            "host": string(),
            "model": string(),
            "items": counter(),
            "input_tokens": counter(),
            "max_output_tokens": counter(),
            "estimated_usd": number(),
            "approximate": boolean(),
            "ceiling": {"type": "object"},
            "calls": counter(),
            "parent_version": nullable_counter(),
            "labels": {"type": "array", "items": string()},
            "sample": object(
                json!({
                    "seed": counter(),
                    "size": counter(),
                    "texts_found": counter(),
                    "digest": string()
                }),
                &["seed", "size", "texts_found", "digest"],
            ),
            "chunks": counter(),
            "count_token_calls": counter(),
            "cost_usd": number(),
            "cost_unknown": boolean(),
            "draft_file": string(),
            "draft_file_written": boolean(),
            "approve_command": string()
        }),
        &[
            "pipeline",
            "operation",
            "name",
            "version",
            "store_object",
            "status",
            "calls",
        ],
    )
}

/// What `clyote enrich taxonomy approve --json` prints: `taxonomy/approve.rs`.
fn approve() -> Value {
    object(
        json!({
            "status": string(),
            "name": string(),
            "version": counter(),
            "approved_by": string(),
            "approved_at": string(),
            "file": string(),
            "backfill": {
                "type": ["object", "null"],
                "properties": {
                    "pipeline_id": string(),
                    "files": {"type": "array", "items": object(
                        json!({"path": string(), "written": boolean()}),
                        &["path", "written"],
                    )}
                },
                "required": ["pipeline_id", "files"]
            },
            "reclassify_command": {
                "type": ["string", "null"],
                "description": "The run that classifies the rows again, when no backfill Pipeline is written."
            }
        }),
        &[
            "status",
            "name",
            "version",
            "approved_by",
            "approved_at",
            "file",
            "backfill",
            "reclassify_command",
        ],
    )
}

/// What `clyote enrich taxonomy drift --json` prints: `result_value` in `taxonomy/drift.rs`.
fn drift() -> Value {
    object(
        json!({
            "pipeline": string(),
            "operation": string(),
            "version": counter(),
            "next_version": counter(),
            "status": {"type": "string", "description": "`below_min_items`, `within_threshold`, `proposed` or `exists`."},
            "event": {"type": "string", "description": "`not_due`, `not_configured`, `sent` or `failed`."},
            "event_error": string(),
            "store_object": string(),
            "window": object(
                json!({"days": counter(), "from": string(), "to": string()}),
                &["days", "from", "to"],
            ),
            "threshold": number(),
            "min_items": counter(),
            "runs": counter(),
            "classified": counter(),
            "other": counter(),
            "other_rate": number()
        }),
        &[
            "pipeline",
            "operation",
            "version",
            "next_version",
            "status",
            "event",
            "store_object",
            "window",
            "threshold",
            "min_items",
            "runs",
            "classified",
            "other",
            "other_rate",
        ],
    )
}

pub(super) fn success(name: &str) -> Option<Success> {
    Some(document(match name {
        "enrich_taxonomy_propose" => propose(),
        "enrich_taxonomy_approve" => approve(),
        "enrich_taxonomy_drift" => drift(),
        _ => return None,
    }))
}
