//! The shape of a `transform` stage in `show pipeline --stage`, written from the serializer of
//! `cli/transform/src/describe.rs` (`describe_value`).
use serde_json::{Value, json};

use super::{counter, object};

fn string() -> Value {
    json!({"type": "string"})
}

fn nullable_string() -> Value {
    json!({"type": ["string", "null"]})
}

/// What `clyote transform describe --json` prints: `describe_value` in `describe.rs`.
pub(super) fn describe() -> Value {
    let input = object(
        json!({
            "relation": string(),
            "origin_pipeline": nullable_string(),
            "stream": string()
        }),
        &["relation", "origin_pipeline", "stream"],
    );
    let output = object(
        json!({
            "table": string(),
            "sql": string(),
            "primary_key": {"type": "array", "items": string()},
            "order_by": nullable_string(),
            "schema": {"description": "The declared schema of the output table; `null` when none is declared."},
            "pipeline_id": string()
        }),
        &[
            "table",
            "sql",
            "primary_key",
            "order_by",
            "schema",
            "pipeline_id",
        ],
    );
    let stage = object(
        json!({
            "id": string(),
            "inputs": {"type": "array", "items": input},
            "outputs": {"type": "array", "items": output}
        }),
        &["id", "inputs", "outputs"],
    );
    let mut shape = object(
        json!({
            "schema_version": {"const": 1},
            "tool": string(),
            "stages": {"type": "array", "items": stage}
        }),
        &["schema_version", "tool", "stages"],
    );
    shape["description"] = json!("What each `clyote transform` stage reads and writes.");
    shape
}
