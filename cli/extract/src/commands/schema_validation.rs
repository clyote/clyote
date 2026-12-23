//! How the CLI shows what a run validated of each stream's records (see
//! `clyote_core::execution::SchemaValidation`): the object a run result carries, the structured
//! event a run writes per stream, and the line a person reads. Counters and declared field names
//! only, never a value.
use clyote_core::ValidatedConfiguration;
use clyote_core::execution::SchemaValidation;
use clyote_runtime::result::Console;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// What the run of `loaded` validated, by stream key, unless the outcome was a stored one answered
/// again, which did no new work. A stream the run validated nothing of is absent.
pub(crate) fn last(
    loaded: &ValidatedConfiguration,
    reused: bool,
) -> BTreeMap<String, SchemaValidation> {
    if reused {
        return BTreeMap::new();
    }
    loaded.plan.schema_validations_by_stream()
}

/// The structured event of one stream's validation in a run: how many records were examined, how
/// many matched the declared schema, and how many values the mapper wrote as null (by declared
/// field, the 20 with most). `WARNING` when a record did not match or a value was written as null.
pub(crate) fn event(
    run_id: &str,
    pipeline_id: &str,
    stream: &str,
    validation: &SchemaValidation,
) -> Value {
    json!({
        "severity": if validation.found_problems() { "WARNING" } else { "INFO" },
        "message": "clyote_schema_validation",
        "run_id": run_id,
        "pipeline_id": pipeline_id,
        "stream": stream,
        "examined": validation.examined,
        "matching": validation.matching,
        "mismatching": validation.mismatching,
        "rows_with_nulled_values": validation.rows_with_nulled_values,
        "nulled_values": validation.nulled_values(),
        "nulled_by_field": validation.nulled_by_field,
        "nulled_in_other_fields": validation.nulled_in_other_fields,
    })
}

/// The events of a run, one per stream that examined a record or had a value written as null.
pub(crate) fn events(
    run_id: &str,
    pipeline_id: &str,
    validations: &BTreeMap<String, SchemaValidation>,
) -> Vec<Value> {
    validations
        .iter()
        .filter(|(_, validation)| validation.examined > 0 || validation.rows_with_nulled_values > 0)
        .map(|(stream, validation)| event(run_id, pipeline_id, stream, validation))
        .collect()
}

/// Add the numbers to a run result as `schema_validation`, by stream key.
pub(crate) fn mark_result(value: &mut Value, validations: &BTreeMap<String, SchemaValidation>) {
    if !validations.is_empty() {
        value["schema_validation"] = json!(validations);
    }
}

/// One line per stream that had a record that did not match its declared schema or a value written
/// as null, each followed by the lines `of_stream` gives for it; a clean run prints nothing.
pub(crate) fn print_lines(
    console: &mut dyn Console,
    validations: &BTreeMap<String, SchemaValidation>,
    of_stream: &dyn Fn(&str) -> Vec<String>,
) {
    for (stream, validation) in validations
        .iter()
        .filter(|(_, validation)| validation.found_problems())
    {
        let nulled = format!(
            "{} record(s) had a value written as null ({} value(s))",
            validation.rows_with_nulled_values,
            validation.nulled_values(),
        );
        // A database or file source declares no schema its records are examined against.
        let examined = if validation.examined == 0 {
            String::new()
        } else {
            format!(
                "{} of {} record(s) did not match the declared schema; ",
                validation.mismatching, validation.examined,
            )
        };
        console.out(&format!(
            "Schema validation warning: {}: {examined}{nulled}.",
            clyote_core::commit::stream_label(stream),
        ));
        for line in of_stream(stream) {
            console.out(&line);
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/schema_validation.rs"]
mod tests;
