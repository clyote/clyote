//! Which values a run wrote as null, and how to find their rows: the `null_values` of a run's JSON
//! result and of its status, and the lines a person reads. Counts, reasons, declared field names
//! and row ids only, never a value (see [`clyote_core::execution::StreamNulls`]).
use clyote_core::ValidatedConfiguration;
use clyote_core::commit::stream_label;
use clyote_core::execution::{NullReason, NullsRecord, SchemaValidation, StreamNulls};
use clyote_core::output_contract::RAW_ID_COLUMN;
use clyote_runtime::table;
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The most field lines the summary of a run prints for one stream.
const SUMMARY_LINES: usize = 5;
/// The most row ids a line of the summary names; `show run` names every one kept.
const SUMMARY_IDS: usize = 3;

/// What a run wrote as null, by stream key.
pub(crate) type Nulls = BTreeMap<String, StreamNulls>;

/// The reason in the words of a sentence.
fn phrase(reason: NullReason) -> &'static str {
    match reason {
        NullReason::TypeMismatch => "not the declared type",
        NullReason::InvalidDate => "not a date or time",
        NullReason::OutOfRange => "a number or date the row cannot hold",
        NullReason::Unreadable => "the source holds an error in its place",
        NullReason::NotSent => "not sent by the source",
    }
}

/// The table `clyote query` reads the stream of `key` under, when it can: the destination is one it
/// reads and the stream's name is a lower-case identifier no other selected stream has.
fn queried_table(loaded: &ValidatedConfiguration, key: &str) -> Option<String> {
    if !super::run::exports(&loaded.destination_type) {
        return None;
    }
    let name_of = |key: &str| {
        serde_json::from_str::<(Option<String>, String)>(key)
            .ok()
            .map(|(_, name)| name)
    };
    let name = name_of(key)?;
    let mut chars = name.chars();
    let identifier = matches!(chars.next(), Some(c) if c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    let alone = loaded
        .plan
        .selected_stream_descriptors()
        .iter()
        .filter(|stream| name_of(&stream.stream_key).as_ref() == Some(&name))
        .count()
        == 1;
    (identifier && alone).then_some(name)
}

/// The command that reads the rows of `ids` in `table`.
fn query_command(pipeline: &str, table: &str, ids: &[String]) -> String {
    let ids = ids
        .iter()
        .map(|id| format!("'{}'", id.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(",");
    format!(
        "{} query pipeline {pipeline} \"SELECT * FROM {table} WHERE {RAW_ID_COLUMN} IN ({ids})\"",
        clyote_core::product::command::CLI
    )
}

/// What the run of `loaded` wrote as null, from what it validated.
pub(crate) fn of_run(
    loaded: &ValidatedConfiguration,
    validations: &BTreeMap<String, SchemaValidation>,
) -> Nulls {
    validations
        .iter()
        .filter_map(|(key, validation)| {
            let nulls = StreamNulls::of(&validation.replaced, loaded.plan.deduplicates(key))?;
            Some((key.clone(), nulls))
        })
        .collect()
}

/// Say for each field the command that finds its rows, naming the Pipeline as `pipeline`.
pub(crate) fn with_commands(
    mut nulls: Nulls,
    loaded: &ValidatedConfiguration,
    pipeline: &str,
) -> Nulls {
    for (key, stream) in &mut nulls {
        let Some(table) = queried_table(loaded, key) else {
            continue;
        };
        for field in &mut stream.fields {
            if !field.raw_ids.is_empty() {
                field.find_rows = Some(query_command(pipeline, &table, &field.raw_ids));
            }
        }
    }
    nulls
}

/// Add the values written as null to a run result or status as `null_values`, by stream key.
pub(crate) fn mark_result(value: &mut Value, nulls: &Nulls) {
    if !nulls.is_empty() {
        value["null_values"] = json!(nulls);
    }
}

/// How a line says where the rows of one field are: the command that reads them, their ids where no
/// command can, or that they cannot be named.
fn rows_of(command: Option<&str>, ids: &[String]) -> String {
    match command {
        _ if ids.is_empty() => "The rows cannot be named here.".to_owned(),
        Some(command) => format!("Find the rows: {command}"),
        None => format!(
            "Find them in the destination by {RAW_ID_COLUMN}: {}",
            ids.join(", ")
        ),
    }
}

/// One line for each field of a stream, at most `lines`.
fn field_lines(stream: &StreamNulls, lines: usize) -> Vec<String> {
    stream
        .fields
        .iter()
        .take(lines)
        .map(|field| {
            let replaced_later = if stream.deduplicated && !field.raw_ids.is_empty() {
                " (a later row with the same key may have replaced it)"
            } else {
                ""
            };
            // A field name came from a source: no control character of it reaches a terminal.
            table::clean(&format!(
                "  {}: {} value(s) written as null ({}). {}{replaced_later}",
                field.field,
                field.count,
                phrase(field.reason),
                rows_of(field.find_rows.as_deref(), &field.raw_ids),
            ))
        })
        .collect()
}

/// Keep of each field the rows the summary of a run names, before their command is written.
pub(crate) fn cut_for_summary(mut nulls: Nulls) -> Nulls {
    for stream in nulls.values_mut() {
        for field in &mut stream.fields {
            field.raw_ids.truncate(SUMMARY_IDS);
        }
    }
    nulls
}

/// The lines under the warning of one stream in the summary of a run; `show_run` is the command
/// that shows the run, with the fields this leaves out.
pub(crate) fn summary_lines(stream: &StreamNulls, show_run: &str) -> Vec<String> {
    let mut lines = field_lines(stream, SUMMARY_LINES);
    let more = stream
        .fields
        .len()
        .saturating_sub(SUMMARY_LINES)
        .saturating_add(stream.other_fields);
    if more > 0 {
        lines.push(format!("  and {more} more field(s): {show_run}"));
    }
    lines
}

/// The command that shows one run of the Pipeline named `pipeline`.
pub(crate) fn show_run_command(pipeline: &str, run_id: &str) -> String {
    format!(
        "{} show run {run_id} --pipeline {pipeline}",
        clyote_core::product::command::CLI
    )
}

/// What one run of the CLI says about the values it wrote as null.
pub(crate) struct RunNulls {
    /// With every row id kept, for the JSON result.
    all: Nulls,
    /// With the few the summary names.
    summary: Nulls,
    show_run: String,
}

impl RunNulls {
    /// From what the run `run_id` of `loaded` validated, naming the Pipeline as the command that
    /// ran it did.
    pub(crate) fn of(
        loaded: &ValidatedConfiguration,
        validations: &BTreeMap<String, SchemaValidation>,
        pipeline: Option<&std::path::Path>,
        run_id: &str,
    ) -> Self {
        let nulls = of_run(loaded, validations);
        let pipeline = pipeline
            .map(super::run::status_argument)
            .unwrap_or_default();
        Self {
            summary: with_commands(cut_for_summary(nulls.clone()), loaded, &pipeline),
            all: with_commands(nulls, loaded, &pipeline),
            show_run: show_run_command(&pipeline, run_id),
        }
    }

    pub(crate) fn mark_result(&self, value: &mut Value) {
        mark_result(value, &self.all);
    }

    /// The lines under the warning of the stream of `key` in the summary.
    pub(crate) fn lines(&self, key: &str) -> Vec<String> {
        self.summary
            .get(key)
            .map(|stream| summary_lines(stream, &self.show_run))
            .unwrap_or_default()
    }
}

/// Add `null_values` to the status of a run that succeeded, from the record it kept.
pub(crate) fn add_to_status(
    control: &mut (impl clyote_core::commit::CommitControlPort + ?Sized),
    loaded: &ValidatedConfiguration,
    pipeline: &str,
    status: &mut Value,
) {
    if status["state"] != "succeeded" {
        return;
    }
    let Some(record) = status["run_id"].as_str().and_then(|run_id| {
        NullsRecord::read(
            control,
            &loaded.pipeline_id,
            run_id,
            std::time::Duration::from_secs(10),
        )
    }) else {
        return;
    };
    mark_result(status, &with_commands(record.streams, loaded, pipeline));
}

/// The human lines of the `null_values` of a status.
pub(crate) fn status_lines(status: &Value) -> Vec<String> {
    let Ok(nulls) = serde_json::from_value::<Nulls>(status["null_values"].clone()) else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    for (key, stream) in &nulls {
        let stream_name = stream_label(key);
        if stream.rows > 0 {
            lines.push(format!(
                "Values written as null in {stream_name}: {} record(s).",
                stream.rows
            ));
            lines.extend(field_lines(stream, usize::MAX));
        }
        if stream.other_fields > 0 {
            lines.push(format!(
                "  and {} more field(s) with {} value(s), not listed.",
                stream.other_fields, stream.other_values
            ));
        }
        for (field, count) in &stream.null_in_source {
            lines.push(format!(
                "Null at the source in {stream_name}, in a field that does not declare it: {field}, {count} value(s)."
            ));
        }
        if stream.other_null_in_source > 0 {
            lines.push(format!(
                "Null at the source in {stream_name}: {} more value(s) in other fields.",
                stream.other_null_in_source
            ));
        }
    }
    if nulls.values().any(|stream| stream.rows > 0) {
        lines.push("A later row or run may have replaced a row named above.".to_owned());
    }
    lines.iter().map(|line| table::clean(line)).collect()
}

#[cfg(test)]
#[path = "../../tests/unit/commands/nulls.rs"]
mod tests;
