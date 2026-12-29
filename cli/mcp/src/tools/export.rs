//! `export`: the committed rows of a pipeline, few enough for an agent to read. The command
//! reads and counts; this keeps the rows inside a size bound, leaves the control columns out
//! unless the call asks for them (by the rule of the command's tables, so
//! `_clyote_enrich_status` stays), and says how many of how many are here.
use std::ffi::{OsStr, OsString};
use std::path::Path;

use clyote_core::output_contract::{COLUMN_PREFIX, PAYLOAD_COLUMN};
use clyote_runtime::table::leave_out_control_columns;
use serde_json::{Map, Value};

use super::{
    Admitted, Arguments, Reply, Server, Stop, clyote_reading, command_report, part_words, words,
};

/// The rows asked of the command when the call names no number.
const DEFAULT_ROWS: u64 = 20;
/// The bytes of rows a result holds when the call names no number.
const DEFAULT_BYTES: u64 = 32 * 1024;

/// The streams the shared limit of rows did not reach, as the command names them.
const NOT_REACHED: &str = "not_reached";
/// Says that there are rows past the ones here, where the command did not count them.
const MORE_ROWS: &str = "more_rows";

/// The argument that keeps the control columns of each row.
const CONTROL_COLUMNS: &str = "control_columns";

pub(super) fn export(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let argv = command(arguments, admitted.pipeline().as_os_str());
    // Only committed rows are read, with what the destinations of the call need and no more.
    let mut reply = command_report(clyote_reading(server, id, admitted, false, argv)?);
    shape(
        &mut reply,
        arguments.number("max_bytes").unwrap_or(DEFAULT_BYTES),
        arguments.value(CONTROL_COLUMNS) == Some(&Value::Bool(true)),
    );
    Ok(reply)
}

/// The words of the `clyote export` that answers a call.
fn command(arguments: &Arguments<'_>, pipeline: &OsStr) -> Vec<OsString> {
    let source = arguments.text("source");
    let kind = if source.is_some() {
        "source"
    } else {
        "pipeline"
    };
    let mut argv = words(&["export", kind, "--jsonl", "--json"]);
    arguments.flag("sample", "--sample", &mut argv);
    // `--stream` names one table of the stage that the position names.
    arguments.flag("stream", "--stream", &mut argv);
    let rows = arguments.number("limit").unwrap_or(DEFAULT_ROWS);
    argv.push(OsString::from(format!("--limit={rows}")));
    // A source is exported with no Pipeline.
    if let Some(source) = source {
        argv.push("--".into());
        argv.push(source.into());
    } else if !pipeline.is_empty() {
        argv.push("--".into());
        let mut named = part_words(arguments, Path::new(pipeline), &["stage"]);
        argv.push(named.pop().unwrap_or_else(|| pipeline.into()));
    }
    argv
}

/// Turn the lines the command printed into `records`, and add `rows_total`.
///
/// The command says on standard error how many of how many rows it printed when it left some
/// out, and which streams have none here. It says nothing when it printed them all, so the total
/// is then the number of its lines.
fn shape(reply: &mut Reply, max_bytes: u64, control_columns: bool) {
    let failed = reply.is_error;
    let Some(body) = reply.body.as_object_mut() else {
        return;
    };
    let Counts {
        total,
        uncounted,
        not_reached,
        sample,
    } = take_counts(body);
    if failed {
        return;
    }
    super::lift_warnings(body);
    if let Some(sample) = sample {
        body.insert("sample".to_owned(), sample);
    }
    if let Some(not_reached) = not_reached {
        body.insert(NOT_REACHED.to_owned(), not_reached);
    }
    let printed: Vec<Value> = match body.remove("output") {
        Some(Value::String(lines)) => lines
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect(),
        Some(record @ Value::Object(_)) => vec![record],
        _ => Vec::new(),
    };
    let cut = body.get("truncated") == Some(&Value::Bool(true));
    let total = total.or_else(|| (!cut && !uncounted).then_some(printed.len() as u64));
    if uncounted {
        body.insert(MORE_ROWS.to_owned(), Value::Bool(true));
    }
    let mut left = max_bytes;
    let mut records = Vec::new();
    for record in printed {
        let record = if control_columns {
            record
        } else {
            without_control_columns(record)
        };
        let size = record.to_string().len() as u64;
        if size > left {
            break;
        }
        left -= size;
        records.push(record);
    }
    body.insert("records".to_owned(), Value::Array(records));
    if let Some(total) = total {
        body.insert("rows_total".to_owned(), Value::from(total));
    }
}

/// What the line of the command that counts the rows says.
#[derive(Default)]
struct Counts {
    total: Option<u64>,
    /// There are more rows than were printed, and the command did not count them.
    uncounted: bool,
    /// The streams it names as not reached.
    not_reached: Option<Value>,
    /// Of a sample, what it says of it.
    sample: Option<Value>,
}

/// Take the line of the command that counts the rows out of the log events.
fn take_counts(body: &mut Map<String, Value>) -> Counts {
    let Some(events) = body.get_mut("events").and_then(Value::as_array_mut) else {
        return Counts::default();
    };
    let Some(at) = events.iter().position(|event| {
        event["printed"].is_u64()
            && event
                .get("total")
                .is_some_and(|total| total.is_u64() || total.is_null())
    }) else {
        return Counts::default();
    };
    let mut counted = events.remove(at);
    if events.is_empty() {
        body.remove("events");
    }
    let not_reached = counted.get_mut(NOT_REACHED).map(Value::take);
    let sample = counted.get_mut("sample").map(Value::take);
    Counts {
        total: counted["total"].as_u64(),
        uncounted: counted["total"].is_null(),
        not_reached,
        sample,
    }
}

/// Leave the columns the writer adds out of a row, as the command's tables do.
fn leave_out_added(row: &mut Map<String, Value>) {
    let mut shown: Vec<String> = row.keys().cloned().collect();
    leave_out_control_columns(&mut shown);
    row.retain(|name, _| shown.contains(name));
}

/// The row as the schema of its stream describes it. A field the schema does not declare is in
/// the control column that keeps the whole record, so it is brought out of it first.
fn without_control_columns(record: Value) -> Value {
    let Value::Object(mut row) = record else {
        return record;
    };
    let whole = match row.get(PAYLOAD_COLUMN) {
        Some(Value::String(text)) => serde_json::from_str(text).ok(),
        other => other.cloned(),
    };
    if let Some(Value::Object(whole)) = whole {
        for (name, value) in whole {
            if !name.starts_with(COLUMN_PREFIX) {
                row.entry(name).or_insert(value);
            }
        }
    }
    leave_out_added(&mut row);
    Value::Object(row)
}

/// The rows a stage's sample prints, without the columns the writer adds to a table.
pub(super) fn drop_sample_control_columns(body: &mut Value) {
    let Some(outputs) = body
        .pointer_mut("/output/outputs")
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    for output in outputs {
        let records = output.get_mut("records").and_then(Value::as_array_mut);
        for record in records.into_iter().flatten() {
            if let Some(row) = record.as_object_mut() {
                leave_out_added(row);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn line(id: u64) -> String {
        json!({
            "_clyote_raw_id": "r",
            "_clyote_record_json": format!("{{\"id\":{id},\"extra\":true}}"),
            "_clyote_enrich_status": "ok",
            "id": id,
        })
        .to_string()
    }

    fn reply(lines: &[String], events: Value) -> Reply {
        let mut body = json!({"exit_code": 0, "output": lines.join("\n")});
        if !events.is_null() {
            body["events"] = events;
        }
        Reply {
            body,
            is_error: false,
        }
    }

    #[test]
    fn the_stage_and_the_stream_of_a_call_reach_the_command() {
        let given = json!({"stage": "facts", "stream": "items"});
        let arguments = Arguments(given.as_object().unwrap());
        assert_eq!(
            command(&arguments, OsStr::new("pipeline.yaml")),
            words(&[
                "export",
                "pipeline",
                "--jsonl",
                "--json",
                "--stream=items",
                "--limit=20",
                "--",
                "pipeline.yaml.transform.facts",
            ])
        );
    }

    #[test]
    fn a_sample_is_exported_by_its_flags_and_said_in_the_answer() {
        let given = json!({"sample": true, "source": "orders-api"});
        let arguments = Arguments(given.as_object().unwrap());
        assert_eq!(
            command(&arguments, OsStr::new("")),
            words(&[
                "export",
                "source",
                "--jsonl",
                "--json",
                "--sample",
                "--limit=20",
                "--",
                "orders-api",
            ])
        );
        // The command writes the line of a sample also when it printed every row.
        let said = json!([{"severity": "INFO", "printed": 1, "total": 1, "message": "m",
                           "sample": {"rows": 1, "complete": false}}]);
        let mut result = reply(&[line(1)], said);
        shape(&mut result, DEFAULT_BYTES, false);
        assert_eq!(result.body["sample"], json!({"rows": 1, "complete": false}));
        assert!(result.body.get("events").is_none(), "{}", result.body);
    }

    #[test]
    fn rows_are_an_array_without_control_columns_and_keep_every_field() {
        let mut result = reply(&[line(1), line(2)], Value::Null);
        shape(&mut result, DEFAULT_BYTES, false);
        // `_clyote_enrich_status` stays: it says whether a row has its answers.
        assert_eq!(
            result.body["records"],
            json!([
                {"_clyote_enrich_status": "ok", "id": 1, "extra": true},
                {"_clyote_enrich_status": "ok", "id": 2, "extra": true},
            ])
        );
        assert_eq!(result.body["rows_total"], 2);
        assert!(result.body.get("output").is_none(), "{}", result.body);

        let mut kept = reply(&[line(1), line(2)], Value::Null);
        shape(&mut kept, DEFAULT_BYTES, true);
        assert_eq!(kept.body["records"][0]["_clyote_raw_id"], "r");
    }

    #[test]
    fn a_stage_sample_shows_rows_without_control_columns() {
        let mut body = json!({"output": {"outputs": [{"table": "t", "rows": 1, "records": [
            {"id": 1, "_clyote_raw_id": "r", "_clyote_record_json": "{\"id\":1}",
             "_clyote_enrich_status": "failed"},
        ]}]}});
        drop_sample_control_columns(&mut body);
        assert_eq!(
            body["output"]["outputs"][0]["records"],
            json!([{"id": 1, "_clyote_enrich_status": "failed"}])
        );
    }

    #[test]
    fn the_total_is_the_one_the_command_counted() {
        let counted = json!([{"severity": "WARNING", "printed": 2, "total": 98, "message": "m"}]);
        let mut result = reply(&[line(1), line(2)], counted);
        shape(&mut result, DEFAULT_BYTES, false);
        assert_eq!(result.body["rows_total"], 98);
        assert!(result.body.get("events").is_none(), "{}", result.body);
    }

    #[test]
    fn the_streams_the_limit_did_not_reach_are_named_in_the_answer() {
        let counted = json!([{"severity": "WARNING", "printed": 2, "total": 9, "message": "m",
                              "not_reached": ["orders", "refunds"]}]);
        let mut result = reply(&[line(1), line(2)], counted);
        shape(&mut result, DEFAULT_BYTES, false);
        assert_eq!(result.body["not_reached"], json!(["orders", "refunds"]));
        assert_eq!(result.body["rows_total"], 9);
        assert!(result.body.get("events").is_none(), "{}", result.body);
    }

    #[test]
    fn rows_stop_at_the_size_bound() {
        let lines: Vec<String> = (1..=5).map(line).collect();
        let one = without_control_columns(serde_json::from_str(&lines[0]).unwrap())
            .to_string()
            .len() as u64;
        let mut result = reply(&lines, Value::Null);
        shape(&mut result, 2 * one, false);
        assert_eq!(result.body["records"].as_array().unwrap().len(), 2);
        assert_eq!(result.body["rows_total"], 5);

        let mut none = reply(&lines, Value::Null);
        shape(&mut none, one - 1, false);
        assert_eq!(none.body["records"], json!([]));
        assert_eq!(none.body["rows_total"], 5);
    }

    #[test]
    fn a_cut_output_without_a_count_claims_no_total() {
        let mut result = reply(&[line(1), line(2)], Value::Null);
        result.body["truncated"] = json!(true);
        shape(&mut result, DEFAULT_BYTES, false);
        assert!(result.body.get("rows_total").is_none(), "{}", result.body);
    }

    #[test]
    fn a_warning_about_the_rows_is_lifted_beside_them() {
        let counted = json!([
            {"severity": "WARNING", "message": "3 numbers", "rounded": {"values": 3}},
            {"severity": "WARNING", "printed": 2, "total": 9, "message": "m"},
        ]);
        let mut result = reply(&[line(1), line(2)], counted);
        shape(&mut result, DEFAULT_BYTES, false);
        assert_eq!(result.body["warnings"], json!(["3 numbers"]));
        assert_eq!(result.body["rows_total"], 9);
        assert!(result.body.get("events").is_none(), "{}", result.body);
    }

    #[test]
    fn rows_that_were_not_counted_have_no_total_and_are_said_to_be_more() {
        let counted = json!([{"severity": "WARNING", "printed": 2, "total": null, "message": "m",
                              "not_reached": ["refunds"]}]);
        let mut result = reply(&[line(1), line(2)], counted);
        shape(&mut result, DEFAULT_BYTES, false);
        assert_eq!(result.body["more_rows"], true);
        assert!(result.body.get("rows_total").is_none(), "{}", result.body);
        assert_eq!(result.body["not_reached"], json!(["refunds"]));
        assert!(result.body.get("events").is_none(), "{}", result.body);
    }

    #[test]
    fn a_failed_export_keeps_what_the_command_said() {
        let body = json!({"exit_code": 1, "diagnostics": [{"code": "pipeline_not_found"}]});
        let mut result = Reply {
            body: body.clone(),
            is_error: true,
        };
        shape(&mut result, DEFAULT_BYTES, false);
        assert_eq!(result.body, body);
    }
}
