//! `query`: one SELECT over the committed tables of a pipeline, or, with none, the list of them.
//! The command reads every row the SQL asks for and counts them. This keeps the rows inside a size
//! bound, leaves out the columns the writer adds unless the SQL names them (by the rule of
//! `export`, so `_clyote_enrich_status` stays), and says how many of how many are here.
use std::ffi::{OsStr, OsString};

use clyote_runtime::table::leave_out_control_columns;
use serde_json::{Map, Value};

use super::{
    Admitted, Arguments, ChildEnvironment, Reply, Server, Stop, clyote_with, command_report, words,
};

/// The rows asked of the command when the call names no number.
const DEFAULT_ROWS: u64 = 50;
/// The bytes of rows a result holds when the call names no number.
const DEFAULT_BYTES: u64 = 32 * 1024;

pub(super) fn query(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let sql = arguments.text("sql");
    let argv = command(arguments, admitted.pipeline().as_os_str(), sql);
    // Only committed tables are read, so the command gets no credential of a source.
    let captured = clyote_with(server, id, admitted, ChildEnvironment::Companion, argv)?;
    let mut reply = command_report(captured);
    shape(
        &mut reply,
        sql.unwrap_or_default(),
        arguments.number("max_bytes").unwrap_or(DEFAULT_BYTES),
    );
    Ok(reply)
}

/// The words of the `clyote query` that answers a call. The SQL is one word after `--`, so it is
/// read by no shell and is never taken for a flag. With `source` there is no Pipeline: the one
/// word is the SQL. With no SQL the command lists the tables.
fn command(arguments: &Arguments<'_>, pipeline: &OsStr, sql: Option<&str>) -> Vec<OsString> {
    let source = arguments.text("source");
    let kind = if source.is_some() {
        "source"
    } else {
        "pipeline"
    };
    let mut argv = words(&["query", kind, "--json"]);
    let rows = arguments.number("max_records").unwrap_or(DEFAULT_ROWS);
    argv.push(OsString::from(format!("--show={rows}")));
    arguments.flag("sample", "--sample", &mut argv);
    argv.push("--".into());
    if let Some(source) = source {
        argv.push(source.into());
    } else if !pipeline.is_empty() {
        argv.push(pipeline.into());
    }
    argv.extend(sql.map(OsString::from));
    argv
}

/// Lift what the command printed into `columns`, `records` and `rows_total`, or, of a list, into
/// `tables`. A result past the server's limit of output is cut and arrives with no document, so
/// there is nothing to lift.
fn shape(reply: &mut Reply, sql: &str, max_bytes: u64) {
    if reply.is_error {
        return;
    }
    let Some(body) = reply.body.as_object_mut() else {
        return;
    };
    if body
        .get("output")
        .is_some_and(|output| output["tables"].is_array())
    {
        let mut output = body.remove("output").unwrap_or_default();
        for key in ["sample", "tables"] {
            if let Some(value) = output.get_mut(key).map(Value::take) {
                body.insert(key.to_owned(), value);
            }
        }
        return;
    }
    let Some((names, printed, total)) = body.get("output").and_then(|output| {
        Some((
            output.get("columns")?.as_array()?.clone(),
            output.get("records")?.as_array()?.clone(),
            output.get("rows")?.as_u64()?,
        ))
    }) else {
        return;
    };
    let columns = shown(&names, sql);
    let output = body.remove("output");
    if let Some(sample) = output.and_then(|mut output| output.get_mut("sample").map(Value::take)) {
        body.insert("sample".to_owned(), sample);
    }
    body.insert("records".to_owned(), bounded(printed, &columns, max_bytes));
    body.insert("columns".to_owned(), Value::from(columns));
    body.insert("rows_total".to_owned(), Value::from(total));
}

/// The columns of a result without those the writer adds that the SQL does not name.
fn shown(names: &[Value], sql: &str) -> Vec<String> {
    let names: Vec<String> = names
        .iter()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect();
    let mut own = names.clone();
    leave_out_control_columns(&mut own);
    let sql = sql.to_lowercase();
    names
        .into_iter()
        .filter(|name| own.contains(name) || sql.contains(&name.to_lowercase()))
        .collect()
}

/// The first of `printed` that fit in `max_bytes`, each with the columns of `columns` only.
fn bounded(printed: Vec<Value>, columns: &[String], max_bytes: u64) -> Value {
    let mut left = max_bytes;
    let mut records = Vec::new();
    for mut record in printed {
        if let Some(row) = record.as_object_mut() {
            let kept: Map<String, Value> = std::mem::take(row)
                .into_iter()
                .filter(|(name, _)| columns.contains(name))
                .collect();
            *row = kept;
        }
        let size = record.to_string().len() as u64;
        if size > left {
            break;
        }
        left -= size;
        records.push(record);
    }
    Value::Array(records)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn reply(output: Value) -> Reply {
        Reply {
            body: json!({"exit_code": 0, "output": output}),
            is_error: false,
        }
    }

    #[test]
    fn sql_is_one_word_that_cannot_be_a_flag() {
        let given = json!({"max_records": 2});
        let arguments = Arguments(given.as_object().unwrap());
        assert_eq!(
            command(
                &arguments,
                OsStr::new("pipeline.yaml"),
                Some("--file=x; SELECT 1")
            ),
            words(&[
                "query",
                "pipeline",
                "--json",
                "--show=2",
                "--",
                "pipeline.yaml",
                "--file=x; SELECT 1",
            ])
        );
    }

    #[test]
    fn a_sample_is_asked_by_its_flags_and_a_source_without_a_pipeline() {
        let given = json!({"sample": true, "source": "orders-api"});
        let arguments = Arguments(given.as_object().unwrap());
        assert_eq!(
            command(&arguments, OsStr::new(""), Some("SELECT 1")),
            words(&[
                "query",
                "source",
                "--json",
                "--show=50",
                "--sample",
                "--",
                "orders-api",
                "SELECT 1",
            ])
        );
        let mut result = reply(json!({
            "columns": ["id"],
            "rows": 1,
            "records": [{"id": 1}],
            "sample": {"rows": 1, "complete": false},
        }));
        shape(&mut result, "SELECT id FROM orders", DEFAULT_BYTES);
        assert_eq!(result.body["sample"], json!({"rows": 1, "complete": false}));
    }

    #[test]
    fn with_no_sql_the_command_lists_the_tables_and_the_list_is_lifted() {
        let given = json!({});
        let arguments = Arguments(given.as_object().unwrap());
        assert_eq!(
            command(&arguments, OsStr::new("pipeline.yaml"), None),
            words(&[
                "query",
                "pipeline",
                "--json",
                "--show=50",
                "--",
                "pipeline.yaml"
            ])
        );
        let mut result = reply(json!({
            "tables": [{"name": "raw.items", "rows": 2}],
            "sample": {"rows": 2},
        }));
        shape(&mut result, "", DEFAULT_BYTES);
        assert_eq!(
            result.body,
            json!({
                "exit_code": 0,
                "tables": [{"name": "raw.items", "rows": 2}],
                "sample": {"rows": 2},
            })
        );
    }

    #[test]
    fn a_result_is_lifted_without_the_columns_the_writer_adds() {
        let mut result = reply(json!({
            "columns": ["_clyote_raw_id", "_clyote_enrich_status", "id"],
            "rows": 3,
            "records": [{"_clyote_raw_id": "r", "_clyote_enrich_status": "ok", "id": 1}],
            "truncated": true,
        }));
        shape(&mut result, "SELECT * FROM items", DEFAULT_BYTES);
        assert_eq!(
            result.body,
            json!({
                "exit_code": 0,
                "columns": ["_clyote_enrich_status", "id"],
                "records": [{"_clyote_enrich_status": "ok", "id": 1}],
                "rows_total": 3,
            })
        );
    }

    #[test]
    fn a_column_the_sql_names_stays_and_the_bytes_bound_the_rows() {
        let mut result = reply(json!({
            "columns": ["_clyote_raw_id"],
            "rows": 2,
            "records": [{"_clyote_raw_id": "a"}, {"_clyote_raw_id": "b"}],
            "truncated": false,
        }));
        let one = json!({"_clyote_raw_id": "a"}).to_string().len() as u64;
        shape(&mut result, "SELECT _clyote_raw_id FROM items", one);
        assert_eq!(result.body["columns"], json!(["_clyote_raw_id"]));
        assert_eq!(result.body["records"], json!([{"_clyote_raw_id": "a"}]));
        assert_eq!(result.body["rows_total"], 2);
    }

    #[test]
    fn a_failure_is_left_as_the_command_said_it() {
        let mut result = reply(json!({"status": "failed"}));
        result.is_error = true;
        let said = result.body.clone();
        shape(&mut result, "SELECT 1", DEFAULT_BYTES);
        assert_eq!(result.body, said);
    }
}
