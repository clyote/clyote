//! What an agent reads first of a result: the status, the rows, the cause of a failure and the
//! next step. Digests and memory estimates are left out unless the call asks for `details`.
use serde_json::{Map, Value, json};

use super::Reply;
use crate::report::output_codes;

/// The keys that lead the text of a result, in this order.
pub(crate) const LEADING: [&str; 4] = ["status", "rows", "cause", "next"];

/// The argument that keeps the digests and estimates of a result.
pub(super) const DETAILS: &str = "details";

/// Add the leading keys to `reply`, the result of tool `name`, and leave out what only `details`
/// asks for. `detailed` is whether the tool takes that argument.
pub(super) fn summarize(
    name: &str,
    detailed: bool,
    effects_allowed: bool,
    arguments: &Map<String, Value>,
    reply: &mut Reply,
) {
    let Some(body) = reply.body.as_object_mut() else {
        return;
    };
    if detailed
        && arguments.get(DETAILS) != Some(&Value::Bool(true))
        && let Some(output) = body.get_mut("output")
    {
        prune(output);
    }
    let timed_out = body.get("timed_out") == Some(&Value::Bool(true));
    let status = if !reply.is_error {
        "ok"
    } else if timed_out {
        "timed_out"
    } else if body.contains_key("exit_code") {
        "failed"
    } else {
        "refused"
    };
    let rows = rows(name, body);
    let cause = reply
        .is_error
        .then(|| cause(&reply.body, arguments))
        .flatten();
    let next = next(name, status, effects_allowed, arguments, &reply.body);
    let Some(body) = reply.body.as_object_mut() else {
        return;
    };
    body.insert("status".to_owned(), Value::from(status));
    if let Some(rows) = rows {
        body.insert("rows".to_owned(), Value::from(rows));
    }
    if let Some(cause) = cause {
        body.insert("cause".to_owned(), cause);
    }
    if let Some(next) = next {
        body.insert("next".to_owned(), Value::from(next));
    }
}

/// Take the digests and memory estimates out of a command's output.
fn prune(value: &mut Value) {
    match value {
        Value::Object(object) => {
            object.retain(|key, _| {
                !(key == "sha256"
                    || key.ends_with("_sha256")
                    || key == "memory_estimate"
                    || key == "destination_buffer_peak_bytes")
            });
            object.values_mut().for_each(prune);
        }
        Value::Array(items) => items.iter_mut().for_each(prune),
        _ => {}
    }
}

/// The rows a call read or wrote, when its command says.
fn rows(name: &str, body: &Map<String, Value>) -> Option<u64> {
    let output = body.get("output");
    match name {
        "sample" | "check" => body
            .get("records_read")
            .or_else(|| output?.get("records"))?
            .as_u64(),
        "run" => Some(
            output?
                .get("outputs")?
                .as_array()?
                .iter()
                .filter_map(|item| item.get("records")?.as_u64())
                .sum(),
        ),
        "list_runs" | "show_run" | "status" => {
            let output = output?;
            output
                .get("rows")
                .or_else(|| output.pointer("/runs/0/rows"))?
                .as_u64()
        }
        _ => None,
    }
}

/// The first diagnostic of a failure: its code, where it is and what to do.
fn cause(body: &Value, arguments: &Map<String, Value>) -> Option<Value> {
    let listed = body["diagnostics"]
        .as_array()
        .into_iter()
        .chain(body["output"]["diagnostics"].as_array())
        .flatten()
        .find(|item| item["code"].is_string());
    let diagnostic = match listed {
        Some(diagnostic) => diagnostic.clone(),
        None => match output_codes(body).first() {
            Some(code) => json!({"code": code, "message": body["output"]["message"]}),
            None => return None,
        },
    };
    let code = diagnostic["code"].as_str()?;
    let mut cause = json!({"code": code});
    if let Some(message) = diagnostic["message"].as_str() {
        cause["message"] = Value::from(message);
    }
    let path = diagnostic["path"].as_str().filter(|path| !path.is_empty());
    // A refusal of the server points at an argument of the call; a command points into one of the
    // documents of the Pipeline, by its kind.
    let file = match path.and_then(|path| path.strip_prefix("/arguments/")) {
        Some(argument) => arguments.get(argument).and_then(Value::as_str),
        None => match diagnostic["document"].as_str() {
            None | Some("pipeline") => arguments.get("pipeline").and_then(Value::as_str),
            Some(kind) => {
                cause["document"] = Value::from(kind);
                None
            }
        },
    };
    if let Some(file) = file {
        cause["file"] = Value::from(file);
    }
    if let Some(path) = path {
        cause["key"] = Value::from(path);
    }
    let fix = diagnostic["hint"].as_str().or_else(|| {
        clyote_core::diagnostic_registry::lookup(code).map(|entry| entry.action.as_ref())
    });
    if let Some(fix) = fix {
        cause["fix"] = Value::from(fix);
    }
    Some(cause)
}

/// The one step that usually comes next.
fn next(
    name: &str,
    status: &str,
    effects_allowed: bool,
    arguments: &Map<String, Value>,
    body: &Value,
) -> Option<&'static str> {
    let asked = |argument| arguments.get(argument) == Some(&Value::Bool(true));
    let planned = asked("plan");
    let writes = matches!(name, "run" | "repair" | "reset_state") && !planned;
    Some(match (status, name) {
        ("timed_out", _) if writes => "Call status before running again: the run may have written.",
        ("failed", _) => "Fix the cause, then call this tool again.",
        ("ok", "create_manifest") if asked("from_registry") => "Call create_pipeline.",
        ("ok", "create_manifest") => {
            "Save `manifest` as manifests/<name>/manifest.yaml, then call create_pipeline."
        }
        ("ok", "detect_pagination" | "infer_schema") => {
            "Save `manifest` over the manifest file, then call validate."
        }
        ("ok", "create_pipeline" | "create_stage") => "Call validate, then sample.",
        ("ok", "validate") => "Call sample.",
        ("ok", "sample") if effects_allowed => {
            "Compare the rows with the API. run writes: ask the person first."
        }
        ("ok", "sample") => {
            "Compare the rows with the API. To write, the person runs the pipeline."
        }
        ("ok", "repair") if planned => {
            "Nothing was written. Ask the person, then call repair with the `run_arguments`."
        }
        ("ok", "run" | "reset_state") if planned => {
            "Nothing was written. Ask the person before the call without `plan`."
        }
        ("ok", "run") if body["output"]["windows_remaining"] == true => {
            "Call run again for the windows that remain."
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summarized(name: &str, arguments: Value, body: Value, is_error: bool) -> Value {
        let mut reply = Reply { body, is_error };
        summarize(name, true, true, arguments.as_object().unwrap(), &mut reply);
        reply.body
    }

    #[test]
    fn a_run_says_its_rows_and_keeps_digests_for_details() {
        let body = json!({"exit_code": 0, "output": {
            "status": "succeeded",
            "memory_estimate": {"peak_bytes": 1},
            "outputs": [{"records": 3, "sha256": "a"}, {"records": 4, "sha256": "b"}],
        }});
        let short = summarized("run", json!({}), body.clone(), false);
        assert_eq!(short["status"], "ok");
        assert_eq!(short["rows"], 7);
        assert!(short["output"].get("memory_estimate").is_none());
        assert!(short["output"]["outputs"][0].get("sha256").is_none());
        let long = summarized("run", json!({"details": true}), body.clone(), false);
        assert_eq!(long["output"], body["output"]);
    }

    #[test]
    fn a_failure_names_the_file_the_key_and_the_fix() {
        let body = json!({"exit_code": 2, "diagnostics": [{
            "code": "CLY-DOCUMENT-UNKNOWN-FIELD", "document": "pipeline", "path": "/foo",
            "message": "Unknown field.", "hint": "Remove it."
        }]});
        let result = summarized("validate", json!({"pipeline": "p.yaml"}), body, true);
        assert_eq!(result["status"], "failed");
        assert_eq!(
            result["cause"],
            json!({"code": "CLY-DOCUMENT-UNKNOWN-FIELD", "message": "Unknown field.",
                   "file": "p.yaml", "key": "/foo", "fix": "Remove it."})
        );
        let refused = json!({"diagnostics": [{
            "code": "CLY-MCP-ARGUMENT-INVALID", "path": "/arguments/pipeline", "message": "m"
        }]});
        let result = summarized("sample", json!({"pipeline": "../x"}), refused, true);
        assert_eq!(result["status"], "refused");
        assert_eq!(result["cause"]["file"], "../x");
        assert!(result["cause"]["fix"].is_string(), "{result}");
        assert!(result.get("next").is_none(), "{result}");
    }
}
