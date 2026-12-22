//! What an agent reads first of a result: the status, the rows, the cause of a failure and the
//! next step. Digests and memory estimates are left out unless the call asks for `details`.
use clyote_core::commit::stream_label;
use clyote_runtime::exit::EXIT_RETRY_LATER;
use serde_json::{Map, Value, json};

use super::Reply;
use crate::report::output_codes;

/// The keys that lead the text of a result, in this order.
pub(crate) const LEADING: [&str; 6] = ["status", "rows", "rows_total", "cause", "stages", "next"];

/// The argument that keeps the digests and estimates of a result.
pub(super) const DETAILS: &str = "details";

/// The code of a run whose extraction committed and a stage failed.
const RUN_STAGE_FAILED: &str = "CLY-RUN-STAGE-FAILED";
/// The code a failed `sample` of a stage gets when its command names none.
const STAGE_SAMPLE_FAILED: &str = "CLY-MCP-STAGE-SAMPLE-FAILED";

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
    if name == "run" {
        label_streams(body);
    }
    if detailed
        && arguments.get(DETAILS) != Some(&Value::Bool(true))
        && let Some(output) = body.get_mut("output")
    {
        prune(output);
    }
    let timed_out = body.get("timed_out") == Some(&Value::Bool(true));
    // Exit 75 with a busy stage: another run holds it, and nothing of this call failed.
    let busy = body.get("exit_code") == Some(&Value::from(EXIT_RETRY_LATER))
        && body
            .get("output")
            .and_then(|output| output["stages"].as_array())
            .is_some_and(|stages| stages.iter().any(|stage| stage["status"] == "busy"));
    let status = if !reply.is_error && body.contains_key("confirm_required") {
        "confirm_required"
    } else if !reply.is_error {
        "ok"
    } else if timed_out {
        "timed_out"
    } else if busy {
        "busy"
    } else if body.contains_key("exit_code") {
        "failed"
    } else {
        "refused"
    };
    let rows = rows(name, body);
    let cause = reply
        .is_error
        .then(|| cause(name, &reply.body, arguments))
        .flatten();
    let stages = (name == "run").then(|| stages(&reply.body)).flatten();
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
    if let Some(stages) = stages {
        body.insert("stages".to_owned(), stages);
    }
    if let Some(next) = next {
        body.insert("next".to_owned(), Value::from(next));
    }
}

/// Name each stream of a run as `stream` arguments take it, in place of the key its commit record
/// holds.
fn label_streams(body: &mut Map<String, Value>) {
    let Some(output) = body.get_mut("output") else {
        return;
    };
    for list in ["outputs", "bigquery_outputs", "duckdb_outputs"] {
        for item in output
            .get_mut(list)
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(label) = item["stream"].as_str().map(stream_label) {
                item["stream"] = Value::from(label);
            }
        }
    }
}

/// What the agent decides on of each stage of a run or of its plan: its status or ceiling, the
/// code of a failure, the host its rows go to and the command that continues it.
fn stages(body: &Value) -> Option<Value> {
    let listed: Vec<Value> = body["output"]["stages"]
        .as_array()?
        .iter()
        .map(|entry| {
            let mut stage = Map::new();
            for (key, from) in [
                ("stage", "stage"),
                ("status", "status"),
                ("code", "code"),
                ("code", "error_code"),
                ("runs", "runs"),
                ("ceiling", "ceiling"),
                ("host", "host"),
                ("command", "command"),
            ] {
                if let Some(value) = entry.get(from).filter(|value| !value.is_null()) {
                    stage.entry(key).or_insert_with(|| value.clone());
                }
            }
            Value::Object(stage)
        })
        .collect();
    (!listed.is_empty()).then(|| Value::from(listed))
}

/// Whether a stage of the run in `body` has the status `status`.
fn any_stage(body: &Value, status: &str) -> bool {
    body["output"]["stages"]
        .as_array()
        .is_some_and(|stages| stages.iter().any(|stage| stage["status"] == status))
}

/// Whether a ceiling of the plan in `body` is an estimate, which a run may pass by its error.
fn approximate(body: &Value) -> bool {
    body["output"]["stages"].as_array().is_some_and(|stages| {
        stages
            .iter()
            .any(|stage| stage["ceiling"]["approximate"] == true)
    })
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
        "export" => Some(body.get("records")?.as_array()?.len() as u64),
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

/// The arguments whose value is a file or a directory.
const PATH_ARGUMENTS: [&str; 8] = [
    "pipeline",
    "manifest",
    "dir",
    "input",
    "from_openapi",
    "from_plan",
    "draft",
    "descriptor",
];

/// The first diagnostic of a failure: its code, where it is and what to do.
fn cause(name: &str, body: &Value, arguments: &Map<String, Value>) -> Option<Value> {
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
            // A stage is sampled by its own program, which may fail without a code.
            None if name == "sample"
                && arguments.contains_key("stage")
                && body["exit_code"].is_number() =>
            {
                json!({"code": STAGE_SAMPLE_FAILED})
            }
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
        Some(argument) => arguments
            .get(argument)
            .and_then(Value::as_str)
            .filter(|_| PATH_ARGUMENTS.contains(&argument)),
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
    let fix = match code {
        // The registry says what a person at a terminal does.
        RUN_STAGE_FAILED => Some(
            "`messages` names the stage and says why: fix it, then call run with `stage` naming it.",
        ),
        _ => diagnostic["hint"].as_str().or_else(|| {
            clyote_core::diagnostic_registry::lookup(code).map(|entry| entry.action.as_ref())
        }),
    };
    if let Some(fix) = fix {
        cause["fix"] = Value::from(fix);
    }
    Some(cause)
}

/// Whether an export holds fewer rows than were committed, or cannot say how many there are.
fn rows_are_missing(body: &Value) -> bool {
    let shown = body["records"].as_array().map_or(0, Vec::len) as u64;
    body["rows_total"]
        .as_u64()
        .is_none_or(|total| total > shown)
}

/// The host `create manifest --from-openapi` writes when the document names none.
const PLACEHOLDER_HOST: &str = "api.example.invalid";

/// Whether the manifest of the result holds `text`.
fn manifest_holds(body: &Value, text: &str) -> bool {
    body["manifest"]
        .as_str()
        .is_some_and(|manifest| manifest.contains(text))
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
    let planned = asked("plan") || status == "confirm_required";
    let writes = matches!(name, "run" | "repair" | "reset_state") && !planned;
    Some(match (status, name) {
        ("timed_out", _) if writes => "Call status before running again: the run may have written.",
        ("confirm_required", _) if approximate(body) => {
            "Nothing ran. Tell the person the host in `stages` and that it may cost about the `ceiling` there; with their yes, call again with `confirm` set to `confirm_required`, and `max_runs`."
        }
        ("confirm_required", _) => {
            "Nothing ran. Tell the person the host in `stages` and that it may cost at most the `ceiling` there; with their yes, call again with `confirm` set to `confirm_required`, and `max_runs`."
        }
        ("busy", _) => {
            "Another run holds a stage, so it did not run here. Call run again later, with `stage` naming it."
        }
        ("failed", "run") if any_stage(body, "failed") => {
            "Fix the cause, then call run with `stage` naming the failed stage: nothing is extracted again."
        }
        ("failed", _) => "Fix the cause, then call this tool again.",
        ("ok", "export") if rows_are_missing(body) => {
            "Not every row is here: raise `max_records` or `max_bytes`, or the person writes them all to files."
        }
        ("ok", "create_manifest") if asked("from_registry") && planned && effects_allowed => {
            "Nothing was written. Call again without `plan` to download the manifest."
        }
        ("ok", "create_manifest") if asked("from_registry") && planned => {
            "Nothing was written. The person downloads it with create manifest --from-registry."
        }
        ("ok", "create_manifest") if asked("from_registry") => "Call create_pipeline.",
        ("ok", "create_manifest") if manifest_holds(body, PLACEHOLDER_HOST) => {
            "`base_url` in `manifest` is a placeholder: set the real one, save it as manifests/<name>/manifest.yaml, then call create_pipeline."
        }
        ("ok", "create_manifest") if manifest_holds(body, "# GAP:") => {
            "Read the `# GAP:` lines of `manifest` and complete what the API needs, save it as manifests/<name>/manifest.yaml, then call create_pipeline."
        }
        ("ok", "create_manifest") => {
            "Save `manifest` as manifests/<name>/manifest.yaml, then call create_pipeline."
        }
        ("ok", "detect_pagination") if manifest_holds(body, "# GAP: pagination") => {
            "No pagination was found (see `# GAP:`): write it in the manifest file from the documentation of the API, then call validate."
        }
        ("ok", "detect_pagination" | "infer_schema") => {
            "Save `manifest` over the manifest file, then call validate."
        }
        ("ok", "create_stage") if planned && effects_allowed => {
            "Nothing was written. Call again without `plan` to add the stage."
        }
        ("ok", "create_stage") if planned => {
            "Nothing was written. `content` holds the lines: the person, or your file tools, add them."
        }
        ("ok", "create_pipeline") if planned && effects_allowed => {
            "Nothing was written. Call again without `plan` to create the pipeline."
        }
        ("ok", "create_pipeline") if planned => {
            "Nothing was written. `content` holds the Pipeline: the person creates it with create pipeline."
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
        ("ok", "run") if any_stage(body, "pending") => {
            "The enrich stages did not run: they cost money. Call run with `with_enrich` and no `confirm` to see what they may cost."
        }
        ("ok", "run") => "Call status to see what is committed, or export to read the rows.",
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
    fn a_run_leads_with_its_stages_and_what_continues_them() {
        let body = json!({"exit_code": 1, "output": {
            "code": "CLY-RUN-NO-PROGRESS",
            "stages": [
                {"stage": "a", "tool": "transform", "status": "failed", "error_code": "X",
                 "command": "clyote run p.yaml --stage a"},
                {"stage": "b", "tool": "enrich", "status": "pending",
                 "command": "clyote run p.yaml --stage b --plan"},
            ],
        }});
        let result = summarized("run", json!({"pipeline": "p.yaml"}), body, true);
        assert_eq!(
            result["stages"],
            json!([
                {"stage": "a", "status": "failed", "code": "X",
                 "command": "clyote run p.yaml --stage a"},
                {"stage": "b", "status": "pending", "command": "clyote run p.yaml --stage b --plan"},
            ])
        );
        assert!(
            result["next"].as_str().unwrap().contains("`stage`"),
            "{result}"
        );

        let plan = json!({"exit_code": 0, "ran": false, "confirm_required": "p:enrich", "output": {
            "plan": true,
            "stages": [{"stage": "b", "tool": "enrich", "runs": true,
                        "ceiling": {"max_tokens": 10, "max_usd": 1.0},
                        "host": "models.example"}],
        }});
        let result = summarized("run", json!({"with_enrich": true}), plan.clone(), false);
        assert_eq!(result["status"], "confirm_required");
        assert_eq!(result["stages"][0]["host"], "models.example");
        let next = result["next"].as_str().unwrap();
        assert!(next.starts_with("Nothing ran."), "{result}");
        assert!(next.contains("at most"), "{result}");

        let mut estimated = plan;
        estimated["output"]["stages"][0]["ceiling"]["approximate"] = json!(true);
        let result = summarized("run", json!({"with_enrich": true}), estimated, false);
        let next = result["next"].as_str().unwrap();
        assert!(next.contains("about"), "{result}");
        assert!(!next.contains("at most"), "{result}");
    }

    #[test]
    fn a_held_stage_is_busy_and_not_failed() {
        let body = |exit_code: u8| {
            json!({"exit_code": exit_code, "output": {"stages": [
                {"stage": "a", "tool": "transform", "status": "busy",
                 "error_code": "pipeline_active", "command": "clyote run p.yaml --stage a"},
            ]}})
        };
        let result = summarized("run", json!({}), body(75), true);
        assert_eq!(result["status"], "busy");
        assert_eq!(result["stages"][0]["status"], "busy");
        let next = result["next"].as_str().unwrap();
        assert!(next.starts_with("Another run holds"), "{result}");
        assert!(next.contains("later"), "{result}");
        let result = summarized("run", json!({}), body(1), true);
        assert_eq!(result["status"], "failed");
    }

    #[test]
    fn a_planned_stage_says_that_nothing_was_written() {
        let body = json!({"exit_code": 0, "output": {"plan": true, "content": "transform:"}});
        let planned = summarized("create_stage", json!({"plan": true}), body.clone(), false);
        assert!(
            planned["next"]
                .as_str()
                .unwrap()
                .starts_with("Nothing was written."),
            "{planned}"
        );
        for (name, arguments) in [
            ("create_pipeline", json!({"plan": true})),
            (
                "create_manifest",
                json!({"plan": true, "from_registry": true}),
            ),
        ] {
            let planned = summarized(name, arguments, body.clone(), false);
            assert!(
                planned["next"]
                    .as_str()
                    .unwrap()
                    .starts_with("Nothing was written."),
                "{planned}"
            );
        }
        let added = summarized("create_stage", json!({}), body, false);
        assert_eq!(added["next"], "Call validate, then sample.");
    }

    #[test]
    fn an_export_says_how_many_of_how_many_it_holds() {
        let body = json!({"exit_code": 0, "records": [{"id": 1}], "rows_total": 98});
        let result = summarized("export", json!({}), body, false);
        assert_eq!(result["rows"], 1);
        assert_eq!(result["rows_total"], 98);
        assert!(
            result["next"].as_str().unwrap().contains("max_records"),
            "{result}"
        );
        let whole = json!({"exit_code": 0, "records": [{"id": 1}], "rows_total": 1});
        let result = summarized("export", json!({}), whole, false);
        assert!(result.get("next").is_none(), "{result}");
    }

    #[test]
    fn a_run_names_its_streams_and_says_what_to_call() {
        let body = json!({"exit_code": 0, "output": {
            "outputs": [{"stream": "[null,\"orders\"]", "records": 3}],
        }});
        let result = summarized("run", json!({}), body, false);
        assert_eq!(result["output"]["outputs"][0]["stream"], "orders");
        let next = result["next"].as_str().unwrap();
        assert!(
            next.contains("status") && next.contains("export"),
            "{result}"
        );
    }

    #[test]
    fn a_manifest_with_something_left_out_says_so_first() {
        let next = |name: &str, manifest: &str| {
            let body = json!({"exit_code": 0, "manifest": manifest});
            summarized(name, json!({}), body, false)["next"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let draft =
            "# GAP: url_base: replace placeholder\nbase_url: https://api.example.invalid/\n";
        assert!(next("create_manifest", draft).starts_with("`base_url`"));
        assert!(next("create_manifest", "# GAP: auth\n").starts_with("Read the `# GAP:`"));
        assert!(next("create_manifest", "id: a\n").starts_with("Save"));
        let missed = "# GAP: pagination for stream 'a' was not detected\n";
        assert!(next("detect_pagination", missed).starts_with("No pagination was found"));
        assert!(next("detect_pagination", "id: a\n").starts_with("Save"));
    }

    #[test]
    fn a_stage_failure_has_a_code_and_a_fix_in_the_words_of_the_tools() {
        let body = json!({"exit_code": 3, "messages": ["transform output a: no table columns"]});
        let result = summarized("sample", json!({"stage": "clean"}), body.clone(), true);
        assert_eq!(
            result["cause"]["code"], "CLY-MCP-STAGE-SAMPLE-FAILED",
            "{result}"
        );
        assert!(
            result["cause"]["fix"]
                .as_str()
                .unwrap()
                .contains("`messages`")
        );
        let result = summarized("sample", json!({}), body, true);
        assert!(result.get("cause").is_none(), "{result}");
        let body = json!({"exit_code": 3, "output": {"code": "CLY-RUN-STAGE-FAILED"}});
        let result = summarized("run", json!({}), body, true);
        let fix = result["cause"]["fix"].as_str().unwrap();
        assert!(
            fix.contains("call run with `stage`") && !fix.contains("stderr"),
            "{result}"
        );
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
        let refused = json!({"diagnostics": [{
            "code": "CLY-MCP-ARGUMENT-INVALID", "path": "/arguments/run_id", "message": "m"
        }]});
        let result = summarized("status", json!({"run_id": "r"}), refused, true);
        assert!(result["cause"].get("file").is_none(), "{result}");
    }
}
