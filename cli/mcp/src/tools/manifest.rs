//! The tools that draft and complete a manifest: `create_source`, `detect_pagination` and
//! `infer_schema`. Without `write` the command prints the manifest and writes nothing. With it the
//! command writes its own file, which the guard named, and the answer holds what the file then
//! holds: the server writes no manifest itself.
use std::io::Read;

use super::*;
use crate::child::STDOUT_CAP;
use crate::report::leading_code;

/// The reply of a command that prints a manifest and, with `--json`, a report: the manifest text,
/// and that report as `report`. The report is the one JSON document of standard output, which holds
/// the manifest as `content`, or one JSON object of standard error beside the text of the manifest.
/// Any other structured event of standard error, such as a telemetry warning, stays under `events`.
pub(super) fn manifest_with_report(captured: Captured) -> Reply {
    let mut reply = report(captured, Shape::Text("manifest"));
    let Some(body) = reply.body.as_object_mut() else {
        return reply;
    };
    take_document(body);
    if let Some(Value::Array(mut events)) = body.remove("events") {
        if !body.contains_key("report")
            && let Some(at) = events.iter().position(is_command_report)
        {
            body.insert("report".to_owned(), events.remove(at));
        }
        if !events.is_empty() {
            body.insert("events".to_owned(), Value::Array(events));
        }
    }
    // A refusal that carries its code is read as a diagnostic, and it is the report too.
    let refused = body
        .get("diagnostics")
        .and_then(Value::as_array)
        .and_then(|items| items.iter().find(|item| is_command_report(item)))
        .cloned();
    if let Some(refused) = refused {
        body.entry("report").or_insert(refused);
    }
    reply
}

/// Where standard output is one JSON document with the manifest as `content`: put that text under
/// `manifest` and the rest under `report`. `plan` is the argument of the call, not of the report.
fn take_document(body: &mut Map<String, Value>) {
    let Some(Value::Object(mut document)) = body
        .get("manifest")
        .and_then(Value::as_str)
        .and_then(|text| serde_json::from_str(text).ok())
    else {
        return;
    };
    let Some(Value::String(content)) = document.remove("content") else {
        return;
    };
    document.remove("plan");
    body.insert("manifest".to_owned(), Value::from(content));
    body.insert("report".to_owned(), Value::Object(document));
}

/// The report of a manifest command by its contract: an object with a `status` of `ok` or `error`
/// that no log event carries (a log event has a `severity`).
fn is_command_report(event: &Value) -> bool {
    event.get("severity").is_none()
        && event.get("level").is_none()
        && matches!(
            event.get("status").and_then(Value::as_str),
            Some("ok" | "error")
        )
}

/// A refusal that the command put in its report alone, such as a file that exists, under
/// `diagnostics` too, where every other refusal of a command is.
fn diagnose_report(body: &mut Map<String, Value>) {
    let Some(message) = body
        .get("report")
        .and_then(|report| report["message"].as_str())
    else {
        return;
    };
    let Some(code) = leading_code(message) else {
        return;
    };
    let diagnostics = json!([{"code": code, "message": message}]);
    body.entry("diagnostics").or_insert(diagnostics);
}

/// `target` as the answer names it: relative to the working directory.
fn relative(server: &Server, target: &Path) -> Value {
    let root = server.workdir.root();
    let path = target.strip_prefix(root).unwrap_or(target);
    Value::from(path.display().to_string())
}

/// Put what the file `target` holds under `manifest`, cut where the output of a command is.
fn show_file(target: &Path, body: &mut Map<String, Value>) {
    let mut bytes = Vec::new();
    let read = std::fs::File::open(target)
        .and_then(|file| file.take(STDOUT_CAP as u64 + 1).read_to_end(&mut bytes));
    if read.is_err() {
        return;
    }
    if bytes.len() > STDOUT_CAP {
        bytes.truncate(STDOUT_CAP);
        body.insert("truncated".to_owned(), Value::Bool(true));
    }
    let text = String::from_utf8_lossy(&bytes).into_owned();
    body.insert("manifest".to_owned(), Value::from(text));
}

/// `clyote create source`. From a URL or an OpenAPI document it takes `--plan`, so the manifest
/// comes back on standard output and nothing is written, unless the call has `write`; from the
/// published ones it writes into the bundle.
pub(super) fn create_manifest(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["create", "source"]);
    let from = arguments.text("from");
    let registry = from.is_some() || arguments.value("from_registry") == Some(&Value::Bool(true));
    // The file of a call with `write`, as the guard admitted it.
    let target = admitted.path(WRITE);
    let writes = !target.as_os_str().is_empty() && !planned(arguments);
    if registry {
        argv.push("--json".into());
        if from.is_some() {
            arguments.flag("from", "--from", &mut argv);
        } else {
            argv.push("--from-registry".into());
        }
        argv.push(path_flag("--dir", admitted.path("dir")));
        arguments.flag("force", "--force", &mut argv);
        arguments.flag("plan", "--plan", &mut argv);
    } else {
        // `--plan` prints the manifest and writes nothing. `--offline`: a person sees the hosts of
        // the draft before anything is sent to them.
        if !writes {
            // Nothing is written, and the plan is that of the server's own folder.
            argv.extend(words(&["--plan", "--dir=."]));
        }
        argv.extend(words(&["--offline", "--json"]));
        if writes {
            argv.push(path_flag("--dir", admitted.path("dir")));
            arguments.flag("force", "--force", &mut argv);
        }
        let openapi = admitted.path("from_openapi");
        if !openapi.as_os_str().is_empty() {
            argv.push(path_flag("--from-openapi", openapi));
        }
        for name in [
            "url",
            "stream",
            "records_path",
            "primary_key",
            "param",
            "header",
            "auth",
            "auth_header",
            "auth_param",
            "documentation",
        ] {
            arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
        }
    }
    // The name is a positional value: after `--`, a text that starts with a dash is never a flag.
    if let Some(name) = arguments.text("name") {
        argv.push("--".into());
        argv.push(name.into());
    }
    // It reads no source: a draft is written offline, and the published ones ask for no key.
    let captured = clyote_with(server, id, admitted, ChildEnvironment::Unkeyed, argv)?;
    if registry {
        return Ok(command_report(captured));
    }
    let mut reply = manifest_with_report(captured);
    if reply.is_error
        && writes
        && let Some(body) = reply.body.as_object_mut()
    {
        diagnose_report(body);
    }
    if !reply.is_error
        && !target.as_os_str().is_empty()
        && let Some(body) = reply.body.as_object_mut()
    {
        if writes {
            show_file(target, body);
            body.insert("written".to_owned(), relative(server, target));
        } else {
            body.insert("would_write".to_owned(), relative(server, target));
        }
    }
    Ok(reply)
}

fn planned(arguments: &Arguments<'_>) -> bool {
    arguments.value("plan") == Some(&Value::Bool(true))
}

/// Whether the manifest `text` says what the file `target` says.
fn says_the_same(target: &Path, text: &str) -> bool {
    let parsed = |bytes: &[u8]| clyote_core::parse_config_yaml(bytes).ok();
    let file = std::fs::read(target).ok().and_then(|bytes| parsed(&bytes));
    file.is_some() && file == parsed(text.as_bytes())
}

/// A command that completes a manifest, of a Pipeline or of a manifest named alone. With `--plan`
/// it writes nothing and the manifest comes back on standard output; a call with `write` leaves
/// `--plan` out, and the command writes the file it read when it has something to add.
fn manifest_helper(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
    command: &[&str],
    flags: &[(&str, &str)],
) -> Result<Reply, Stop> {
    let target = admitted.path(WRITE);
    let writes = !target.as_os_str().is_empty() && !planned(arguments);
    let mut argv = words(command);
    if !writes {
        // The answer holds the manifest, also one with nothing to add.
        argv.extend(words(&["--plan", "--print-unchanged"]));
    }
    let manifest = admitted.path("manifest");
    if manifest.as_os_str().is_empty() {
        argv.push(path_flag("--pipeline", admitted.pipeline()));
    } else {
        // A manifest named alone gets the values of this call and no other. The directory of the
        // project is the file itself, which holds no Pipeline whose secrets could be taken.
        argv.push(path_flag("--dir", manifest));
    }
    for (name, flag) in [
        ("source_value", "--source-value"),
        ("source_secret", "--source-secret"),
        ("force", "--force"),
    ]
    .iter()
    .chain(flags)
    {
        arguments.flag(name, flag, &mut argv);
    }
    if !manifest.as_os_str().is_empty() {
        argv.push("--".into());
        argv.push(manifest.into());
    }
    let before = writes.then(|| std::fs::read(target).ok()).flatten();
    let mut reply = report(clyote(server, id, admitted, argv)?, Shape::Text("manifest"));
    if target.as_os_str().is_empty() {
        return Ok(reply);
    }
    let succeeded = !reply.is_error;
    let Some(body) = reply.body.as_object_mut() else {
        return Ok(reply);
    };
    if writes {
        // The file says whether it was written, also for a command that was stopped after it.
        let changed = std::fs::read(target).ok() != before;
        if changed || succeeded {
            let written = if changed {
                relative(server, target)
            } else {
                Value::Null
            };
            body.insert("written".to_owned(), written);
        }
        if succeeded {
            show_file(target, body);
        }
    } else if succeeded {
        let same = body
            .get("manifest")
            .and_then(Value::as_str)
            .is_some_and(|text| says_the_same(target, text));
        let file = if same {
            Value::Null
        } else {
            relative(server, target)
        };
        body.insert("would_write".to_owned(), file);
    }
    Ok(reply)
}

pub(super) fn infer_schema(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    manifest_helper(
        server,
        arguments,
        id,
        admitted,
        &["infer", "schema", "source"],
        &[
            ("stream", "--stream"),
            ("max_pages", "--max-pages"),
            ("max_records", "--max-records"),
        ],
    )
}

pub(super) fn detect_pagination(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    manifest_helper(
        server,
        arguments,
        id,
        admitted,
        &["detect", "pagination", "source"],
        &[("stream", "--stream"), ("max_requests", "--max-requests")],
    )
}
