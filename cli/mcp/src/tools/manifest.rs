//! The tools that print a manifest and report on standard error: `manifest_import` and
//! `manifest_create`.
use super::*;

pub(super) fn manifest_import(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["create", "manifest", "--plan", "--report-json"]);
    argv.push(path_flag("--from-openapi", admitted.path("input")));
    push_name(arguments, &mut argv);
    Ok(manifest_with_report(clyote(server, id, admitted, argv)?))
}

pub(super) fn manifest_create(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["create", "manifest", "--plan", "--report-json"]);
    arguments.flag("base_url", "--url", &mut argv);
    for name in [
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
    push_name(arguments, &mut argv);
    Ok(manifest_with_report(clyote(server, id, admitted, argv)?))
}

/// The manifest's id is the command's NAME: after `--`, a text that starts with a dash is never a
/// flag.
fn push_name(arguments: &Arguments<'_>, argv: &mut Vec<OsString>) {
    if let Some(name) = arguments.text("id") {
        argv.push("--".into());
        argv.push(name.into());
    }
}

/// The reply of a command that prints a manifest and, with `--report-json`, one JSON object on
/// standard error: the manifest text, and that object as `report`. Any other structured event of
/// standard error, such as a telemetry warning, stays under `events`.
pub(super) fn manifest_with_report(captured: Captured) -> Reply {
    let mut reply = report(captured, Shape::Text("manifest"));
    if let Some(body) = reply.body.as_object_mut()
        && let Some(Value::Array(mut events)) = body.remove("events")
    {
        if let Some(at) = events.iter().position(is_command_report) {
            body.insert("report".to_owned(), events.remove(at));
        }
        if !events.is_empty() {
            body.insert("events".to_owned(), Value::Array(events));
        }
    }
    reply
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
