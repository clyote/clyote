//! The reply of a command that prints a manifest and reports on standard error.
use super::*;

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
