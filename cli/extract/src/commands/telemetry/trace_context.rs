//! W3C context admitted by the service and carried to its run child.
pub(crate) use clyote_runtime::telemetry::{child_parent, configure_child, remote_context};
use opentelemetry::Context;
use opentelemetry::trace::TraceContextExt;

/// A present HTTP header wins even when invalid; only an absent header permits the push fallback.
pub(crate) fn request_context(headers: &hyper::header::HeaderMap, body: Option<&[u8]>) -> Context {
    let text =
        |value: &hyper::header::HeaderValue| String::from_utf8_lossy(value.as_bytes()).into_owned();
    let mut parents = headers.get_all("traceparent").iter();
    if let Some(parent) = parents.next() {
        if parents.next().is_some() {
            return Context::new();
        }
        let state = headers
            .get_all("tracestate")
            .iter()
            .map(text)
            .collect::<Vec<_>>()
            .join(",");
        return remote_context(Some(&text(parent)), Some(&state));
    }
    let envelope = body.and_then(|body| serde_json::from_slice::<serde_json::Value>(body).ok());
    let attributes = envelope
        .as_ref()
        .and_then(|value| value.get("message")?.get("attributes"));
    remote_context(
        attributes.and_then(|value| value.get("traceparent")?.as_str()),
        attributes.and_then(|value| value.get("tracestate")?.as_str()),
    )
}

/// The parent of the spans of a run's stages: the run's own span, when this invocation extracted
/// and exported it; else what this process received (`None` for a service, whose parent is the
/// request's); else the current context. An empty context when there is none. It is a value of the
/// call: a service never keeps one request's context for another.
pub(crate) fn stage_parent(
    run: Option<Context>,
    received: Option<Context>,
    current: Context,
) -> Context {
    [run, received, Some(current)]
        .into_iter()
        .flatten()
        .find(|context| context.span().span_context().is_valid())
        .unwrap_or_default()
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/telemetry/trace_context.rs"]
mod tests;
