//! Where the records of a response are, for every command that writes or completes a manifest.
use std::time::Duration;

use clyote_core::execution::{
    BidirectionalStream, ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse,
    HttpTransportOptions,
};
use serde_json::{Value, json};

/// The usual names of the field that holds the records of a response.
const RECORD_FIELDS: [&str; 8] = [
    "data", "results", "items", "records", "values", "value", "entries", "result",
];

/// The field that holds the records: `Ok(None)` when the response is the records, or one record;
/// `Err` with the fields when more than one could hold them.
pub(crate) fn records_field(body: &Value) -> Result<Option<String>, Vec<String>> {
    let Value::Object(fields) = body else {
        return Ok(None);
    };
    // A response with an id of its own is one record, whatever lists it holds.
    if fields.contains_key("id") {
        return Ok(None);
    }
    let holds_records = |name: &str, value: &Value| {
        value.as_array().is_some_and(|items| {
            if items.is_empty() {
                RECORD_FIELDS.contains(&name)
            } else {
                items.iter().all(Value::is_object)
            }
        })
    };
    let mut found = Vec::new();
    for (name, value) in fields {
        if holds_records(name, value) {
            found.push(name.clone());
        } else if let Value::Object(inner) = value {
            found.extend(
                inner
                    .iter()
                    .filter(|(inner_name, value)| holds_records(inner_name, value))
                    .map(|(inner_name, _)| format!("{name}.{inner_name}")),
            );
        }
    }
    if found.len() < 2 {
        return Ok(found.pop());
    }
    match RECORD_FIELDS
        .iter()
        .find(|usual| found.iter().any(|field| field == **usual))
    {
        Some(usual) => Ok(Some((*usual).to_owned())),
        None => Err(found),
    }
}

/// How the first page of a stream compares with where a document puts its records.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Shown {
    /// The records are where the document says.
    AsDocumented,
    /// They are under these fields; none for a response that is the list.
    Under(Vec<String>),
    /// The page has no list where the document says, and several that could be it.
    Several(Vec<String>),
    /// The page shows no list at all.
    Nowhere,
}

/// Compare `body`, the first page of a stream, with `path`, where an OpenAPI document puts its
/// records; `list` says that the document has many of them in one response.
pub(crate) fn against_document(path: &[String], list: bool, body: &Value) -> Shown {
    match value_at(body, path) {
        Some(Value::Array(_)) => return Shown::AsDocumented,
        Some(Value::Object(_)) if !list => return Shown::AsDocumented,
        _ => {}
    }
    if body.is_array() {
        return Shown::Under(Vec::new());
    }
    match records_field(body) {
        Ok(Some(field)) => Shown::Under(field.split('.').map(str::to_owned).collect()),
        Ok(None) => Shown::Nowhere,
        Err(fields) => Shown::Several(fields),
    }
}

/// The value at `path`, a list of object keys.
pub(crate) fn value_at<'a>(body: &'a Value, path: &[String]) -> Option<&'a Value> {
    path.iter().try_fold(body, |value, key| value.get(key))
}

/// Where the records of a response to `stream` are, and how many it holds: the stream's
/// `records_path`, or else the field that holds them.
pub(crate) fn records_of(stream: &Value, body: &Value) -> (Vec<String>, usize) {
    let declared: Option<Vec<String>> =
        stream
            .get("records_path")
            .and_then(Value::as_array)
            .map(|path| {
                path.iter()
                    .filter_map(Value::as_str)
                    .take_while(|key| *key != "*")
                    .map(str::to_owned)
                    .collect()
            });
    let path = declared.unwrap_or_else(|| match records_field(body) {
        Ok(Some(field)) => field.split('.').map(str::to_owned).collect(),
        _ => Vec::new(),
    });
    let count = match value_at(body, &path) {
        Some(Value::Array(records)) => records.len(),
        Some(Value::Object(_)) => 1,
        _ => 0,
    };
    (path, count)
}

/// Write into the stream that its records are under `field`, such as `data` or `data.items`; an
/// empty `field` is a response that is the records.
pub(crate) fn set_records_path(stream: &mut Value, field: &str) {
    let path: Vec<&str> = field.split('.').filter(|key| !key.is_empty()).collect();
    stream["records_path"] = json!(path);
}

/// Whether a response is a web page and not the JSON a stream reads by default: it answered 2xx,
/// its text starts with `<`, and `Content-Type` says HTML or the text starts as a document.
pub(crate) fn is_web_page(status: u16, content_type: Option<&str>, body: &[u8]) -> bool {
    let start = body
        .strip_prefix(b"\xef\xbb\xbf")
        .unwrap_or(body)
        .trim_ascii_start();
    // The name of the tag ends where it says: `<html-report>` is not `<html>`.
    let opens = |tag: &[u8]| {
        start
            .split_at_checked(tag.len())
            .is_some_and(|(head, rest)| {
                head.eq_ignore_ascii_case(tag)
                    && rest.first().is_none_or(|byte| {
                        byte.is_ascii_whitespace() || matches!(byte, b'>' | b'/')
                    })
            })
    };
    let named = content_type.is_some_and(|value| {
        let kind = value.split(';').next().unwrap_or_default().trim();
        kind.eq_ignore_ascii_case("text/html") || kind.eq_ignore_ascii_case("application/xhtml+xml")
    });
    (200..300).contains(&status)
        && start.starts_with(b"<")
        && (named || opens(b"<!doctype html") || opens(b"<html"))
}

/// Have `stream` read each response whole, as one record with the column `text`: what a web page
/// is.
pub(crate) fn set_text_decoder(stream: &mut Value) {
    stream["decoder"] = json!("text");
}

/// The schema of a stream with `decoder: text`.
pub(crate) fn text_schema() -> Value {
    json!({"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]})
}

/// For a stream that does not say where its records are: find them in its first response, `body`,
/// write `records_path` into the manifest and say so. `None` when there is nothing to say: the
/// stream says it, or the response is the records.
pub(crate) fn complete_records_path(
    manifest: &mut Value,
    position: usize,
    stream: &str,
    body: &Value,
) -> Option<String> {
    let declared = super::resolve_local_ref(manifest, super::stream_at(manifest, position));
    if declared.get("records_path").is_some() {
        return None;
    }
    match records_field(body) {
        Ok(Some(field)) => {
            set_records_path(manifest.get_mut("streams")?.get_mut(position)?, &field);
            if clyote_runtime::view::for_steps() {
                return Some(clyote_runtime::view::step_line(
                    "Records",
                    &format!("under {field}"),
                    &format!("(stream {stream})"),
                ));
            }
            Some(format!(
                "the records of stream '{stream}' are under `{field}`: records_path says so"
            ))
        }
        Ok(None) => None,
        Err(fields) => Some(format!(
            "the response of stream '{stream}' holds several lists ({}), so records_path was not written: add it to the stream, naming the list of the records, and run this again",
            fields.join(", ")
        )),
    }
}

/// A transport that keeps the body of the first answer to a GET.
pub(crate) struct FirstBody<H> {
    inner: H,
    body: Option<Vec<u8>>,
    web_page: bool,
}

impl<H> FirstBody<H> {
    pub(crate) fn new(inner: H) -> Self {
        Self {
            inner,
            body: None,
            web_page: false,
        }
    }

    /// Whether that body is a web page: see [`is_web_page`].
    pub(crate) fn web_page(&self) -> bool {
        self.web_page
    }

    /// That body, when it is JSON.
    pub(crate) fn json(&self) -> Option<Value> {
        serde_json::from_slice(self.body.as_deref()?).ok()
    }
}

impl<H: HttpPort> HttpPort for FirstBody<H> {
    fn supports_transport_options(&self, options: &HttpTransportOptions) -> bool {
        self.inner.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let response = self.inner.send(request, max_bytes, timeout)?;
        if request.method == HttpMethod::Get && self.body.is_none() {
            self.web_page = is_web_page(
                response.status,
                response.headers.get("content-type").map(String::as_str),
                &response.body,
            );
            self.body = Some(response.body.clone());
        }
        Ok(response)
    }

    fn open_socket(
        &mut self,
        url: &str,
        timeout: Duration,
    ) -> Result<Box<dyn BidirectionalStream>, ExecutionError> {
        self.inner.open_socket(url, timeout)
    }

    fn install_client_identity(&mut self, pem: &[u8]) -> Result<(), ExecutionError> {
        self.inner.install_client_identity(pem)
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/commands/manifest/records/tests.rs"]
mod tests;
