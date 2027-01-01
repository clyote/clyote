//! One query job of the service, from its request to its last page of rows: what the table source
//! and the change source both send, held to the requests and the deadline of the run.

use std::collections::BTreeMap;
use std::time::Duration;

use clyote_core::execution::{ExecutionError, HttpMethod, HttpRequest, HttpResponse};
use clyote_core::sources::SourceRunContext;
use serde_json::{Value, json};

/// The query parameter of `jobs.getQueryResults` for the form of a TIMESTAMP.
const INT64_TIMESTAMPS: &str = "formatOptions.useInt64Timestamp=true";

/// Why a call to the service gave no answer.
#[derive(Debug)]
pub(crate) enum Stop {
    /// The run has no request left, and nothing was sent. A reader may end a stream here. No other
    /// error is this one, and above all no error of the destination.
    OutOfRequests,
    /// Anything else, which ends the run.
    Failed(ExecutionError),
}

impl From<ExecutionError> for Stop {
    fn from(error: ExecutionError) -> Self {
        Self::Failed(error)
    }
}

impl From<Stop> for ExecutionError {
    fn from(stop: Stop) -> Self {
        match stop {
            Stop::OutOfRequests => Self::Budget,
            Stop::Failed(error) => error,
        }
    }
}

/// One page of a query's rows. A page without rows is given only when it is the last.
pub(crate) struct Answer<'a> {
    pub(crate) fields: &'a [Value],
    pub(crate) rows: &'a [Value],
    pub(crate) last: bool,
    /// The rows of all the pages, when the service says it.
    pub(crate) total: Option<usize>,
    /// The requests the run made so far.
    pub(crate) requests: usize,
}

/// What a reader does after a page of a query's rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Flow {
    /// Ask for the next page.
    Next,
    /// Leave the rest of the result.
    Stop,
    /// Give the result again from this page, counted from 0 in the order they were given. The job
    /// keeps the result, so no query runs again.
    Again(usize),
}

/// Runs one query job through to its last result page.
///
/// The synchronous `jobs.query` call may answer before the job finished, and a
/// finished job may hold more rows than one response carries. This reader polls
/// until the job is complete and then follows every continuation token, handing
/// each page with rows, and the last page, to `on_page`. It returns `Ok` only after the service sent
/// a page without a continuation token, so a caller may treat a successful
/// return as the end of the result and propose progress from it. `on_page` may also end the read
/// itself, or start it over ([`Flow`]).
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_query_job(
    context: &mut SourceRunContext<'_>,
    api_root: &str,
    project: &str,
    token: &str,
    location: Option<&str>,
    max_results: u64,
    mut body: Value,
    requests_used: &mut usize,
    mut on_page: impl FnMut(&mut SourceRunContext<'_>, Answer<'_>) -> Result<Flow, ExecutionError>,
) -> Result<(), Stop> {
    // A TIMESTAMP comes as whole microseconds. The default form is seconds with a fraction, which
    // is exact to the microsecond only when it is never read as a floating-point number. Every
    // request that returns rows asks for it.
    body["formatOptions"] = json!({ "useInt64Timestamp": true });
    let query_url = format!("{api_root}/projects/{project}/queries");
    let mut response = send_json(
        context,
        HttpMethod::Post,
        query_url,
        token,
        Some(body),
        requests_used,
    )?;

    let job_id = response
        .get("jobReference")
        .and_then(|j| j.get("jobId"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let job_location = response
        .get("jobReference")
        .and_then(|j| j.get("location"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| location.map(str::to_owned));

    // Poll if the synchronous jobs.query call did not finish immediately. A
    // response that does not state completion is read as complete, which is
    // what the service sends for a finished job.
    while response.get("jobComplete").and_then(Value::as_bool) == Some(false) {
        let jid = job_id.as_deref().ok_or(ExecutionError::Response)?;
        let mut poll_url = format!(
            "{api_root}/projects/{project}/queries/{jid}?maxResults={max_results}&{INT64_TIMESTAMPS}"
        );
        if let Some(loc) = &job_location {
            poll_url.push_str(&format!("&location={}", query_component(loc)));
        }
        response = send_json(
            context,
            HttpMethod::Get,
            poll_url,
            token,
            None,
            requests_used,
        )?;
    }

    let schema_fields = response
        .get("schema")
        .and_then(|s| s.get("fields"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    // The token each page given so far was asked for with, and the one of the present page.
    let mut given: Vec<Option<String>> = Vec::new();
    let mut asked: Option<String> = None;
    loop {
        let next_page = response
            .get("pageToken")
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
            .map(str::to_owned);
        let rows = response
            .get("rows")
            .and_then(Value::as_array)
            .map_or(&[][..], Vec::as_slice);
        let flow = if rows.is_empty() && next_page.is_some() {
            Flow::Next
        } else {
            given.push(asked);
            on_page(
                context,
                Answer {
                    fields: &schema_fields,
                    rows,
                    last: next_page.is_none(),
                    total: response
                        .get("totalRows")
                        .and_then(Value::as_str)
                        .and_then(|total| total.parse().ok()),
                    requests: *requests_used,
                },
            )?
        };
        asked = match flow {
            Flow::Stop => return Ok(()),
            Flow::Next if next_page.is_none() => return Ok(()),
            Flow::Next => next_page,
            Flow::Again(page) => {
                let token = given.get(page).cloned().ok_or(ExecutionError::Response)?;
                given.truncate(page);
                token
            }
        };
        let page = asked.as_deref().map_or_else(String::new, |token| {
            format!("&pageToken={}", query_component(token))
        });
        let jid = job_id.as_deref().ok_or(ExecutionError::Response)?;
        let mut next_url = format!(
            "{api_root}/projects/{project}/queries/{jid}?maxResults={max_results}&{INT64_TIMESTAMPS}{page}"
        );
        if let Some(loc) = &job_location {
            next_url.push_str(&format!("&location={}", query_component(loc)));
        }
        response = send_json(
            context,
            HttpMethod::Get,
            next_url,
            token,
            None,
            requests_used,
        )?;
    }
}

/// Percent-encode a value for a URL query string. A page token is base64 text that can hold
/// `+`, `/` and `=`; left raw, the server reads `+` as a space and returns another page or an
/// error.
pub(crate) fn query_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

pub(crate) fn check_control(context: &mut SourceRunContext<'_>) -> Result<(), ExecutionError> {
    if let Some(cancel) = context.cancellation
        && cancel.is_cancelled()
    {
        return Err(ExecutionError::Cancelled);
    }
    if context.clock.elapsed() >= context.limits.elapsed {
        return Err(ExecutionError::Deadline);
    }
    if let Some(lease) = context.lease_supervisor.as_deref_mut() {
        lease.before_effect(context.clock.now())?;
    }
    Ok(())
}

pub(crate) fn send_json(
    context: &mut SourceRunContext<'_>,
    method: HttpMethod,
    url: String,
    token: &str,
    body: Option<Value>,
    requests_used: &mut usize,
) -> Result<Value, Stop> {
    let resp = send_request(context, method, url, token, body, requests_used)?;
    if !(200..300).contains(&resp.status) {
        return Err(ExecutionError::Http.into());
    }
    serde_json::from_slice(&resp.body).map_err(|_| ExecutionError::Response.into())
}

/// Sends one request and gives the answer with its status, whatever it is.
pub(crate) fn send_request(
    context: &mut SourceRunContext<'_>,
    method: HttpMethod,
    url: String,
    token: &str,
    body: Option<Value>,
    requests_used: &mut usize,
) -> Result<HttpResponse, Stop> {
    if *requests_used >= context.limits.requests {
        return Err(Stop::OutOfRequests);
    }
    check_control(context)?;
    let mut headers = BTreeMap::new();
    headers.insert("Authorization".to_owned(), format!("Bearer {token}"));
    headers.insert("Accept".to_owned(), "application/json".to_owned());
    let encoded_body = if let Some(b) = body {
        headers.insert("Content-Type".to_owned(), "application/json".to_owned());
        Some(serde_json::to_vec(&b).map_err(|_| ExecutionError::Configuration)?)
    } else {
        None
    };
    let req = HttpRequest {
        method,
        url,
        headers,
        body: encoded_body,
        json_rpc_id: None,
        transport: clyote_core::execution::HttpTransportOptions::service(),
    };
    let timeout = Duration::from_secs(30);
    let resp = context
        .http
        .send(&req, context.limits.response_bytes, timeout)?;
    *requests_used += 1;
    Ok(resp)
}
