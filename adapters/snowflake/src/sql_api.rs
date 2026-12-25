//! Snowflake SQL API v2 client:
//! - `POST /api/v2/statements` with `requestId` (UUID) and `retry=true` on idempotent retries.
//! - Asynchronous statement polling via `GET /api/v2/statements/{statementHandle}`.
//! - Pure-Rust HTTPS through the shared hardened client (no Snowflake driver, no C library).

use std::collections::BTreeMap;
use std::io::Read;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::auth::{AuthError, SnowflakeAuth, auth_headers};
use crate::planner::BindParam;

/// The most response body the client reads, above what one answer of the service holds.
const MAX_RESPONSE_BYTES: u64 = 128 * 1024 * 1024;

/// HTTP method for the Snowflake SQL API port.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlApiMethod {
    Get,
    Post,
}

/// Raw HTTP response from the Snowflake SQL API port.
#[derive(Debug, Clone)]
pub struct SqlApiHttpResponse {
    pub status: u16,
    pub body: String,
}

/// Port for executing HTTP requests against the Snowflake SQL API.
pub trait SnowflakeHttpPort {
    fn send(
        &mut self,
        method: SqlApiMethod,
        url: &str,
        headers: &[(String, String)],
        body: Option<&str>,
    ) -> Result<SqlApiHttpResponse, SqlApiError>;
}

/// HTTP client backed by `reqwest` with `rustls`, built by the shared hardened builder. A run uses
/// [`ReqwestSnowflakeHttp::hardened`]; [`ReqwestSnowflakeHttp::loopback`] is for a stand-in server
/// on this machine. No redirect is followed, no proxy is read from the environment, no request is
/// sent twice by the client and no error text names a URL, a header or a value.
pub struct ReqwestSnowflakeHttp {
    client: reqwest::blocking::Client,
    loopback_only: bool,
}

impl ReqwestSnowflakeHttp {
    /// The client of a run: HTTPS only, and the process egress policy applied to the resolved
    /// address.
    pub fn hardened() -> Result<Self, SqlApiError> {
        Self::build(true, clyote_http::current_egress_policy(Vec::new()), false)
    }

    /// A client for a stand-in server on this machine: plain HTTP, and no other host than
    /// `127.0.0.1`, `localhost` or `[::1]`.
    pub fn loopback() -> Result<Self, SqlApiError> {
        Self::build(false, clyote_http::EgressPolicy::metadata_refused(), true)
    }

    fn build(
        https_only: bool,
        egress: clyote_http::EgressPolicy,
        loopback_only: bool,
    ) -> Result<Self, SqlApiError> {
        let options = clyote_http::HardenedOptions {
            https_only,
            connect_timeout: Some(Duration::from_secs(10)),
            never_retry: true,
            egress: Some(egress),
            ..clyote_http::HardenedOptions::https()
        };
        let client = clyote_http::hardened_blocking_builder(&options)
            .timeout(Duration::from_secs(60))
            .build()
            .map_err(|_| SqlApiError::Transport("client unavailable".to_owned()))?;
        Ok(Self {
            client,
            loopback_only,
        })
    }
}

/// What may be said of a request that got no answer. The text of `reqwest` names the URL.
fn send_failure(error: &reqwest::Error) -> SqlApiError {
    let said = if error.is_timeout() {
        "the request timed out"
    } else if error.is_connect() {
        "the connection failed"
    } else {
        "the request failed"
    };
    SqlApiError::Transport(said.to_owned())
}

impl SnowflakeHttpPort for ReqwestSnowflakeHttp {
    fn send(
        &mut self,
        method: SqlApiMethod,
        url: &str,
        headers: &[(String, String)],
        body: Option<&str>,
    ) -> Result<SqlApiHttpResponse, SqlApiError> {
        let url = reqwest::Url::parse(url)
            .map_err(|_| SqlApiError::Transport("invalid URL".to_owned()))?;
        if self.loopback_only
            && !matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
        {
            return Err(SqlApiError::Transport(
                "egress refused: not a loopback address".to_owned(),
            ));
        }
        let mut req = match method {
            SqlApiMethod::Get => self.client.get(url),
            SqlApiMethod::Post => self.client.post(url),
        };
        for (k, v) in headers {
            req = req.header(k.as_str(), v.as_str());
        }
        if let Some(b) = body {
            req = req.body(b.to_owned());
        }
        let response = req.send().map_err(|error| send_failure(&error))?;
        let status = response.status().as_u16();
        let mut bytes = Vec::new();
        response
            .take(MAX_RESPONSE_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| SqlApiError::Transport("the answer could not be read".to_owned()))?;
        if bytes.len() as u64 > MAX_RESPONSE_BYTES {
            return Err(SqlApiError::Transport(
                "the answer is larger than the client reads".to_owned(),
            ));
        }
        Ok(SqlApiHttpResponse {
            status,
            body: String::from_utf8_lossy(&bytes).into_owned(),
        })
    }
}

/// Request payload for `POST /api/v2/statements`.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StatementRequest<'a> {
    pub statement: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub database: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warehouse: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parameters: Option<BTreeMap<&'static str, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bindings: Option<BTreeMap<String, ApiBinding<'a>>>,
}

/// A single bind variable entry in the SQL API v2 `bindings` map.
#[derive(Debug, Clone, Serialize)]
pub struct ApiBinding<'a> {
    #[serde(rename = "type")]
    pub type_name: &'a str,
    pub value: &'a str,
}

/// Response payload from `POST /api/v2/statements` or `GET /api/v2/statements/{handle}`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StatementResponse {
    pub code: Option<String>,
    pub message: Option<String>,
    pub statement_handle: Option<String>,
    pub statement_status_url: Option<String>,
    pub data: Option<Vec<Vec<Option<String>>>>,
    pub result_set_meta_data: Option<ResultSetMetaData>,
}

/// The part of the result description this client reads: how many partitions the rows span.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultSetMetaData {
    #[serde(default)]
    pub partition_info: Vec<serde_json::Value>,
}

/// Polling state machine outcome for a submitted statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PollState {
    Succeeded(Option<Vec<Vec<Option<String>>>>),
    Pending { handle: String },
    RetryableError { status: u16, message: String },
    PermanentError { status: u16, message: String },
}

/// Errors from the Snowflake SQL API v2 client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SqlApiError {
    Auth(AuthError),
    Transport(String),
    InvalidResponse(String),
    ExecutionFailed { status: u16, message: String },
    PollTimeout { handle: String },
}

impl From<AuthError> for SqlApiError {
    fn from(e: AuthError) -> Self {
        Self::Auth(e)
    }
}

impl std::fmt::Display for SqlApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auth(e) => write!(f, "Snowflake auth error: {e}"),
            Self::Transport(msg) => write!(f, "Snowflake HTTP transport error: {msg}"),
            Self::InvalidResponse(msg) => write!(f, "invalid Snowflake SQL API response: {msg}"),
            // The text of the service can hold values of a statement, so it is not printed.
            Self::ExecutionFailed { status, .. } => {
                write!(f, "Snowflake SQL API error ({status})")
            }
            Self::PollTimeout { handle } => {
                write!(f, "Snowflake statement {handle} timed out while polling")
            }
        }
    }
}

impl std::error::Error for SqlApiError {}

/// The closed class of a failed call, for the events and counters of a destination that goes on
/// without the answer. The text of the error never leaves with it.
pub(crate) fn reason(error: &SqlApiError) -> clyote_core::destinations::signals::Reason {
    use clyote_core::destinations::signals::Reason;
    match error {
        SqlApiError::Auth(_) => Reason::Unauthenticated,
        SqlApiError::Transport(_) => Reason::Transport,
        SqlApiError::InvalidResponse(_) => Reason::Other,
        SqlApiError::ExecutionFailed { status, .. } => Reason::of_status(*status),
        SqlApiError::PollTimeout { .. } => Reason::Timeout,
    }
}

/// Classify an HTTP response from `/api/v2/statements` into a [`PollState`].
pub fn classify_response(response: &SqlApiHttpResponse) -> Result<PollState, SqlApiError> {
    let parsed: Option<StatementResponse> = serde_json::from_str(&response.body).ok();
    let msg = parsed
        .as_ref()
        .and_then(|p| p.message.clone())
        .unwrap_or_else(|| response.body.clone());

    match response.status {
        200 => {
            // Only the first partition of a result is in the response. This client reads small
            // results, so a result that spans more is refused instead of being read in part.
            if parsed
                .as_ref()
                .and_then(|p| p.result_set_meta_data.as_ref())
                .is_some_and(|meta| meta.partition_info.len() > 1)
            {
                return Err(SqlApiError::InvalidResponse(
                    "result spans several partitions".to_owned(),
                ));
            }
            let data = parsed.and_then(|p| p.data);
            Ok(PollState::Succeeded(data))
        }
        202 => {
            let handle = parsed.and_then(|p| p.statement_handle).ok_or_else(|| {
                SqlApiError::InvalidResponse("202 missing statementHandle".to_owned())
            })?;
            Ok(PollState::Pending { handle })
        }
        408 | 429 | 500 | 502 | 503 | 504 => Ok(PollState::RetryableError {
            status: response.status,
            message: msg,
        }),
        status => Ok(PollState::PermanentError {
            status,
            message: msg,
        }),
    }
}

/// Client configuration for the Snowflake SQL API v2.
#[derive(Debug, Clone)]
pub struct SqlApiConfig {
    /// Base URL, e.g. `https://<account>.snowflakecomputing.com` (or `http://127.0.0.1:<port>` in tests).
    pub base_url: String,
    pub database: String,
    pub schema: String,
    pub warehouse: Option<String>,
    pub role: Option<String>,
    pub auth: SnowflakeAuth,
    pub poll_interval: Duration,
    pub max_polls: usize,
}

/// Submit a statement (or multi-statement block) with an explicit `request_id` and poll until completion.
#[allow(clippy::too_many_arguments)]
pub fn execute_statement(
    http: &mut dyn SnowflakeHttpPort,
    config: &SqlApiConfig,
    sql: &str,
    statement_count: usize,
    bindings: Option<&BTreeMap<String, BindParam>>,
    request_id: &str,
    is_retry: bool,
    now_secs: i64,
) -> Result<Option<Vec<Vec<Option<String>>>>, SqlApiError> {
    let (auth_val, token_type) = auth_headers(&config.auth, now_secs)?;
    let mut headers = vec![
        ("Authorization".to_owned(), auth_val),
        ("Content-Type".to_owned(), "application/json".to_owned()),
        ("Accept".to_owned(), "application/json".to_owned()),
        (
            "User-Agent".to_owned(),
            format!("{}-snowflake/0.1", clyote_core::product::NAME),
        ),
    ];
    if let Some(tt) = token_type {
        headers.push((
            "X-Snowflake-Authorization-Token-Type".to_owned(),
            tt.to_owned(),
        ));
    }

    let mut params = BTreeMap::new();
    params.insert("MULTI_STATEMENT_COUNT", statement_count.to_string());

    let api_bindings = bindings.map(|b| {
        b.iter()
            .map(|(k, v)| {
                (
                    k.clone(),
                    ApiBinding {
                        type_name: v.type_name,
                        value: v.value.as_str(),
                    },
                )
            })
            .collect()
    });

    let payload = StatementRequest {
        statement: sql,
        timeout: Some(300),
        database: Some(&config.database),
        schema: Some(&config.schema),
        warehouse: config.warehouse.as_deref(),
        role: config.role.as_deref(),
        parameters: Some(params),
        bindings: api_bindings,
    };
    let body_json =
        serde_json::to_string(&payload).map_err(|e| SqlApiError::InvalidResponse(e.to_string()))?;

    let base = config.base_url.trim_end_matches('/');
    let mut url = format!("{base}/api/v2/statements?async=true&requestId={request_id}");
    if is_retry {
        url.push_str("&retry=true");
    }

    let response = http.send(SqlApiMethod::Post, &url, &headers, Some(&body_json))?;
    let mut state = classify_response(&response)?;

    for _ in 0..config.max_polls {
        match state {
            PollState::Succeeded(data) => return Ok(data),
            PollState::Pending { handle } => {
                if !config.poll_interval.is_zero() {
                    std::thread::sleep(config.poll_interval);
                }
                let poll_url = format!("{base}/api/v2/statements/{handle}");
                let poll_response = http.send(SqlApiMethod::Get, &poll_url, &headers, None)?;
                state = classify_response(&poll_response)?;
            }
            PollState::RetryableError { status, message }
            | PollState::PermanentError { status, message } => {
                return Err(SqlApiError::ExecutionFailed { status, message });
            }
        }
    }

    match state {
        PollState::Pending { handle } => Err(SqlApiError::PollTimeout { handle }),
        PollState::Succeeded(data) => Ok(data),
        PollState::RetryableError { status, message }
        | PollState::PermanentError { status, message } => {
            Err(SqlApiError::ExecutionFailed { status, message })
        }
    }
}
