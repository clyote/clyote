//! HTTP delivery of commit notifications to one configured `clyote-transform` pipeline.

mod listener;

use std::io::Read;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::time::Duration;

use base64::Engine;
use clyote_core::downstream_trigger::{
    CommitNotification, DownstreamRule, RUN_COMMITTED_EVENT_TYPE, evaluate_downstream_triggers,
};
use clyote_core::serve_auth::{
    RotatableBearerAuth, TokenSlot, resolve_slots, token_header_name, validate_serve_bind_security,
};
use clyote_core::serve_contract::{ServeTriggerRequest, ServeTriggerResponse};
use clyote_runtime::cancellation::{self, SignalCancellation};
use clyote_runtime::exit::{EXIT_NOT_STARTED, EXIT_SUCCESS};
use hyper::Method;
use hyper::header::{AUTHORIZATION, HeaderMap};
use hyper::http::request::Parts;
use serde_json::Value;

use crate::command::{self, Collect, ProcessStores, RunArgs};
use crate::telemetry;
use listener::{Answer, Gate, Listener};

const MAX_REQUEST_BYTES: u64 = 1024 * 1024;
const TOKEN_ENV: &str = clyote_core::product::env::TRANSFORM_SERVE_TOKEN;
const TOKEN_DIGEST_ENV: &str = clyote_core::product::env::TRANSFORM_SERVE_TOKEN_SHA256;
const PREVIOUS_TOKEN_ENV: &str = clyote_core::product::env::TRANSFORM_SERVE_PREVIOUS_TOKEN;
const PREVIOUS_TOKEN_DIGEST_ENV: &str =
    clyote_core::product::env::TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256;
const TOKEN_HEADER_ENV: &str = clyote_core::product::env::TRANSFORM_SERVE_TOKEN_HEADER;
/// The header that carries the raw token unless `CLYOTE_TRANSFORM_SERVE_TOKEN_HEADER` renames it.
const DEFAULT_TOKEN_HEADER: &str = clyote_core::product::header::TRANSFORM_SERVE_TOKEN;

/// Authentication of `clyote-transform serve`: the current and the previous token, accepted from
/// `Authorization: Bearer <token>` or raw from the token header. Behind Cloud Run IAM the
/// `Authorization` header holds a Google identity token, so callers there use the token header.
struct ServeAuth {
    tokens: RotatableBearerAuth,
    /// Lower-case name of the header that carries the raw token.
    header: String,
}

/// The four token variables of `clyote-transform serve`, as read.
#[derive(Clone, Copy, Default)]
struct TokenValues<'a> {
    token: Option<&'a str>,
    token_digest: Option<&'a str>,
    previous: Option<&'a str>,
    previous_digest: Option<&'a str>,
}

impl ServeAuth {
    /// The authentication the variables configure, or `None` when no token or digest is set. Each
    /// of the current and the previous slot holds a token or its SHA-256 digest, not both. A token
    /// under 32 bytes and a malformed digest are refused.
    fn from_values(values: &TokenValues<'_>, header: Option<&str>) -> Result<Option<Self>, String> {
        let digests = resolve_slots(&[
            TokenSlot {
                token_variable: TOKEN_ENV,
                token: values.token,
                digest_variable: TOKEN_DIGEST_ENV,
                digest: values.token_digest,
            },
            TokenSlot {
                token_variable: PREVIOUS_TOKEN_ENV,
                token: values.previous,
                digest_variable: PREVIOUS_TOKEN_DIGEST_ENV,
                digest: values.previous_digest,
            },
        ])?;
        if digests.is_empty() {
            return Ok(None);
        }
        let header = token_header_name(header, DEFAULT_TOKEN_HEADER)
            .map_err(|message| format!("{TOKEN_HEADER_ENV}: {message}"))?;
        let tokens = RotatableBearerAuth::from_digests(digests)?;
        Ok(Some(Self { tokens, header }))
    }

    fn from_env() -> Result<Option<Self>, String> {
        let read = |name: &str| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(std::env::VarError::NotUnicode(_)) => Err(format!("{name} must be valid UTF-8")),
        };
        let token = read(TOKEN_ENV)?;
        let token_digest = read(TOKEN_DIGEST_ENV)?;
        let previous = read(PREVIOUS_TOKEN_ENV)?;
        let previous_digest = read(PREVIOUS_TOKEN_DIGEST_ENV)?;
        Self::from_values(
            &TokenValues {
                token: token.as_deref(),
                token_digest: token_digest.as_deref(),
                previous: previous.as_deref(),
                previous_digest: previous_digest.as_deref(),
            },
            read(TOKEN_HEADER_ENV)?.as_deref(),
        )
    }

    fn authorizes(&self, headers: &HeaderMap) -> bool {
        fn value<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
            headers.get(name).and_then(|value| value.to_str().ok())
        }
        self.tokens.verify_request(
            value(headers, AUTHORIZATION.as_str()),
            value(headers, &self.header),
        )
    }
}

/// The component every event of `clyote-transform serve` names.
const COMPONENT: &str = "serve";

const UNAUTHORIZED_EVENT: &str = "clyote_transform_serve_unauthorized";
const REJECTED_EVENT: &str = "clyote_transform_serve_rejected";
const RECEIVE_FAILED_EVENT: &str = "clyote_transform_serve_receive_failed";

/// How a refused request is logged and counted: the event, the closed reason and the step of the
/// request that stopped it. Only the answers below are covered: a `401` and the three `400`s.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Rejected {
    event: &'static str,
    /// A member of [`telemetry::REJECTION_REASONS`].
    reason: &'static str,
    step: &'static str,
}

/// The logging and counting of the answer `(code, reason)`, or `None` for an answer that is neither
/// a `401` nor one of the `400`s the request decoding gives.
fn rejection(code: u16, reason: &str) -> Option<Rejected> {
    let (event, reason, step) = match (code, reason) {
        (401, "unauthorized") => (UNAUTHORIZED_EVENT, "token_rejected", "authenticate"),
        (400, "invalid_body") => (REJECTED_EVENT, "invalid_body", "read_body"),
        (400, "invalid_commit_event") => (REJECTED_EVENT, "invalid_commit_event", "decode_event"),
        (400, "invalid_trigger") => (REJECTED_EVENT, "invalid_trigger", "build_trigger"),
        _ => return None,
    };
    Some(Rejected {
        event,
        reason,
        step,
    })
}

/// The structured warning for a refused request. It names the method, one of the fixed route
/// labels, the closed reason, the component and the step, never the request's own URL, which a
/// caller controls and could fill with a credential, and no header or body.
fn rejection_event(
    rejected: &Rejected,
    method: &Method,
    url: &str,
    pipeline_id: &str,
    suppressed: u64,
) -> Value {
    let route = if url.split('?').next() == Some("/commit") {
        "/commit"
    } else {
        "other"
    };
    let mut event = serde_json::json!({
        "severity": "WARNING",
        "message": rejected.event,
        "pipeline_id": pipeline_id,
        "component": COMPONENT,
        "step": rejected.step,
        "reason": rejected.reason,
        "method": method.as_str(),
        "route": route,
    });
    if suppressed > 0 {
        event["suppressed"] = suppressed.into();
    }
    event
}

/// The structured error for the failure of the listener's receive, which stops the service.
fn receive_failed_event(pipeline_id: &str) -> Value {
    serde_json::json!({
        "severity": "ERROR",
        "message": RECEIVE_FAILED_EVENT,
        "pipeline_id": pipeline_id,
        "component": COMPONENT,
        "step": "receive",
        "reason": "receive_failed",
    })
}

/// At most this many refused requests of one kind are logged per second; the others are counted.
const REJECTION_LOGS_PER_SECOND: u32 = 5;

static UNAUTHORIZED_LOG: clyote_core::serve_auth::LogLimiter =
    clyote_core::serve_auth::LogLimiter::new(REJECTION_LOGS_PER_SECOND);

static REJECTED_LOG: clyote_core::serve_auth::LogLimiter =
    clyote_core::serve_auth::LogLimiter::new(REJECTION_LOGS_PER_SECOND);

/// The event to log for a refused request, or `None` when this second's budget for its kind is
/// spent. The next event that is logged carries the count of the ones that were not.
fn limited_rejection_event(
    limiter: &clyote_core::serve_auth::LogLimiter,
    now: std::time::Instant,
    rejected: &Rejected,
    method: &Method,
    url: &str,
    pipeline_id: &str,
) -> Option<Value> {
    limiter
        .admit(now)
        .map(|suppressed| rejection_event(rejected, method, url, pipeline_id, suppressed))
}

/// Counts the answer `(code, reason)` when it is a refusal and logs it within the rate limit. The
/// counter counts every refusal, the log only what the limit admits.
fn observe_rejection(code: u16, reason: &str, method: &Method, url: &str, pipeline_id: &str) {
    let Some(rejected) = rejection(code, reason) else {
        return;
    };
    telemetry::rejected(rejected.reason);
    let limiter = if rejected.event == UNAUTHORIZED_EVENT {
        &UNAUTHORIZED_LOG
    } else {
        &REJECTED_LOG
    };
    if let Some(event) = limited_rejection_event(
        limiter,
        std::time::Instant::now(),
        &rejected,
        method,
        url,
        pipeline_id,
    ) {
        emit_event(&event);
    }
}

/// The one place the events of this service reach the shared emitter: the level filter, the
/// `severity` and `level` fields, the summary `message` and the log export.
fn emit_event(event: &Value) {
    clyote_runtime::log::emit(event);
}

#[derive(clap::Args)]
pub struct ServeArgs {
    /// Transform pipeline document.
    #[arg(long)]
    pub pipeline: PathBuf,
    /// The stage of the Pipeline to serve: its key under `transform`. Needed only when the
    /// Pipeline holds more than one.
    #[arg(long)]
    pub stage: Option<String>,
    /// JSON array of downstream rules targeting this pipeline.
    #[arg(long)]
    pub rules: PathBuf,
    /// HTTP socket. Non-loopback addresses require CLYOTE_TRANSFORM_SERVE_TOKEN (at least 32 bytes), sent
    /// as `X-Clyote-Transform-Token: <token>` or `Authorization: Bearer <token>`, or its digest in
    /// CLYOTE_TRANSFORM_SERVE_TOKEN_SHA256 (from `clyote serve token-digest`). CLYOTE_TRANSFORM_SERVE_PREVIOUS_TOKEN
    /// or CLYOTE_TRANSFORM_SERVE_PREVIOUS_TOKEN_SHA256 is accepted too, for rotation;
    /// CLYOTE_TRANSFORM_SERVE_TOKEN_HEADER renames the header. The
    /// `/commit` route receives Pub/Sub push and Eventarc calls, which cannot add a header, so it
    /// is not usable behind a token until Google identity-token verification exists.
    #[arg(long, default_value = "127.0.0.1:8080")]
    pub listen: SocketAddr,
}

pub fn serve(args: &ServeArgs) -> ExitCode {
    clyote_core::secrets::dotenv::forbid();
    match serve_inner(args) {
        Ok(()) => ExitCode::from(EXIT_SUCCESS),
        Err(code) => {
            eprintln!("{code}");
            ExitCode::from(EXIT_NOT_STARTED)
        }
    }
}

fn serve_inner(args: &ServeArgs) -> Result<(), String> {
    let loaded = command::load_documents_offline(Some(&args.pipeline), args.stage.as_deref())
        .map_err(|_| "serve_pipeline_invalid".to_owned())?;
    command::check_pipeline(&loaded).map_err(|_| "serve_pipeline_invalid".to_owned())?;
    let rules: Vec<DownstreamRule> = std::fs::File::open(&args.rules)
        .ok()
        .and_then(|file| read_body(file).ok())
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .ok_or_else(|| "serve_rules_invalid".to_owned())?;
    if rules.is_empty()
        || rules.iter().any(|rule| {
            rule.target_pipeline != loaded.pipeline_id
                || rule.source_pipeline.trim().is_empty()
                || rule.source_pipeline == loaded.pipeline_id
                || rule
                    .required_streams
                    .iter()
                    .any(|stream| stream.trim().is_empty())
        })
    {
        return Err("serve_rules_invalid".to_owned());
    }
    let auth = ServeAuth::from_env()?;
    validate_serve_bind_security(args.listen.ip(), auth.is_some())
        .map_err(|_| "serve_auth_required".to_owned())?;

    cancellation::reset();
    cancellation::install_signal_handler().map_err(|_| "signal_handler_unavailable".to_owned())?;
    let socket = TcpListener::bind(args.listen).map_err(|_| "serve_bind_failed".to_owned())?;
    let (jobs, queue) = channel();
    let gate = Gate {
        auth,
        rules,
        pipeline_id: loaded.pipeline_id.clone(),
        jobs,
    };
    let server = Listener::start(socket, gate).map_err(|_| "serve_bind_failed".to_owned())?;
    let mut run = RunArgs {
        pipeline: Some(args.pipeline.clone()),
        stage: args.stage.clone(),
        json: true,
        ..RunArgs::default()
    };
    while !cancellation::is_cancelled() {
        match queue.recv_timeout(Duration::from_millis(250)) {
            Ok(job) => {
                run.idempotency_key = job.trigger.idempotency_key;
                // A caller that is gone gets no answer; its delivery is repeated.
                let _ = job.reply.send(run_once(&run));
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                telemetry::receive_failed();
                emit_event(&receive_failed_event(&loaded.pipeline_id));
                return Err("serve_receive_failed".to_owned());
            }
        }
    }
    // Jobs still queued are answered as failed, so that the sender delivers them again.
    drop(queue);
    server.stop();
    Ok(())
}

/// One run of the pipeline, and the answer of the request that asked for it.
fn run_once(run: &RunArgs) -> Answer {
    let mut console = Collect::default();
    let operation = clyote_runtime::telemetry::Operation::start("clyote.transform.run", &[]);
    let exit = command::execute(run, &ProcessStores, &SignalCancellation, &mut console);
    operation.finish_exit(ExitCode::from(exit));
    let parsed: Option<ServeTriggerResponse> = console
        .stdout
        .lines()
        .last()
        .and_then(|line| serde_json::from_str(line).ok());
    // A terminal manifest is replayed under the same key. A delivery that never reached a
    // terminal result should be retried by the transport.
    match parsed {
        Some(result) => (200, result),
        None if exit == EXIT_SUCCESS => (200, status("succeeded")),
        None => (503, status("run_failed")),
    }
}

fn status(status: &str) -> ServeTriggerResponse {
    ServeTriggerResponse {
        status: status.to_owned(),
        run_id: None,
    }
}

type Rejection = (u16, &'static str);

/// What a request is refused for before its body is read, so that a refusal never waits for one.
/// `announced` is the length the request declares.
fn admit(parts: &Parts, announced: u64, auth: Option<&ServeAuth>) -> Result<(), Rejection> {
    // The caller counts and logs every refusal.
    match auth {
        Some(auth) if !auth.authorizes(&parts.headers) => return Err((401, "unauthorized")),
        // Without a token only the address says who calls, and a page open in a browser on this
        // machine reaches it too. A browser names that page in `Origin`.
        None if parts.headers.contains_key(hyper::header::ORIGIN) => {
            return Err((403, "origin_refused"));
        }
        _ => {}
    }
    if parts.uri.path_and_query().map(|path| path.as_str()) != Some("/commit") {
        return Err((404, "not_found"));
    }
    if parts.method != Method::POST {
        return Err((405, "method_not_allowed"));
    }
    if announced > MAX_REQUEST_BYTES {
        return Err((413, "body_too_large"));
    }
    Ok(())
}

/// The run an admitted request asks for with its `body`, or `None` when no rule asks for one.
fn route_body(
    parts: &Parts,
    body: &[u8],
    rules: &[DownstreamRule],
) -> Result<Option<ServeTriggerRequest>, Rejection> {
    let header = |name: &str| {
        parts
            .headers
            .get(name)
            .and_then(|value| value.to_str().ok())
    };
    let commit = decode_commit(header("ce-type"), header("ce-specversion"), body)?;
    match commit {
        Some(commit) => trigger_for(&commit, rules),
        None => Ok(None),
    }
}

fn read_body(reader: impl Read) -> Result<Vec<u8>, Rejection> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_REQUEST_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| (400, "invalid_body"))?;
    if bytes.len() as u64 > MAX_REQUEST_BYTES {
        return Err((413, "body_too_large"));
    }
    Ok(bytes)
}

/// Accept binary CloudEvents over HTTP or in a wrapped Pub/Sub push delivery.
fn decode_commit(
    event_type: Option<&str>,
    version: Option<&str>,
    body: &[u8],
) -> Result<Option<CommitNotification>, Rejection> {
    let invalid = (400, "invalid_commit_event");
    if let Some(event_type) = event_type {
        if event_type != RUN_COMMITTED_EVENT_TYPE {
            return Ok(None);
        }
        if version != Some("1.0") {
            return Err(invalid);
        }
        return serde_json::from_slice(body).map(Some).map_err(|_| invalid);
    }
    let envelope: Value = serde_json::from_slice(body).map_err(|_| invalid)?;
    let message = &envelope["message"];
    let event_type = message["attributes"]["ce-type"].as_str().ok_or(invalid)?;
    if event_type != RUN_COMMITTED_EVENT_TYPE {
        return Ok(None);
    }
    if message["attributes"]["ce-specversion"].as_str() != Some("1.0") {
        return Err(invalid);
    }
    let data = base64::engine::general_purpose::STANDARD
        .decode(message["data"].as_str().ok_or(invalid)?)
        .map_err(|_| invalid)?;
    serde_json::from_slice(&data).map(Some).map_err(|_| invalid)
}

fn trigger_for(
    event: &CommitNotification,
    rules: &[DownstreamRule],
) -> Result<Option<ServeTriggerRequest>, Rejection> {
    if event.pipeline_id.trim().is_empty()
        || event.run_id.trim().is_empty()
        || event.streams.iter().any(|stream| stream.trim().is_empty())
    {
        return Err((400, "invalid_commit_event"));
    }
    // All configured matches target the same pipeline. Overlapping rules still run it once.
    let Some(run) = evaluate_downstream_triggers(event, rules)
        .into_iter()
        .next()
    else {
        return Ok(None);
    };
    // Include the upstream pipeline: run IDs are scoped to their pipeline.
    // JSON framing also makes the tuple unambiguous when identifiers contain separators.
    let identity = serde_json::to_vec(&(&event.pipeline_id, &event.run_id, &run.target_pipeline))
        .expect("trigger identity is serializable");
    let idempotency_key = clyote_core::digest::sha256_hex(&identity);
    let request = ServeTriggerRequest {
        pipeline_id: run.target_pipeline,
        idempotency_key: Some(idempotency_key),
        maintenance: None,
    };
    request.validate().map_err(|_| (400, "invalid_trigger"))?;
    Ok(Some(request))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn pubsub_commit_produces_a_replayable_serve_trigger() {
        let data = json!({"pipeline_id":"raw","run_id":"run-1","streams":["surveys"]});
        let envelope = json!({"message":{
            "attributes":{"ce-type":"run.committed","ce-specversion":"1.0"},
            "data":base64::engine::general_purpose::STANDARD.encode(data.to_string()),
        }});
        let event = decode_commit(None, None, envelope.to_string().as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(
            decode_commit(
                Some(RUN_COMMITTED_EVENT_TYPE),
                Some("1.0"),
                data.to_string().as_bytes(),
            )
            .unwrap(),
            Some(event.clone())
        );
        let rule = DownstreamRule {
            source_pipeline: "raw".into(),
            required_streams: vec!["surveys".into()],
            target_pipeline: "derived".into(),
        };
        let rules = [rule.clone(), rule];
        let trigger = trigger_for(&event, &rules).unwrap().unwrap();
        assert_eq!(trigger.pipeline_id, "derived");
        assert!(
            trigger
                .idempotency_key
                .as_deref()
                .is_some_and(clyote_runtime::invocation::valid_idempotency_key)
        );
        let other_source = CommitNotification {
            pipeline_id: "other".into(),
            ..event.clone()
        };
        let other_rule = DownstreamRule {
            source_pipeline: "other".into(),
            ..rules[0].clone()
        };
        assert_ne!(
            trigger.idempotency_key,
            trigger_for(&other_source, &[other_rule])
                .unwrap()
                .unwrap()
                .idempotency_key
        );
        assert_eq!(trigger.maintenance, None);
        assert_eq!(trigger_for(&event, &rules).unwrap(), Some(trigger));
        let wrong_stream = CommitNotification {
            streams: vec!["users".into()],
            ..event
        };
        assert_eq!(trigger_for(&wrong_stream, &rules).unwrap(), None);
    }

    #[test]
    fn ignores_row_events_and_refuses_malformed_commit_events() {
        assert_eq!(
            decode_commit(Some("surveys"), Some("1.0"), b"{}").unwrap(),
            None
        );
        assert!(decode_commit(Some(RUN_COMMITTED_EVENT_TYPE), Some("0.3"), b"{}").is_err());
        assert!(decode_commit(Some(RUN_COMMITTED_EVENT_TYPE), Some("1.0"), b"{}").is_err());
    }

    const CURRENT: &str = "0123456789abcdef0123456789abcdef-current";
    const PREVIOUS: &str = "0123456789abcdef0123456789abcdef-previous";

    /// The authentication of a token and a previous token given as plaintext.
    fn plain(
        token: Option<&str>,
        previous: Option<&str>,
        header: Option<&str>,
    ) -> Result<Option<ServeAuth>, String> {
        ServeAuth::from_values(
            &TokenValues {
                token,
                previous,
                ..TokenValues::default()
            },
            header,
        )
    }

    fn auth() -> ServeAuth {
        plain(Some(CURRENT), Some(PREVIOUS), None).unwrap().unwrap()
    }

    /// A listener on a loopback port behind the tokens of [`auth`], with a thread that answers each
    /// run as succeeded.
    fn serving() -> (SocketAddr, Listener) {
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = socket.local_addr().unwrap();
        let (jobs, queue) = channel();
        let gate = Gate {
            auth: Some(auth()),
            rules: vec![DownstreamRule {
                source_pipeline: "raw".into(),
                required_streams: vec![],
                target_pipeline: "derived".into(),
            }],
            pipeline_id: "derived".into(),
            jobs,
        };
        let server = Listener::start(socket, gate).unwrap();
        std::thread::spawn(move || {
            for job in queue {
                let _ = job.reply.send((200, status("succeeded")));
            }
        });
        (address, server)
    }

    /// A connection that has sent `raw_request`. A read that waits ten seconds fails the test.
    fn sent(address: SocketAddr, raw_request: &str) -> std::net::TcpStream {
        use std::io::Write;
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream.write_all(raw_request.as_bytes()).unwrap();
        stream
    }

    /// Everything the server writes before it closes the connection.
    fn read_all(mut stream: std::net::TcpStream) -> String {
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }

    /// Serve one request and return what the client reads.
    fn answer(raw_request: &str) -> String {
        let (address, server) = serving();
        let response = read_all(sent(address, raw_request));
        server.stop();
        response
    }

    /// Without a token, a page open in a browser on the same machine reaches the loopback port;
    /// the `Origin` its browser adds is refused.
    #[test]
    fn without_a_token_a_request_from_a_web_page_is_refused() {
        let request = |origin: Option<&str>| {
            let mut request = hyper::Request::post("/commit");
            if let Some(origin) = origin {
                request = request.header("Origin", origin);
            }
            request.body(()).unwrap().into_parts().0
        };
        assert_eq!(admit(&request(None), 0, None), Ok(()));
        assert_eq!(
            admit(&request(Some("https://page.example")), 0, None),
            Err((403, "origin_refused"))
        );
    }

    #[test]
    fn a_commit_that_matches_a_rule_is_run_and_answered() {
        let body = json!({"pipeline_id":"raw","run_id":"run-1","streams":["surveys"]}).to_string();
        let response = answer(&format!(
            "POST /commit HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {CURRENT}\r\n\
             ce-type: {RUN_COMMITTED_EVENT_TYPE}\r\nce-specversion: 1.0\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ));
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.contains(r#""status":"succeeded""#), "{response}");
    }

    #[test]
    fn a_huge_or_unfinished_request_neither_blocks_the_next_one_nor_ends_the_server() {
        let (address, server) = serving();
        let next = || {
            let request = format!(
                "GET /other HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {CURRENT}\r\nConnection: close\r\n\r\n"
            );
            let response = read_all(sent(address, &request));
            assert!(response.starts_with("HTTP/1.1 404"), "{response}");
        };
        // No token and no byte of the announced body: answered and closed at once.
        for (length, code) in [
            ("100000", "401"),
            ("1000000000000000", "401"),
            ("18446744073709551615", "431"),
        ] {
            let held = sent(
                address,
                &format!(
                    "POST /commit HTTP/1.1\r\nHost: localhost\r\nContent-Length: {length}\r\n\r\n"
                ),
            );
            next();
            let response = read_all(held);
            assert!(
                response.starts_with(&format!("HTTP/1.1 {code}")),
                "{length}: {response}"
            );
        }
        // A head that never ends, and a caller with the token whose body never comes.
        let half = sent(address, "POST /commit HTTP/1.1\r\nHost: local");
        let waiting = sent(
            address,
            &format!(
                "POST /commit HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {CURRENT}\r\nContent-Length: 100\r\n\r\n"
            ),
        );
        next();
        drop((half, waiting));
        // With the token, a length over the bound is refused before any of it arrives.
        let response = answer(&format!(
            "POST /commit HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {CURRENT}\r\nContent-Length: 1000000000000000\r\n\r\n"
        ));
        assert!(response.starts_with("HTTP/1.1 413"), "{response}");
        server.stop();
    }

    fn get_with(headers: &str) -> String {
        answer(&format!(
            "GET /other HTTP/1.1\r\nHost: localhost\r\n{headers}Connection: close\r\n\r\n"
        ))
    }

    #[test]
    fn both_rotation_tokens_pass_from_either_header() {
        let iam = "Authorization: Bearer eyJ.eyJ.SIGNATURE_REMOVED_BY_GOOGLE\r\n";
        for token in [CURRENT, PREVIOUS] {
            // A refusal later than authentication answers 404 for this route.
            for headers in [
                format!("{iam}X-Clyote-Transform-Token: {token}\r\n"),
                format!("x-clyote-transform-token: {token}\r\n"),
                format!("Authorization: Bearer {token}\r\n"),
            ] {
                let response = get_with(&headers);
                assert!(response.starts_with("HTTP/1.1 404"), "{response}");
            }
        }
        for headers in [
            format!("{iam}X-Clyote-Transform-Token: wrong\r\n"),
            format!("{iam}X-Clyote-Token: {CURRENT}\r\n"),
            iam.to_owned(),
            String::new(),
        ] {
            let response = get_with(&headers);
            assert!(response.starts_with("HTTP/1.1 401"), "{response}");
        }
    }

    #[test]
    fn a_401_carries_the_challenge_and_neither_it_nor_its_log_holds_the_token() {
        let response = answer(&format!(
            "POST /commit?access={CURRENT} HTTP/1.1\r\nHost: localhost\r\n\
             Authorization: Bearer {CURRENT}x\r\nX-Clyote-Transform-Token: {CURRENT}y\r\n\
             Content-Length: 0\r\nConnection: close\r\n\r\n"
        ));
        assert!(response.starts_with("HTTP/1.1 401"), "{response}");
        assert!(
            response
                .to_ascii_lowercase()
                .contains("www-authenticate: bearer"),
            "{response}"
        );
        let unauthorized = rejection(401, "unauthorized").unwrap();
        let log = rejection_event(
            &unauthorized,
            &Method::POST,
            &format!("/{CURRENT}?access={CURRENT}"),
            "derived",
            0,
        )
        .to_string();
        let event: Value = serde_json::from_str(&log).unwrap();
        assert_eq!(event["message"], "clyote_transform_serve_unauthorized");
        assert_eq!(event["route"], "other");
        let known =
            rejection_event(&unauthorized, &Method::POST, "/commit?a=b", "derived", 0).to_string();
        assert!(known.contains(r#""route":"/commit""#), "{known}");
        for end in 4..=CURRENT.len() {
            let prefix = &CURRENT[..end];
            assert!(!log.contains(prefix), "log holds {prefix}");
            assert!(!known.contains(prefix), "log holds {prefix}");
            assert!(!response.contains(prefix), "response holds {prefix}");
        }
    }

    #[test]
    fn a_short_token_is_refused_with_the_registered_code() {
        let short = "a".repeat(31);
        for (token, previous) in [
            (Some(short.as_str()), None),
            (Some(CURRENT), Some(short.as_str())),
        ] {
            let message = plain(token, previous, None).err().unwrap();
            assert!(
                message.starts_with("CLY-SERVE-AUTH-TOKEN-TOO-SHORT"),
                "{message}"
            );
            assert!(!message.contains(&short));
        }
        assert!(
            clyote_core::diagnostic_registry::lookup("CLY-SERVE-AUTH-TOKEN-TOO-SHORT").is_some()
        );
        assert!(plain(None, None, None).unwrap().is_none());
        assert!(plain(Some(""), Some(""), None).unwrap().is_none());
        assert!(plain(Some(CURRENT), None, Some("Authorization")).is_err());
        let renamed = plain(Some(CURRENT), None, Some("X-My-Token"))
            .unwrap()
            .unwrap();
        assert_eq!(renamed.header, "x-my-token");
    }

    #[test]
    fn the_401_log_is_limited_per_second_and_reports_the_suppressed_count() {
        use std::time::{Duration, Instant};
        let limiter = clyote_core::serve_auth::LogLimiter::new(5);
        let start = Instant::now();
        let url = format!("/{CURRENT}?access={CURRENT}");
        let rejected = rejection(401, "unauthorized").unwrap();
        let events: Vec<Value> = (0..200)
            .filter_map(|_| {
                limited_rejection_event(&limiter, start, &rejected, &Method::POST, &url, "derived")
            })
            .collect();
        assert_eq!(events.len(), 5);
        assert!(events.iter().all(|event| event.get("suppressed").is_none()));
        let next = limited_rejection_event(
            &limiter,
            start + Duration::from_secs(1),
            &rejected,
            &Method::POST,
            &url,
            "derived",
        )
        .unwrap();
        assert_eq!(next["suppressed"], 195);
        let line = next.to_string();
        for end in 4..=CURRENT.len() {
            assert!(!line.contains(&CURRENT[..end]), "line holds a token prefix");
        }
    }

    #[test]
    fn only_a_401_and_the_three_400_answers_are_rejections_with_a_closed_reason_and_step() {
        let mut seen = Vec::new();
        for (code, reason, event, expected, step) in [
            (
                401,
                "unauthorized",
                "clyote_transform_serve_unauthorized",
                "token_rejected",
                "authenticate",
            ),
            (
                400,
                "invalid_body",
                "clyote_transform_serve_rejected",
                "invalid_body",
                "read_body",
            ),
            (
                400,
                "invalid_commit_event",
                "clyote_transform_serve_rejected",
                "invalid_commit_event",
                "decode_event",
            ),
            (
                400,
                "invalid_trigger",
                "clyote_transform_serve_rejected",
                "invalid_trigger",
                "build_trigger",
            ),
        ] {
            let rejected = rejection(code, reason).unwrap();
            assert_eq!(rejected.event, event);
            assert_eq!(rejected.reason, expected);
            assert_eq!(rejected.step, step);
            assert!(telemetry::REJECTION_REASONS.contains(&rejected.reason));
            seen.push(rejected.reason);
        }
        seen.sort_unstable();
        let mut all = telemetry::REJECTION_REASONS.to_vec();
        all.sort_unstable();
        assert_eq!(seen, all, "every counted reason has an answer");
        for (code, reason) in [
            (404, "not_found"),
            (405, "method_not_allowed"),
            (413, "body_too_large"),
            (400, "unauthorized"),
            (401, "invalid_body"),
            (400, "canary-reason"),
        ] {
            assert_eq!(rejection(code, reason), None, "{code} {reason}");
        }
        // The reasons `route` and its helpers return for a 400 are the ones listed here.
        assert_eq!(read_body(&b"{}"[..]).map(|body| body.len()), Ok(2));
        assert_eq!(
            decode_commit(Some(RUN_COMMITTED_EVENT_TYPE), Some("0.3"), b"{}"),
            Err((400, "invalid_commit_event"))
        );
    }

    #[test]
    fn a_400_event_is_a_warning_with_component_step_and_reason_and_holds_no_request_text() {
        let rejected = rejection(400, "invalid_commit_event").unwrap();
        let url = format!("/commit?access={CURRENT}");
        let event = rejection_event(&rejected, &Method::POST, &url, "derived", 0);
        assert_eq!(event["severity"], "WARNING");
        assert_eq!(event["message"], "clyote_transform_serve_rejected");
        assert_eq!(event["component"], "serve");
        assert_eq!(event["step"], "decode_event");
        assert_eq!(event["reason"], "invalid_commit_event");
        assert_eq!(event["pipeline_id"], "derived");
        assert_eq!(event["method"], "POST");
        assert_eq!(event["route"], "/commit");
        assert!(event.get("suppressed").is_none());
        let line = event.to_string();
        for end in 4..=CURRENT.len() {
            assert!(
                !line.contains(&CURRENT[..end]),
                "event holds {end} bytes of a token"
            );
        }
        // The shared formatter keeps every closed field and adds `event` and `level`.
        let formatted = clyote_runtime::log::format_event(&event);
        assert_eq!(formatted["event"], "clyote_transform_serve_rejected");
        assert_eq!(formatted["level"], "WARN");
        for field in ["component", "step", "reason", "pipeline_id", "route"] {
            assert_eq!(formatted[field], event[field], "{field}");
        }
    }

    #[test]
    fn a_receive_failure_is_an_error_with_component_step_and_reason() {
        let event = receive_failed_event("derived");
        assert_eq!(event["severity"], "ERROR");
        assert_eq!(event["message"], "clyote_transform_serve_receive_failed");
        assert_eq!(event["component"], "serve");
        assert_eq!(event["step"], "receive");
        assert_eq!(event["reason"], "receive_failed");
        assert_eq!(event["pipeline_id"], "derived");
        assert_eq!(event.as_object().unwrap().len(), 6, "{event}");
        let formatted = clyote_runtime::log::format_event(&event);
        assert_eq!(formatted["event"], "clyote_transform_serve_receive_failed");
        assert_eq!(formatted["level"], "ERROR");
    }

    #[test]
    fn a_malformed_token_is_refused_with_the_registered_code_for_either_variable() {
        let good = "0123456789abcdef0123456789abcdef";
        for bad in [format!("{good}\n"), format!(" {good}"), format!("{good} x")] {
            for (token, previous) in [
                (Some(bad.as_str()), None),
                (Some(CURRENT), Some(bad.as_str())),
            ] {
                let message = plain(token, previous, None).err().unwrap();
                assert!(
                    message.starts_with("CLY-SERVE-AUTH-TOKEN-MALFORMED"),
                    "{message:?}"
                );
                assert!(!message.contains(good), "{message}");
            }
        }
        assert!(
            clyote_core::diagnostic_registry::lookup("CLY-SERVE-AUTH-TOKEN-MALFORMED").is_some()
        );
        for name in [
            "Host",
            "Content-Length",
            "Cookie",
            "X-Serverless-Authorization",
        ] {
            assert!(plain(Some(CURRENT), None, Some(name)).is_err(), "{name}");
        }
    }

    #[test]
    fn digests_authenticate_from_either_header_and_rotate() {
        use clyote_core::serve_auth::token_digest;
        let current = token_digest(CURRENT);
        let previous = token_digest(PREVIOUS);
        let values = TokenValues {
            token_digest: Some(&current),
            previous_digest: Some(&previous),
            ..TokenValues::default()
        };
        let auth = ServeAuth::from_values(&values, None).unwrap().unwrap();
        assert!(
            auth.tokens
                .verify_request(Some(&format!("Bearer {CURRENT}")), None)
        );
        assert!(auth.tokens.verify_request(None, Some(PREVIOUS)));
        assert!(
            !auth
                .tokens
                .verify_request(Some(&format!("Bearer {current}")), None)
        );
        assert!(!auth.tokens.verify_request(None, Some(&current)));
        // A digest and a token of the other slot mix.
        let mixed = TokenValues {
            token: Some(CURRENT),
            previous_digest: Some(&previous),
            ..TokenValues::default()
        };
        let auth = ServeAuth::from_values(&mixed, None).unwrap().unwrap();
        assert!(auth.tokens.verify_token(CURRENT) && auth.tokens.verify_token(PREVIOUS));
    }

    #[test]
    fn a_malformed_digest_and_a_slot_with_both_forms_are_refused_with_registered_codes() {
        use clyote_core::serve_auth::token_digest;
        let digest = token_digest(CURRENT);
        let bad = TokenValues {
            token_digest: Some("sha256:abc"),
            ..TokenValues::default()
        };
        let message = ServeAuth::from_values(&bad, None).err().unwrap();
        assert!(
            message.starts_with("CLY-SERVE-AUTH-DIGEST-MALFORMED"),
            "{message}"
        );
        assert!(message.contains(TOKEN_DIGEST_ENV), "{message}");
        let both = TokenValues {
            previous: Some(CURRENT),
            previous_digest: Some(&digest),
            ..TokenValues::default()
        };
        let message = ServeAuth::from_values(&both, None).err().unwrap();
        assert!(
            message.starts_with("CLY-SERVE-AUTH-TOKEN-AND-DIGEST"),
            "{message}"
        );
        assert!(
            !message.contains(CURRENT) && !message.contains(&digest),
            "{message}"
        );
        for code in [
            "CLY-SERVE-AUTH-DIGEST-MALFORMED",
            "CLY-SERVE-AUTH-TOKEN-AND-DIGEST",
        ] {
            assert!(
                clyote_core::diagnostic_registry::lookup(code).is_some(),
                "{code}"
            );
        }
    }
}
