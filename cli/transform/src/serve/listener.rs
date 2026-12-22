//! The HTTP side of `clyote transform serve --rules`: hyper, the server `clyote serve` uses, on a
//! thread of its own. A request that is refused is answered without reading the body it announced,
//! and a slow one holds its own connection only. Runs stay on the caller's thread, one at a time.

use std::convert::Infallible;
use std::io;
use std::pin::pin;
use std::sync::Arc;
use std::sync::mpsc::Sender;
use std::thread::JoinHandle;
use std::time::Duration;

use clyote_core::downstream_trigger::DownstreamRule;
use clyote_core::serve_contract::{ServeTriggerRequest, ServeTriggerResponse};
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::{Body, Bytes, Incoming};
use hyper::header::{CONNECTION, CONTENT_TYPE, HeaderValue, WWW_AUTHENTICATE};
use hyper::http::request::Parts;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, watch};
use tokio::task::JoinSet;

use super::{
    MAX_REQUEST_BYTES, Rejection, ServeAuth, admit, observe_rejection, route_body, status,
};

/// How long the head of a request may take to arrive, and an idle connection may wait.
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// How long the body of an admitted request may take to arrive.
const BODY_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Most connections served at once; one beyond it is answered `503` and closed.
const MAX_CONNECTIONS: usize = 64;
/// How long the answers in hand may take to be written when the service stops.
const DRAIN: Duration = Duration::from_secs(5);

const BUSY: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nRetry-After: 5\r\nConnection: close\r\n\r\n";

/// The status and body of one answer.
pub(super) type Answer = (u16, ServeTriggerResponse);

/// A run that a request asked for. Its answer goes back through `reply`.
pub(super) struct Job {
    pub(super) trigger: ServeTriggerRequest,
    pub(super) reply: oneshot::Sender<Answer>,
}

/// What a connection needs to answer: who may call, which commits start a run, and where the runs
/// are queued.
pub(super) struct Gate {
    pub(super) auth: Option<ServeAuth>,
    pub(super) rules: Vec<DownstreamRule>,
    pub(super) pipeline_id: String,
    pub(super) jobs: Sender<Job>,
}

/// The running server. [`Listener::stop`] ends it.
pub(super) struct Listener {
    stop: watch::Sender<bool>,
    thread: JoinHandle<()>,
}

impl Listener {
    pub(super) fn start(listener: std::net::TcpListener, gate: Gate) -> io::Result<Self> {
        listener.set_nonblocking(true)?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (stop, stopped) = watch::channel(false);
        let thread = std::thread::Builder::new()
            .name("serve-http".to_owned())
            .spawn(move || runtime.block_on(accept(listener, Arc::new(gate), stopped)))?;
        Ok(Self { stop, thread })
    }

    /// Take no more connections and wait for the answers in hand.
    pub(super) fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.thread.join();
    }
}

/// Accept until stopped. A listener that cannot be used ends the thread, which closes the queue of
/// jobs and so ends the service.
async fn accept(
    listener: std::net::TcpListener,
    gate: Arc<Gate>,
    mut stopped: watch::Receiver<bool>,
) {
    let Ok(listener) = TcpListener::from_std(listener) else {
        return;
    };
    let mut connections = JoinSet::new();
    loop {
        while connections.try_join_next().is_some() {}
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = stopped.changed() => break,
        };
        let Ok((stream, _)) = accepted else {
            // Out of descriptors or a peer that vanished: do not spin on it.
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        };
        if connections.len() >= MAX_CONNECTIONS {
            let _ = stream.try_write(BUSY);
            continue;
        }
        connections.spawn(serve_connection(stream, Arc::clone(&gate), stopped.clone()));
    }
    drop(listener);
    let _ = tokio::time::timeout(DRAIN, async {
        while connections.join_next().await.is_some() {}
    })
    .await;
}

async fn serve_connection(stream: TcpStream, gate: Arc<Gate>, mut stopped: watch::Receiver<bool>) {
    let service = service_fn(move |request| answer(Arc::clone(&gate), request));
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .header_read_timeout(HEADER_READ_TIMEOUT)
        .title_case_headers(true)
        .max_buf_size(64 * 1024);
    let mut connection = pin!(builder.serve_connection(TokioIo::new(stream), service));
    tokio::select! {
        _ = connection.as_mut() => {}
        _ = stopped.changed() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
    }
}

async fn answer(
    gate: Arc<Gate>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let (parts, body) = request.into_parts();
    let announced = body.size_hint().lower();
    if let Err(refused) = admit(&parts, announced, gate.auth.as_ref()) {
        return Ok(refuse(&gate, &parts, refused));
    }
    let limited = Limited::new(body, MAX_REQUEST_BYTES as usize).collect();
    let body = match tokio::time::timeout(BODY_READ_TIMEOUT, limited).await {
        Err(_) => return Ok(refuse(&gate, &parts, (408, "request_timeout"))),
        Ok(Err(error)) if error.is::<LengthLimitError>() => {
            return Ok(refuse(&gate, &parts, (413, "body_too_large")));
        }
        Ok(Err(_)) => return Ok(refuse(&gate, &parts, (400, "invalid_body"))),
        Ok(Ok(collected)) => collected.to_bytes(),
    };
    let trigger = match route_body(&parts, &body, &gate.rules) {
        Ok(Some(trigger)) => trigger,
        Ok(None) => return Ok(response(204, &status("ignored"), false)),
        Err(refused) => return Ok(refuse(&gate, &parts, refused)),
    };
    let (reply, done) = oneshot::channel();
    // A job that is never run (the service is stopping) is a delivery to retry.
    let _ = gate.jobs.send(Job { trigger, reply });
    let (code, body) = done.await.unwrap_or_else(|_| (503, status("run_failed")));
    Ok(response(code, &body, false))
}

/// The answer of a refused request, which also ends its connection: whatever is left of the
/// request is never waited for.
fn refuse(gate: &Gate, parts: &Parts, (code, reason): Rejection) -> Response<Full<Bytes>> {
    let url = parts.uri.path_and_query().map_or("", |path| path.as_str());
    observe_rejection(code, reason, &parts.method, url, &gate.pipeline_id);
    response(code, &status(reason), true)
}

/// A JSON answer. A `401` carries `WWW-Authenticate: Bearer`, and a `204` no body.
fn response(code: u16, body: &ServeTriggerResponse, close: bool) -> Response<Full<Bytes>> {
    let body = if code == 204 {
        Vec::new()
    } else {
        serde_json::to_vec(body).expect("serve response is serializable")
    };
    let mut response = Response::new(Full::new(Bytes::from(body)));
    *response.status_mut() = StatusCode::from_u16(code).expect("a status code of this module");
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if code == 401 {
        headers.insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
    }
    if close {
        headers.insert(CONNECTION, HeaderValue::from_static("close"));
    }
    response
}
