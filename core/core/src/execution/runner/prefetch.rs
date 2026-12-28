//! The next page of a paginated read, requested while the page before it is written.
//!
//! A page whose whole body is in memory and decoded tells the paginator what follows before its
//! last batch is written, so the request for the page after it goes out on a thread of its own and
//! the two waits overlap. The page loop is not changed by it: it builds the next request as ever,
//! and when that is the one asked ahead, the answer takes the place of the send and is judged,
//! retried and counted as any other.
//!
//! It happens only where it cannot change what a run does:
//!
//! * A run that extracts, reading one stream in turn, with a transport that forks.
//! * A paginator that counts pages or offsets. A token or a next-page address comes from the
//!   source, which may move its own cursor when it is followed: a page asked for before the one
//!   before it is written could then be lost to the next run, so none is.
//! * Nothing between the two requests may end the read, change the next request or send another
//!   one: not a data feed, a pagination reset, a conditional read, a window that may be read again
//!   in shorter ones, commits between pages, landed files, a token pool or a rotating credential.
//! * Nothing is waited for: no token is fetched, no API budget is slept for, and the memory and
//!   the response bytes are taken only if they are free now.
//!
//! So a write that fails leaves at most one request whose answer nobody reads. The thread is
//! joined on every exit.

use super::super as execution;
use super::Runner;
use super::read_window::{PageEnd, Window};
use crate::expression::Context;
use execution::auth::{AuthReceipt, CachedAuthorization, RequestAuth};
use execution::concurrency::{ResponseReservation, try_shared_response_capacity};
use execution::pagination::{PageResponse, PageState, Pagination};
use execution::{
    CancellationPort, Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, MemoryPermit, Mode, RecordSink, Result, StatusClass, Stream,
    TransportCause, safe_url, take_transport_cause,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::io::Read;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// How often a wait for an answer on its way looks at cancellation and the lease.
const POLL: Duration = Duration::from_millis(2);
const CHUNK_BYTES: usize = 64 * 1024;

/// What a runner holds of a page it has asked for ahead.
#[derive(Default)]
pub(in crate::execution) struct Slot {
    pending: Option<Pending>,
    /// A request was not the one foreseen: no other page is asked for ahead.
    off: bool,
}

struct Pending {
    /// The request as the page loop builds it, before it is authorized: what must be asked next.
    built: HttpRequest,
    reservation: ResponseReservation<'static>,
    held: MemoryPermit,
    authorization: Option<AuthReceipt>,
    flight: Flight,
}

/// The thread of one request. Dropping it gives the answer up and waits for the thread to end.
struct Flight {
    given_up: Arc<AtomicBool>,
    thread: Option<JoinHandle<Fetched>>,
}

impl Flight {
    fn answered(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }

    fn join(&mut self) -> Result<Fetched> {
        let thread = self.thread.take().ok_or(ExecutionError::Http)?;
        match thread.join() {
            Ok(fetched) => Ok(fetched),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        if let Some(thread) = self.thread.take() {
            self.given_up.store(true, Ordering::Release);
            // Nothing is made of a panic here: the answer was not wanted.
            let _ = thread.join();
        }
    }
}

/// What the thread brought back.
struct Fetched {
    /// The request as it was sent.
    request: HttpRequest,
    answer: Result<Answer>,
    /// Why there was no answer, which the transport says on the thread that sent.
    cause: Option<TransportCause>,
    /// How long the response took to begin.
    duration: Duration,
}

struct Answer {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
    /// The failure of a body that stopped before its end.
    broken: Option<std::io::Error>,
}

/// An answer that takes the place of a send.
pub(super) struct Taken {
    pub(super) request: HttpRequest,
    pub(super) reservation: ResponseReservation<'static>,
    pub(super) authorization: Option<AuthReceipt>,
    pub(super) sent: Result<HttpStreamResponse>,
    pub(super) cause: Option<TransportCause>,
    pub(super) duration: Duration,
}

/// A body already read, with the memory it is charged and the failure it ended in, if any.
struct ReadBody {
    bytes: std::io::Cursor<Vec<u8>>,
    broken: Option<std::io::Error>,
    _held: MemoryPermit,
}

impl Read for ReadBody {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let count = self.bytes.read(out)?;
        if count == 0
            && !out.is_empty()
            && let Some(error) = self.broken.take()
        {
            return Err(error);
        }
        Ok(count)
    }
}

/// The body, up to one byte more than `max_bytes`, so that the reader of it sees an overrun.
fn read_whole(
    mut body: Box<dyn Read + Send>,
    max_bytes: usize,
    given_up: &AtomicBool,
) -> (Vec<u8>, Option<std::io::Error>) {
    let mut bytes = Vec::new();
    let mut chunk = vec![0; CHUNK_BYTES];
    while bytes.len() <= max_bytes {
        if given_up.load(Ordering::Acquire) {
            return (bytes, Some(std::io::Error::other("the page was given up")));
        }
        let wanted = chunk.len().min((max_bytes - bytes.len()).saturating_add(1));
        match body.read(&mut chunk[..wanted]) {
            Ok(0) => break,
            Ok(count) => bytes.extend_from_slice(&chunk[..count]),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return (bytes, Some(error)),
        }
    }
    (bytes, None)
}

fn same_request(a: &HttpRequest, b: &HttpRequest) -> bool {
    a.url == b.url
        && a.method == b.method
        && a.headers == b.headers
        && a.body == b.body
        && a.json_rpc_id == b.json_rpc_id
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether the pages of `window` may be asked for ahead (see the module notes).
    pub(super) fn may_prefetch(&self, window: &Window<'_>) -> bool {
        let stream = window.stream;
        matches!(self.mode, Mode::Extract)
            && !self.parallel_worker
            && !window.parent
            && !window.auxiliary
            && !window.schema_sample
            && window.repair.is_none()
            && self.plan.repair.is_none()
            && !self.prefetch.off
            && self.plan.rotating_keys.is_empty()
            && !stream.conditional_get
            && !matches!(stream.auth.as_ref(), Some(RequestAuth::TokenPool(_)))
            && stream
                .paging_reset
                .as_ref()
                .is_none_or(|reset| reset.limit.is_none())
            && stream
                .cursor
                .as_ref()
                .is_none_or(|cursor| !cursor.data_feed)
            && stream
                .pagination
                .as_ref()
                .is_some_and(Pagination::counts_positions)
            && self.plan.file_landing.of(window.index).is_none()
    }

    /// Ask for the page after `page`, read from the position `from`, if the paginator says there
    /// is one and nothing has to be waited for. Every reason not to is left to the page loop,
    /// which meets it again in its turn.
    pub(super) fn prefetch_page(
        &mut self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
        from: &PageState,
        page: &PageEnd<'_>,
    ) {
        self.prefetch.pending = self.send_ahead(window, interval, from, page);
    }

    fn send_ahead(
        &mut self,
        window: &Window<'_>,
        interval: &Map<String, Value>,
        from: &PageState,
        page: &PageEnd<'_>,
    ) -> Option<Pending> {
        let stream = window.stream;
        let pagination = stream.pagination.as_ref()?;
        // The next page must pass the loop's limits, and the run's last request is not taken
        // early: a run that fails at this write is told the same limit as ever.
        if self.holds_page_commits(window.index)
            || self.usage.pages() >= self.limits.pages
            || self.usage.requests().saturating_add(1) >= self.limits.requests
        {
            return None;
        }
        self.before_effect().ok()?;
        let (built, mut request) = {
            let context = Context {
                config: &self.config,
                partition: window.partition,
                interval,
                state: window.state,
                now: self.now,
            };
            let base = safe_url(&stream.url.render(&context).ok()?).ok()?;
            let response = PageResponse {
                body: page.json,
                headers: page.headers,
                last_record: page.last_record,
                records: page.records,
                items: page.items,
                base: &base,
            };
            let mut next = from.clone();
            if !pagination
                .next_page(&mut next, &context, response, true)
                .ok()?
            {
                return None;
            }
            // Built twice: a request that differs from one build to the next is not foreseen.
            (
                stream.request(&context, &next, None).ok()?,
                stream.request(&context, &next, None).ok()?,
            )
        };
        if !same_request(&built, &request) {
            return None;
        }
        execution::requester_transport::ensure_supported(self.http, &request.transport).ok()?;
        let mut http = self.http.fork_for_worker()?;
        let reservation = try_shared_response_capacity(
            &self.usage,
            self.limits.response_bytes,
            self.limits.total_bytes,
        )?;
        let max_bytes = reservation.amount();
        let memory = Arc::clone(self.usage.memory());
        // Half the budget stays free for what writing this page takes.
        let held = memory.try_acquire_leaving(max_bytes, memory.limit() / 2)?;
        let CachedAuthorization::Ready(authorization) = self
            .try_authorize_cached(stream.auth.as_ref(), &mut request)
            .ok()?
        else {
            return None;
        };
        let timeout = self
            .remaining()
            .ok()?
            .min(request.transport.attempt_ceiling());
        let now = self.clock.elapsed();
        if self
            .budget
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .try_acquire_call(self.plan.budget.as_ref(), &request, now)
            .is_some()
        {
            return None;
        }
        if let (Some(observer), Some(group)) =
            (&self.plan.request_observer, self.plan.budget_group())
        {
            observer.budget_group_request(group);
        }
        self.usage.reserve_request(self.limits.requests).ok()?;
        self.report.requests += 1;
        let given_up = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&given_up);
        #[cfg(feature = "otel")]
        let (metric_stream, trace) = (
            stream.metric_stream.clone(),
            opentelemetry::Context::current(),
        );
        let thread = std::thread::Builder::new()
            .name("page-ahead".into())
            .spawn(move || {
                #[cfg(feature = "otel")]
                let _trace = trace.attach();
                let started = Instant::now();
                let _ = take_transport_cause();
                let send = || http.send_streaming(&request, max_bytes, timeout);
                #[cfg(feature = "otel")]
                let response = crate::telemetry::request(
                    &metric_stream,
                    request.method.as_str(),
                    send,
                    |response| response.status,
                );
                #[cfg(not(feature = "otel"))]
                let response = {
                    let mut send = send;
                    send()
                };
                let duration = started.elapsed();
                let cause = take_transport_cause();
                let answer = response.map(|response| {
                    let (body, broken) = read_whole(response.body, max_bytes, &stop);
                    Answer {
                        status: response.status,
                        headers: response.headers,
                        body,
                        broken,
                    }
                });
                Fetched {
                    request,
                    answer,
                    cause,
                    duration,
                }
            })
            .ok()?;
        Some(Pending {
            built,
            reservation,
            held,
            authorization,
            flight: Flight {
                given_up,
                thread: Some(thread),
            },
        })
    }

    /// The answer asked ahead, when `request` is the request it was asked with: it is waited for
    /// while cancellation and the lease are watched.
    pub(super) fn take_prefetched(
        &mut self,
        stream: &Stream,
        request: &HttpRequest,
    ) -> Result<Option<Taken>> {
        let Some(mut pending) = self.prefetch.pending.take() else {
            return Ok(None);
        };
        if !same_request(&pending.built, request) {
            self.prefetch.off = true;
            self.prefetch.pending = Some(pending);
            self.settle_unused_prefetch(&stream.metric_stream);
            return Ok(None);
        }
        while !pending.flight.answered() {
            self.before_effect()?;
            std::thread::sleep(POLL);
        }
        let fetched = pending.flight.join()?;
        let mut held = pending.held;
        let sent = fetched.answer.map(|answer| {
            held.shrink_to(answer.body.len());
            HttpStreamResponse {
                status: answer.status,
                headers: answer.headers,
                body: Box::new(ReadBody {
                    bytes: std::io::Cursor::new(answer.body),
                    broken: answer.broken,
                    _held: held,
                }),
            }
        });
        Ok(Some(Taken {
            request: fetched.request,
            reservation: pending.reservation,
            authorization: pending.authorization,
            sent,
            cause: fetched.cause,
            duration: fetched.duration,
        }))
    }

    /// Count the answer nobody will read, if one is on its way: it was a request like any other,
    /// with its bytes and what its headers say of the API's budget.
    pub(super) fn settle_unused_prefetch(&mut self, stream: &str) {
        let Some(mut pending) = self.prefetch.pending.take() else {
            return;
        };
        if self
            .cancellation
            .is_some_and(CancellationPort::is_cancelled)
        {
            pending.flight.given_up.store(true, Ordering::Release);
        }
        let Ok(fetched) = pending.flight.join() else {
            return;
        };
        if let Some(observer) = &self.plan.request_observer {
            match &fetched.answer {
                Err(ExecutionError::Http) => observer.attempt_failed(
                    stream,
                    fetched.cause.unwrap_or(TransportCause::Other),
                    fetched.duration,
                ),
                Ok(answer) => observer.attempt_finished(
                    stream,
                    StatusClass::from_status(answer.status),
                    fetched.duration,
                ),
                Err(_) => {
                    observer.attempt_finished(stream, StatusClass::TransportError, fetched.duration)
                }
            }
        }
        let Ok(answer) = fetched.answer else {
            return;
        };
        let read = answer.body.len();
        if read <= pending.reservation.amount() {
            pending.reservation.consume(read);
        }
        self.report.response_bytes += read;
        self.update_budget(
            &fetched.request,
            &HttpResponse {
                status: answer.status,
                headers: answer.headers,
                body: Vec::new(),
            },
        );
    }
}
