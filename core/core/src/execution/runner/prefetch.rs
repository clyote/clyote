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
//! The rate-limit headers of the answer reach the API budget when they arrive, so a `429` pauses
//! the other members of a `budget_group` at once; everything else is judged when the page loop
//! takes the answer. The body is read ahead up to the plan's body prefetch, and a longer one
//! stays on its connection, from which its reader takes the rest.
//!
//! So a write that fails leaves at most one request whose answer nobody reads. The end of a
//! window waits at most [`SETTLE_WAIT`] for that answer and then leaves the thread to end by
//! itself: the thread owns all it uses, and the response bytes and the memory it holds stay
//! counted until it ends.

use super::super as execution;
use super::super::budget::{ApiBudget, BudgetState};
use super::Runner;
use super::read_window::{PageEnd, Window};
use crate::expression::Context;
use execution::auth::{AuthReceipt, CachedAuthorization, RequestAuth};
use execution::concurrency::{ResponseReservation, try_shared_response_capacity};
use execution::pagination::{PageResponse, PageState, Pagination};
use execution::{
    CancellationPort, Clock, ExecutionError, ExecutionPlan, HttpPort, HttpRequest, HttpResponse,
    HttpStreamResponse, MemoryPermit, Mode, RecordSink, Result, StatusClass, Stream,
    TransportCause, safe_url, take_transport_cause,
};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::io::Read;
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicBool, Ordering},
};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// How often a wait for an answer on its way looks at cancellation and the lease.
const POLL: Duration = Duration::from_millis(2);
/// The longest the end of a window waits for the answer of a page it will not read: well within
/// what a host gives a cancelled run to record itself.
const SETTLE_WAIT: Duration = Duration::from_secs(1);
const CHUNK_BYTES: usize = 64 * 1024;

/// What a runner holds of a page it has asked for ahead.
#[derive(Default)]
pub(in crate::execution) struct Slot {
    pending: Option<Pending>,
    /// A request was not the one foreseen, or a page was longer than what is read ahead: no other
    /// page is asked for ahead.
    off: bool,
}

struct Pending {
    /// The request as the page loop builds it, before it is authorized: what must be asked next.
    built: HttpRequest,
    authorization: Option<AuthReceipt>,
    flight: Flight,
}

/// The thread of one request. Dropping it gives the answer up and leaves the thread to end by
/// itself.
struct Flight {
    given_up: Arc<AtomicBool>,
    thread: Option<JoinHandle<Option<Fetched>>>,
}

impl Flight {
    fn answered(&self) -> bool {
        self.thread.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// The body of an answer nobody will read is not read any further.
    fn give_up(&self) {
        self.given_up.store(true, Ordering::Release);
    }

    fn join(&mut self) -> Result<Fetched> {
        let thread = self.thread.take().ok_or(ExecutionError::Http)?;
        match thread.join() {
            Ok(fetched) => fetched.ok_or(ExecutionError::Http),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        self.give_up();
    }
}

/// What the thread is handed once the request is counted: it sends nothing before that.
struct Order {
    request: HttpRequest,
    reservation: ResponseReservation<'static>,
    held: MemoryPermit,
    quota: Option<Quota>,
}

/// What the thread needs to apply the headers of its answer to the run's API budget.
struct Quota {
    budget: ApiBudget,
    state: Arc<Mutex<BudgetState>>,
    /// The run's clock and the wall clock when the request was sent.
    sent_at: Duration,
    sent_wall_millis: i64,
}

impl Quota {
    /// Apply the headers of an answer that took `after` to arrive.
    fn apply(
        &self,
        request: &HttpRequest,
        status: u16,
        headers: &BTreeMap<String, String>,
        after: Duration,
    ) {
        let response = HttpResponse {
            status,
            headers: headers.clone(),
            body: Vec::new(),
        };
        let after_millis = i64::try_from(after.as_millis()).unwrap_or(i64::MAX);
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .update_response(
                Some(&self.budget),
                request,
                &response,
                self.sent_at.saturating_add(after),
                self.sent_wall_millis.saturating_add(after_millis),
            );
    }
}

/// What the thread brought back.
struct Fetched {
    /// The request as it was sent.
    request: HttpRequest,
    reservation: ResponseReservation<'static>,
    held: MemoryPermit,
    answer: Result<Answer>,
    /// Why there was no answer, which the transport says on the thread that sent.
    cause: Option<TransportCause>,
    /// How long the response took to begin.
    duration: Duration,
}

struct Answer {
    status: u16,
    headers: BTreeMap<String, String>,
    /// The start of the body.
    body: Vec<u8>,
    tail: Tail,
}

/// What is left of a body after its read ahead.
enum Tail {
    /// The read ahead reached the end.
    Ended,
    /// The body may be longer than the read ahead: the rest is on the open connection.
    Open(Box<dyn Read + Send>),
    /// The body stopped before its end.
    Broken(std::io::Error),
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

/// A body as the thread left it: the bytes read ahead, charged until they are handed over, and
/// what is left of it.
struct ReadBody {
    ahead: std::io::Cursor<Vec<u8>>,
    held: Option<MemoryPermit>,
    tail: Tail,
}

impl Read for ReadBody {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let count = self.ahead.read(out)?;
        if count > 0 {
            if self.ahead.position() >= self.ahead.get_ref().len() as u64 {
                // Whoever reads the page holds them from here.
                self.ahead = std::io::Cursor::default();
                drop(self.held.take());
            }
            return Ok(count);
        }
        match std::mem::replace(&mut self.tail, Tail::Ended) {
            Tail::Ended => Ok(0),
            Tail::Open(mut rest) => {
                let read = rest.read(out);
                self.tail = Tail::Open(rest);
                read
            }
            Tail::Broken(error) => Err(error),
        }
    }
}

/// The first `cap` bytes of `body`, and what is left of it. The vector never has room for more
/// than `cap`.
fn read_ahead_of(
    mut body: Box<dyn Read + Send>,
    cap: usize,
    given_up: &AtomicBool,
) -> (Vec<u8>, Tail) {
    let mut bytes: Vec<u8> = Vec::new();
    let mut chunk = vec![0; CHUNK_BYTES.min(cap)];
    while bytes.len() < cap {
        if given_up.load(Ordering::Acquire) {
            let gone = std::io::Error::other("the page was given up");
            return (bytes, Tail::Broken(gone));
        }
        let wanted = chunk.len().min(cap - bytes.len());
        match body.read(&mut chunk[..wanted]) {
            Ok(0) => return (bytes, Tail::Ended),
            Ok(count) => {
                let needed = bytes.len() + count;
                if needed > bytes.capacity() {
                    let room = needed
                        .checked_next_power_of_two()
                        .map_or(cap, |room| room.min(cap));
                    bytes.reserve_exact(room - bytes.len());
                }
                bytes.extend_from_slice(&chunk[..count]);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return (bytes, Tail::Broken(error)),
        }
    }
    (bytes, Tail::Open(body))
}

fn same_request(a: &HttpRequest, b: &HttpRequest) -> bool {
    a.url == b.url
        && a.method == b.method
        && a.headers == b.headers
        && a.body == b.body
        && a.json_rpc_id == b.json_rpc_id
}

impl ExecutionPlan {
    /// Whether nothing in the declaration of `stream`, the stream at `index`, keeps its pages
    /// from being asked for ahead (see the module notes).
    pub(in crate::execution) fn allows_prefetch(&self, stream: &Stream, index: usize) -> bool {
        self.rotating_keys.is_empty()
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
            && self.file_landing.of(index).is_none()
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Whether the pages of `window` may be asked for ahead (see the module notes).
    pub(super) fn may_prefetch(&self, window: &Window<'_>) -> bool {
        matches!(self.mode, Mode::Extract)
            && !self.parallel_worker
            && !window.parent
            && !window.auxiliary
            && !window.schema_sample
            && window.repair.is_none()
            && self.plan.repair.is_none()
            && !self.prefetch.off
            && self.plan.allows_prefetch(window.stream, window.index)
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
        let cap = self.plan.body_prefetch_bytes.min(max_bytes);
        if cap == 0 {
            return None;
        }
        let memory = Arc::clone(self.usage.memory());
        // Half the budget stays free for what writing this page takes.
        let held = memory.try_acquire_leaving(cap, memory.limit() / 2)?;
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
        let given_up = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&given_up);
        let (order, orders) = std::sync::mpsc::sync_channel::<Order>(1);
        #[cfg(feature = "otel")]
        let (metric_stream, trace) = (
            stream.metric_stream.clone(),
            opentelemetry::Context::current(),
        );
        // Started before anything is counted: a thread that cannot start sends nothing.
        let thread = std::thread::Builder::new()
            .name("page-ahead".into())
            .spawn(move || -> Option<Fetched> {
                // Nothing is sent unless the page loop hands the request over.
                let Order {
                    request,
                    reservation,
                    mut held,
                    quota,
                } = orders.recv().ok()?;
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
                if let (Ok(response), Some(quota)) = (&response, &quota) {
                    quota.apply(&request, response.status, &response.headers, duration);
                }
                let answer = response.map(|response| {
                    let (body, tail) = read_ahead_of(response.body, cap, &stop);
                    held.shrink_to(body.capacity());
                    Answer {
                        status: response.status,
                        headers: response.headers,
                        body,
                        tail,
                    }
                });
                Some(Fetched {
                    request,
                    reservation,
                    held,
                    answer,
                    cause,
                    duration,
                })
            })
            .ok()?;
        let now = self.clock.elapsed();
        if self
            .budget
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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
        let quota = self.plan.budget.clone().map(|budget| Quota {
            budget,
            state: Arc::clone(&self.budget),
            sent_at: now,
            sent_wall_millis: self.clock.now().timestamp_millis(),
        });
        order
            .send(Order {
                request,
                reservation,
                held,
                quota,
            })
            .ok()?;
        Some(Pending {
            built,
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
            self.settle_unused_prefetch(&stream.metric_stream, false);
            return Ok(None);
        }
        while !pending.flight.answered() {
            if let Err(error) = self.before_effect() {
                // The window's end settles it: it was a request like any other.
                self.prefetch.pending = Some(pending);
                return Err(error);
            }
            std::thread::sleep(POLL);
        }
        let Fetched {
            request,
            reservation,
            held,
            answer,
            cause,
            duration,
        } = pending.flight.join()?;
        // The rest of a longer body waited on an open connection while the page before it was
        // written, and its timeout ran on: pages of this size are asked for in their turn.
        if matches!(&answer, Ok(answer) if matches!(answer.tail, Tail::Open(_))) {
            self.prefetch.off = true;
        }
        let sent = answer.map(|answer| HttpStreamResponse {
            status: answer.status,
            headers: answer.headers,
            body: Box::new(ReadBody {
                ahead: std::io::Cursor::new(answer.body),
                held: Some(held),
                tail: answer.tail,
            }),
        });
        Ok(Some(Taken {
            request,
            reservation,
            authorization: pending.authorization,
            sent,
            cause,
            duration,
        }))
    }

    /// Count the answer nobody will read, if one is on its way: it was a request like any other,
    /// with its bytes. An answer that does not come within [`SETTLE_WAIT`] is left to its thread
    /// and not counted beyond the request. With `give_up` the body is not read any further.
    pub(super) fn settle_unused_prefetch(&mut self, stream: &str, give_up: bool) {
        let Some(mut pending) = self.prefetch.pending.take() else {
            return;
        };
        if give_up {
            pending.flight.give_up();
        }
        let began = Instant::now();
        while !pending.flight.answered() {
            if self
                .cancellation
                .is_some_and(CancellationPort::is_cancelled)
            {
                pending.flight.give_up();
            }
            if began.elapsed() >= SETTLE_WAIT {
                return;
            }
            std::thread::sleep(POLL);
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
        fetched.reservation.consume(read);
        self.report.response_bytes += read;
    }
}
