//! The next page asked for while one is written: the same rows, requests and state, and where it
//! must not happen.
use super::*;
use crate::execution::ResourceLimits;
use std::sync::Condvar;

const PAGE: u64 = 5;

/// How long a write waits for the request after it where one is expected: far longer than a
/// thread takes to start, and returned from as soon as the request is there.
const EXPECTED: Duration = Duration::from_secs(5);
/// The same where none is: long enough for a thread that should not exist to show itself.
const UNEXPECTED: Duration = Duration::from_millis(200);

#[derive(Default)]
struct World {
    /// The address of each request, in the order they arrived.
    urls: Vec<String>,
    /// The requests answered so far.
    answered: usize,
}

/// A source of `total` rows, five to a page, read by offset or by the token in `next`.
#[derive(Clone)]
struct Api {
    world: Arc<(Mutex<World>, Condvar)>,
    total: u64,
    forks: bool,
    /// The request, by its number, answered with 429 and this `Retry-After`.
    refuse: Option<(usize, u64)>,
    /// How long an answer takes, on the machine's clock.
    delay: Duration,
}

impl Api {
    fn new(total: u64, forks: bool) -> Self {
        Self {
            world: Arc::default(),
            total,
            forks,
            refuse: None,
            delay: Duration::ZERO,
        }
    }

    fn urls(&self) -> Vec<String> {
        self.world.0.lock().unwrap().urls.clone()
    }

    fn answered(&self) -> usize {
        self.world.0.lock().unwrap().answered
    }
}

impl HttpPort for Api {
    fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        Err(ExecutionError::Http)
    }

    fn send_streaming(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpStreamResponse> {
        let number = {
            let mut world = self.world.0.lock().unwrap();
            world.urls.push(request.url.clone());
            self.world.1.notify_all();
            world.urls.len() - 1
        };
        std::thread::sleep(self.delay);
        let url = url::Url::parse(&request.url).unwrap();
        let from: u64 = url
            .query_pairs()
            .find(|(name, _)| name == "offset" || name == "cursor")
            .map_or(0, |(_, value)| value.parse().unwrap());
        let until = self.total.min(from + PAGE);
        let items: Vec<_> = (from..until)
            .map(|id| json!({"id": id, "date": "2026-09-26"}))
            .collect();
        let next = (until < self.total).then_some(until);
        let mut status = 200;
        let mut headers = BTreeMap::new();
        if let Some((_, wait)) = self.refuse.filter(|(refused, _)| *refused == number) {
            status = 429;
            headers.insert("retry-after".into(), wait.to_string());
        }
        self.world.0.lock().unwrap().answered += 1;
        let body = serde_json::to_vec(&json!({"items": items, "next": next})).unwrap();
        Ok(HttpStreamResponse {
            status,
            headers,
            body: Box::new(std::io::Cursor::new(body)),
        })
    }

    fn streams_bodies(&self) -> bool {
        true
    }

    fn fork_for_worker(&self) -> Option<Box<dyn HttpPort + Send>> {
        self.forks
            .then(|| Box::new(self.clone()) as Box<dyn HttpPort + Send>)
    }
}

/// A clock whose sleeps the sink can read.
#[derive(Clone, Default)]
struct Watch(Arc<Mutex<Duration>>);

impl Watch {
    fn at(&self) -> Duration {
        *self.0.lock().unwrap()
    }
}

impl Clock for Watch {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
    }
    fn elapsed(&self) -> Duration {
        self.at()
    }
    fn sleep(&mut self, duration: Duration) {
        *self.0.lock().unwrap() += duration;
    }
}

/// Keeps the rows, and at each write how many requests had gone out and what time it was.
struct Rows {
    api: Api,
    clock: Watch,
    wait: Duration,
    ids: Vec<u64>,
    requests_at_write: Vec<usize>,
    time_at_write: Vec<Duration>,
    fail_on: Option<usize>,
    cancel_on: Option<(usize, Arc<AtomicBool>)>,
    /// What each write takes on the run's clock.
    takes: Duration,
}

impl Rows {
    fn new(api: &Api, clock: &Watch, wait: Duration) -> Self {
        Self {
            api: api.clone(),
            clock: clock.clone(),
            wait,
            ids: Vec::new(),
            requests_at_write: Vec::new(),
            time_at_write: Vec::new(),
            fail_on: None,
            cancel_on: None,
            takes: Duration::ZERO,
        }
    }
}

impl RecordSink for Rows {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        let write = self.requests_at_write.len();
        let (lock, arrived) = &*self.api.world;
        // After the last page no request follows, so there is none to wait for.
        let expected = (write + 2).min((self.api.total / PAGE) as usize + 1);
        let world = arrived
            .wait_timeout_while(lock.lock().unwrap(), self.wait, |world| {
                world.urls.len() < expected
            })
            .unwrap()
            .0;
        self.requests_at_write.push(world.urls.len());
        drop(world);
        self.time_at_write.push(self.clock.at());
        self.clock.sleep(self.takes);
        if self.fail_on == Some(write) {
            return Err(ExecutionError::Sink);
        }
        if let Some((on, flag)) = &self.cancel_on
            && *on == write
        {
            flag.store(true, Ordering::Release);
        }
        self.ids
            .extend(records.iter().map(|record| record["id"].as_u64().unwrap()));
        Ok(())
    }
}

fn offsets() -> Value {
    json!({
        "type":"Paginator",
        "paging_mode":{"type":"OffsetPaging","page_size":PAGE,"inject_on_first_request":true},
        "paging_token":{"type":"RequestOption","inject_into":"request_parameter","field_name":"offset"}
    })
}

fn tokens() -> Value {
    json!({
        "type":"Paginator",
        "paging_mode":{"type":"CursorPaging","cursor_value":"{{ response.get('next') }}"},
        "paging_token":{"type":"RequestOption","inject_into":"request_parameter","field_name":"cursor"}
    })
}

fn paged_plan(
    paging: Value,
    batch_records: usize,
    memory_bytes: usize,
    extra: impl FnOnce(&mut Value),
) -> ExecutionPlan {
    let (mut source, pipeline) = documents();
    source["streams"][0]["reader"]["paging_rule"] = paging;
    extra(&mut source);
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_resources(ResourceLimits {
        memory_bytes,
        batch_records,
        batch_bytes: 256 * 1024,
        record_bytes: 256 * 1024,
        parent_cache_bytes: memory_bytes,
    })
    .unwrap();
    plan
}

fn offset_plan() -> ExecutionPlan {
    paged_plan(offsets(), PAGE as usize, 256 << 20, |_| {})
}

struct Run {
    result: Result<ExecutionOutcome>,
    urls: Vec<String>,
    ids: Vec<u64>,
    requests_at_write: Vec<usize>,
    time_at_write: Vec<Duration>,
    answered: usize,
}

fn run(
    plan: &ExecutionPlan,
    api: Api,
    wait: Duration,
    limits: &Limits,
    state: BTreeMap<usize, Value>,
    sink: impl FnOnce(&mut Rows),
) -> Run {
    let clock = Watch::default();
    let mut rows = Rows::new(&api, &clock, wait);
    sink(&mut rows);
    let cancelled = rows
        .cancel_on
        .as_ref()
        .map(|(_, flag)| Flag(Arc::clone(flag)));
    let result = plan.execute_with_cursor_state(
        &mut api.clone(),
        &mut Secrets::default(),
        &mut clock.clone(),
        &mut rows,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
        state,
        true,
        None,
        cancelled.as_ref().map(|flag| flag as &dyn CancellationPort),
    );
    Run {
        result,
        urls: api.urls(),
        ids: rows.ids,
        requests_at_write: rows.requests_at_write,
        time_at_write: rows.time_at_write,
        answered: api.answered(),
    }
}

fn plain(plan: &ExecutionPlan, total: u64, forks: bool, wait: Duration) -> Run {
    run(
        plan,
        Api::new(total, forks),
        wait,
        &Limits::default(),
        BTreeMap::new(),
        |_| {},
    )
}

fn counts(run: &Run) -> (usize, usize, usize, usize) {
    let report = &run.result.as_ref().unwrap().report;
    (
        report.requests,
        report.pages,
        report.records,
        report.response_bytes,
    )
}

#[test]
fn the_next_page_is_asked_for_while_one_is_written_and_nothing_else_changes() {
    let plan = offset_plan();
    for (total, pages) in [(12, 3), (10, 3)] {
        let without = plain(&plan, total, false, UNEXPECTED);
        let with = plain(&plan, total, true, EXPECTED);
        assert_eq!(with.ids, (0..total).collect::<Vec<_>>());
        assert_eq!(with.ids, without.ids);
        assert_eq!(with.urls, without.urls);
        assert_eq!(with.urls.len(), pages);
        assert_eq!(counts(&with), counts(&without));
        // Each write but the last found the page after it already asked for.
        assert_eq!(with.requests_at_write[..2], [2, 3]);
        assert_eq!(without.requests_at_write[..2], [1, 2]);
    }
}

#[test]
fn a_page_of_several_batches_is_asked_past_before_its_last_one() {
    let plan = paged_plan(offsets(), 2, 256 << 20, |_| {});
    let without = plain(&plan, 12, false, Duration::ZERO);
    let with = plain(&plan, 12, true, Duration::ZERO);
    assert_eq!(with.ids, without.ids);
    assert_eq!(with.urls, without.urls);
    assert_eq!(counts(&with), counts(&without));
}

#[test]
fn an_incremental_read_ends_with_the_same_state() {
    let (mut source, pipeline) = client_side_source();
    source["streams"][0]["reader"]["paging_rule"] = offsets();
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
    });
    plan.set_resources(ResourceLimits {
        batch_records: PAGE as usize,
        ..ResourceLimits::default()
    })
    .unwrap();
    let state = || BTreeMap::from([(0, json!("2026-09-25"))]);
    let read = |forks, wait| {
        run(
            &plan,
            Api::new(12, forks),
            wait,
            &Limits::default(),
            state(),
            |_| {},
        )
    };
    let without = read(false, UNEXPECTED);
    let with = read(true, EXPECTED);
    assert_eq!(with.requests_at_write[..2], [2, 3]);
    assert_eq!(with.ids, without.ids);
    assert_eq!(with.urls, without.urls);
    assert_eq!(counts(&with), counts(&without));
    let states = |run: Run| run.result.unwrap().next_cursor_states;
    assert_eq!(states(with), states(without));
}

#[test]
fn a_failed_write_leaves_at_most_one_request_unread_and_no_thread_behind() {
    let plan = offset_plan();
    for failing in [0, 1] {
        let fail = |forks, wait| {
            let mut api = Api::new(30, forks);
            api.delay = Duration::from_millis(100);
            run(
                &plan,
                api,
                wait,
                &Limits::default(),
                BTreeMap::new(),
                |rows| {
                    rows.fail_on = Some(failing);
                },
            )
        };
        let without = fail(false, Duration::ZERO);
        // The write fails as soon as the request is out, while its answer is still on the way.
        let with = fail(true, EXPECTED);
        for run in [&without, &with] {
            assert_eq!(
                run.result.as_ref().err().map(ExecutionError::primary_error),
                Some(&ExecutionError::Sink)
            );
            assert_eq!(run.answered, run.urls.len(), "a request was still running");
        }
        assert_eq!(without.urls.len(), failing + 1);
        assert_eq!(with.urls.len(), failing + 2);
        assert_eq!(with.urls[..without.urls.len()], without.urls[..]);
    }
}

#[test]
fn a_cancelled_run_waits_for_the_request_on_its_way() {
    let plan = offset_plan();
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut api = Api::new(30, true);
    api.delay = Duration::from_millis(100);
    let run = run(
        &plan,
        api,
        EXPECTED,
        &Limits::default(),
        BTreeMap::new(),
        |rows| rows.cancel_on = Some((0, cancelled)),
    );
    assert_eq!(
        run.result.err().as_ref().map(ExecutionError::primary_error),
        Some(&ExecutionError::Cancelled)
    );
    assert_eq!(run.urls.len(), 2);
    assert_eq!(run.answered, 2);
}

#[test]
fn a_rate_limited_page_asked_ahead_waits_what_retry_after_says() {
    let plan = offset_plan();
    let limited = |forks, wait| {
        let mut api = Api::new(12, forks);
        api.refuse = Some((1, 7));
        run(
            &plan,
            api,
            wait,
            &Limits::default(),
            BTreeMap::new(),
            |_| {},
        )
    };
    let without = limited(false, UNEXPECTED);
    let with = limited(true, EXPECTED);
    assert_eq!(with.requests_at_write[0], 2);
    assert_eq!(with.ids, without.ids);
    assert_eq!(with.urls, without.urls);
    assert_eq!(with.urls.len(), 4);
    assert_eq!(counts(&with), counts(&without));
    // The wait falls between the write of the first page and the write of the second.
    assert!(with.time_at_write[1] - with.time_at_write[0] >= Duration::from_secs(7));
}

#[test]
fn no_limit_is_passed_by_a_page_asked_ahead() {
    let plan = offset_plan();
    for limits in [
        Limits {
            pages: 2,
            ..Limits::default()
        },
        Limits {
            requests: 2,
            ..Limits::default()
        },
        Limits {
            requests: 3,
            ..Limits::default()
        },
        Limits {
            records: 7,
            ..Limits::default()
        },
        // Room for the first response and not for a second full one.
        Limits {
            response_bytes: 4_096,
            total_bytes: 4_196,
            ..Limits::default()
        },
    ] {
        let read = |forks| {
            run(
                &plan,
                Api::new(30, forks),
                Duration::ZERO,
                &limits,
                BTreeMap::new(),
                |_| {},
            )
        };
        let without = read(false);
        let with = read(true);
        assert!(with.urls.len() <= limits.requests.min(limits.pages));
        // A limit a write meets leaves one request behind at most.
        assert!(with.urls.len() <= without.urls.len() + 1);
        assert_eq!(with.urls[..without.urls.len()], without.urls[..]);
        assert_eq!(with.ids, without.ids);
        assert_eq!(
            with.result.err().map(|error| error.primary_error().clone()),
            without
                .result
                .err()
                .map(|error| error.primary_error().clone())
        );
    }
}

#[test]
fn no_page_is_asked_for_after_the_run_deadline() {
    let plan = offset_plan();
    let limits = Limits {
        elapsed: Duration::from_secs(45),
        ..Limits::default()
    };
    let read = |forks, wait| {
        run(
            &plan,
            Api::new(30, forks),
            wait,
            &limits,
            BTreeMap::new(),
            |rows| rows.takes = Duration::from_secs(30),
        )
    };
    let without = read(false, Duration::ZERO);
    let with = read(true, UNEXPECTED);
    // The third request goes out at 30 s, inside the deadline, and its answer is never read.
    assert_eq!(without.urls.len(), 2);
    assert_eq!(with.urls.len(), 3);
    assert_eq!(with.ids, without.ids);
    for run in [with, without] {
        assert_eq!(
            run.result.err().as_ref().map(ExecutionError::primary_error),
            Some(&ExecutionError::Deadline)
        );
    }
}

#[test]
fn an_api_budget_wait_is_slept_after_the_write_never_before_it() {
    let plan = paged_plan(offsets(), PAGE as usize, 256 << 20, |source| {
        source["api_budget"] = json!({
            "type":"RequestBudget",
            "policies":[{"type":"FixedWindowRate","period":"PT20S","call_limit":1,"matchers":[]}]
        });
    });
    let with = plain(&plan, 12, true, UNEXPECTED);
    assert_eq!(with.requests_at_write, [1, 2, 3]);
    assert_eq!(with.time_at_write[0], Duration::ZERO);
    assert_eq!(with.time_at_write[1], Duration::from_secs(20));
}

#[test]
fn a_page_is_not_asked_ahead_on_memory_that_is_not_free() {
    // A response may be 8 MiB: that and half the budget free do not fit in 12 MiB.
    let small = paged_plan(offsets(), PAGE as usize, 12 << 20, |_| {});
    let run = plain(&small, 12, true, UNEXPECTED);
    assert_eq!(run.requests_at_write, [1, 2, 3]);
    assert_eq!(run.result.unwrap().report.memory.rejections, 0);
    let enough = paged_plan(offsets(), PAGE as usize, 32 << 20, |_| {});
    let run = plain(&enough, 12, true, EXPECTED);
    assert_eq!(run.requests_at_write[..2], [2, 3]);
}

#[test]
fn a_token_the_source_gives_is_followed_only_after_its_page_is_written() {
    let plan = paged_plan(tokens(), PAGE as usize, 256 << 20, |_| {});
    let run = plain(&plan, 12, true, UNEXPECTED);
    assert_eq!(run.requests_at_write, [1, 2, 3]);
    assert_eq!(run.ids, (0..12).collect::<Vec<_>>());
}
