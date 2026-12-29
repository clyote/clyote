//! The next page asked for while one is written: the same rows, requests and state, and where it
//! must not happen.
use super::super::window_partitions::child_files;
use super::*;
use crate::execution::plan::PaginationResetPlan;
use crate::execution::{FileLanding, HttpMethod, HttpTransportOptions, ResourceLimits};
use std::sync::Condvar;
use std::time::Instant;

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
    /// The tokens given out.
    logins: usize,
}

/// How one request, by its number, is answered differently.
#[derive(Clone, Copy)]
enum Odd {
    /// `429` with this `Retry-After`.
    Throttled(u64),
    /// `401`: the token is refused.
    Unauthorized,
    /// The page, saying that no call is left in the window.
    QuotaSpent,
    /// The connection drops half way through the body.
    Breaks,
    /// The page with this many bytes more.
    Longer(usize),
    /// The answer takes this long, on the machine's clock.
    Slow(Duration),
}

/// A body whose connection drops where its bytes end.
struct Cut(std::io::Cursor<Vec<u8>>);

impl Read for Cut {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        match self.0.read(out)? {
            0 => Err(std::io::Error::other("connection reset")),
            count => Ok(count),
        }
    }
}

/// A source of `total` rows, five to a page, read by offset or by the token in `next`.
#[derive(Clone)]
struct Api {
    world: Arc<(Mutex<World>, Condvar)>,
    total: u64,
    forks: bool,
    odd: Option<(usize, Odd)>,
    /// How long an answer takes, on the machine's clock.
    delay: Duration,
}

impl Api {
    fn new(total: u64, forks: bool) -> Self {
        Self {
            world: Arc::default(),
            total,
            forks,
            odd: None,
            delay: Duration::ZERO,
        }
    }

    fn urls(&self) -> Vec<String> {
        self.world.0.lock().unwrap().urls.clone()
    }

    fn answered(&self) -> usize {
        self.world.0.lock().unwrap().answered
    }

    fn logins(&self) -> usize {
        self.world.0.lock().unwrap().logins
    }
}

impl HttpPort for Api {
    /// Only a token is asked for whole.
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        if !request.url.ends_with("/token") {
            return Err(ExecutionError::Http);
        }
        let mut world = self.world.0.lock().unwrap();
        world.logins += 1;
        let token = json!({"access_token": format!("TOKEN-{}", world.logins), "expires_in": 3600});
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: serde_json::to_vec(&token).unwrap(),
        })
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
        let odd = self
            .odd
            .filter(|(request, _)| *request == number)
            .map(|(_, odd)| odd);
        std::thread::sleep(match odd {
            Some(Odd::Slow(delay)) => delay,
            _ => self.delay,
        });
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
        let mut page = json!({"items": items, "next": next});
        let mut status = 200;
        let mut headers = BTreeMap::new();
        match odd {
            Some(Odd::Throttled(wait)) => {
                status = 429;
                headers.insert("retry-after".into(), wait.to_string());
            }
            Some(Odd::Unauthorized) => status = 401,
            Some(Odd::QuotaSpent) => {
                headers.insert("ratelimit-remaining".into(), "0".into());
            }
            Some(Odd::Longer(bytes)) => page["pad"] = json!("x".repeat(bytes)),
            _ => {}
        }
        self.world.0.lock().unwrap().answered += 1;
        let mut body = serde_json::to_vec(&page).unwrap();
        let body: Box<dyn Read + Send> = if matches!(odd, Some(Odd::Breaks)) {
            body.truncate(body.len() / 2);
            Box::new(Cut(std::io::Cursor::new(body)))
        } else {
            Box::new(std::io::Cursor::new(body))
        };
        Ok(HttpStreamResponse {
            status,
            headers,
            body,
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
    /// Cancel this long after the first write, from another thread.
    cancel_later: Option<(Duration, Arc<AtomicBool>)>,
    /// What each write takes on the run's clock.
    takes: Duration,
    /// How many requests to wait for at each write, where it is not one page ahead.
    expected: Option<Vec<usize>>,
    /// The sink takes checkpoints.
    checkpoints: bool,
    on_write: Option<Box<dyn FnMut(usize)>>,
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
            cancel_later: None,
            takes: Duration::ZERO,
            expected: None,
            checkpoints: false,
            on_write: None,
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
        let expected = self.expected.as_ref().map_or_else(
            || (write + 2).min((self.api.total / PAGE) as usize + 1),
            |expected| expected[write],
        );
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
        if let Some(on_write) = &mut self.on_write {
            on_write(write);
        }
        if let Some((after, flag)) = self.cancel_later.take() {
            std::thread::spawn(move || {
                std::thread::sleep(after);
                flag.store(true, Ordering::Release);
            });
        }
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

    fn wants_checkpoints(&self) -> bool {
        self.checkpoints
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
    logins: usize,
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
        .map(|(_, flag)| flag)
        .or_else(|| rows.cancel_later.as_ref().map(|(_, flag)| flag))
        .map(|flag| Flag(Arc::clone(flag)));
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
        logins: api.logins(),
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
    let read = |forks, expected: [usize; 7]| {
        run(
            &plan,
            Api::new(12, forks),
            EXPECTED,
            &Limits::default(),
            BTreeMap::new(),
            |rows| rows.expected = Some(expected.to_vec()),
        )
    };
    // Three writes for each page of five and one for the last two rows.
    let without = read(false, [1, 1, 1, 2, 2, 2, 3]);
    let with = read(true, [1, 1, 2, 2, 2, 3, 3]);
    assert_eq!(without.requests_at_write, [1, 1, 1, 2, 2, 2, 3]);
    // The request goes out before the last batch of its page is written, and not sooner.
    assert_eq!(with.requests_at_write, [1, 1, 2, 2, 2, 3, 3]);
    assert_eq!(with.ids, without.ids);
    assert_eq!(with.urls, without.urls);
    assert_eq!(counts(&with), counts(&without));
}

/// The offset read of a stream with a date cursor, incremental from the client's side.
fn incremental_plan() -> ExecutionPlan {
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
    plan
}

fn since() -> BTreeMap<usize, Value> {
    BTreeMap::from([(0, json!("2026-09-25"))])
}

#[test]
fn an_incremental_read_ends_with_the_same_state() {
    let plan = incremental_plan();
    let read = |forks, wait| {
        run(
            &plan,
            Api::new(12, forks),
            wait,
            &Limits::default(),
            since(),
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
fn a_failed_write_leaves_at_most_one_request_unread_and_waits_for_a_prompt_answer() {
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

fn error(run: &Run) -> Option<&ExecutionError> {
    run.result.as_ref().err().map(ExecutionError::primary_error)
}

/// Counts the attempts the run reports.
#[derive(Default)]
struct Attempts(AtomicUsize);

impl RequestObserver for Attempts {
    fn attempt_finished(&self, _: &str, _: StatusClass, _: Duration) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }
    fn retry_scheduled(&self, _: &str, _: RetryReason, _: RetryAttempt) {}
    fn backoff_waited(&self, _: &str, _: Duration) {}
}

#[test]
fn a_run_cancelled_while_it_waits_for_the_answer_still_counts_the_attempt() {
    let mut plan = offset_plan();
    let attempts = Arc::new(Attempts::default());
    plan.set_request_observer(Some(attempts.clone()));
    let mut api = Api::new(30, true);
    api.odd = Some((1, Odd::Slow(Duration::from_millis(700))));
    let run = run(
        &plan,
        api,
        EXPECTED,
        &Limits::default(),
        BTreeMap::new(),
        |rows| {
            let flag = Arc::new(AtomicBool::new(false));
            rows.cancel_later = Some((Duration::from_millis(200), flag));
        },
    );
    assert_eq!(error(&run), Some(&ExecutionError::Cancelled));
    assert_eq!(run.urls.len(), 2);
    assert_eq!(run.answered, 2);
    assert_eq!(attempts.0.load(Ordering::Acquire), 2);
}

#[test]
fn a_failed_or_cancelled_write_does_not_wait_out_a_slow_answer() {
    let plan = offset_plan();
    for cancel in [false, true] {
        let mut api = Api::new(30, true);
        api.odd = Some((1, Odd::Slow(Duration::from_secs(8))));
        let began = Instant::now();
        let run = run(
            &plan,
            api,
            EXPECTED,
            &Limits::default(),
            BTreeMap::new(),
            |rows| {
                if cancel {
                    rows.cancel_on = Some((0, Arc::new(AtomicBool::new(false))));
                } else {
                    rows.fail_on = Some(0);
                }
            },
        );
        assert!(began.elapsed() < Duration::from_secs(6), "cancel={cancel}");
        let expected = if cancel {
            ExecutionError::Cancelled
        } else {
            ExecutionError::Sink
        };
        assert_eq!(error(&run), Some(&expected));
        assert_eq!(run.urls.len(), 2);
        // The answer is still on its way.
        assert_eq!(run.answered, 1);
    }
}

#[test]
fn what_a_page_asked_ahead_holds_is_given_back_after_a_failed_write() {
    for slow in [false, true] {
        let mut plan = offset_plan();
        let budget = MemoryBudget::new(256 << 20);
        plan.share_memory_budget(Arc::clone(&budget));
        let mut api = Api::new(30, true);
        api.odd = slow.then_some((1, Odd::Slow(Duration::from_secs(4))));
        let run = run(
            &plan,
            api,
            EXPECTED,
            &Limits::default(),
            BTreeMap::new(),
            |rows| rows.fail_on = Some(0),
        );
        assert_eq!(error(&run), Some(&ExecutionError::Sink));
        assert_eq!(run.urls.len(), 2);
        if slow {
            // Its thread still holds what it took, and the budget says so.
            assert!(budget.used() > 0);
            let until = Instant::now() + Duration::from_secs(30);
            while budget.used() > 0 && Instant::now() < until {
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        assert_eq!(budget.used(), 0, "slow={slow}");
    }
}

#[test]
fn a_rate_limited_page_asked_ahead_waits_what_retry_after_says() {
    let plan = offset_plan();
    let limited = |forks, wait| {
        let mut api = Api::new(12, forks);
        api.odd = Some((1, Odd::Throttled(7)));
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

/// The offset read under an `api_budget` of `calls` in each `period`.
fn budgeted_plan(period: &str, calls: u64, group: Option<&str>) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["reader"]["paging_rule"] = offsets();
    // A `429` alone spends no window here: what it does to a group is its pause.
    source["api_budget"] = json!({
        "type":"RequestBudget",
        "status_codes_for_ratelimit_hit":[],
        "policies":[{"type":"FixedWindowRate","period":period,"call_limit":calls,"matchers":[]}]
    });
    if let Some(group) = group {
        pipeline["budget_group"] = json!(group);
    }
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_resources(ResourceLimits {
        batch_records: PAGE as usize,
        ..ResourceLimits::default()
    })
    .unwrap();
    plan
}

#[test]
fn a_429_on_a_page_asked_ahead_pauses_the_budget_group_before_it_is_read() {
    let mut plan = budgeted_plan("PT1H", 1_000_000, Some("example-group"));
    plan.share_budget_groups(Arc::new(BudgetGroups::new()));
    let start = parse_datetime("2026-09-27T00:00:00Z").unwrap();
    let mut member = plan.budget_state(Duration::ZERO, start).unwrap();
    let budget = plan.budget.clone();
    let paused = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&paused);
    let mut api = Api::new(12, true);
    api.odd = Some((1, Odd::Throttled(7)));
    let run = run(
        &plan,
        api,
        EXPECTED,
        &Limits::default(),
        BTreeMap::new(),
        |rows| {
            rows.on_write = Some(Box::new(move |write| {
                if write != 0 {
                    return;
                }
                let request = HttpRequest {
                    url: "https://example.invalid/items".into(),
                    method: HttpMethod::Get,
                    headers: BTreeMap::new(),
                    body: None,
                    json_rpc_id: None,
                    transport: HttpTransportOptions::default(),
                };
                // The first page is still being written: nothing has read the answer.
                let until = Instant::now() + EXPECTED;
                while Instant::now() < until {
                    let wait = member.try_acquire_call(budget.as_ref(), &request, Duration::ZERO);
                    if wait.is_some() {
                        *seen.lock().unwrap() = wait;
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }));
        },
    );
    assert_eq!(run.ids, (0..12).collect::<Vec<_>>());
    let wait = paused
        .lock()
        .unwrap()
        .expect("the other member was not paused");
    assert!(wait >= Duration::from_secs(7), "{wait:?}");
}

#[test]
fn a_spent_quota_holds_from_when_it_arrived_not_from_when_it_was_read() {
    let plan = budgeted_plan("PT20S", 100, None);
    let mut api = Api::new(12, true);
    api.odd = Some((1, Odd::QuotaSpent));
    let run = run(
        &plan,
        api,
        EXPECTED,
        &Limits {
            elapsed: Duration::from_secs(600),
            ..Limits::default()
        },
        BTreeMap::new(),
        |rows| rows.takes = Duration::from_secs(25),
    );
    // The answer arrived in the first window, which is over when it is read: the window then
    // open is not spent, so the third page is asked ahead and nothing waits.
    assert_eq!(run.requests_at_write, [2, 3, 3]);
    assert_eq!(
        run.time_at_write,
        [0, 25, 50].map(Duration::from_secs).to_vec()
    );
}

/// The offset read signed with `auth`, whose `keys` are secrets.
fn signed_plan(auth: Value, keys: &[&str]) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["reader"]["paging_rule"] = offsets();
    source["streams"][0]["reader"]["request"]["request_auth"] = auth;
    for key in keys {
        pipeline["secrets"][*key] = json!("projects/test/secrets/key/versions/7");
    }
    let mut plan = compile(&source, &pipeline).unwrap();
    plan.set_resources(ResourceLimits {
        batch_records: PAGE as usize,
        ..ResourceLimits::default()
    })
    .unwrap();
    plan
}

#[test]
fn a_refused_token_on_a_page_asked_ahead_is_renewed_as_ever() {
    let plan = signed_plan(
        json!({
            "type":"OAuth2Auth",
            "client_id":"{{ config['client_id'] }}",
            "client_secret":"{{ config['client_secret'] }}",
            "refresh_token":"{{ config['refresh_token'] }}",
            "token_refresh_endpoint":"https://auth.example.invalid/token"
        }),
        &["client_id", "client_secret", "refresh_token"],
    );
    let read = |forks, wait| {
        let mut api = Api::new(12, forks);
        api.odd = Some((1, Odd::Unauthorized));
        run(
            &plan,
            api,
            wait,
            &Limits::default(),
            BTreeMap::new(),
            |_| {},
        )
    };
    let without = read(false, UNEXPECTED);
    let with = read(true, EXPECTED);
    assert_eq!(with.requests_at_write[0], 2);
    assert_eq!(with.ids, (0..12).collect::<Vec<_>>());
    assert_eq!(with.ids, without.ids);
    assert_eq!(with.urls, without.urls);
    assert_eq!(with.urls.len(), 4);
    assert_eq!(counts(&with), counts(&without));
    assert_eq!((with.logins, without.logins), (2, 2));
}

#[test]
fn a_page_asked_ahead_that_breaks_or_is_too_large_ends_as_one_asked_in_turn() {
    let plan = offset_plan();
    for (odd, limits) in [
        (Odd::Breaks, Limits::default()),
        (
            Odd::Longer(10_000),
            Limits {
                response_bytes: 4_096,
                ..Limits::default()
            },
        ),
    ] {
        let read = |forks, wait| {
            let mut api = Api::new(12, forks);
            api.odd = Some((1, odd));
            run(&plan, api, wait, &limits, BTreeMap::new(), |_| {})
        };
        let without = read(false, Duration::ZERO);
        let with = read(true, Duration::from_secs(2));
        assert_eq!(with.requests_at_write[0], 2);
        assert_eq!(with.ids, without.ids);
        assert_eq!(with.urls, without.urls);
        assert_eq!(error(&with), error(&without));
        if matches!(odd, Odd::Longer(_)) {
            assert_eq!(error(&with), Some(&ExecutionError::Budget));
        }
    }
}

#[test]
fn a_body_longer_than_the_read_ahead_arrives_whole() {
    let mut plan = offset_plan();
    plan.set_body_prefetch_bytes(512);
    let budget = MemoryBudget::new(256 << 20);
    plan.share_memory_budget(Arc::clone(&budget));
    let read = |forks, wait| {
        let mut api = Api::new(12, forks);
        api.odd = Some((1, Odd::Longer(100_000)));
        run(
            &plan,
            api,
            wait,
            &Limits::default(),
            BTreeMap::new(),
            |_| {},
        )
    };
    let without = read(false, Duration::ZERO);
    let with = read(true, Duration::from_secs(2));
    // After it no page is asked ahead: the rest of such a body waits on an open connection.
    assert_eq!(with.requests_at_write[..2], [2, 2]);
    assert_eq!(with.ids, (0..12).collect::<Vec<_>>());
    assert_eq!(with.urls, without.urls);
    assert_eq!(counts(&with), counts(&without));
    assert_eq!(budget.used(), 0);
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
    // The read-ahead of 4 MiB and half the budget free do not fit in 8 MiB next to the page
    // being written.
    let small = paged_plan(offsets(), PAGE as usize, 8 << 20, |_| {});
    let run = plain(&small, 12, true, UNEXPECTED);
    assert_eq!(run.requests_at_write, [1, 2, 3]);
    assert_eq!(run.result.unwrap().report.memory.rejections, 0);
    // They fit in 12 MiB: a response may be 8 MiB, and only the read-ahead of it is taken.
    let enough = paged_plan(offsets(), PAGE as usize, 12 << 20, |_| {});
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

#[test]
fn nothing_is_asked_ahead_where_it_could_change_the_run() {
    let plan = offset_plan();
    let stream = &plan.streams[0];
    assert!(plan.allows_prefetch(stream, 0));

    // A conditional read ends on a `304`.
    let mut conditional = stream.clone();
    conditional.conditional_get = true;
    // A token pool picks each request's credential and call in its turn.
    let mut pooled = stream.clone();
    pooled.auth = signed_plan(
        json!({
            "type":"CustomAuth",
            "class_name":"clyote.ext.token_pool",
            "credentials":["{{ config['first'] }}", "{{ config['second'] }}"]
        }),
        &["first", "second"],
    )
    .streams[0]
        .auth
        .clone();
    // A reset at a number of records changes the next request.
    let mut reset = stream.clone();
    reset.paging_reset = Some(PaginationResetPlan {
        split_using_cursor: false,
        limit: Some(100),
    });
    for (name, stream) in [
        ("conditional read", conditional),
        ("token pool", pooled),
        ("pagination reset", reset),
    ] {
        assert!(!plan.allows_prefetch(&stream, 0), "{name}");
    }

    // A data feed ends at its cursor.
    let incremental = incremental_plan();
    let mut feed = incremental.streams[0].clone();
    assert!(incremental.allows_prefetch(&feed, 0));
    feed.cursor.as_mut().unwrap().data_feed = true;
    assert!(!incremental.allows_prefetch(&feed, 0), "data feed");

    // A rotating credential is written back between requests.
    let mut rotating = offset_plan();
    rotating.rotating_keys.insert("refresh_token".into());
    assert!(
        !rotating.allows_prefetch(&rotating.streams[0], 0),
        "rotating key"
    );

    // Files are downloaded between a page and the next.
    let mut landing = offset_plan();
    landing.file_landing = FileLanding::new("raw", BTreeMap::from([(0, child_files())]));
    assert!(
        !landing.allows_prefetch(&landing.streams[0], 0),
        "file landing"
    );
}

#[test]
fn a_stream_that_commits_between_pages_is_asked_nothing_ahead() {
    for (oldest_first, wait, requests) in [(false, EXPECTED, [2, 3]), (true, UNEXPECTED, [1, 2])] {
        let mut plan = incremental_plan();
        let stream = plan.streams.get_mut(0).unwrap();
        stream.cursor.as_mut().unwrap().oldest_first = oldest_first;
        let run = run(
            &plan,
            Api::new(12, true),
            wait,
            &Limits::default(),
            since(),
            |rows| rows.checkpoints = true,
        );
        assert_eq!(run.requests_at_write[..2], requests, "{oldest_first}");
        assert_eq!(run.ids, (0..12).collect::<Vec<_>>());
    }
}
