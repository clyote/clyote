//! The loops of a serve project on a virtual wall clock, with a fake runner: each pipeline on its
//! own cadence and jitter, skip if running, the process and class caps, failure isolation, the
//! stop, the `after` chains (follow-ups of committed runs only, coalescing, isolation, slots), and
//! the timers that follow a schedule (held ticks, catch up).
//! No socket, no child process and no real run.
use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;

/// 2027-01-15T08:00:00Z: a whole minute, so every cadence of the tests has a tick here.
const START: u64 = 1_800_000_000;
const SECOND: Duration = Duration::from_secs(1);
/// How long a test waits, in real time, for the threads to reach a quiet point.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

/// A wall clock that moves only when the test says. It knows who sleeps until when, so the test
/// can wait until every thread is asleep on a time still ahead.
struct VirtualClock {
    state: Mutex<(Duration, Vec<Duration>)>,
    changed: Condvar,
}

impl VirtualClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((Duration::from_secs(START), Vec::new())),
            changed: Condvar::new(),
        })
    }

    fn advance(&self, by: Duration) {
        self.state.lock().unwrap().0 += by;
        self.changed.notify_all();
    }

    /// Whether exactly `expected` threads sleep, each until a time still ahead.
    fn quiet(&self, expected: usize) -> bool {
        let state = self.state.lock().unwrap();
        state.1.len() == expected && state.1.iter().all(|at| *at > state.0)
    }
}

impl WallClock for VirtualClock {
    fn now(&self) -> Duration {
        self.state.lock().unwrap().0
    }

    fn sleep_until(&self, at: Duration, stopping: &AtomicBool) -> bool {
        let mut state = self.state.lock().unwrap();
        state.1.push(at);
        let woke = loop {
            if stopping.load(Ordering::SeqCst) {
                break false;
            }
            if state.0 >= at {
                break true;
            }
            state = self
                .changed
                .wait_timeout(state, Duration::from_millis(5))
                .unwrap()
                .0;
        };
        let place = state.1.iter().position(|sleeping| *sleeping == at).unwrap();
        state.1.swap_remove(place);
        woke
    }
}

/// What a scripted run answers.
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// Succeeded and committed a new generation, with a run ID of its own.
    Commit,
    /// Succeeded with nothing new.
    Idle,
    /// The stored outcome of an earlier run under the same key.
    Reused,
}

#[derive(Clone, Copy)]
enum Behavior {
    /// Succeeds after this long on the virtual clock.
    Succeed(Duration),
    /// Answers each run in turn from the script, cycling, after this long on the virtual clock.
    Script(&'static [Answer], Duration),
    /// Answers `502 failed` at once.
    Fail,
    /// Commits rows, then answers `502 failed` with its run ID.
    FailAfterCommit,
    /// Answers the stored failure of an earlier run under the same key at once.
    StoredFailure,
    /// Refused at once: another process holds the pipeline's lease.
    Refused,
    /// Panics at once.
    Panic,
    /// Waits for the stop flag, as a run that honours its cancellation does.
    UntilStopped,
    /// Ignores the stop and holds its thread this long in real time.
    Hang(Duration),
}

struct FakeRunner {
    clock: Arc<VirtualClock>,
    stopping: Arc<AtomicBool>,
    behaviors: BTreeMap<String, Behavior>,
    keys: Mutex<BTreeMap<String, Vec<String>>>,
    /// The run IDs of the committed runs, by pipeline.
    committed: Mutex<BTreeMap<String, Vec<String>>>,
    sequence: AtomicUsize,
    running: AtomicUsize,
    peak: AtomicUsize,
}

impl FakeRunner {
    fn new(
        clock: &Arc<VirtualClock>,
        stopping: &Arc<AtomicBool>,
        behaviors: BTreeMap<String, Behavior>,
    ) -> Arc<Self> {
        Arc::new(Self {
            clock: Arc::clone(clock),
            stopping: Arc::clone(stopping),
            behaviors,
            keys: Mutex::new(BTreeMap::new()),
            committed: Mutex::new(BTreeMap::new()),
            sequence: AtomicUsize::new(0),
            running: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        })
    }

    fn keys(&self, id: &str) -> Vec<String> {
        self.keys
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    fn committed(&self, id: &str) -> Vec<String> {
        self.committed
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .unwrap_or_default()
    }

    /// The answer of run `index` of `id` from `script`.
    fn scripted(&self, id: &str, script: &[Answer], index: usize) -> Vec<u8> {
        match script[index % script.len()] {
            Answer::Commit => {
                let run_id = format!(
                    "00000000-0000-4000-8000-{:012}",
                    self.sequence.fetch_add(1, Ordering::SeqCst) + 1
                );
                self.committed
                    .lock()
                    .unwrap()
                    .entry(id.to_owned())
                    .or_default()
                    .push(run_id.clone());
                json!({"run_id": run_id, "status": "succeeded", "reused": false, "outputs": [{"records": 1}]})
                    .to_string()
            }
            Answer::Idle => json!({"status": "succeeded", "idle": true}).to_string(),
            Answer::Reused => json!({"status": "succeeded", "reused": true}).to_string(),
        }
        .into_bytes()
    }
}

impl HostedRunner for FakeRunner {
    fn run(&self, pipeline: &HostedPipeline, idempotency_key: &str) -> (u16, Vec<u8>) {
        let index = {
            let mut keys = self.keys.lock().unwrap();
            let keys = keys.entry(pipeline.id.clone()).or_default();
            keys.push(idempotency_key.to_owned());
            keys.len() - 1
        };
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        let answer = match self.behaviors[&pipeline.id] {
            Behavior::Succeed(duration) => {
                if !duration.is_zero() {
                    self.clock
                        .sleep_until(self.clock.now() + duration, &self.stopping);
                }
                (200, br#"{"status":"succeeded"}"#.to_vec())
            }
            Behavior::Script(script, duration) => {
                if !duration.is_zero() {
                    self.clock
                        .sleep_until(self.clock.now() + duration, &self.stopping);
                }
                (200, self.scripted(&pipeline.id, script, index))
            }
            Behavior::Fail => (502, br#"{"code":"execution_failed"}"#.to_vec()),
            Behavior::FailAfterCommit => {
                clyote_core::run_progress::note_committed_rows();
                (
                    502,
                    br#"{"code":"execution_failed","run_id":"00000000-0000-4000-8000-000000000009"}"#
                        .to_vec(),
                )
            }
            Behavior::StoredFailure => (502, br#"{"status":"failed","reused":true}"#.to_vec()),
            Behavior::Refused => (
                502,
                br#"{"code":"pipeline_active","run_id":"held-by-peer"}"#.to_vec(),
            ),
            Behavior::Panic => {
                self.running.fetch_sub(1, Ordering::SeqCst);
                std::panic::panic_any("fake run panic");
            }
            Behavior::UntilStopped => {
                self.clock.sleep_until(Duration::MAX, &self.stopping);
                (200, br#"{"status":"cancelled"}"#.to_vec())
            }
            Behavior::Hang(duration) => {
                thread::sleep(duration);
                (200, br#"{"status":"succeeded"}"#.to_vec())
            }
        };
        self.running.fetch_sub(1, Ordering::SeqCst);
        answer
    }
}

struct Rig {
    clock: Arc<VirtualClock>,
    stopping: Arc<AtomicBool>,
    host: Arc<Host>,
    runner: Arc<FakeRunner>,
    loops: Vec<thread::JoinHandle<()>>,
}

/// `pipelines` are `(id, class, cadence seconds, behavior)`.
fn rig(
    pipelines: &[(&str, &str, u64, Behavior)],
    classes: &[(&str, u32)],
    max_concurrent_runs: u32,
) -> Rig {
    chained_rig(pipelines, &[], classes, max_concurrent_runs)
}

/// A rig with chained pipelines too: `chained` are `(id, class, after, behavior)`.
fn chained_rig(
    pipelines: &[(&str, &str, u64, Behavior)],
    chained: &[(&str, &str, &str, Behavior)],
    classes: &[(&str, u32)],
    max_concurrent_runs: u32,
) -> Rig {
    let behaviors = pipelines
        .iter()
        .map(|(id, _, _, behavior)| ((*id).to_owned(), *behavior))
        .chain(
            chained
                .iter()
                .map(|(id, _, _, behavior)| ((*id).to_owned(), *behavior)),
        )
        .collect();
    let hosted = pipelines
        .iter()
        .map(|(id, class, cadence, _)| {
            HostedPipeline::new(
                (*id).to_owned(),
                (*class).to_owned(),
                Duration::from_secs(*cadence),
            )
        })
        .chain(chained.iter().map(|(id, class, after, _)| {
            HostedPipeline::chained((*id).to_owned(), (*class).to_owned(), (*after).to_owned())
        }))
        .collect();
    started_rig(hosted, behaviors, classes, max_concurrent_runs)
}

/// A rig over `hosted` pipelines whose runs take `behaviors`, with its loops started and settled.
fn started_rig(
    hosted: Vec<HostedPipeline>,
    behaviors: BTreeMap<String, Behavior>,
    classes: &[(&str, u32)],
    max_concurrent_runs: u32,
) -> Rig {
    let clock = VirtualClock::new();
    let stopping = Arc::new(AtomicBool::new(false));
    let runner = FakeRunner::new(&clock, &stopping, behaviors);
    let host = host(
        hosted,
        classes,
        max_concurrent_runs,
        &runner,
        &clock,
        &stopping,
    );
    let loops = host.spawn_loops().unwrap();
    let rig = Rig {
        clock,
        stopping,
        host,
        runner,
        loops,
    };
    rig.settle();
    rig
}

/// One pipeline on a one-second cadence whose runs take `behavior`, with `backoff` after failures.
fn one_second_rig(behavior: Behavior, backoff: Option<FailureBackoffPolicy>) -> Rig {
    let hosted = vec![
        HostedPipeline::new("fails".into(), "default".into(), SECOND).with_failure_backoff(backoff),
    ];
    started_rig(
        hosted,
        BTreeMap::from([("fails".to_owned(), behavior)]),
        &[],
        4,
    )
}

/// A host over `pipelines`, with no loop started.
fn host(
    pipelines: Vec<HostedPipeline>,
    classes: &[(&str, u32)],
    max_concurrent_runs: u32,
    runner: &Arc<FakeRunner>,
    clock: &Arc<VirtualClock>,
    stopping: &Arc<AtomicBool>,
) -> Arc<Host> {
    let mut caps: BTreeMap<String, u32> =
        BTreeMap::from([("default".to_owned(), max_concurrent_runs)]);
    for (name, cap) in classes {
        caps.insert((*name).to_owned(), *cap);
    }
    Arc::new(Host::new(
        pipelines,
        &caps,
        max_concurrent_runs,
        Arc::clone(runner) as Arc<dyn HostedRunner>,
        Arc::clone(clock) as Arc<dyn WallClock>,
        Arc::clone(stopping),
    ))
}

impl Rig {
    /// Wait until every loop and every run sleeps on a time still ahead of the clock.
    fn settle(&self) {
        let started = Instant::now();
        loop {
            // Every fake run that is still going sleeps on the clock; every loop always does.
            if self.clock.quiet(self.loops.len() + self.host.active()) {
                // Twice, apart, so a thread between two sleeps is not taken for a quiet one.
                thread::sleep(Duration::from_millis(2));
                if self.clock.quiet(self.loops.len() + self.host.active()) {
                    return;
                }
            }
            assert!(
                started.elapsed() < SETTLE_TIMEOUT,
                "the threads never settled"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Move the clock `seconds` forward one second at a time, letting the threads act at each.
    fn run_for(&self, seconds: u64) {
        for _ in 0..seconds {
            self.clock.advance(SECOND);
            self.settle();
        }
    }

    fn counts(&self, id: &str) -> Value {
        self.host.counts()[id].clone()
    }

    fn stop(self) {
        self.stopping.store(true, Ordering::SeqCst);
        for handle in self.loops {
            handle.join().unwrap();
        }
    }
}

#[test]
fn next_tick_is_the_first_boundary_at_or_after_now_and_keys_name_the_tick() {
    let start = Duration::from_secs(START);
    let ten = Duration::from_secs(10);
    assert_eq!(next_tick(start, ten), start);
    assert_eq!(
        next_tick(start + Duration::from_millis(1), ten),
        start + ten
    );
    assert_eq!(next_tick(start + Duration::from_secs(9), ten), start + ten);
    assert_eq!(next_tick(start, Duration::from_secs(900)), start);
    assert_eq!(interval_key(start), "interval:2027-01-15T08:00:00Z");
    assert!(crate::commands::valid_idempotency_key(&interval_key(start)));
}

#[test]
fn each_pipeline_runs_on_its_own_cadence_with_its_jitter_and_tick_keys() {
    let quick = Behavior::Succeed(Duration::ZERO);
    let rig = rig(
        &[
            ("fast", "default", 10, quick),
            ("slow", "default", 30, quick),
        ],
        &[],
        4,
    );
    rig.run_for(59);
    assert_eq!(rig.counts("fast")["started"], 6);
    assert_eq!(rig.counts("fast")["succeeded"], 6);
    assert_eq!(rig.counts("slow")["started"], 2);
    let keys = rig.runner.keys.lock().unwrap().clone();
    let expected: Vec<String> = (0..6)
        .map(|k| interval_key(Duration::from_secs(START + 10 * k)))
        .collect();
    assert_eq!(keys["fast"], expected);
    assert_eq!(
        keys["slow"],
        [
            interval_key(Duration::from_secs(START)),
            interval_key(Duration::from_secs(START + 30)),
        ]
    );
    // The jitter is fixed per pipeline and below a quarter of the cadence.
    let fast = rig.host.pipeline("fast").unwrap();
    assert_eq!(fast.jitter, pipeline_jitter("fast", 10));
    assert!(fast.jitter < Duration::from_millis(2_500));
    rig.stop();
}

#[test]
fn a_tick_while_the_previous_run_goes_is_skipped_not_queued() {
    let rig = rig(
        &[(
            "long",
            "default",
            10,
            Behavior::Succeed(Duration::from_secs(25)),
        )],
        &[],
        4,
    );
    rig.run_for(59);
    let counts = rig.counts("long");
    assert_eq!(counts["started"], 2, "{counts}");
    assert_eq!(counts["skipped_running"], 4, "{counts}");
    assert_eq!(counts["skipped_busy"], 0, "{counts}");
    assert_eq!(rig.runner.peak.load(Ordering::SeqCst), 1);
    rig.stop();
}

#[test]
fn the_process_cap_holds_and_a_tick_without_a_slot_is_skipped() {
    let five = Behavior::Succeed(Duration::from_secs(5));
    let rig = rig(
        &[
            ("a", "default", 10, five),
            ("b", "default", 10, five),
            ("c", "default", 10, five),
        ],
        &[],
        1,
    );
    rig.run_for(59);
    let total = |field: &str| -> u64 {
        ["a", "b", "c"]
            .iter()
            .map(|id| rig.counts(id)[field].as_u64().unwrap())
            .sum()
    };
    assert_eq!(rig.runner.peak.load(Ordering::SeqCst), 1);
    // Every jitter is under 2.5 s and a run lasts 5 s: one start per tick, two skips.
    assert_eq!(total("started"), 6);
    assert_eq!(total("skipped_busy"), 12);
    assert_eq!(total("skipped_running"), 0);
    rig.stop();
}

#[test]
fn a_tick_without_a_free_slot_is_a_warning_that_names_the_entry() {
    let busy = skipped_event("daily", Skip::Busy);
    assert_eq!(busy["severity"], "WARNING");
    assert_eq!(busy["pipeline_id"], "daily");
    assert_eq!(busy["reason"], "skipped_busy");
    for skip in [Skip::Running, Skip::Backoff] {
        assert_eq!(skipped_event("daily", skip)["severity"], "INFO");
    }
}

#[test]
fn a_class_cap_keeps_the_other_slots_for_a_frequent_loop() {
    let backfill = Behavior::Succeed(Duration::from_secs(1_000));
    let rig = rig(
        &[
            ("backfill-1", "backfill", 10, backfill),
            ("backfill-2", "backfill", 10, backfill),
            (
                "frequent",
                "default",
                10,
                Behavior::Succeed(Duration::from_secs(2)),
            ),
        ],
        &[("backfill", 1)],
        2,
    );
    rig.run_for(59);
    let frequent = rig.counts("frequent");
    assert_eq!(frequent["started"], 6, "{frequent}");
    assert_eq!(frequent["skipped_busy"], 0, "{frequent}");
    let started: u64 = ["backfill-1", "backfill-2"]
        .iter()
        .map(|id| rig.counts(id)["started"].as_u64().unwrap())
        .sum();
    assert_eq!(started, 1, "the backfill class holds one slot at most");
    assert!(rig.runner.peak.load(Ordering::SeqCst) <= 2);
    rig.stop();
}

#[test]
fn a_failing_or_panicking_pipeline_never_stops_the_others() {
    let rig = rig(
        &[
            ("panics", "default", 10, Behavior::Panic),
            ("fails", "default", 10, Behavior::Fail),
            ("works", "default", 10, Behavior::Succeed(Duration::ZERO)),
        ],
        &[],
        4,
    );
    rig.run_for(59);
    assert_eq!(rig.counts("panics")["started"], 6);
    assert_eq!(rig.counts("panics")["panicked"], 6);
    assert_eq!(rig.counts("fails")["failed"], 6);
    assert_eq!(rig.counts("works")["succeeded"], 6);
    // A panicked run gave its slots back: the pipeline still starts.
    assert_eq!(rig.counts("panics")["skipped_running"], 0);
    rig.stop();
}

#[test]
fn a_request_takes_the_same_admission_as_a_tick() {
    let rig = rig(&[("busy", "default", 10, Behavior::UntilStopped)], &[], 4);
    // Past the jitter, which is under 2.5 s at this cadence.
    rig.run_for(3);
    let pipeline = Arc::clone(rig.host.pipeline("busy").unwrap());
    assert_eq!(rig.host.try_start(&pipeline).err(), Some(Skip::Running));
    assert_eq!(rig.counts("busy")["skipped_running"], 1);
    rig.stop();
}

#[test]
fn a_stop_ends_the_loops_and_waits_for_the_runs_within_its_deadline() {
    let rig = rig(
        &[("cooperative", "default", 10, Behavior::UntilStopped)],
        &[],
        4,
    );
    rig.run_for(3);
    assert_eq!(rig.host.active(), 1);
    rig.stopping.store(true, Ordering::SeqCst);
    let left = rig
        .host
        .wait_for_runs(Instant::now() + Duration::from_secs(5));
    assert_eq!(
        left, 0,
        "a run that honours the stop ends within the deadline"
    );
    let host = Arc::clone(&rig.host);
    rig.stop();
    assert_eq!(
        host.counts()["cooperative"]["failed"],
        1,
        "cancelled counts as failed"
    );
}

#[test]
fn a_run_that_ignores_the_stop_is_left_after_the_deadline() {
    let rig = rig(
        &[(
            "stuck",
            "default",
            10,
            Behavior::Hang(Duration::from_millis(400)),
        )],
        &[],
        4,
    );
    rig.clock.advance(3 * SECOND);
    let started = Instant::now();
    while rig.host.active() == 0 {
        assert!(started.elapsed() < SETTLE_TIMEOUT);
        thread::sleep(Duration::from_millis(1));
    }
    rig.stopping.store(true, Ordering::SeqCst);
    let left = rig
        .host
        .wait_for_runs(Instant::now() + Duration::from_millis(20));
    assert_eq!(left, 1);
    assert_eq!(
        rig.host
            .wait_for_runs(Instant::now() + Duration::from_secs(5)),
        0
    );
    rig.stop();
}

#[test]
fn a_phased_pipeline_ticks_where_its_schedule_fires() {
    // `17 */6 * * *`: every six hours, 17 minutes past the hour.
    let six_hours = Duration::from_secs(21_600);
    let pipeline = HostedPipeline::new("dimensions".into(), "default".into(), six_hours)
        .with_phase(Duration::from_secs(1_020));
    let midnight = Duration::from_secs(START - START % 86_400);
    assert_eq!(
        pipeline.next_tick(midnight),
        Some(midnight + Duration::from_secs(1_020))
    );
    assert_eq!(
        pipeline.next_tick(midnight + Duration::from_secs(1_021)),
        Some(midnight + six_hours + Duration::from_secs(1_020))
    );
}

const COMMIT: &[Answer] = &[Answer::Commit];

#[test]
fn a_chained_pipeline_runs_after_each_committed_run_and_never_after_an_idle_or_reused_one() {
    let quick = Duration::ZERO;
    let rig = chained_rig(
        &[(
            "raw",
            "default",
            10,
            Behavior::Script(
                &[
                    Answer::Commit,
                    Answer::Idle,
                    Answer::Reused,
                    Answer::Commit,
                    Answer::Idle,
                    Answer::Commit,
                ],
                quick,
            ),
        )],
        &[("derived", "default", "raw", Behavior::Succeed(quick))],
        &[],
        4,
    );
    rig.run_for(59);
    assert_eq!(rig.counts("raw")["succeeded"], 6);
    let derived = rig.counts("derived");
    assert_eq!(derived["started"], 3, "{derived}");
    assert_eq!(derived["succeeded"], 3, "{derived}");
    assert_eq!(derived["coalesced"], 0, "{derived}");
    // One follow-up per commit, keyed by the committed run: no timer of its own.
    let expected: Vec<String> = rig
        .runner
        .committed("raw")
        .iter()
        .map(|run_id| after_key(run_id))
        .collect();
    assert_eq!(expected.len(), 3);
    assert_eq!(rig.runner.keys("derived"), expected);
    assert!(rig.host.pipeline("derived").unwrap().after.is_some());
    rig.stop();
}

#[test]
fn a_run_that_committed_rows_and_failed_is_followed_once_under_its_own_key() {
    let quick = Behavior::Succeed(Duration::ZERO);
    let rig = chained_rig(
        &[
            ("partly", "default", 100, Behavior::FailAfterCommit),
            ("nothing", "default", 100, Behavior::Fail),
        ],
        &[
            ("after-partly", "default", "partly", quick),
            ("after-nothing", "default", "nothing", quick),
        ],
        &[],
        4,
    );
    rig.run_for(59);
    assert_eq!(rig.counts("partly")["failed"], 1);
    assert_eq!(rig.counts("nothing")["failed"], 1);
    assert_eq!(
        rig.runner.keys("after-partly"),
        ["after:00000000-0000-4000-8000-000000000009:failed"]
    );
    assert!(rig.runner.keys("after-nothing").is_empty());
    rig.stop();
}

#[test]
fn commits_while_the_follower_runs_coalesce_into_one_follow_up() {
    let rig = chained_rig(
        &[(
            "raw",
            "default",
            10,
            Behavior::Script(COMMIT, Duration::ZERO),
        )],
        &[(
            "derived",
            "default",
            "raw",
            Behavior::Succeed(Duration::from_secs(35)),
        )],
        &[],
        4,
    );
    rig.run_for(59);
    // Raw commits at 0, 10, 20, 30, 40 and 50 (plus its jitter). Derived runs from 0 to 35: the
    // commits at 10, 20 and 30 are held as one follow-up, which starts at 35 under the latest
    // commit's key; the commits at 40 and 50 are held behind it.
    let derived = rig.counts("derived");
    assert_eq!(rig.counts("raw")["succeeded"], 6);
    assert_eq!(derived["started"], 2, "{derived}");
    assert_eq!(derived["coalesced"], 5, "{derived}");
    assert_eq!(derived["skipped_running"], 0, "{derived}");
    let committed = rig.runner.committed("raw");
    assert_eq!(
        rig.runner.keys("derived"),
        [after_key(&committed[0]), after_key(&committed[3])]
    );
    assert_eq!(rig.runner.peak.load(Ordering::SeqCst), 2);
    rig.stop();
}

#[test]
fn a_failing_or_panicking_follower_never_changes_the_run_it_follows() {
    let rig = chained_rig(
        &[(
            "raw",
            "default",
            10,
            Behavior::Script(COMMIT, Duration::ZERO),
        )],
        &[
            ("fails", "default", "raw", Behavior::Fail),
            ("panics", "default", "raw", Behavior::Panic),
        ],
        &[],
        4,
    );
    rig.run_for(59);
    let raw = rig.counts("raw");
    assert_eq!(raw["started"], 6, "{raw}");
    assert_eq!(raw["succeeded"], 6, "{raw}");
    assert_eq!(raw["failed"], 0, "{raw}");
    assert_eq!(rig.counts("fails")["failed"], 6);
    assert_eq!(rig.counts("panics")["panicked"], 6);
    rig.stop();
}

#[test]
fn a_follower_holds_a_slot_like_any_run_and_starts_when_one_frees() {
    let clock = VirtualClock::new();
    let stopping = Arc::new(AtomicBool::new(false));
    let quick = Behavior::Succeed(Duration::ZERO);
    let runner = FakeRunner::new(
        &clock,
        &stopping,
        BTreeMap::from([
            ("raw".to_owned(), Behavior::Script(COMMIT, Duration::ZERO)),
            ("blocker".to_owned(), quick),
            ("derived".to_owned(), quick),
        ]),
    );
    let minute = Duration::from_secs(60);
    let host = host(
        vec![
            HostedPipeline::new("raw".into(), "default".into(), minute),
            HostedPipeline::new("blocker".into(), "transform".into(), minute),
            HostedPipeline::chained("derived".into(), "transform".into(), "raw".into()),
        ],
        &[("transform", 1)],
        2,
        &runner,
        &clock,
        &stopping,
    );
    let pipeline = |id: &str| Arc::clone(host.pipeline(id).unwrap());
    // The blocker holds the only slot of the class the follower runs in.
    let blocker = host.try_start(&pipeline("blocker")).unwrap();
    let raw = host.try_start(&pipeline("raw")).unwrap();
    assert_eq!(host.run(raw, "raw-1").0, 200);
    let derived = host.counts()["derived"].clone();
    assert_eq!(derived["started"], 0, "{derived}");
    assert_eq!(derived["coalesced"], 1, "{derived}");
    // The blocker's run ends and gives its slot back: the held follow-up starts.
    host.run(blocker, "blocker-1");
    let started = Instant::now();
    while host.counts()["derived"]["succeeded"] != 1 || host.active() > 0 {
        assert!(
            started.elapsed() < SETTLE_TIMEOUT,
            "the follow-up never ran"
        );
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(
        runner.keys("derived"),
        [after_key(&runner.committed("raw")[0])]
    );
    assert_eq!(runner.peak.load(Ordering::SeqCst), 1);
}

#[test]
fn a_stopping_host_starts_no_follow_up() {
    let clock = VirtualClock::new();
    let stopping = Arc::new(AtomicBool::new(false));
    let runner = FakeRunner::new(
        &clock,
        &stopping,
        BTreeMap::from([
            ("raw".to_owned(), Behavior::Script(COMMIT, Duration::ZERO)),
            ("derived".to_owned(), Behavior::Succeed(Duration::ZERO)),
        ]),
    );
    let host = host(
        vec![
            HostedPipeline::new("raw".into(), "default".into(), Duration::from_secs(60)),
            HostedPipeline::chained("derived".into(), "default".into(), "raw".into()),
        ],
        &[],
        2,
        &runner,
        &clock,
        &stopping,
    );
    let raw = host.try_start(host.pipeline("raw").unwrap()).unwrap();
    stopping.store(true, Ordering::SeqCst);
    host.run(raw, "raw-1");
    assert_eq!(host.counts()["derived"]["started"], 0);
    assert!(runner.keys("derived").is_empty());
}

#[test]
fn only_a_succeeded_run_that_wrote_and_is_neither_idle_nor_reused_committed() {
    let id = "00000000-0000-4000-8000-000000000007";
    let body = |value: Value| value.to_string().into_bytes();
    let wrote =
        json!({"run_id": id, "status": "succeeded", "reused": false, "outputs": [{"records": 2}]});
    assert_eq!(
        committed_run_id(200, &body(wrote.clone()), false),
        Some(id.to_owned())
    );
    let duckdb = json!({"run_id": id, "status": "succeeded", "outputs": [], "duckdb_outputs": [{"records": 1}]});
    assert_eq!(
        committed_run_id(200, &body(duckdb), false),
        Some(id.to_owned())
    );
    // A Clyote run that read nothing new wrote nothing; a `clyote-transform` run lists no output of its own.
    let nothing = json!({"run_id": id, "status": "succeeded", "reused": false, "outputs": [], "duckdb_outputs": []});
    assert_eq!(committed_run_id(200, &body(nothing.clone()), false), None);
    assert_eq!(
        committed_run_id(200, &body(nothing), true),
        Some(id.to_owned())
    );
    for (status, value) in [
        (
            200,
            json!({"run_id": id, "status": "succeeded", "idle": true}),
        ),
        (
            200,
            json!({"run_id": id, "status": "succeeded", "reused": true, "outputs": [{"records": 2}]}),
        ),
        (200, json!({"run_id": id, "status": "failed"})),
        (502, wrote.clone()),
        (
            200,
            json!({"run_id": id, "status": "succeeded", "outputs": [{"records": 0}]}),
        ),
    ] {
        for transform in [false, true] {
            let expected =
                (transform && value["outputs"] == json!([{"records": 0}])).then(|| id.to_owned());
            assert_eq!(
                committed_run_id(status, &body(value.clone()), transform),
                expected,
                "{value}"
            );
        }
    }
    assert_eq!(after_key(id), format!("after:{id}"));
    assert!(crate::commands::valid_idempotency_key(&after_key(id)));
    // A run ID that is not a UUID still gets a follow-up, under a key of its own.
    let generated = after_key("");
    assert!(generated.starts_with("after:") && crate::commands::valid_idempotency_key(&generated));
}

#[test]
fn a_run_into_any_destination_is_followed_when_it_wrote_rows() {
    let id = "00000000-0000-4000-8000-000000000007";
    for destination in clyote_core::destinations::catalog_ids() {
        let key = match destination {
            // Discards its rows: there is nothing to follow.
            "devnull" => continue,
            "azure_blob" | "gcs" | "local" | "s3" => "outputs".to_owned(),
            other => format!("{other}_outputs"),
        };
        for (records, followed) in [(2, true), (0, false)] {
            let mut result = json!({"run_id": id, "status": "succeeded"});
            result[key.as_str()] =
                json!([{"stream": "orders", "records": records, "spreadsheet_id": "kept out"}]);
            // The answer of the service, as a child run and a hosted run both give it.
            let (status, body) = crate::commands::serve::project_service_output(
                true,
                result.to_string().as_bytes(),
                b"",
            );
            let answer: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                answer[key.as_str()],
                json!([{"stream": "orders", "records": records}]),
                "{destination}"
            );
            assert_eq!(
                committed_run_id(status, &body, false),
                followed.then(|| id.to_owned()),
                "{destination}"
            );
        }
    }
}

#[test]
fn a_loop_the_system_refuses_a_thread_for_is_named() {
    let clock = VirtualClock::new();
    // Stopped, so that the loop that does start ends at once.
    let stopping = Arc::new(AtomicBool::new(true));
    let runner = FakeRunner::new(&clock, &stopping, BTreeMap::new());
    let host = host(
        vec![
            HostedPipeline::new("orders".into(), "default".into(), SECOND),
            HostedPipeline::new("customers".into(), "default".into(), SECOND),
        ],
        &[],
        1,
        &runner,
        &clock,
        &stopping,
    );
    let refused = host.spawn_loops_with(|name, body| {
        if name == "clyote-loop-1" {
            Err(std::io::Error::from(std::io::ErrorKind::WouldBlock))
        } else {
            thread::Builder::new().name(name).spawn(body)
        }
    });
    assert_eq!(refused.err(), Some("customers".to_owned()));
    let message = loop_refused("the timer of `customers`");
    assert!(
        message.starts_with("CLY-SERVE-LOOP-NOT-STARTED: "),
        "{message}"
    );
    assert!(message.contains("`customers`"), "{message}");
}

#[test]
fn a_one_second_cadence_never_overlaps_its_run() {
    let rig = rig(&[("quick", "default", 1, Behavior::UntilStopped)], &[], 4);
    rig.run_for(60);
    let counts = rig.counts("quick");
    assert_eq!(counts["started"], 1, "{counts}");
    assert!(
        counts["skipped_running"].as_u64().unwrap() >= 59,
        "{counts}"
    );
    assert_eq!(rig.runner.peak.load(Ordering::SeqCst), 1);
    rig.stop();
}

#[test]
fn failed_one_second_runs_wait_longer_after_each_failure() {
    // Without a backoff, a failing one-second timer runs on every tick of the minute.
    let rig = one_second_rig(Behavior::Fail, None);
    rig.run_for(60);
    let counts = rig.counts("fails");
    assert!(counts["failed"].as_u64().unwrap() >= 60, "{counts}");
    rig.stop();

    // With the default backoff the runs fall on seconds 1, 2, 4, 8, 16 and 32 of the minute, and the
    // ticks inside each wait are skipped.
    let rig = one_second_rig(Behavior::Fail, Some(FailureBackoffPolicy::default()));
    rig.run_for(60);
    let counts = rig.counts("fails");
    assert_eq!(counts["failed"], 6, "{counts}");
    assert!(
        counts["skipped_backoff"].as_u64().unwrap() >= 54,
        "{counts}"
    );
    rig.stop();
}

#[test]
fn a_refused_lease_is_a_skip_and_does_not_back_off_the_timer() {
    let rig = one_second_rig(Behavior::Refused, Some(FailureBackoffPolicy::default()));
    rig.run_for(60);
    let counts = rig.counts("fails");
    assert!(counts["failed"].as_u64().unwrap() >= 60, "{counts}");
    assert_eq!(counts["skipped_backoff"], 0, "{counts}");
    rig.stop();
}

/// A pipeline timed by `schedule` alone, in UTC.
fn scheduled(id: &str, schedule: &str) -> HostedPipeline {
    HostedPipeline::new(id.into(), "default".into(), Duration::ZERO)
        .with_calendar(Calendar::parse(Some(schedule), None).unwrap())
}

/// Wait until `pipeline` of `host` has succeeded `runs` times and nothing goes.
fn wait_for_successes(host: &Host, pipeline: &str, runs: u64) {
    let started = Instant::now();
    while host.counts()[pipeline]["succeeded"] != runs || host.active() > 0 {
        assert!(started.elapsed() < SETTLE_TIMEOUT, "the held run never ran");
        thread::sleep(Duration::from_millis(1));
    }
}

/// A host of one slot over `pipeline` and a `blocker` that holds it, with no loop started.
fn blocked(pipeline: HostedPipeline) -> (Arc<Host>, Arc<FakeRunner>, Ticket) {
    let clock = VirtualClock::new();
    let stopping = Arc::new(AtomicBool::new(false));
    let quick = Behavior::Succeed(Duration::ZERO);
    let runner = FakeRunner::new(
        &clock,
        &stopping,
        BTreeMap::from([(pipeline.id.clone(), quick), ("blocker".to_owned(), quick)]),
    );
    let host = host(
        vec![
            pipeline,
            HostedPipeline::new("blocker".into(), "default".into(), SECOND),
        ],
        &[],
        1,
        &runner,
        &clock,
        &stopping,
    );
    let ticket = host.try_start(host.pipeline("blocker").unwrap()).unwrap();
    (host, runner, ticket)
}

#[test]
fn a_weekday_entry_runs_over_a_weekend() {
    // The rig starts on Friday 2027-01-15 at 08:00.
    let rig = started_rig(
        vec![scheduled("orders", "0 9 * * 1-5")],
        BTreeMap::from([("orders".to_owned(), Behavior::Succeed(Duration::ZERO))]),
        &[],
        4,
    );
    // Past the jitter, which is under 5 s.
    rig.clock.advance(Duration::from_secs(3_605));
    rig.settle();
    assert_eq!(rig.counts("orders")["started"], 1);
    rig.clock.advance(Duration::from_secs(86_400));
    rig.settle();
    assert_eq!(rig.counts("orders")["started"], 1, "nothing on Saturday");
    rig.clock.advance(Duration::from_secs(2 * 86_400));
    rig.settle();
    assert_eq!(
        rig.runner.keys("orders"),
        [
            "interval:2027-01-15T09:00:00Z",
            "interval:2027-01-18T09:00:00Z"
        ]
    );
    assert_eq!(rig.counts("orders")["next_run_at"], "2027-01-19T09:00:00Z");
    rig.stop();
}

#[test]
fn a_held_tick_starts_when_the_slot_frees_and_keeps_its_key() {
    let (host, runner, blocker) = blocked(scheduled("orders", "* * * * *"));
    let orders = Arc::clone(host.pipeline("orders").unwrap());
    let tick = Duration::from_secs(START);
    let event = host.fire(&orders, tick).unwrap();
    assert_eq!(event["message"], "clyote_serve_tick_held");
    assert_eq!(event["severity"], "INFO");
    assert_eq!(event["reason"], "skipped_busy");
    let counts = host.counts()["orders"].clone();
    assert_eq!(counts["held"], 1, "{counts}");
    assert_eq!(counts["skipped_busy"], 0, "{counts}");
    host.run(blocker, "blocker-1");
    wait_for_successes(&host, "orders", 1);
    assert_eq!(runner.keys("orders"), [interval_key(tick)]);

    // The same while the pipeline's previous run goes.
    let going = host.try_start(&orders).unwrap();
    let event = host.fire(&orders, tick + Duration::from_secs(60)).unwrap();
    assert_eq!(event["reason"], "skipped_running");
    assert_eq!(host.counts()["orders"]["skipped_running"], 0);
    host.run(going, "request-1");
    wait_for_successes(&host, "orders", 3);
    assert_eq!(
        runner.keys("orders"),
        [
            interval_key(tick),
            "request-1".to_owned(),
            interval_key(tick + Duration::from_secs(60))
        ]
    );
}

#[test]
fn a_held_tick_is_replaced_by_the_next_one() {
    let (host, runner, blocker) = blocked(scheduled("orders", "* * * * *"));
    let orders = Arc::clone(host.pipeline("orders").unwrap());
    let first = Duration::from_secs(START);
    let second = first + Duration::from_secs(60);
    host.fire(&orders, first).unwrap();
    let event = host.fire(&orders, second).unwrap();
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["replaced"], interval_key(first));
    host.run(blocker, "blocker-1");
    wait_for_successes(&host, "orders", 1);
    assert_eq!(runner.keys("orders"), [interval_key(second)]);
    assert_eq!(host.counts()["orders"]["held"], 2);
}

#[test]
fn a_held_tick_waits_out_the_failures_of_its_pipeline() {
    let clock = VirtualClock::new();
    let stopping = Arc::new(AtomicBool::new(false));
    let runner = FakeRunner::new(
        &clock,
        &stopping,
        BTreeMap::from([("orders".to_owned(), Behavior::Fail)]),
    );
    let host = host(
        vec![
            scheduled("orders", "* * * * *")
                .with_failure_backoff(Some(FailureBackoffPolicy::default())),
        ],
        &[],
        4,
        &runner,
        &clock,
        &stopping,
    );
    let orders = Arc::clone(host.pipeline("orders").unwrap());
    let going = host.try_start(&orders).unwrap();
    let event = host.fire(&orders, Duration::from_secs(START)).unwrap();
    assert_eq!(event["message"], "clyote_serve_tick_held");
    host.run(going, "request-1");
    let counts = host.counts()["orders"].clone();
    assert_eq!(host.active(), 0);
    assert_eq!(runner.keys("orders"), ["request-1"], "{counts}");
    assert_eq!(counts["skipped_backoff"], 1, "{counts}");
}

#[test]
fn a_stored_failure_does_not_make_the_next_tick_wait() {
    let policy = Some(FailureBackoffPolicy::default());
    let rig = one_second_rig(Behavior::StoredFailure, policy);
    rig.run_for(10);
    let counts = rig.counts("fails");
    assert_eq!(counts["skipped_backoff"], 0, "{counts}");
    assert!(counts["failed"].as_u64().unwrap() >= 10, "{counts}");
    rig.stop();
}

#[test]
fn an_interval_entry_still_skips() {
    let (host, runner, blocker) = blocked(HostedPipeline::new(
        "orders".into(),
        "default".into(),
        Duration::from_secs(60),
    ));
    let orders = Arc::clone(host.pipeline("orders").unwrap());
    let event = host.fire(&orders, Duration::from_secs(START)).unwrap();
    assert_eq!(event["message"], "clyote_serve_interval_skipped");
    assert_eq!(event["reason"], "skipped_busy");
    host.run(blocker, "blocker-1");
    assert_eq!(host.active(), 0);
    assert!(runner.keys("orders").is_empty());
    assert_eq!(host.counts()["orders"]["held"], 0);
}

#[test]
fn catch_up_runs_a_young_enough_missed_occurrence_once_at_start() {
    // The process starts at 08:00; the schedule last fired at 07:00.
    let daily = |id: &str, window: Option<u64>| {
        scheduled(id, "0 7 * * *").with_catch_up(window.map(Duration::from_secs))
    };
    let quick = Behavior::Succeed(Duration::ZERO);
    let rig = started_rig(
        vec![
            daily("young", Some(3_600)),
            daily("old", Some(3_599)),
            daily("without", None),
        ],
        ["young", "old", "without"]
            .into_iter()
            .map(|id| (id.to_owned(), quick))
            .collect(),
        &[],
        4,
    );
    rig.run_for(10);
    assert_eq!(rig.runner.keys("young"), ["interval:2027-01-15T07:00:00Z"]);
    assert!(rig.runner.keys("old").is_empty());
    assert!(rig.runner.keys("without").is_empty());
    rig.stop();
}

#[test]
fn a_clock_that_jumps_a_week_forward_starts_one_run() {
    let quick = Behavior::Succeed(Duration::ZERO);
    let rig = started_rig(
        vec![
            scheduled("caught-up", "0 9 * * *").with_catch_up(Some(Duration::from_secs(60))),
            scheduled("as-before", "0 9 * * *"),
        ],
        ["caught-up", "as-before"]
            .into_iter()
            .map(|id| (id.to_owned(), quick))
            .collect(),
        &[],
        4,
    );
    // To the next Friday at 09:00:10.
    rig.clock.advance(Duration::from_secs(7 * 86_400 + 3_610));
    rig.settle();
    // Only the latest occurrence counts with `catch_up_seconds`; without it the run the loop
    // waited for starts, as before. Either way it is one, and the loop goes on from now.
    assert_eq!(
        rig.runner.keys("caught-up"),
        ["interval:2027-01-22T09:00:00Z"]
    );
    assert_eq!(
        rig.runner.keys("as-before"),
        ["interval:2027-01-15T09:00:00Z"]
    );
    for id in ["caught-up", "as-before"] {
        assert_eq!(rig.counts(id)["next_run_at"], "2027-01-23T09:00:00Z");
    }
    rig.stop();
}

#[test]
fn a_loop_that_wakes_just_before_a_run_is_due_still_runs_it() {
    let quick = Behavior::Succeed(Duration::ZERO);
    let ids = ["caught-up", "as-before"];
    let rig = started_rig(
        vec![
            scheduled("caught-up", "*/5 * * * *").with_catch_up(Some(Duration::from_secs(60))),
            scheduled("as-before", "*/5 * * * *"),
        ],
        ids.into_iter().map(|id| (id.to_owned(), quick)).collect(),
        &[],
        4,
    );
    for id in ids {
        assert!(
            pipeline_jitter(id, 300) > Duration::from_millis(100),
            "{id}"
        );
    }
    // From 08:00:00 to 08:10:00: the run of 08:10 starts a moment later, after its jitter.
    rig.clock.advance(Duration::from_secs(600));
    rig.settle();
    rig.run_for(10);
    assert_eq!(
        rig.runner.keys("caught-up"),
        ["interval:2027-01-15T08:10:00Z"]
    );
    assert_eq!(
        rig.runner.keys("as-before"),
        [
            "interval:2027-01-15T08:00:00Z",
            "interval:2027-01-15T08:10:00Z"
        ]
    );
    rig.stop();
}
