//! A sample of a stream read in date windows goes on past the empty ones, and says which dates it
//! read.
use super::*;

fn windows(end: &str) -> ExecutionPlan {
    let (mut source, pipeline) = documents();
    source["streams"][0]["cursor_sync"] = json!({
        "type":"DatetimeCursor", "cursor_field":"date", "datetime_format":"%Y-%m-%d",
        "start_datetime":"2010-01-01", "end_datetime":end,
        "step":"P1D", "cursor_granularity":"P1D"
    });
    compile(&source, &pipeline).unwrap()
}

fn empty() -> (u16, Value) {
    (200, json!({"items":[]}))
}

fn row() -> (u16, Value) {
    (200, json!({"items":[{"id":1,"date":"2010-01-03"}]}))
}

fn dates(report: &ExecutionReport) -> (&str, &str) {
    let read = &report.dates_read[&0];
    (&read.from, &read.to)
}

#[test]
fn a_sample_goes_on_past_empty_date_windows_to_its_first_records() {
    let plan = windows("2010-01-04");
    let mut http = Http::new(vec![empty(), empty(), row(), row()]);
    let (result, _) = run(
        &plan,
        &mut http,
        Mode::Sample { pages: 1 },
        &Limits::default(),
    );
    let report = result.unwrap().report;
    assert_eq!((report.requests, report.records), (3, 1));
    assert_eq!(dates(&report), ("2010-01-01", "2010-01-03"));
    assert!(report.incomplete_sampling);
    assert!(report.windows_remaining, "the fourth day was not read");
}

#[test]
fn a_sample_that_read_every_window_leaves_none() {
    let plan = windows("2010-01-04");
    let mut http = Http::new(vec![empty(), empty(), empty(), empty()]);
    let (result, _) = run(
        &plan,
        &mut http,
        Mode::Sample { pages: 1 },
        &Limits::default(),
    );
    let report = result.unwrap().report;
    assert_eq!((report.requests, report.records), (4, 0));
    assert_eq!(dates(&report), ("2010-01-01", "2010-01-04"));
    assert!(!report.incomplete_sampling);
    assert!(!report.windows_remaining);
}

#[test]
fn the_empty_windows_a_sample_reads_are_bounded() {
    let plan = windows("2010-03-01");
    let mut http = Http::new(vec![empty(); 60]);
    let (result, _) = run(
        &plan,
        &mut http,
        Mode::Sample { pages: 1 },
        &Limits::default(),
    );
    let report = result.unwrap().report;
    // 24 empty windows, then the one page of the sample.
    assert_eq!(report.requests, 25);
    assert_eq!(dates(&report), ("2010-01-01", "2010-01-25"));
    assert!(report.windows_remaining);
}

/// A clock the source moves: each answer takes its time.
struct Taken(Rc<Cell<u64>>);
impl Clock for Taken {
    fn now(&self) -> DateTime<Utc> {
        parse_datetime("2026-09-27T00:00:00Z").unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.get())
    }
    fn sleep(&mut self, _: Duration) {}
}

struct SlowHttp {
    inner: Http,
    clock: Rc<Cell<u64>>,
    seconds: u64,
}
impl HttpPort for SlowHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        max: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        self.clock.set(self.clock.get() + self.seconds);
        self.inner.send(request, max, timeout)
    }
}

#[test]
fn a_sample_leaves_the_empty_windows_before_it_runs_out_of_time() {
    let plan = windows("2010-01-10");
    let clock = Rc::new(Cell::new(0));
    let mut http = SlowHttp {
        inner: Http::new(vec![empty(); 12]),
        clock: Rc::clone(&clock),
        seconds: 25,
    };
    let report = plan
        .execute(
            &mut http,
            &mut Secrets::default(),
            &mut Taken(clock),
            &mut Sink::default(),
            &Limits::default(),
            Mode::Sample { pages: 1 },
            &BTreeMap::new(),
        )
        .expect("the sample shows what it has")
        .report;
    // 60 seconds: after the second answer more than half are gone.
    assert_eq!(report.requests, 2);
    assert_eq!(dates(&report), ("2010-01-01", "2010-01-02"));
    assert!(report.windows_remaining);
}

fn sample_through(plan: &ExecutionPlan, http: &mut impl HttpPort) -> ExecutionReport {
    plan.execute(
        http,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Sink::default(),
        &Limits::default(),
        Mode::Sample { pages: 1 },
        &BTreeMap::new(),
    )
    .unwrap()
    .report
}

/// 0.1.1 ended a sample at its first window, empty or not. Its recording holds that window
/// alone, and the replay ends there too.
#[test]
fn a_recording_of_an_empty_first_window_replays_as_it_was_recorded() {
    use crate::recording::{Body, Exchange, Replayer, RequestFile, ResponseFile};
    let plan = windows("2010-01-04");
    let mut live = Http::new(vec![empty(), empty(), row(), row()]);
    sample_through(&plan, &mut live);
    let first = &live.requests[0];
    let mut replay = Replayer::new(vec![Exchange {
        request: RequestFile {
            method: first.method.as_str().to_owned(),
            url: first.url.clone(),
            headers: BTreeMap::new(),
            body: None,
        },
        response: ResponseFile {
            status: 200,
            headers: BTreeMap::new(),
            body: Body {
                encoding: "utf8".to_owned(),
                data: r#"{"items":[]}"#.to_owned(),
            },
        },
    }])
    .unwrap();
    let report = sample_through(&plan, &mut replay);
    assert_eq!((report.requests, report.records), (1, 0));
    assert!(report.windows_remaining);
    replay.finish().unwrap();
}

#[test]
fn a_recording_says_how_many_empty_windows_it_passed_and_its_replay_passes_as_many() {
    use crate::recording::{Recorder, Replayer, from_files};
    let record = |replies| {
        let plan = windows("2010-01-04");
        let mut recorder = Recorder::new(Http::new(replies));
        sample_through(&plan, &mut recorder);
        let files = recorder
            .finish(&["SECRET-canary".to_owned()], "sample", 1, &[])
            .unwrap();
        from_files(|name| {
            files
                .iter()
                .find(|(file, _)| file == name)
                .map(|(_, bytes)| bytes.clone())
                .ok_or_else(|| format!("{name} is missing"))
        })
        .unwrap()
    };

    // Nothing passed: the index says nothing, as 0.1.1 wrote it.
    let (index, _) = record(vec![row()]);
    assert!(index.passed_windows.is_empty());
    assert!(
        !serde_json::to_string(&index)
            .unwrap()
            .contains("passed_windows")
    );

    let (index, exchanges) = record(vec![empty(), empty(), row()]);
    assert_eq!(index.passed_windows.values().sum::<usize>(), 2);
    let mut replay = Replayer::new(exchanges)
        .unwrap()
        .passing_windows(index.passed_windows);
    let report = sample_through(&windows("2010-01-04"), &mut replay);
    assert_eq!((report.requests, report.records), (3, 1));
    replay.finish().unwrap();
}
