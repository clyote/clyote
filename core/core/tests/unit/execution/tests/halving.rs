//! A window that takes a quarter of a limit is read again in shorter ones, from the last commit:
//! every row once, down to one day, only with a sink that can drop what it has not committed, and
//! the step doubles back where windows use little.
use super::safe_points::{Committing, dated, limits, plan_of};
use super::*;

/// Lists the records dated inside the window a request names, newest first, two a page. Day `n`
/// of September holds `records[n - 1]` of them.
struct Daily {
    records: Vec<u64>,
    /// The first and last day of every window asked for, in order.
    asked: Vec<(u64, u64)>,
}

impl HttpPort for Daily {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let parameter = |name: &str| {
            request
                .url
                .split(['?', '&'])
                .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
                .and_then(|value| value.rsplit('-').next())
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or(ExecutionError::Http)
        };
        let (start, end, page) = (parameter("start")?, parameter("end")?, parameter("page")?);
        self.asked.push((start, end));
        let items: Vec<Value> = (start..=end)
            .rev()
            .flat_map(|day| {
                let count = self
                    .records
                    .get(usize::try_from(day - 1).unwrap_or_default())
                    .copied()
                    .unwrap_or_default();
                (0..count)
                    .map(move |n| json!({"id":day * 100 + n,"date":format!("2026-09-{day:02}")}))
            })
            .skip(usize::try_from((page - 1) * 2).unwrap_or_default())
            .take(2)
            .collect();
        Ok(page_of(&items))
    }
}

fn page_of(items: &[Value]) -> HttpResponse {
    HttpResponse {
        status: 200,
        headers: BTreeMap::new(),
        body: json!({ "items": items }).to_string().into_bytes(),
    }
}

/// A newest-first stream whose requests send both ends of windows of `step` from `start`.
fn windowed(format: &str, granularity: &str, step: &str, start: &str, page: u64) -> ExecutionPlan {
    let mut cursor = dated();
    cursor.as_object_mut().unwrap().remove("oldest_first");
    cursor["datetime_format"] = json!(format);
    cursor["cursor_granularity"] = json!(granularity);
    cursor["step"] = json!(step);
    cursor["start_datetime"] = json!(start);
    cursor["end_time_option"] =
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
    plan_of(cursor, page, |_| {})
}

fn daily(step: &str, end: u32) -> ExecutionPlan {
    let mut cursor = dated();
    cursor.as_object_mut().unwrap().remove("oldest_first");
    cursor["step"] = json!(step);
    cursor["cursor_granularity"] = json!("P1D");
    cursor["end_datetime"] = json!(format!("2026-09-{end:02}"));
    cursor["end_time_option"] =
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
    plan_of(cursor, 2, |_| {})
}

fn extract(
    plan: &ExecutionPlan,
    source: &mut dyn HttpPort,
    sink: &mut Committing,
    limits: &Limits,
    states: BTreeMap<usize, Value>,
) -> ExecutionOutcome {
    plan.execute_with_cursor_state(
        source,
        &mut Secrets::default(),
        &mut Time::default(),
        sink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
        states,
        true,
        None,
        None,
    )
    .unwrap()
}

/// Windows of `step` from 1 September to day `end`, read with `pages` pages at most.
fn read(
    step: &str,
    end: u32,
    records: Vec<u64>,
    pages: usize,
    keeps_rows: bool,
) -> (ExecutionOutcome, Committing, Vec<(u64, u64)>) {
    let mut source = Daily {
        records,
        asked: Vec::new(),
    };
    let mut sink = Committing {
        keeps_rows,
        ..Committing::default()
    };
    let outcome = extract(
        &daily(step, end),
        &mut source,
        &mut sink,
        &Limits { pages, ..limits() },
        BTreeMap::new(),
    );
    (outcome, sink, source.asked)
}

/// Each window of `asked`, as often as it was asked for.
fn times(asked: &[((u64, u64), usize)]) -> Vec<(u64, u64)> {
    asked
        .iter()
        .flat_map(|(window, times)| std::iter::repeat_n(*window, *times))
        .collect()
}

fn once_each(ids: &[u64]) -> bool {
    ids.iter().collect::<BTreeSet<_>>().len() == ids.len()
}

#[test]
fn a_window_too_large_for_the_run_is_halved_and_finishes() {
    // Sixteen records are nine pages: the sixth of 24 is a quarter. Twelve records were read by
    // then, over eleven days, so the step is five days.
    let (outcome, sink, asked) = read("P16D", 16, vec![1; 16], 24, false);
    assert_eq!(
        asked,
        times(&[
            ((1, 16), 6),
            ((1, 5), 3),
            ((6, 10), 3),
            ((11, 15), 3),
            ((16, 16), 1),
        ])
    );
    assert_eq!(sink.ids.len(), 16);
    assert!(once_each(&sink.ids), "{:?}", sink.ids);
    assert_eq!(outcome.report.records, 16);
    assert!(!outcome.report.windows_remaining);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-16"));
}

#[test]
fn rows_read_before_a_window_is_halved_arrive_once() {
    // One record in the first window, which is committed, and sixteen in the second.
    let mut records = vec![0; 24];
    records[0] = 1;
    records[8..16].fill(2);
    let (outcome, sink, asked) = read("P8D", 24, records, 32, false);
    // The last window used little, so the one after it is twice as long again.
    assert_eq!(
        asked,
        times(&[
            ((1, 8), 1),
            ((9, 16), 8),
            ((9, 11), 4),
            ((12, 14), 4),
            ((15, 17), 3),
            ((18, 20), 1),
            ((21, 24), 1),
        ])
    );
    assert_eq!(sink.ids.len(), 17);
    assert!(once_each(&sink.ids), "{:?}", sink.ids);
    assert_eq!(outcome.report.records, 17);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-24"));
}

#[test]
fn shorter_windows_of_dates_share_no_day() {
    // The dates a request says are days, the granularity of the manifest a second.
    let mut cursor = dated();
    cursor.as_object_mut().unwrap().remove("oldest_first");
    cursor["step"] = json!("P8D");
    cursor["cursor_granularity"] = json!("PT1S");
    cursor["end_datetime"] = json!("2026-09-24");
    cursor["end_time_option"] =
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
    let mut records = vec![0; 24];
    records[0] = 1;
    records[7] = 1;
    records[8..16].fill(2);
    let mut source = Daily {
        records,
        asked: Vec::new(),
    };
    let mut sink = Committing::default();
    extract(
        &plan_of(cursor, 2, |_| {}),
        &mut source,
        &mut sink,
        &Limits {
            pages: 32,
            ..limits()
        },
        BTreeMap::new(),
    );
    let mut windows = source.asked;
    windows.dedup();
    // Each shorter window starts the day after the one before it ends.
    assert!(
        windows[2..].windows(2).all(|two| two[1].0 == two[0].1 + 1),
        "{windows:?}"
    );
    assert_eq!(windows[2].0, 9, "{windows:?}");
    assert!(once_each(&sink.ids), "{:?}", sink.ids);
}

#[test]
fn a_shortened_step_grows_back_and_never_passes_the_manifest() {
    // Forty records, all in the first eight days.
    let (_, sink, asked) = read("P8D", 26, vec![5; 8], 64, false);
    assert_eq!(
        asked,
        times(&[
            ((1, 8), 16),
            ((1, 3), 8),
            ((4, 6), 8),
            ((7, 9), 6),
            ((10, 12), 1),
            ((13, 18), 1),
            ((19, 26), 1),
        ])
    );
    assert_eq!(sink.ids.len(), 40);
    assert!(once_each(&sink.ids), "{:?}", sink.ids);
}

#[test]
fn no_cut_ends_the_stream_behind_the_committed_cursor() {
    // Ten windows' worth of days are read again (`lookback_window`), and the run has room for
    // two windows: a shorter one would end before the committed day.
    let mut cursor = dated();
    cursor.as_object_mut().unwrap().remove("oldest_first");
    cursor["step"] = json!("P10D");
    cursor["cursor_granularity"] = json!("P1D");
    cursor["lookback_window"] = json!("P8D");
    cursor["end_time_option"] =
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
    let mut records = vec![0; 27];
    records[11..21].fill(2);
    let mut source = Daily {
        records,
        asked: Vec::new(),
    };
    let outcome = extract(
        &plan_of(cursor, 2, |_| {}),
        &mut source,
        &mut Committing::default(),
        &Limits {
            pages: 24,
            partitions: 2,
            ..limits()
        },
        BTreeMap::from([(0, json!("2026-09-20"))]),
    );
    assert_eq!(source.asked, times(&[((12, 21), 11), ((22, 27), 1)]));
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-27"));
}

#[test]
fn a_window_of_one_day_is_not_halved() {
    let (outcome, sink, asked) = read("P2D", 2, vec![16, 0], 20, false);
    assert_eq!(asked, times(&[((1, 2), 5), ((1, 1), 9), ((2, 2), 1)]));
    assert_eq!(sink.ids.len(), 16);
    assert!(once_each(&sink.ids), "{:?}", sink.ids);
    assert_eq!(outcome.report.records, 16);
}

#[test]
fn a_window_is_read_whole_when_the_sink_cannot_drop_its_rows() {
    let (outcome, sink, asked) = read("P16D", 16, vec![1; 16], 24, true);
    assert_eq!(asked, times(&[((1, 16), 9)]));
    assert_eq!(sink.ids.len(), 16);
    assert_eq!(outcome.report.records, 16);
}

#[test]
fn empty_windows_are_not_read_again_after_a_limit() {
    // Twelve empty windows of two days, then rows; five pages a run.
    let mut plan = daily("P2D", 26);
    plan.set_commit_pace(&json!({}));
    plan.set_interval_policy(&json!({"limits":{"soft_stop":1}}));
    let mut records = vec![0; 26];
    records[24..].fill(2);
    let limits = Limits {
        pages: 5,
        ..limits()
    };
    let mut states: BTreeMap<usize, Value> = BTreeMap::new();
    let mut cursors = Vec::new();
    let mut written = Vec::new();
    loop {
        let mut source = Daily {
            records: records.clone(),
            asked: Vec::new(),
        };
        let mut sink = Committing::default();
        let outcome = extract(&plan, &mut source, &mut sink, &limits, states);
        written.extend(sink.ids);
        states = outcome.next_cursor_states;
        cursors.push(states[&0].clone());
        if !outcome.report.windows_remaining {
            break;
        }
        assert!(cursors.len() < 6, "{cursors:?}");
    }
    assert_eq!(
        cursors,
        [
            json!("2026-09-10"),
            json!("2026-09-19"),
            json!("2026-09-24"),
            json!("2026-09-26"),
        ]
    );
    assert_eq!(written, [2500, 2501, 2600, 2601]);
}

/// Records at the given instants, newest first, a hundred a page.
struct Instants(Vec<DateTime<Utc>>);

impl HttpPort for Instants {
    fn send(&mut self, request: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        let url = safe_url(&request.url)?;
        let parameter = |name: &str| {
            url.query_pairs()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.into_owned())
                .ok_or(ExecutionError::Http)
        };
        let start = parse_datetime(&parameter("start")?)?;
        let end = parse_datetime(&parameter("end")?)?;
        let page: usize = parameter("page")?
            .parse()
            .map_err(|_| ExecutionError::Http)?;
        let from = self.0.partition_point(|at| *at < start);
        let to = self.0.partition_point(|at| *at <= end);
        let items: Vec<Value> = (from..to)
            .rev()
            .skip((page - 1) * 100)
            .take(100)
            .map(|position| {
                json!({
                    "id": position + 1,
                    "date": self.0[position].format("%Y-%m-%dT%H:%M:%SZ").to_string(),
                })
            })
            .collect();
        Ok(page_of(&items))
    }
}

#[test]
fn a_month_of_records_behind_a_two_year_step_loads_over_a_few_runs() {
    // 10,000 records in the last 30 days, and 100 pages of 100 a run.
    let month = parse_datetime("2026-08-28T00:00:00Z").unwrap();
    let mut source = Instants(
        (0..10_000_i64)
            .map(|n| month + chrono::Duration::seconds(2_591_940 * n / 10_000 + 30))
            .collect(),
    );
    let mut plan = windowed(
        "%Y-%m-%dT%H:%M:%SZ",
        "PT1S",
        "P2Y",
        "2024-09-28T00:00:00Z",
        100,
    );
    plan.set_commit_pace(&json!({}));
    let mut states: BTreeMap<usize, Value> = BTreeMap::new();
    let mut written = Vec::new();
    let mut runs = 0;
    loop {
        let mut sink = Committing::default();
        let outcome = extract(&plan, &mut source, &mut sink, &limits(), states);
        written.extend(sink.ids);
        states = outcome.next_cursor_states;
        runs += 1;
        if !outcome.report.windows_remaining {
            break;
        }
        assert!(runs < 6, "no end: {states:?}");
    }
    written.sort_unstable();
    assert_eq!(written, (1..=10_000).collect::<Vec<u64>>());
}

/// `Daily`, with a field no column holds on the record of 16 September.
struct Undeclared(Daily);

impl HttpPort for Undeclared {
    fn send(
        &mut self,
        request: &HttpRequest,
        attempt: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        let mut response = self.0.send(request, attempt, timeout)?;
        let mut body: Value =
            serde_json::from_slice(&response.body).map_err(|_| ExecutionError::Response)?;
        for item in body["items"].as_array_mut().into_iter().flatten() {
            if item["date"] == "2026-09-16" {
                item["region"] = json!("north");
            }
        }
        response.body = body.to_string().into_bytes();
        Ok(response)
    }
}

#[test]
fn rows_read_again_take_the_positions_of_the_ones_left_out() {
    use crate::schema_drift::{DriftPolicies, DriftPolicy, UndeclaredPolicy};
    // As `a_window_too_large_for_the_run_is_halved_and_finishes`, and the refusal of the field
    // names the position of its record.
    let mut plan = daily("P16D", 16);
    plan.mapper = Some(
        crate::mapping::Mapper::compile(
            &json!({"type":"object","properties":{
                "id":{"type":"integer"},"date":{"type":"string"}}}),
            "avro",
        )
        .unwrap(),
    );
    plan.set_schema_drift(DriftPolicies {
        pipeline: DriftPolicy {
            undeclared: UndeclaredPolicy::Refuse,
            ..DriftPolicy::default()
        },
        ..DriftPolicies::default()
    });
    let mut source = Undeclared(Daily {
        records: vec![1; 16],
        asked: Vec::new(),
    });
    let result = plan.execute_with_cursor_state(
        &mut source,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut Committing::default(),
        &Limits {
            pages: 24,
            ..limits()
        },
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    // The rows of the fifteen other days are before it, not the twelve left out too.
    let error = result.err().expect("the field is refused");
    assert!(
        matches!(&error, ExecutionError::Mapping(mapping) if mapping.record_index() == 15),
        "{error:?}"
    );
}

/// `Daily`, whose answers are over the response limit after the first `.1` requests.
struct TooLarge(Daily, usize);

impl HttpPort for TooLarge {
    fn send(
        &mut self,
        request: &HttpRequest,
        attempt: usize,
        timeout: Duration,
    ) -> Result<HttpResponse> {
        if self.0.asked.len() >= self.1 {
            return Err(ExecutionError::HttpResponseBudget { status: 200 });
        }
        self.0.send(request, attempt, timeout)
    }
}

#[test]
fn a_response_no_run_can_hold_fails_after_a_commit() {
    // Each window of two days is a page of its two records and an empty one.
    let mut source = TooLarge(
        Daily {
            records: vec![1; 6],
            asked: Vec::new(),
        },
        2,
    );
    let mut sink = Committing::default();
    let result = daily("P2D", 6).execute_with_cursor_state(
        &mut source,
        &mut Secrets::default(),
        &mut Time::default(),
        &mut sink,
        &limits(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        None,
        None,
    );
    assert_eq!(sink.commits.len(), 1);
    let error = result.err().expect("no run could read it");
    assert_eq!(error.primary_error(), &ExecutionError::Budget);
}
