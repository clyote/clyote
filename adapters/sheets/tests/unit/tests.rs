use super::*;
use chrono::{DateTime, TimeZone, Utc};
use clyote_core::execution::{HttpResponse, RecordSink};
use clyote_gcp_auth::GoogleAccessToken;
use std::collections::VecDeque;

const SHEET_ID: &str = "1AbCdEfGhIjKlMnOpQrStUvWxYz0123456789";

struct FakeHttp {
    responses: VecDeque<HttpResponse>,
    /// The URL and the authorization header of each request, in order.
    requests: Vec<(String, String)>,
}
impl HttpPort for FakeHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests.push((
            request.url.clone(),
            request
                .headers
                .get("authorization")
                .cloned()
                .unwrap_or_default(),
        ));
        self.responses.pop_front().ok_or(ExecutionError::Http)
    }
}

struct FakeClock {
    slept: Vec<Duration>,
}
impl Clock for FakeClock {
    fn now(&self) -> DateTime<Utc> {
        Utc.timestamp_opt(0, 0).unwrap()
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, duration: Duration) {
        self.slept.push(duration);
    }
}

#[derive(Default)]
struct FakeSink {
    pages: Vec<Vec<Value>>,
}
impl RecordSink for FakeSink {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
        self.pages.push(records.to_vec());
        Ok(())
    }
}

struct FakeToken;
impl GoogleTokenPort for FakeToken {
    fn access_token(&mut self, _: Duration) -> Result<GoogleAccessToken, GoogleAuthError> {
        GoogleAccessToken::from_value("token-abc")
    }
}

struct Run {
    result: Result<ExecutionOutcome, ExecutionError>,
    requests: Vec<(String, String)>,
    slept: Vec<Duration>,
    pages: Vec<Vec<Value>>,
}

fn ok(body: Value) -> HttpResponse {
    HttpResponse {
        status: 200,
        headers: BTreeMap::new(),
        body: serde_json::to_vec(&body).unwrap(),
    }
}

/// The answer that says how many rows the grid of one tab has.
fn grid(tab: &str, rows: u64) -> HttpResponse {
    ok(json!({"sheets": [{"properties": {"title": tab, "gridProperties": {"rowCount": rows}}}]}))
}

fn status(code: u16) -> HttpResponse {
    HttpResponse {
        status: code,
        headers: BTreeMap::new(),
        body: Vec::new(),
    }
}

fn compiled(tab: &str, columns: &[&str], batch: u64) -> Value {
    let document = json!({"kind": "sheets", "sheets": [{"name": tab, "columns": columns}]});
    let pipeline = json!({
        "config": {"spreadsheet": SHEET_ID, "batch_size": batch},
        "streams": [{"name": tab, "sync_mode": "full_refresh"}],
    });
    GoogleSheetsSource
        .compile_source_document(&document, &pipeline)
        .unwrap()
        .adapter_plan
}

fn drive(plan: &Value, responses: Vec<HttpResponse>) -> Run {
    let mut http = FakeHttp {
        responses: responses.into(),
        requests: Vec::new(),
    };
    let mut clock = FakeClock { slept: Vec::new() };
    let mut sink = FakeSink::default();
    let result = {
        let mut reader = Reader {
            http: &mut http,
            clock: &mut clock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease: None,
            cancellation: None,
            deadline: Duration::from_secs(3600),
            token: FakeToken,
        };
        read_selected(&mut reader, plan, &[0], None)
    };
    Run {
        result,
        requests: http.requests,
        slept: clock.slept,
        pages: sink.pages,
    }
}

#[test]
fn compiles_a_declared_tab_with_the_pipeline_selection() {
    let document = json!({
        "api_version": "clyote/v1",
        "kind": "sheets",
        "sheets": [{"name": "Orders", "columns": ["id", "name"]}],
    });
    let pipeline = json!({
        "config": {"spreadsheet": format!("https://docs.google.com/spreadsheets/d/{SHEET_ID}/edit#gid=0")},
        "streams": [{"name": "Orders", "sync_mode": "full_refresh"}],
    });
    let plan = GoogleSheetsSource
        .compile_source_document(&document, &pipeline)
        .unwrap();
    assert_eq!(plan.streams[0].name, "Orders");
    assert_eq!(
        plan.streams[0].supported_sync_modes,
        vec![SyncMode::FullRefresh]
    );
    assert_eq!(plan.selected_streams[0].source_index, 0);
    assert_eq!(plan.adapter_plan["spreadsheet_id"], SHEET_ID);
    assert_eq!(plan.adapter_plan["batch_rows"], DEFAULT_BATCH_ROWS);
}

#[test]
fn refuses_incremental_unknown_fields_and_malformed_ids() {
    let good_document =
        json!({"kind": "sheets", "sheets": [{"name": "Orders", "columns": ["id"]}]});
    let good_pipeline = json!({
        "config": {"spreadsheet": SHEET_ID},
        "streams": [{"name": "Orders", "sync_mode": "full_refresh"}],
    });
    let cases = [
        (
            good_document.clone(),
            json!({
                "config": {"spreadsheet": SHEET_ID},
                "streams": [{"name": "Orders", "sync_mode": "incremental"}],
            }),
        ),
        (
            good_document.clone(),
            json!({
                "config": {"spreadsheet": "not a sheet id!"},
                "streams": [{"name": "Orders", "sync_mode": "full_refresh"}],
            }),
        ),
        (
            json!({"kind": "sheets", "sheets": [{"name": "Orders", "columns": ["id"], "range": "A:B"}]}),
            good_pipeline.clone(),
        ),
        (
            json!({"kind": "sheets", "sheets": [
                {"name": "Orders", "columns": ["id"]},
                {"name": "Orders", "columns": ["id"]},
            ]}),
            good_pipeline.clone(),
        ),
        (
            json!({"sheets": [{"name": "Orders", "columns": ["id"]}]}),
            good_pipeline.clone(),
        ),
        (
            json!({"api_version": "v0", "kind": "sheets", "sheets": [{"name": "Orders", "columns": ["id"]}]}),
            good_pipeline.clone(),
        ),
        (
            good_document.clone(),
            json!({
                "config": {"spreadsheet": SHEET_ID},
                "streams": [{"name": "Unknown", "sync_mode": "full_refresh"}],
            }),
        ),
    ];
    for (document, pipeline) in cases {
        assert!(
            GoogleSheetsSource
                .compile_source_document(&document, &pipeline)
                .is_err(),
            "case should be refused: {document} {pipeline}"
        );
    }
}

#[test]
fn reads_batches_with_the_header_checked_and_the_range_encoded() {
    let plan = compiled("Orders", &["id", "name"], 2);
    let run = drive(
        &plan,
        vec![
            grid("Orders", 5),
            ok(json!({"values": [["id", "name"]]})),
            ok(json!({"values": [["1", "a"], ["2", "b"]]})),
            ok(json!({"values": [["3", "c"]]})),
        ],
    );
    let outcome = run.result.unwrap();
    assert_eq!(outcome.report.records, 3);
    assert_eq!(outcome.report.pages, 2);
    assert_eq!(
        run.pages.iter().map(Vec::len).collect::<Vec<_>>(),
        vec![2, 1]
    );
    assert_eq!(run.pages[0][0], json!({"id": "1", "name": "a"}));
    assert_eq!(run.requests.len(), 4);
    assert!(run.requests[0].0.ends_with("?fields=sheets.properties"));
    assert!(run.requests[1].0.contains("%27Orders%27%21A1%3AB1"));
    assert!(run.requests[2].0.contains("%27Orders%27%21A2%3AB3"));
    assert!(run.requests[3].0.contains("%27Orders%27%21A4%3AB5"));
    assert!(
        run.requests
            .iter()
            .all(|(_, auth)| auth == "Bearer token-abc")
    );
}

#[test]
fn short_rows_are_null_and_blank_rows_are_skipped() {
    let plan = compiled("Orders", &["id", "name"], 10);
    let run = drive(
        &plan,
        vec![
            grid("Orders", 4),
            ok(json!({"values": [["id", "name"]]})),
            ok(json!({"values": [["1"], ["2", "b"], []]})),
        ],
    );
    run.result.unwrap();
    assert_eq!(
        run.pages[0],
        vec![
            json!({"id": "1", "name": null}),
            json!({"id": "2", "name": "b"}),
        ]
    );
}

#[test]
fn a_blank_row_at_the_end_of_a_batch_does_not_end_the_read() {
    let plan = compiled("Orders", &["id"], 2);
    let run = drive(
        &plan,
        vec![
            grid("orders", 5),
            ok(json!({"values": [["id"]]})),
            ok(json!({"values": [["a"]]})),
            ok(json!({"values": [["b"]]})),
        ],
    );
    assert_eq!(run.result.unwrap().report.records, 2);
    assert_eq!(
        run.pages,
        vec![vec![json!({"id": "a"})], vec![json!({"id": "b"})]]
    );
}

#[test]
fn a_gap_of_several_batches_is_read_over_with_a_wider_range() {
    let plan = compiled("Orders", &["id"], 2);
    let run = drive(
        &plan,
        vec![
            grid("Orders", 9),
            ok(json!({"values": [["id"]]})),
            ok(json!({"values": [["a"]]})),
            ok(json!({})),
            ok(json!({"values": [[], [], [], ["b"]]})),
            ok(json!({})),
            ok(json!({"values": [[], ["b"]]})),
        ],
    );
    assert_eq!(run.result.unwrap().report.records, 2);
    assert!(run.requests[3].0.contains("%21A4%3AA5"));
    assert!(run.requests[4].0.contains("%21A6%3AA9"));
    // The wider range met rows, so its start is read again in batches.
    assert!(run.requests[5].0.contains("%21A6%3AA7"));
    assert!(run.requests[6].0.contains("%21A8%3AA9"));
}

/// A tab of one column whose rows are answered from the range a request asks for.
struct GridHttp {
    rows: u64,
    cells: BTreeMap<u64, String>,
    /// A range with more values than this is answered as too large.
    most_values: usize,
    requests: usize,
}
impl HttpPort for GridHttp {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.requests += 1;
        if request.url.ends_with("?fields=sheets.properties") {
            return Ok(grid("Orders", self.rows));
        }
        let range = request.url.split("%21A").nth(1).unwrap();
        let range = &range[..range.find('?').unwrap()];
        let (first, last) = range.split_once("%3AA").unwrap();
        let (first, last): (u64, u64) = (first.parse().unwrap(), last.parse().unwrap());
        if first == 1 {
            return Ok(ok(json!({"values": [["id"]]})));
        }
        assert!(last <= self.rows, "a range past the grid: {range}");
        let found: Vec<(u64, &String)> = self
            .cells
            .range(first..=last)
            .map(|(row, id)| (*row, id))
            .collect();
        if found.len() > self.most_values {
            return Err(ExecutionError::HttpResponseBudget { status: 200 });
        }
        // As the service answers: empty rows before a value, none after the last one.
        let mut values: Vec<Value> = Vec::new();
        for (row, id) in found {
            values.resize(usize::try_from(row - first).unwrap(), json!([]));
            values.push(json!([id]));
        }
        Ok(ok(json!({ "values": values })))
    }
}

type GridRun = (
    Result<ExecutionOutcome, ExecutionError>,
    usize,
    Vec<Vec<Value>>,
);

fn drive_grid(batch: u64, rows: u64, filled: &[u64], most_values: usize) -> GridRun {
    let mut http = GridHttp {
        rows,
        cells: filled.iter().map(|row| (*row, row.to_string())).collect(),
        most_values,
        requests: 0,
    };
    let mut clock = FakeClock { slept: Vec::new() };
    let mut sink = FakeSink::default();
    let result = {
        let mut reader = Reader {
            http: &mut http,
            clock: &mut clock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease: None,
            cancellation: None,
            deadline: Duration::from_secs(3600),
            token: FakeToken,
        };
        read_selected(&mut reader, &compiled("Orders", &["id"], batch), &[0], None)
    };
    (result, http.requests, sink.pages)
}

fn ids(pages: &[Vec<Value>]) -> Vec<u64> {
    pages
        .iter()
        .flatten()
        .map(|record| record["id"].as_str().unwrap().parse().unwrap())
        .collect()
}

#[test]
fn a_large_empty_grid_takes_a_handful_of_requests() {
    let filled: Vec<u64> = (2..=501).collect();
    let (result, requests, pages) = drive_grid(1000, 1_000_000, &filled, usize::MAX);
    result.unwrap();
    assert_eq!(ids(&pages), filled);
    assert!(requests <= 20, "{requests} requests");
}

#[test]
fn rows_after_a_long_gap_arrive_once_in_pages_of_batch_rows() {
    let filled: Vec<u64> = (2..=6).chain(500_000..500_025).collect();
    let (result, requests, pages) = drive_grid(10, 1_000_000, &filled, usize::MAX);
    result.unwrap();
    assert_eq!(ids(&pages), filled);
    assert!(pages.iter().all(|page| page.len() <= 10));
    assert!(requests <= 200, "{requests} requests");
}

#[test]
fn a_too_large_answer_after_a_gap_is_read_again_in_smaller_parts() {
    let filled: Vec<u64> = (100..=130).collect();
    let (result, _, pages) = drive_grid(10, 1000, &filled, 10);
    result.unwrap();
    assert_eq!(ids(&pages), filled);

    // In one batch there is nothing narrower to ask for.
    let (result, _, _) = drive_grid(10, 1000, &filled, 1);
    assert!(matches!(
        result,
        Err(ExecutionError::HttpResponseBudget { status: 200 })
    ));
}

#[test]
fn a_tab_without_a_grid_does_not_stop_the_read_of_the_others() {
    let plan = compiled("Orders", &["id"], 10);
    let run = drive(
        &plan,
        vec![
            ok(json!({"sheets": [
                {"properties": {"sheetId": 7, "title": "Chart", "sheetType": "OBJECT"}},
                {"properties": {"title": "Orders", "gridProperties": {"rowCount": 2}}},
            ]})),
            ok(json!({"values": [["id"]]})),
            ok(json!({"values": [["a"]]})),
        ],
    );
    assert_eq!(run.result.unwrap().report.records, 1);
}

#[test]
fn no_range_past_the_last_row_of_the_grid_is_asked_for() {
    let plan = compiled("Orders", &["id"], 2);
    let full = drive(
        &plan,
        vec![
            grid("Orders", 3),
            ok(json!({"values": [["id"]]})),
            ok(json!({"values": [["a"], ["b"]]})),
        ],
    );
    assert_eq!(full.result.unwrap().report.records, 2);
    assert_eq!(full.requests.len(), 3);

    let header_only = drive(
        &plan,
        vec![grid("Orders", 1), ok(json!({"values": [["id"]]}))],
    );
    assert_eq!(header_only.result.unwrap().report.records, 0);
    assert_eq!(header_only.requests.len(), 2);
}

#[test]
fn a_tab_the_spreadsheet_does_not_have_is_a_configuration_failure() {
    let plan = compiled("Orders", &["id"], 10);
    let run = drive(&plan, vec![grid("Customers", 10)]);
    assert!(matches!(run.result, Err(ExecutionError::Configuration)));
    assert_eq!(run.requests.len(), 1);
}

#[test]
fn a_header_that_differs_from_the_declaration_fails_before_any_data() {
    let plan = compiled("Orders", &["id", "name"], 10);
    let run = drive(
        &plan,
        vec![grid("Orders", 4), ok(json!({"values": [["id", "title"]]}))],
    );
    assert!(matches!(run.result, Err(ExecutionError::Configuration)));
    assert_eq!(run.requests.len(), 2);
    assert!(run.pages.is_empty());
}

#[test]
fn an_empty_tab_yields_no_records() {
    let plan = compiled("Orders", &["id"], 10);
    let run = drive(
        &plan,
        vec![grid("Orders", 1000), ok(json!({"range": "Orders!A1:A1"}))],
    );
    let outcome = run.result.unwrap();
    assert_eq!(outcome.report.records, 0);
    assert!(run.pages.is_empty());
}

#[test]
fn throttling_waits_for_retry_after_and_then_succeeds() {
    let plan = compiled("Orders", &["id"], 10);
    let mut throttled = status(429);
    throttled
        .headers
        .insert("retry-after".to_owned(), "3".to_owned());
    let run = drive(
        &plan,
        vec![
            throttled,
            grid("Orders", 2),
            ok(json!({"values": [["id"]]})),
            ok(json!({})),
        ],
    );
    run.result.unwrap();
    assert_eq!(run.slept, vec![Duration::from_secs(3)]);
    assert_eq!(run.requests.len(), 4);
}

#[test]
fn forbidden_access_is_a_configuration_failure_without_retry() {
    let plan = compiled("Orders", &["id"], 10);
    let run = drive(&plan, vec![status(403)]);
    assert!(matches!(run.result, Err(ExecutionError::Configuration)));
    assert_eq!(run.requests.len(), 1);
    assert!(run.slept.is_empty());
}

#[test]
fn server_errors_back_off_exponentially_and_then_fail() {
    let plan = compiled("Orders", &["id"], 10);
    let run = drive(&plan, (0..MAX_ATTEMPTS).map(|_| status(500)).collect());
    assert!(matches!(run.result, Err(ExecutionError::Http)));
    assert_eq!(run.requests.len(), MAX_ATTEMPTS as usize);
    assert_eq!(
        run.slept,
        vec![
            Duration::from_secs(1),
            Duration::from_secs(2),
            Duration::from_secs(4),
            Duration::from_secs(8),
        ]
    );
}

#[test]
fn tab_names_with_quotes_are_escaped_in_the_range() {
    let plan = compiled("Tab's", &["a"], 10);
    let run = drive(&plan, vec![grid("Tab's", 10), ok(json!({}))]);
    run.result.unwrap();
    assert!(run.requests[1].0.contains("%27Tab%27%27s%27%21A1%3AA1"));
}

#[test]
fn column_letters_extend_past_z() {
    assert_eq!(column_letter(1), "A");
    assert_eq!(column_letter(26), "Z");
    assert_eq!(column_letter(27), "AA");
    assert_eq!(column_letter(702), "ZZ");
    assert_eq!(column_letter(703), "AAA");
}

/// [`drive_grid`] with a sample that may take `sample_rows` rows.
fn sample_grid(batch: u64, rows: u64, filled: &[u64], sample_rows: usize) -> GridRun {
    let mut http = GridHttp {
        rows,
        cells: filled.iter().map(|row| (*row, row.to_string())).collect(),
        most_values: usize::MAX,
        requests: 0,
    };
    let mut clock = FakeClock { slept: Vec::new() };
    let mut sink = FakeSink::default();
    let result = {
        let mut reader = Reader {
            http: &mut http,
            clock: &mut clock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease: None,
            cancellation: None,
            deadline: Duration::from_secs(3600),
            token: FakeToken,
        };
        let plan = compiled("Orders", &["id"], batch);
        read_selected(&mut reader, &plan, &[0], Some(sample_rows))
    };
    (result, http.requests, sink.pages)
}

#[test]
fn a_sample_takes_its_rows_of_a_tab_and_says_that_it_was_cut() {
    let filled: Vec<u64> = (2..=101).collect();
    let (result, requests, pages) = sample_grid(10, 101, &filled, 15);
    let report = result.unwrap().report;
    assert_eq!(ids(&pages), (2..=16).collect::<Vec<_>>());
    assert!(report.incomplete_streams.contains(&0));
    // The tabs, the header and the two batches that fill the sample.
    assert_eq!(requests, 4);
}

#[test]
fn a_tab_that_ends_within_the_sample_is_read_whole() {
    let (result, _, pages) = sample_grid(10, 1000, &[2, 3, 4], 3);
    let report = result.unwrap().report;
    assert_eq!(ids(&pages), [2, 3, 4]);
    // The empty rows of the grid are not rows left unread.
    assert!(report.incomplete_streams.is_empty());
}
