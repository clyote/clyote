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
