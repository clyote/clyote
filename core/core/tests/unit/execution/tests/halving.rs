//! A window that takes a quarter of a limit is read again in halves, from the last commit: every
//! row once, down to one day, and only with a sink that can drop what it has not committed.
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
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: json!({ "items": items }).to_string().into_bytes(),
        })
    }
}

/// Windows of `step` from 1 September to day `end`, read with `pages` pages at most.
fn read(
    step: &str,
    end: u32,
    records: Vec<u64>,
    pages: usize,
    keeps_rows: bool,
) -> (ExecutionOutcome, Committing, Vec<(u64, u64)>) {
    let mut cursor = dated();
    cursor.as_object_mut().unwrap().remove("oldest_first");
    cursor["step"] = json!(step);
    cursor["cursor_granularity"] = json!("P1D");
    cursor["end_datetime"] = json!(format!("2026-09-{end:02}"));
    cursor["end_time_option"] =
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
    let plan = plan_of(cursor, 2, |_| {});
    let mut source = Daily {
        records,
        asked: Vec::new(),
    };
    let mut sink = Committing {
        keeps_rows,
        ..Committing::default()
    };
    let outcome = plan
        .execute_with_cursor_state(
            &mut source,
            &mut Secrets::default(),
            &mut Time::default(),
            &mut sink,
            &Limits { pages, ..limits() },
            Mode::Extract,
            &BTreeMap::new(),
            BTreeMap::new(),
            true,
            None,
            None,
        )
        .unwrap();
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
    // Sixteen records are nine pages: the sixth of 24 is a quarter.
    let (outcome, sink, asked) = read("P16D", 16, vec![1; 16], 24, false);
    assert_eq!(asked, times(&[((1, 16), 6), ((1, 8), 5), ((9, 16), 5)]));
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
    // The halved step stays for the windows after it.
    assert_eq!(
        asked,
        times(&[
            ((1, 8), 1),
            ((9, 16), 8),
            ((9, 12), 5),
            ((13, 16), 5),
            ((17, 20), 1),
            ((21, 24), 1),
        ])
    );
    assert_eq!(sink.ids.len(), 17);
    assert!(once_each(&sink.ids), "{:?}", sink.ids);
    assert_eq!(outcome.report.records, 17);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-24"));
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
