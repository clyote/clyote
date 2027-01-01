//! The read of a table in parts, over a table held in memory: every chain of runs is compared
//! with the rows the table holds.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use super::*;
use crate::execution::{Clock, HttpPort, HttpRequest, HttpResponse, SecretPort, SecretValue};

type Result<T> = std::result::Result<T, ExecutionError>;

struct NoHttp;
impl HttpPort for NoHttp {
    fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        Err(ExecutionError::Unsupported)
    }
}

struct NoSecrets;
impl SecretPort for NoSecrets {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue> {
        Err(ExecutionError::Unsupported)
    }
}

/// A clock that moves by `step` each time it is asked.
struct Ticking<'a> {
    at: &'a Cell<Duration>,
    step: Duration,
}
impl Clock for Ticking<'_> {
    fn now(&self) -> DateTime<Utc> {
        DateTime::UNIX_EPOCH
    }
    fn elapsed(&self) -> Duration {
        let now = self.at.get();
        self.at.set(now + self.step);
        now
    }
    fn sleep(&mut self, _: Duration) {}
}

/// What the committed state keeps beside a date cursor.
#[derive(Default)]
struct Lease {
    boundaries: BTreeMap<usize, BTreeMap<String, u32>>,
    /// How many times the run asked whether it may go on.
    looks: usize,
}
impl crate::execution::LeaseSupervisor for Lease {
    fn take_cursor_boundary(&mut self, index: usize) -> BTreeMap<String, u32> {
        self.boundaries.remove(&index).unwrap_or_default()
    }
    fn before_effect(&mut self, _: DateTime<Utc>) -> Result<()> {
        self.looks += 1;
        Ok(())
    }
    fn bound_timeout(&self, _: DateTime<Utc>, timeout: Duration) -> Result<Duration> {
        Ok(timeout)
    }
    fn record_secret_versions(
        &mut self,
        _: &BTreeMap<String, String>,
        _: DateTime<Utc>,
    ) -> Result<()> {
        Ok(())
    }
}

#[derive(Default)]
struct Pages<'a> {
    pages: Vec<(usize, Vec<Value>)>,
    left: Vec<usize>,
    soft: Vec<usize>,
    refused: Vec<BudgetRefusal>,
    /// The page that is refused, counted from 0, and the error of it.
    fails: Option<(usize, ExecutionError)>,
    /// The clock of the run, and by how much a page moves it.
    clock: Option<&'a Cell<Duration>>,
    write: Duration,
}
impl RecordSink for Pages<'_> {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<()> {
        if let Some(clock) = self.clock {
            clock.set(clock.get() + self.write);
        }
        if let Some((page, error)) = &self.fails
            && *page == self.pages.len()
        {
            return Err(error.clone());
        }
        self.pages.push((stream, records.to_vec()));
        Ok(())
    }
    fn windows_remaining(&mut self, stream: usize) {
        self.left.push(stream);
    }
    fn soft_stopped(&mut self, stream: usize, _: usize) {
        self.soft.push(stream);
    }
    fn budget_refused(&mut self, _: usize, refusal: &BudgetRefusal) {
        self.refused.push(refusal.clone());
    }
}

/// The cursor column of a table: whole numbers, or times written with nanoseconds.
#[derive(Clone, Copy, PartialEq)]
enum Column {
    Integer,
    Time,
}

/// A row as `(cursor, id)`. A time is a number of hundreds of nanoseconds.
type Row = (i64, i64);

#[derive(Clone)]
struct Table {
    /// `None` reads the table whole.
    column: Option<Column>,
    rows: Vec<Row>,
    /// What the cursor column of every row holds instead of its value.
    holds: Option<Value>,
    /// The server gives the rows in another order than the one of their values.
    unordered: bool,
    /// The bytes of a row up to a value of the cursor, and of one after it, instead of its own.
    sizes: Option<(i64, usize, usize)>,
}

fn time(tick: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_nanos(1_700_000_000_000_000_000 + tick * 100)
}

impl Table {
    fn record(&self, (cursor, id): Row) -> Value {
        let cursor = match self.column {
            _ if self.holds.is_some() => self.holds.clone().unwrap(),
            Some(Column::Time) => json!(time(cursor).to_rfc3339_opts(SecondsFormat::Nanos, true)),
            _ => json!(cursor),
        };
        json!({"id": id, "at": cursor})
    }

    /// What the statement gives: the rows past the committed value, in order.
    fn select(&self, state: Option<&Value>, limit: Option<usize>) -> Vec<Row> {
        let mut rows: Vec<Row> = self
            .rows
            .iter()
            .copied()
            .filter(|(cursor, _)| match (self.column, state) {
                (Some(Column::Integer), Some(state)) => *cursor > state.as_i64().unwrap(),
                (Some(Column::Time), Some(state)) => {
                    time(*cursor) >= parse_cursor_time(state.as_str().unwrap()).unwrap()
                }
                _ => true,
            })
            .collect();
        if self.column.is_some() && !self.unordered {
            rows.sort_by_key(|(cursor, _)| *cursor);
        }
        rows.truncate(limit.unwrap_or(usize::MAX));
        rows
    }
}

/// The committed position of a Pipeline, over its runs.
#[derive(Clone, Default)]
struct Committed {
    states: BTreeMap<usize, Value>,
    boundaries: BTreeMap<usize, BTreeMap<String, u32>>,
    ids: Vec<(usize, i64)>,
    /// The streams that the next runs of the chain leave out.
    left_out: BTreeSet<usize>,
}

struct Ran {
    result: Result<ExecutionOutcome>,
    sink: Pages<'static>,
    statements: usize,
    looks: usize,
    /// The streams the run read to their end.
    ended: BTreeSet<usize>,
}

struct Options {
    limits: Limits,
    mode: Mode,
    /// The clock when the run begins, and by how much each look at it moves it.
    begins: Duration,
    tick: Duration,
    /// How long the destination takes for one page.
    write: Duration,
    soft_stop: f64,
    /// The rows of one answer of a service that counts its requests.
    answer: Option<usize>,
    /// The source says how many rows its statement gave.
    totals: bool,
    /// Pages of 4 rows, and 8 rows held at most, so that few rows meet every rule.
    small: bool,
    /// The page the destination refuses, and its error.
    fails: Option<(usize, ExecutionError)>,
}

impl Options {
    fn new(limits: Limits) -> Self {
        Self {
            limits,
            mode: Mode::Extract,
            begins: Duration::ZERO,
            tick: Duration::ZERO,
            write: Duration::ZERO,
            soft_stop: 0.8,
            answer: None,
            totals: false,
            small: false,
            fails: None,
        }
    }
}

/// One run over `tables`, as an adapter reads them. `between` may change the tables before the
/// rows of a statement come again: a server runs it again, and a service keeps what it gave.
fn run_with(
    tables: &mut Vec<Table>,
    committed: &Committed,
    options: &Options,
    between: &mut dyn FnMut(&mut Vec<Table>),
) -> Ran {
    let now = Cell::new(options.begins);
    let mut pages = Pages {
        fails: options.fails.clone(),
        clock: Some(&now),
        write: options.write,
        ..Pages::default()
    };
    let mut statements = 0;
    let config = serde_json::Map::new();
    let references = BTreeMap::new();
    let pins = BTreeMap::new();
    let mut lease = Lease {
        boundaries: committed.boundaries.clone(),
        looks: 0,
    };
    let mut clock = Ticking {
        at: &now,
        step: options.tick,
    };
    let mut sink = crate::protect::SourceSink::new(&mut pages, &crate::protect::UNPROTECTED);
    sink.set_soft_stop(options.soft_stop);
    let mut context = SourceRunContext {
        config: &config,
        secret_references: &references,
        selected_streams: Vec::new(),
        adapter_plan: None,
        committed_cursor_states: BTreeMap::new(),
        limits: &options.limits,
        mode: options.mode,
        allow_incremental: true,
        pins: &pins,
        http: &mut NoHttp,
        secrets: &mut NoSecrets,
        clock: &mut clock,
        sink,
        lease_supervisor: Some(&mut lease),
        cancellation: None,
    };
    let mut outcome = ExecutionOutcome::new();
    let mut read = match options.answer {
        Some(rows) => TableRead::by_answers(&context, rows),
        None => TableRead::new(&context),
    };
    if options.small {
        read.held_rows = 8;
        if options.answer.is_none() {
            read.page_rows = 4;
        }
    }
    let mut requests = 0;
    let mut all = || -> Result<()> {
        for index in (0..tables.len()).filter(|index| !committed.left_out.contains(index)) {
            let state = committed.states.get(&index);
            read.open(
                &mut context,
                TableStream {
                    index,
                    table: "public.orders",
                    cursor: tables[index].column.map(|column| TableCursor {
                        field: "at",
                        kind: match column {
                            Column::Integer => CursorKind::Incrementing,
                            Column::Time => CursorKind::Datetime,
                        },
                        committed: state.map(|state| match state.as_str() {
                            Some(at) => CursorValue::Datetime(parse_cursor_time(at).unwrap()),
                            None => CursorValue::Integer(state.as_i64().unwrap()),
                        }),
                    }),
                },
            );
            let mut rows = Vec::new();
            // The answer a service begins with.
            let mut first = None;
            loop {
                if first.is_none() {
                    statements += 1;
                    rows = tables[index].select(state, read.row_limit());
                    if options.totals {
                        read.gave(rows.len());
                    }
                }
                let size = options.answer.unwrap_or(rows.len()).max(1);
                let count = rows.len().div_ceil(size);
                let mut step = Step::More;
                for (number, answer) in rows.chunks(size).enumerate().skip(first.unwrap_or(0)) {
                    if options.answer.is_some() {
                        if requests >= options.limits.requests {
                            step = read.out_of_requests(&mut context, &mut outcome, requests)?;
                            break;
                        }
                        requests += 1;
                        let answer = TableAnswer {
                            requests,
                            rows: answer.len(),
                            last: number + 1 == count,
                            total: options.totals.then_some(rows.len()),
                        };
                        read.answer(&context, answer);
                    }
                    for row in answer {
                        if read.sampled(&mut outcome) {
                            step = Step::Done;
                            break;
                        }
                        let record = tables[index].record(*row);
                        let bytes = match tables[index].sizes {
                            Some((last, size, _)) if row.0 <= last => size,
                            Some((_, _, size)) => size,
                            None => serde_json::to_vec(&record).unwrap().len(),
                        };
                        let nulls = RowNulls::default();
                        step = read.row(&mut context, &mut outcome, record, bytes, nulls)?;
                        if step != Step::More {
                            break;
                        }
                    }
                    if options.answer.is_some() && step == Step::More {
                        step = read.answer_end(&mut context, &mut outcome)?;
                    }
                    if step != Step::More {
                        break;
                    }
                }
                if step == Step::More {
                    step = read.end(&mut context, &mut outcome)?;
                }
                if step == Step::Done {
                    break;
                }
                between(tables);
                first = options.answer.map(|_| read.answer_again());
            }
            read.finish(&mut context, &mut outcome)?;
        }
        Ok(())
    };
    let result = all();
    if result.is_err() {
        // Whatever the error was, and whatever an adapter does after it, nothing is committed.
        assert!(
            read.out_of_requests(&mut context, &mut outcome, requests)
                .is_err()
                && read.end(&mut context, &mut outcome).is_err()
                && read.finish(&mut context, &mut outcome).is_err(),
            "the stream went on after {result:?}"
        );
    }
    drop(context);
    let ended = match &result {
        Ok(()) => outcome.report.streams_ended.clone(),
        Err(_) => BTreeSet::new(),
    };
    Ran {
        result: result.map(|()| outcome),
        sink: Pages {
            clock: None,
            ..pages
        },
        statements,
        looks: lease.looks,
        ended,
    }
}

fn run(tables: &[Table], committed: &Committed, options: &Options) -> Ran {
    run_with(&mut tables.to_vec(), committed, options, &mut |_| {})
}

impl Committed {
    /// Commit what a run that ended well read, as a destination that appends does.
    fn commit(&mut self, ran: &Ran) -> bool {
        let outcome = ran.result.as_ref().unwrap();
        for (stream, rows) in &ran.sink.pages {
            for row in rows {
                self.ids.push((*stream, row["id"].as_i64().unwrap()));
            }
        }
        for (index, state) in &outcome.next_cursor_states {
            self.states.insert(*index, state.clone());
            let boundary = outcome.cursor_boundary.get(index).cloned();
            self.boundaries.insert(*index, boundary.unwrap_or_default());
        }
        outcome.report.windows_remaining
    }
}

/// Run until no work remains, and give what was committed and the number of runs.
fn chain(tables: &[Table], options: &Options) -> (Committed, usize) {
    let mut committed = Committed::default();
    for runs in 1..=500 {
        let ran = run(tables, &committed, options);
        if let Err(error) = &ran.result {
            panic!("run {runs}: {error}");
        }
        if !committed.commit(&ran) {
            return (committed, runs);
        }
    }
    panic!("the chain does not end");
}

#[track_caller]
fn assert_each_row_once(tables: &[Table], committed: &Committed) {
    let mut held: Vec<(usize, i64)> = tables
        .iter()
        .enumerate()
        .flat_map(|(index, table)| table.rows.iter().map(move |(_, id)| (index, *id)))
        .collect();
    let mut read = committed.ids.clone();
    held.sort_unstable();
    read.sort_unstable();
    assert_eq!(read, held);
}

fn limits(records: usize) -> Limits {
    Limits {
        records,
        ..Limits::default()
    }
}

/// `groups` as `(cursor value, rows)`, numbered from 1.
fn table(column: Column, groups: &[(i64, usize)]) -> Table {
    let mut rows = Vec::new();
    for (cursor, count) in groups {
        for _ in 0..*count {
            rows.push((*cursor, rows.len() as i64 + 1));
        }
    }
    Table {
        column: Some(column),
        rows,
        holds: None,
        unordered: false,
        sizes: None,
    }
}

/// Ticks far enough apart to be different values of a time.
fn spread(column: Column, groups: &[(i64, usize)]) -> Table {
    let scale = if column == Column::Time { 10 } else { 1 };
    let groups: Vec<_> = groups
        .iter()
        .map(|(at, rows)| (at * scale, *rows))
        .collect();
    table(column, &groups)
}

fn refusal(ran: &Ran) -> &SourceRefusal {
    match &ran.result {
        Err(ExecutionError::SourceRefused(refusal)) => refusal,
        Err(other) => panic!("another error: {other}"),
        Ok(_) => panic!("the run ended well"),
    }
}

/// A small generator of numbers, so that the tables of a test are the same on every run.
struct Numbers(u64);
impl Numbers {
    fn below(&mut self, most: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % most as u64) as usize
    }
}

#[test]
fn a_chain_of_parts_reads_every_row_once_whatever_the_values_and_the_limits() {
    let mut numbers = Numbers(0x5eed_1234_5678_9abc);
    for case in 0..600 {
        let column = if case % 2 == 0 {
            Column::Integer
        } else {
            Column::Time
        };
        let records = 5 + numbers.below(60);
        let mut at = 0;
        // A time may move by less than a microsecond, which is no other value to Clyote: the
        // rows of a microsecond must fit in a run, so a group is at most a tenth of it.
        let most = if column == Column::Time {
            1.max(records / 10)
        } else {
            records
        };
        let groups: Vec<(i64, usize)> = (0..numbers.below(40))
            .map(|_| {
                at += 1 + numbers.below(12) as i64;
                (at, 1 + numbers.below(most))
            })
            .collect();
        let tables = [table(column, &groups)];
        let mut options = Options::new(limits(records));
        // Half of the cases meet the limit of bytes first.
        if case % 4 > 1 {
            options.limits.total_bytes = 70 * records;
        }
        let (committed, _) = chain(&tables, &options);
        assert_each_row_once(&tables, &committed);
    }
}

#[test]
fn a_run_ends_before_the_value_it_cannot_finish() {
    // The limit falls inside the rows of 3.
    for column in [Column::Integer, Column::Time] {
        let tables = [spread(column, &[(1, 4), (2, 3), (3, 6), (4, 1)])];
        let options = Options::new(limits(10));
        let ran = run(&tables, &Committed::default(), &options);
        let outcome = ran.result.as_ref().unwrap();
        assert_eq!(outcome.report.records, 7);
        assert!(outcome.report.windows_remaining);
        assert_eq!(ran.sink.left, [0]);
        assert!(ran.sink.refused.is_empty() && ran.sink.soft.is_empty());
        // An integer is asked for past the last value read, a time from the first one left.
        let expected = match column {
            Column::Integer => json!(2),
            Column::Time => json!(time(30).to_rfc3339_opts(SecondsFormat::Micros, true)),
        };
        assert_eq!(outcome.next_cursor_states[&0], expected);
        assert!(outcome.cursor_boundary.is_empty());

        let (committed, runs) = chain(&tables, &options);
        assert_eq!(runs, 2);
        assert_each_row_once(&tables, &committed);
    }
}

#[test]
fn a_run_of_exactly_the_limit_is_complete() {
    let tables = [spread(Column::Integer, &[(1, 4), (2, 6)])];
    let ran = run(&tables, &Committed::default(), &Options::new(limits(10)));
    let outcome = ran.result.as_ref().unwrap();
    assert_eq!(outcome.report.records, 10);
    assert!(!outcome.report.windows_remaining && ran.sink.left.is_empty());
    assert_eq!(outcome.next_cursor_states[&0], json!(2));
}

#[test]
fn times_that_differ_below_a_microsecond_stay_together() {
    // Ticks of 100 ns: 7 and 9 are in the first microsecond, 10 and 11 in the second.
    let tables = [table(Column::Time, &[(7, 3), (9, 3), (10, 3), (11, 3)])];
    let options = Options::new(limits(8));
    let ran = run(&tables, &Committed::default(), &options);
    assert_eq!(ran.result.as_ref().unwrap().report.records, 6);
    let (committed, runs) = chain(&tables, &options);
    assert_eq!(runs, 2);
    assert_each_row_once(&tables, &committed);
}

#[test]
fn an_instant_of_more_rows_than_the_state_remembers_is_not_read_twice() {
    // 400 different rows of one instant: more than the digests a state keeps.
    let tables = [spread(Column::Time, &[(1, 400), (2, 400), (3, 400)])];
    let (committed, runs) = chain(&tables, &Options::new(limits(500)));
    assert_eq!(runs, 3);
    assert_each_row_once(&tables, &committed);
}

#[test]
fn one_value_larger_than_the_limit_is_refused_and_named() {
    for column in [Column::Integer, Column::Time] {
        let tables = [spread(column, &[(1, 3), (2, 11), (3, 1)])];
        let options = Options::new(limits(10));
        let mut committed = Committed::default();
        // The rows before it are committed first.
        assert!(committed.commit(&run(&tables, &committed.clone(), &options)));
        assert_eq!(committed.ids.len(), 3);

        let ran = run(&tables, &committed, &options);
        let refusal = refusal(&ran);
        assert_eq!(refusal.code, VALUE_OVER_LIMIT_CODE);
        for part in ["public.orders", "column at", "limits.max_records (10)"] {
            assert!(refusal.detail.contains(part), "{part}: {}", refusal.detail);
        }
        assert!(ran.sink.pages.is_empty() && ran.sink.left.is_empty());
        let [told] = ran.sink.refused.as_slice() else {
            panic!("one refusal: {:?}", ran.sink.refused);
        };
        assert_eq!((told.limit, told.ceiling), (BudgetLimit::Records, Some(10)));
        let class = crate::execution::retry_class(None, Some(refusal.code));
        assert!(!crate::execution::is_retryable(class));

        // A larger limit reads on from the same place.
        committed.commit(&run(&tables, &committed.clone(), &Options::new(limits(12))));
        assert_each_row_once(&tables, &committed);
    }
}

#[test]
fn a_value_larger_than_the_memory_it_may_wait_in_is_measured_and_read_again() {
    // One value of more rows than are held, between two small ones.
    let big = HELD_ROWS + 700;
    let tables = [spread(
        Column::Integer,
        &[(1, 5), (2, big), (3, 5), (4, big), (5, 1)],
    )];
    let options = Options::new(limits(big + 100));
    let ran = run(&tables, &Committed::default(), &options);
    let outcome = ran.result.as_ref().unwrap();
    assert_eq!((outcome.report.records, ran.statements), (big + 10, 2));
    // The pages are the ones a read without a limit cuts.
    assert_eq!(outcome.report.pages, (big + 10).div_ceil(PAGE_ROWS));
    assert_eq!(outcome.next_cursor_states[&0], json!(3));
    let (committed, runs) = chain(&tables, &options);
    assert_eq!(runs, 2);
    assert_each_row_once(&tables, &committed);

    // With room for all of it nothing remains, and with less than one value nothing is read.
    let whole = Options::new(limits(3 * big));
    let ran = run(&tables, &Committed::default(), &whole);
    let report = &ran.result.as_ref().unwrap().report;
    assert_eq!(report.records, tables[0].rows.len());
    assert!(!report.windows_remaining);
    let tables = [spread(Column::Integer, &[(1, big)])];
    let ran = run(
        &tables,
        &Committed::default(),
        &Options::new(limits(big - 1)),
    );
    assert_eq!(refusal(&ran).code, VALUE_OVER_LIMIT_CODE);
}

#[test]
fn rows_written_while_a_large_value_is_read_twice_are_not_lost() {
    let big = HELD_ROWS + 10;
    let options = Options::new(limits(big + 5));
    let table = spread(Column::Integer, &[(1, 2), (5, big), (9, 20)]);
    // A greater value, and one between two that were measured.
    for (cursor, read) in [(7, big + 2), (5, big + 3)] {
        let mut tables = vec![table.clone()];
        let mut committed = Committed::default();
        let ran = run_with(&mut tables, &committed, &options, &mut |tables| {
            tables[0].rows.push((cursor, 1_000_000));
        });
        assert_eq!(ran.result.as_ref().unwrap().report.records, read);
        committed.commit(&ran);
        while committed.commit(&run(&tables, &committed.clone(), &options)) {}
        assert_each_row_once(&tables, &committed);
    }
    // More rows than the run has room for: it fails, commits nothing, and may be repeated.
    let mut tables = vec![table];
    let ran = run_with(
        &mut tables,
        &Committed::default(),
        &options,
        &mut |tables| {
            for id in 0..10 {
                tables[0].rows.push((5, 1_000_000 + id));
            }
        },
    );
    assert!(matches!(ran.result, Err(ExecutionError::Budget)));
}

#[test]
fn rows_added_between_two_parts_are_read_by_the_next() {
    for column in [Column::Integer, Column::Time] {
        let mut tables = vec![spread(column, &[(10, 4), (20, 4), (30, 4)])];
        let options = Options::new(limits(5));
        let mut committed = Committed::default();
        assert!(committed.commit(&run(&tables, &committed.clone(), &options)));
        // Past the committed value, at the value that was left, and between the two.
        let scale = if column == Column::Time { 10 } else { 1 };
        for (id, cursor) in [(101, 40), (102, 20), (103, 21)] {
            tables[0].rows.push((cursor * scale, id));
        }
        while committed.commit(&run(&tables, &committed.clone(), &options)) {}
        assert_each_row_once(&tables, &committed);
    }
}

#[test]
fn the_pages_limit_and_the_bytes_limit_end_a_part_too() {
    let rows: Vec<(i64, usize)> = (1..=3000).map(|at| (at, 1)).collect();
    let tables = [spread(Column::Integer, &rows)];
    let mut options = Options::new(limits(100_000));
    options.limits.pages = 2;
    let ran = run(&tables, &Committed::default(), &options);
    let report = &ran.result.as_ref().unwrap().report;
    assert_eq!((report.records, report.pages), (2 * PAGE_ROWS, 2));
    let (committed, runs) = chain(&tables, &options);
    assert_eq!(runs, 3);
    assert_each_row_once(&tables, &committed);

    let mut options = Options::new(limits(100_000));
    options.limits.total_bytes = 20_000;
    options.limits.response_bytes = 4_000;
    let (committed, runs) = chain(&tables, &options);
    assert!(runs > 3, "{runs}");
    assert_each_row_once(&tables, &committed);
}

#[test]
fn a_row_larger_than_a_response_may_be_ends_the_run_at_once() {
    let tables = [spread(Column::Integer, &[(1, 5)])];
    let mut options = Options::new(limits(3));
    options.limits.response_bytes = 10;
    let ran = run(&tables, &Committed::default(), &options);
    let refusal = refusal(&ran);
    assert_eq!(refusal.code, READ_OVER_LIMIT_CODE);
    assert!(
        refusal.detail.contains("limits.max_response_bytes (10)"),
        "{}",
        refusal.detail
    );
}

#[test]
fn a_table_read_whole_past_a_limit_is_refused_with_the_limit() {
    let mut whole = spread(Column::Integer, &[(1, 11)]);
    whole.column = None;
    let ran = run(&[whole], &Committed::default(), &Options::new(limits(10)));
    let refusal = refusal(&ran);
    assert_eq!(refusal.code, READ_OVER_LIMIT_CODE);
    assert!(
        refusal.detail.contains("limits.max_records (10)"),
        "{}",
        refusal.detail
    );
    assert_eq!(ran.sink.refused.len(), 1);
    assert!(ran.sink.left.is_empty());
    let class = crate::execution::retry_class(None, Some(refusal.code));
    assert!(!crate::execution::is_retryable(class));
}

#[test]
fn a_sample_stops_at_its_pages_and_leaves_no_work() {
    let rows: Vec<(i64, usize)> = (1..=2000).map(|at| (at, 1)).collect();
    let mut options = Options::new(limits(100_000));
    options.mode = Mode::Sample { pages: 1 };
    let ran = run(
        &[spread(Column::Integer, &rows)],
        &Committed::default(),
        &options,
    );
    let report = &ran.result.as_ref().unwrap().report;
    assert_eq!((report.records, report.pages), (PAGE_ROWS, 1));
    assert!(!report.windows_remaining);
}

#[test]
fn streams_share_the_limit_and_each_reaches_its_end() {
    let tables = [
        spread(
            Column::Integer,
            &(1..=25).map(|at| (at, 1)).collect::<Vec<_>>(),
        ),
        spread(Column::Time, &[(1, 3), (2, 9), (3, 9)]),
        spread(Column::Integer, &[(1, 2)]),
    ];
    let options = Options::new(limits(10));
    // The first stream takes all of the first run: the others keep the position they had.
    let ran = run(&tables, &Committed::default(), &options);
    let outcome = ran.result.as_ref().unwrap();
    assert_eq!(outcome.next_cursor_states.len(), 1);
    assert_eq!(ran.sink.left, [0, 1, 2]);
    let (committed, _) = chain(&tables, &options);
    assert_each_row_once(&tables, &committed);
}

#[test]
fn the_tables_read_whole_come_before_the_ones_that_can_go_on() {
    let stream = |source_index, source_mode| SelectedStreamDescriptor {
        source_index,
        stream_key: format!("stream_{source_index}"),
        source_mode,
        primary_key_paths: Vec::new(),
        cursor_field: None,
    };
    let ordered = TableRead::order(&[
        stream(0, SourceSyncMode::Incremental),
        stream(1, SourceSyncMode::FullRefresh),
        stream(2, SourceSyncMode::Incremental),
        stream(3, SourceSyncMode::FullRefresh),
    ]);
    let indexes: Vec<usize> = ordered.iter().map(|stream| stream.source_index).collect();
    assert_eq!(indexes, [1, 3, 0, 2]);
}

#[test]
fn a_stream_left_without_room_keeps_the_rows_it_remembers() {
    // Both streams are read; then the first grows, and takes the room of a whole run.
    let mut tables = vec![
        spread(Column::Integer, &[(1, 1)]),
        spread(Column::Time, &[(1, 3)]),
    ];
    let options = Options::new(limits(10));
    let mut committed = Committed::default();
    assert!(!committed.commit(&run(&tables, &committed.clone(), &options)));
    let remembered = committed.boundaries[&1].clone();
    assert_eq!(remembered.len(), 3);
    for at in 2..=12 {
        tables[0].rows.push((at, 100 + at));
    }
    tables[1].rows.push((10, 200));
    assert!(committed.commit(&run(&tables, &committed.clone(), &options)));
    assert_eq!(committed.boundaries[&1], remembered);
    while committed.commit(&run(&tables, &committed.clone(), &options)) {}
    assert_each_row_once(&tables, &committed);
}

#[test]
fn the_soft_stop_ends_a_part_before_the_deadline() {
    let rows: Vec<(i64, usize)> = (1..=3000).map(|at| (at, 1)).collect();
    let tables = [spread(Column::Integer, &rows)];
    let mut options = Options::new(limits(100_000));
    // Each look at the clock takes 0.1 of 60 seconds.
    options.tick = Duration::from_millis(100);
    let ran = run(&tables, &Committed::default(), &options);
    let report = &ran.result.as_ref().unwrap().report;
    assert!(report.windows_remaining);
    assert!((400..500).contains(&report.records), "{}", report.records);
    assert_eq!(ran.sink.soft, [0]);
    let (committed, runs) = chain(&tables, &options);
    assert!(runs > 2);
    assert_each_row_once(&tables, &committed);
}

#[test]
fn a_server_that_gives_its_first_row_late_does_not_end_the_run_after_it() {
    let rows: Vec<(i64, usize)> = (1..=300).map(|at| (at, 1)).collect();
    let tables = [spread(Column::Integer, &rows)];
    let mut options = Options::new(limits(100_000));
    options.tick = Duration::from_millis(1);
    // Past the soft stop of 60 seconds.
    options.begins = Duration::from_secs(50);
    let mut committed = Committed::default();
    let ran = run(&tables, &committed, &options);
    assert_eq!(ran.result.as_ref().unwrap().report.records, 300);
    assert!(!committed.commit(&ran));
}

#[test]
fn a_null_or_a_value_of_another_kind_stops_the_read() {
    let options = Options::new(limits(10));
    for (column, holds, code) in [
        (
            Column::Integer,
            json!(null),
            Some(crate::execution::CURSOR_NULL_CODE),
        ),
        (
            Column::Time,
            json!(null),
            Some(crate::execution::CURSOR_NULL_CODE),
        ),
        (Column::Integer, json!("7"), None),
        (Column::Time, json!(7), None),
    ] {
        let mut table = spread(column, &[(1, 2)]);
        table.holds = Some(holds);
        let ran = run(&[table], &Committed::default(), &options);
        match code {
            Some(code) => assert_eq!(refusal(&ran).code, code),
            None => assert!(matches!(ran.result, Err(ExecutionError::Response))),
        }
        assert!(ran.sink.pages.is_empty());
    }
}

#[test]
fn a_server_that_orders_the_column_otherwise_is_read_whole_or_not_at_all() {
    // The statement of this table gives the rows as they are held.
    let mut table = spread(Column::Integer, &[(3, 4), (1, 4), (2, 4)]);
    table.unordered = true;
    let ran = run(
        &[table.clone()],
        &Committed::default(),
        &Options::new(limits(12)),
    );
    let outcome = ran.result.as_ref().unwrap();
    assert_eq!(outcome.report.records, 12);
    assert_eq!(outcome.next_cursor_states[&0], json!(3));
    let ran = run(&[table], &Committed::default(), &Options::new(limits(10)));
    assert_eq!(refusal(&ran).code, READ_OVER_LIMIT_CODE);
}

#[test]
fn a_chain_ends_at_the_requests_a_run_may_make_and_reads_each_row_once() {
    // Values of a few rows, then one of more than a run holds in memory, then a few again: the
    // large one is measured first and then read again, which takes its answers twice.
    let mut groups: Vec<(i64, usize)> = (1..=40).map(|at| (at, 100)).collect();
    groups.push((41, 9_000));
    groups.extend((42..=60).map(|at| (at, 100)));
    for column in [Column::Integer, Column::Time] {
        let tables = [spread(column, &groups)];
        for requests in 19..=70 {
            let options = Options {
                answer: Some(1_000),
                ..Options::new(Limits {
                    requests,
                    ..limits(100_000)
                })
            };
            let ran = run(&tables, &Committed::default(), &options);
            assert!(ran.result.is_ok(), "{requests} requests");
            let (committed, _) = chain(&tables, &options);
            assert_each_row_once(&tables, &committed);
        }
    }
}

#[test]
fn a_run_without_the_requests_to_read_again_ends_before_the_large_value() {
    // The large value begins with the fifth answer and ends in the thirteenth: to measure it and
    // read it again takes 22 requests, and 2 more the rest of the table.
    let mut groups: Vec<(i64, usize)> = (1..=40).map(|at| (at, 100)).collect();
    groups.push((41, 8_500));
    groups.extend((42..=60).map(|at| (at, 100)));
    let tables = [spread(Column::Integer, &groups)];
    for requests in 19..=24 {
        let options = Options {
            answer: Some(1_000),
            ..Options::new(Limits {
                requests,
                ..limits(100_000)
            })
        };
        let ran = run(&tables, &Committed::default(), &options);
        let outcome = ran.result.as_ref().unwrap();
        let reached = match requests {
            ..22 => 40,
            // The thirteenth answer also holds the five values after the large one. That the
            // last of them is complete is not known yet.
            22 => 45,
            23 => 55,
            _ => 60,
        };
        assert_eq!(outcome.next_cursor_states[&0], json!(reached), "{requests}");
        assert_eq!(ran.statements, 1);
        let (committed, _) = chain(&tables, &options);
        assert_each_row_once(&tables, &committed);
    }
}

#[test]
fn a_value_that_needs_more_requests_than_a_run_may_make_is_refused() {
    let tables = [spread(Column::Integer, &[(1, 9_500)])];
    let options = Options {
        answer: Some(1_000),
        ..Options::new(Limits {
            requests: 5,
            ..limits(100_000)
        })
    };
    let ran = run(&tables, &Committed::default(), &options);
    let refusal = refusal(&ran);
    assert_eq!(refusal.code, VALUE_OVER_LIMIT_CODE);
    assert!(
        refusal.detail.contains("limits.max_requests (5)"),
        "{}",
        refusal.detail
    );
    assert!(ran.sink.pages.is_empty());
}

#[test]
fn no_error_of_the_destination_lets_a_stream_end() {
    let rows: Vec<(i64, usize)> = (1..=1_500).map(|at| (at, 2)).collect();
    let tables = [spread(Column::Integer, &rows)];
    for error in [
        ExecutionError::Budget,
        ExecutionError::Sink,
        ExecutionError::Cancelled,
    ] {
        for (answer, records) in [(None, 100_000), (None, 2_000), (Some(500), 2_000)] {
            for page in 0..3 {
                let options = Options {
                    answer,
                    fails: Some((page, error.clone())),
                    ..Options::new(limits(records))
                };
                let ran = run(&tables, &Committed::default(), &options);
                assert_eq!(ran.result.err(), Some(error.clone()));
            }
        }
    }
}

#[test]
fn rows_deleted_while_a_large_value_is_read_twice_repeat_none_of_the_others() {
    for column in [Column::Integer, Column::Time] {
        let mut tables = vec![spread(column, &[(1, 5), (2, 7), (3, HELD_ROWS + 10)])];
        let options = Options::new(limits(100_000));
        let mut committed = Committed::default();
        let ran = run_with(&mut tables, &committed, &options, &mut |tables| {
            tables[0].rows.truncate(12);
        });
        assert_eq!(ran.result.as_ref().unwrap().report.records, 12);
        committed.commit(&ran);
        let scale = if column == Column::Time { 10 } else { 1 };
        tables[0].rows.push((3 * scale, 100));
        while committed.commit(&run(&tables, &committed.clone(), &options)) {}
        assert_each_row_once(&tables, &committed);
    }
}

#[test]
fn a_value_that_was_only_counted_is_not_passed_when_its_rows_are_gone() {
    // The rows at 4 are counted with the large value and deleted before it is read again, so the
    // run reads none of them, and the rows written at 4 later are still to come.
    for column in [Column::Integer, Column::Time] {
        let scale = if column == Column::Time { 10 } else { 1 };
        let mut tables = vec![spread(
            column,
            &[(1, 5), (2, HELD_ROWS + 10), (3, 3), (4, 20)],
        )];
        let options = Options::new(limits(100_000));
        let mut committed = Committed::default();
        let ran = run_with(&mut tables, &committed, &options, &mut |tables| {
            tables[0].rows.retain(|(at, _)| *at != 4 * scale);
        });
        assert_eq!(ran.statements, 2);
        assert!(!committed.commit(&ran));
        assert_each_row_once(&tables, &committed);
        for id in 0..3 {
            tables[0].rows.push((4 * scale, 100_000 + id));
        }
        assert!(!committed.commit(&run(&tables, &committed.clone(), &options)));
        assert_each_row_once(&tables, &committed);
    }
}

#[test]
fn a_second_reading_that_stops_early_passes_no_value_that_was_only_counted() {
    // 5 and 9 are counted, and 10 does not fit. The second reading stops at 10 and does not meet
    // the rows that were deleted: it ends after 5, or after 1 when those of 5 are gone too.
    for gone in [vec![9], vec![5, 9]] {
        let groups = [(1, 1), (5, 10), (9, 1), (10, 14)];
        let mut tables = vec![spread(Column::Integer, &groups)];
        let mut options = Options::new(limits(15));
        options.small = true;
        let mut committed = Committed::default();
        let ran = run_with(&mut tables, &committed, &options, &mut |tables| {
            tables[0].rows.retain(|(at, _)| !gone.contains(at));
        });
        assert_eq!(ran.statements, 2);
        assert!(committed.commit(&ran));
        for (id, at) in gone.iter().enumerate() {
            tables[0].rows.push((*at, 100_000 + id as i64));
        }
        while committed.commit(&run(&tables, &committed.clone(), &options)) {}
        assert_each_row_once(&tables, &committed);
    }
}

#[test]
fn a_run_asks_whether_it_may_go_on_while_it_passes_rows_it_has_handed_over() {
    let mut groups: Vec<(i64, usize)> = (1..=20_000).map(|at| (at, 1)).collect();
    groups.push((20_001, HELD_ROWS + 800));
    let tables = [spread(Column::Integer, &groups)];
    let ran = run(
        &tables,
        &Committed::default(),
        &Options::new(limits(100_000)),
    );
    assert_eq!((ran.result.is_ok(), ran.statements), (true, 2));
    // Both statements give 28,992 rows. But for the ones held in memory, no 512 of them pass
    // without a look.
    let looks = (2 * 28_992 - HELD_ROWS) / PAGE_ROWS;
    assert!(ran.looks >= looks, "{} of {looks}", ran.looks);
}

#[test]
fn a_stream_without_room_after_a_table_read_whole_is_not_told_that_its_values_are_large() {
    let mut whole = spread(Column::Integer, &[(1, 10)]);
    whole.column = None;
    let tables = [whole, spread(Column::Integer, &[(1, 7), (2, 7)])];
    let ran = run(&tables, &Committed::default(), &Options::new(limits(10)));
    let refusal = refusal(&ran);
    assert_eq!(refusal.code, READ_OVER_LIMIT_CODE);
    for part in ["left it no room", "limits.max_records (10)"] {
        assert!(refusal.detail.contains(part), "{part}: {}", refusal.detail);
    }
}

#[test]
fn a_large_value_goes_straight_to_the_sink_while_nothing_else_is_read() {
    for column in [Column::Integer, Column::Time] {
        for answer in [None, Some(1_000)] {
            let tables = [spread(column, &[(1, 90_000)])];
            let options = Options {
                answer,
                ..Options::new(Limits {
                    pages: 200,
                    requests: 90,
                    ..limits(90_000)
                })
            };
            let ran = run(&tables, &Committed::default(), &options);
            let report = &ran.result.as_ref().unwrap().report;
            assert_eq!((report.records, ran.statements), (90_000, 1));
            assert!(!report.windows_remaining);

            // One row less than the value has: the run fails, as it has nothing to commit.
            let options = Options {
                limits: Limits {
                    records: 89_999,
                    ..options.limits
                },
                ..options
            };
            let ran = run(&tables, &Committed::default(), &options);
            assert_eq!(refusal(&ran).code, VALUE_OVER_LIMIT_CODE);
        }
    }
}

#[test]
fn a_large_value_after_others_is_read_once_when_the_rest_of_the_rows_is_known_to_fit() {
    let tables = [spread(
        Column::Time,
        &[(1, 30_000), (2, 30_000), (3, 30_000)],
    )];
    for (answer, totals, statements) in [(None, true, 1), (None, false, 2), (Some(1_000), true, 1)]
    {
        let options = Options {
            answer,
            totals,
            ..Options::new(Limits {
                pages: 200,
                requests: 90,
                ..limits(90_000)
            })
        };
        let ran = run(&tables, &Committed::default(), &options);
        let report = &ran.result.as_ref().unwrap().report;
        assert_eq!((report.records, ran.statements), (90_000, statements));
        assert!(!report.windows_remaining);
    }
    // With less room than that the run ends before the value that does not fit.
    for answer in [None, Some(1_000)] {
        for (records, requests, pages) in [
            (89_999, 1_000, 200),
            (100_000, 89, 200),
            (100_000, 1_000, 89),
        ] {
            let options = Options {
                answer,
                totals: true,
                ..Options::new(Limits {
                    requests,
                    pages,
                    ..limits(records)
                })
            };
            let (committed, runs) = chain(&tables, &options);
            // A server makes no requests, and each date takes 59 of its smaller pages.
            let expected = match (answer, requests, pages) {
                (None, 89, _) => 1,
                (None, _, 89) => 3,
                _ => 2,
            };
            assert_eq!(runs, expected);
            assert_each_row_once(&tables, &committed);
        }
    }
}

/// Rows of `before.1` bytes with a value each, `before.0` of them, and then one value of `large.0`
/// rows of `large.1` bytes.
fn larger_rows_after(before: (i64, usize), large: (usize, usize)) -> Table {
    let mut groups: Vec<(i64, usize)> = (1..=before.0).map(|at| (at, 1)).collect();
    groups.push((before.0 + 1, large.0));
    Table {
        sizes: Some((before.0, before.1, large.1)),
        ..spread(Column::Integer, &groups)
    }
}

#[test]
fn a_large_value_with_larger_rows_than_the_ones_before_it_is_read_by_the_next_run() {
    let wide = || Limits {
        pages: 1_000,
        ..limits(100_000)
    };
    for (before, large, limited) in [
        ((32_000, 160), (18_000, 3_500), Limits::default()),
        ((32_000, 160), (18_000, 3_600), Limits::default()),
        ((25_000, 160), (18_000, 3_650), Limits::default()),
        (
            (40_000, 60),
            (15_000, 840),
            Limits {
                total_bytes: 13_000_000,
                ..wide()
            },
        ),
        // The pages end at their bytes, before they have all their rows.
        (
            (30_000, 60),
            (12_000, 9_040),
            Limits {
                pages: 85,
                response_bytes: 2_000_000,
                total_bytes: 400_000_000,
                ..wide()
            },
        ),
    ] {
        let tables = [larger_rows_after(before, large)];
        for totals in [false, true] {
            let options = Options {
                totals,
                ..Options::new(limited.clone())
            };
            let (committed, runs) = chain(&tables, &options);
            assert_eq!(runs, 2, "{before:?} {large:?} {totals}");
            assert_each_row_once(&tables, &committed);
        }
    }
}

#[test]
fn a_large_value_that_a_slow_destination_cannot_take_in_time_is_read_by_the_next_run() {
    // The value takes 48 or 56 of the 60 seconds, after others that took 16 pages.
    let mut groups: Vec<(i64, usize)> = (1..=HELD_ROWS as i64).map(|at| (at, 1)).collect();
    groups.push((9_000, 40 * PAGE_ROWS));
    let tables = [spread(Column::Integer, &groups)];
    for (write, expected) in [(100, 1), (1_200, 2), (1_400, 2)] {
        for totals in [false, true] {
            let options = Options {
                totals,
                write: Duration::from_millis(write),
                ..Options::new(limits(100_000))
            };
            let (committed, runs) = chain(&tables, &options);
            assert_eq!(runs, expected, "{write} {totals}");
            assert_each_row_once(&tables, &committed);
        }
    }
}

#[test]
fn a_large_value_read_twice_leaves_out_the_rows_the_last_run_delivered() {
    // The second stream goes on at the instant its last run ended with, which has grown large,
    // and the first has something to commit, so the instant is measured first.
    let mut tables = vec![
        spread(Column::Integer, &[(1, 1)]),
        spread(Column::Time, &[(1, 3)]),
    ];
    let options = Options::new(limits(100_000));
    let mut committed = Committed::default();
    assert!(!committed.commit(&run(&tables, &committed.clone(), &options)));
    assert_eq!(committed.boundaries[&1].len(), 3);
    tables[0].rows.push((2, 100));
    for id in 0..HELD_ROWS as i64 + 10 {
        tables[1].rows.push((10, 1_000 + id));
    }
    let ran = run(&tables, &committed, &options);
    assert_eq!(ran.statements, 3);
    assert!(!committed.commit(&ran));
    assert_each_row_once(&tables, &committed);
}

#[test]
fn rows_that_push_a_measured_value_out_of_the_statement_fail_the_run() {
    let big = HELD_ROWS + 10;
    let mut tables = vec![spread(Column::Integer, &[(1, 2), (5, big)])];
    let options = Options::new(limits(big + 5));
    // The second statement has the room of the first: ten rows more before the value take the
    // place of its last ones.
    let ran = run_with(
        &mut tables,
        &Committed::default(),
        &options,
        &mut |tables| {
            for id in 0..10 {
                tables[0].rows.push((1, 1_000_000 + id));
            }
        },
    );
    assert_eq!(ran.result.err(), Some(ExecutionError::Budget));
}

#[test]
fn a_value_is_not_measured_for_longer_than_it_takes_to_read_it_again() {
    // The clock moves with each look at it, and a run has 60 seconds. The large value fits in a
    // run of its own, and is not read to its end even once in what the first rows leave.
    let tables = [spread(
        Column::Integer,
        &[(1, 23 * PAGE_ROWS), (2, 30 * PAGE_ROWS)],
    )];
    let mut options = Options::new(limits(100_000));
    options.tick = Duration::from_millis(600);
    let ran = run(&tables, &Committed::default(), &options);
    let outcome = ran.result.as_ref().unwrap();
    assert_eq!((outcome.report.records, ran.statements), (11_776, 1));
    assert_eq!(outcome.next_cursor_states[&0], json!(1));
    assert_eq!((&ran.sink.left, &ran.sink.soft), (&vec![0], &vec![0]));
    // The next run begins with the value, and reads it once.
    let (committed, runs) = chain(&tables, &options);
    assert_eq!(runs, 2);
    assert_each_row_once(&tables, &committed);

    // A value can end before the run looks at the time once more.
    let tables = [spread(Column::Integer, &[(1, 1), (2, 20)])];
    options.small = true;
    options.tick = Duration::from_secs(10);
    let ran = run(&tables, &Committed::default(), &options);
    let outcome = ran.result.as_ref().unwrap();
    assert_eq!((outcome.report.records, ran.statements), (1, 1));
    assert_eq!((&ran.sink.left, &ran.sink.soft), (&vec![0], &vec![0]));
}

#[test]
fn a_value_that_is_slow_to_write_is_left_when_only_reading_it_again_is_in_time() {
    // To count the large value takes about 18 of the 60 seconds, and to read it again and write it
    // about 45. So the run ends before the value, and does not fail at its deadline.
    let tables = [spread(
        Column::Integer,
        &[(1, 2 * PAGE_ROWS), (2, 18 * PAGE_ROWS)],
    )];
    let mut options = Options::new(limits(100_000));
    options.tick = Duration::from_millis(400);
    options.write = Duration::from_millis(1_500);
    for (deadline, expected) in [(60, 2), (120, 1)] {
        options.limits.elapsed = Duration::from_secs(deadline);
        let (committed, runs) = chain(&tables, &options);
        assert_eq!(runs, expected, "{deadline} seconds");
        assert_each_row_once(&tables, &committed);
    }
}

/// Nothing came twice, and no row lies before the committed position without having been read.
fn check_passed(tables: &[Table], committed: &Committed, what: &str) {
    let read: std::collections::BTreeSet<_> = committed.ids.iter().copied().collect();
    assert_eq!(read.len(), committed.ids.len(), "{what}: a row came twice");
    for (index, table) in tables.iter().enumerate() {
        let Some(state) = committed.states.get(&index) else {
            continue;
        };
        for (cursor, id) in &table.rows {
            let passed = match state.as_str() {
                None => *cursor <= state.as_i64().unwrap(),
                Some(at) => time(*cursor) < parse_cursor_time(at).unwrap(),
            };
            assert!(
                !passed || read.contains(&(index, *id)),
                "{what}: row {id} of stream {index} was passed and not read"
            );
        }
    }
}

/// Three rows, the first at the last time of the table or after its last number.
fn write_after_the_last(table: &mut Table, id: &mut i64) {
    let after = i64::from(table.column == Some(Column::Integer));
    let last = table.rows.iter().map(|row| row.0).max().unwrap_or(0);
    for more in 0..3 {
        *id += 1;
        table.rows.push((last + after + more * 10, *id));
    }
}

#[test]
fn chains_of_every_shape_read_each_row_once_and_what_fits_in_one_run() {
    let mut numbers = Numbers(0x9e37_79b9_7f4a_7c15);
    let (mut complete, mut twice) = (0, 0);
    for case in 0..4_000 {
        let n = &mut numbers;
        let records = 4 + n.below(60);
        let mut id = 0;
        let mut tables: Vec<Table> = (0..=n.below(3))
            .map(|_| {
                let column = [Column::Integer, Column::Time][n.below(2)];
                let scale = if column == Column::Time { 10 } else { 1 };
                let mut at = 0;
                let mut groups = Vec::new();
                for _ in 0..n.below(25) {
                    at += scale * (1 + n.below(4) as i64);
                    let most = [records, 1 + records / 2, 4, 4][n.below(4)];
                    groups.push((at, 1 + n.below(most)));
                }
                let mut table = table(column, &groups);
                for row in &mut table.rows {
                    id += 1;
                    row.1 = id;
                }
                table
            })
            .collect();
        let mut options = Options::new(limits(records));
        options.small = true;
        options.totals = n.below(2) == 0;
        let plain = n.below(3) == 0;
        if n.below(2) == 0 {
            options.answer = Some(1 + n.below(9));
            options.limits.requests = 3 + n.below(60);
        }
        if !plain {
            match n.below(4) {
                0 => options.limits.total_bytes = 70 * (1 + n.below(2 * records)),
                1 => options.limits.response_bytes = 75 * (1 + n.below(30)),
                2 => options.limits.pages = 1 + n.below(20),
                _ => options.tick = Duration::from_millis(1 + n.below(1_500) as u64),
            }
        }
        // Rows are written to one table while a value is read twice, and between two runs.
        let writes = n.below(3) == 0;
        let mut committed = Committed::default();
        for turn in 0.. {
            let what = format!("case {case}, run {turn}");
            assert!(turn < 2_000, "{what}: the chain does not end");
            let left: Vec<usize> = (0..tables.len())
                .map(|index| {
                    let state = committed.states.get(&index);
                    tables[index].select(state, None).len()
                })
                .collect();
            let which = n.below(tables.len());
            let before = id;
            let ran = run_with(&mut tables, &committed, &options, &mut |tables| {
                if writes && turn < 5 {
                    write_after_the_last(&mut tables[which], &mut id);
                }
            });
            twice += usize::from(ran.statements > tables.len());
            let changed = id > before;
            let fits = plain
                && left.iter().sum::<usize>() <= records
                && options.answer.is_none_or(|size| {
                    left.iter().map(|rows| rows.div_ceil(size)).sum::<usize>()
                        <= options.limits.requests
                });
            let outcome = match &ran.result {
                Ok(outcome) => outcome,
                // A limit that one value or the first row does not fit in.
                Err(ExecutionError::SourceRefused(_)) if !fits => break,
                // The time of a run that had nothing to commit, or a table that changed.
                Err(ExecutionError::Deadline) if !options.tick.is_zero() => break,
                Err(ExecutionError::Budget) if changed => continue,
                Err(error) => panic!("{what}: {error}"),
            };
            if fits && options.totals && !changed {
                assert!(!outcome.report.windows_remaining, "{what}: it all fits");
            }
            let more = committed.commit(&ran);
            check_passed(&tables, &committed, &what);
            if !more && !changed {
                assert_each_row_once(&tables, &committed);
                complete += 1;
                if !writes || turn >= 5 {
                    break;
                }
                write_after_the_last(&mut tables[which], &mut id);
            }
        }
    }
    // The shapes are not all refused, and the rules of the second reading are met.
    assert!(complete > 2_000 && twice > 300, "{complete}, {twice}");
}

#[test]
fn a_chain_ends_beside_a_stream_that_always_has_rows_to_read() {
    // The state of a date cursor remembers 256 rows of an instant. The first table ends with more
    // rows of one, which fill a run and come again in each run that reads the table.
    let tables = [
        spread(Column::Time, &[(1, 300)]),
        spread(
            Column::Integer,
            &(1..=3_000).map(|at| (at, 1)).collect::<Vec<_>>(),
        ),
    ];
    let options = Options::new(limits(300));
    let mut committed = Committed::default();
    for runs in 1..=20 {
        let ran = run(&tables, &committed, &options);
        assert!(ran.result.is_ok(), "run {runs}");
        if !committed.commit(&ran) {
            assert_eq!(runs, 11);
            assert_each_row_once(&tables, &committed);
            return;
        }
        // As `clyote run pipeline NAME --max-runs` does.
        committed.left_out.extend(&ran.ended);
    }
    panic!("the chain does not end");
}
