//! Commits between two pages of a stream marked `oldest_first`: only once the next page is newer
//! than every record read, never inside a page, never behind where the run began, and no more
//! once a record comes out of order.
use super::*;
use crate::commit::{CursorCheckpoint, CursorStateKind};
use crate::cursor_notes::{CursorNote, CursorNoteKind};

/// Each request takes longer than rows of a table wait for a commit, so one is due at every
/// place the run may commit.
const EACH: Duration = Duration::from_secs(61);

/// Answers each request with the next page, as JSON or, `lines`, as a body read as it arrives.
struct Source {
    pages: VecDeque<String>,
    clock: Arc<Mutex<Duration>>,
    lines: bool,
}

impl Source {
    fn next(&mut self) -> Result<String> {
        *self
            .clock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) += EACH;
        self.pages.pop_front().ok_or(ExecutionError::Http)
    }
}

impl HttpPort for Source {
    fn send(&mut self, _: &HttpRequest, _: usize, _: Duration) -> Result<HttpResponse> {
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: self.next()?.into_bytes(),
        })
    }

    fn send_streaming(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpStreamResponse> {
        Ok(HttpStreamResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: Box::new(std::io::Cursor::new(self.next()?.into_bytes())),
        })
    }

    fn streams_bodies(&self) -> bool {
        self.lines
    }
}

/// The ids written and, for each commit, the checkpoint and how many rows were written by then.
#[derive(Default)]
pub(super) struct Committing {
    pub(super) ids: Vec<u64>,
    pub(super) commits: Vec<(CursorCheckpoint, usize)>,
    /// The sink cannot drop the rows it has not committed.
    pub(super) keeps_rows: bool,
    /// The sink hands its commits to the run's control store.
    pub(super) staged: bool,
    /// The unit after this many is refused, as a quality check refuses one.
    pub(super) refuses_after: Option<usize>,
    /// Every commit after this many fails.
    pub(super) fails_after: Option<usize>,
    pub(super) units: usize,
}

impl RecordSink for Committing {
    fn page(&mut self, _: usize, records: &[Value]) -> Result<()> {
        self.ids
            .extend(records.iter().map(|record| record["id"].as_u64().unwrap()));
        Ok(())
    }

    fn wants_checkpoints(&self) -> bool {
        true
    }

    fn checkpoint(
        &mut self,
        _: usize,
        checkpoint: &CursorCheckpoint,
        _: Option<u64>,
    ) -> Result<Option<u64>> {
        if self
            .fails_after
            .is_some_and(|after| self.commits.len() >= after)
        {
            return Err(ExecutionError::Sink);
        }
        self.commits.push((checkpoint.clone(), self.ids.len()));
        Ok(Some(self.commits.len() as u64))
    }

    fn take_checkpoint_objects(
        &mut self,
        _: usize,
    ) -> Result<Option<Vec<crate::commit::ObjectRef>>> {
        if self.refuses_after.is_some_and(|after| self.units >= after) {
            return Err(ExecutionError::QualityCheckFailed);
        }
        self.units += 1;
        Ok(self.staged.then(Vec::new))
    }

    fn discard_uncommitted(&mut self, _: usize) -> Result<bool> {
        if self.keeps_rows {
            return Ok(false);
        }
        self.ids
            .truncate(self.commits.last().map_or(0, |(_, rows)| *rows));
        Ok(true)
    }
}

impl Committing {
    /// The cursor, the rows written and the rows counted at the cursor of every commit.
    fn made(&self) -> Vec<(Value, usize, u32)> {
        self.commits
            .iter()
            .map(|(checkpoint, rows)| {
                (
                    checkpoint.value.clone(),
                    *rows,
                    checkpoint.boundary_records.values().sum(),
                )
            })
            .collect()
    }
}

pub(super) fn plan_of(
    cursor: Value,
    page_size: u64,
    edit: impl FnOnce(&mut Value),
) -> ExecutionPlan {
    let (mut source, mut pipeline) = documents();
    source["streams"][0]["schema_source"]["schema"]["properties"]["date"] =
        json!({"type":"string"});
    source["streams"][0]["cursor_sync"] = cursor;
    source["streams"][0]["reader"]["paging_rule"] = paginator("PageNumberPaging");
    source["streams"][0]["reader"]["paging_rule"]["paging_mode"]["page_size"] = json!(page_size);
    edit(&mut source);
    pipeline["streams"][0]["sync_mode"] = json!("incremental");
    let mut plan = compile(&source, &pipeline).unwrap();
    let identity = crate::mapping::Mapper::compile(
        &json!({"type":"object","properties":{"id":{"type":"integer"},"date":{"type":"string"}}}),
        "avro",
    )
    .unwrap()
    .identity();
    plan.set_destination_contract(identity, vec![crate::commit::WriteMode::Append])
        .unwrap();
    plan.set_cursor_identity(crate::commit::CursorIdentity {
        manifest_version: "test".into(),
        manifest_sha256: "a".repeat(64),
        cursor_definition_sha256: "b".repeat(64),
        cursor_meaning: None,
    });
    plan
}

pub(super) fn dated() -> Value {
    json!({
        "type":"DatetimeCursor","cursor_field":"date","datetime_format":"%Y-%m-%d",
        "start_datetime":"2026-09-01","oldest_first":true,
        "start_time_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"start"}
    })
}

/// One page of the source for each list of `(id, day of September)`.
fn pages(pages: &[&[(u64, u32)]]) -> Vec<String> {
    pages
        .iter()
        .map(|page| {
            let items: Vec<Value> = page
                .iter()
                .map(|(id, day)| json!({"id":id,"date":format!("2026-09-{day:02}")}))
                .collect();
            json!({ "items": items }).to_string()
        })
        .collect()
}

fn read(
    plan: &ExecutionPlan,
    pages: Vec<String>,
    states: BTreeMap<usize, Value>,
    lines: bool,
) -> (Result<ExecutionOutcome>, Committing, Vec<CursorNote>) {
    read_within(plan, pages, states, lines, &limits())
}

/// The defaults with a deadline no test reaches.
pub(super) fn limits() -> Limits {
    Limits {
        elapsed: Duration::from_secs(10_000),
        ..Limits::default()
    }
}

fn read_within(
    plan: &ExecutionPlan,
    pages: Vec<String>,
    states: BTreeMap<usize, Value>,
    lines: bool,
    limits: &Limits,
) -> (Result<ExecutionOutcome>, Committing, Vec<CursorNote>) {
    let clock = Arc::new(Mutex::new(Duration::ZERO));
    let mut source = Source {
        pages: pages.into(),
        clock: Arc::clone(&clock),
        lines,
    };
    let mut sink = Committing::default();
    let _ = crate::cursor_notes::take();
    let outcome = plan.execute_with_cursor_state(
        &mut source,
        &mut Secrets::default(),
        &mut SharedTime(clock),
        &mut sink,
        limits,
        Mode::Extract,
        &BTreeMap::new(),
        states,
        true,
        None,
        None,
    );
    // Every plan here counts its pages, which has a note of its own (`cursor_values`).
    let notes = crate::cursor_notes::take()
        .into_iter()
        .filter(|note| note.kind != CursorNoteKind::CountedPages)
        .collect();
    (outcome, sink, notes)
}

/// A run over `days` of two records a page with no committed cursor.
fn run(days: &[&[(u64, u32)]]) -> (Result<ExecutionOutcome>, Committing, Vec<CursorNote>) {
    read(
        &plan_of(dated(), 2, |_| {}),
        pages(days),
        BTreeMap::new(),
        false,
    )
}

#[test]
fn a_page_commit_waits_for_the_end_of_an_equal_group() {
    let (outcome, sink, notes) = run(&[&[(1, 1), (2, 2)], &[(3, 2), (4, 2)], &[(5, 3)]]);
    let outcome = outcome.unwrap();
    // The second page goes on with the second day: only the third one closes it.
    assert_eq!(sink.made(), [(json!("2026-09-02"), 4, 3)]);
    assert_eq!(sink.ids, [1, 2, 3, 4, 5]);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-03"));
    assert!(notes.is_empty(), "{notes:?}");
}

#[test]
fn an_exclusive_lower_bound_loses_no_equal_row() {
    let days: [&[(u64, u32)]; 3] = [&[(1, 1), (2, 1)], &[(3, 1), (4, 2)], &[(5, 3)]];
    let (outcome, sink, _) = run(&days);
    outcome.unwrap();
    assert_eq!(sink.commits.len(), 1);
    for (checkpoint, rows) in &sink.commits {
        // A source asked for the records after the cursor gives none dated at or before it:
        // every such record was written by then.
        let cursor = checkpoint.value.as_str().unwrap();
        for (id, day) in days.iter().flat_map(|page| page.iter()) {
            if format!("2026-09-{day:02}").as_str() <= cursor {
                assert!(sink.ids[..*rows].contains(id), "{id} at {cursor}");
            }
        }
    }
}

#[test]
fn a_group_larger_than_the_run_is_never_split() {
    let (outcome, sink, _) = run(&[&[(1, 2), (2, 2)], &[(3, 2), (4, 2)], &[(5, 2)]]);
    outcome.unwrap();
    assert!(sink.commits.is_empty(), "{:?}", sink.made());
    assert_eq!(sink.ids, [1, 2, 3, 4, 5]);
}

#[test]
fn identical_rows_across_a_page_commit_are_both_kept() {
    let (outcome, sink, _) = run(&[&[(1, 1), (7, 2)], &[(7, 2), (8, 2)], &[(9, 3)]]);
    outcome.unwrap();
    assert_eq!(sink.ids, [1, 7, 7, 8, 9]);
    // Both copies are counted at the cursor, so a run that starts there writes neither again.
    assert_eq!(sink.made(), [(json!("2026-09-02"), 4, 3)]);
}

const UNSORTED: [&[(u64, u32)]; 4] = [&[(1, 1), (2, 2)], &[(3, 3), (4, 4)], &[(5, 5), (6, 1)], &[]];

#[test]
fn a_lower_cursor_stops_page_commits_and_puts_the_cursor_back() {
    let (outcome, sink, notes) = run(&UNSORTED);
    outcome.unwrap();
    assert_eq!(
        sink.made(),
        [(json!("2026-09-02"), 2, 1), (json!("2026-09-01"), 4, 1)]
    );
    assert_eq!(
        notes.iter().map(|note| note.kind).collect::<Vec<_>>(),
        [CursorNoteKind::NotSorted]
    );
    assert!(notes[0].message().contains("CLY-RUN-CURSOR-NOT-SORTED"));
}

/// Read `UNSORTED` into `sink`, with the run's control store when there is one.
fn read_unsorted(
    sink: &mut Committing,
    control: Option<&mut dyn LeaseSupervisor>,
) -> Result<ExecutionOutcome> {
    let clock = Arc::new(Mutex::new(Duration::ZERO));
    let mut source = Source {
        pages: pages(&UNSORTED).into(),
        clock: Arc::clone(&clock),
        lines: false,
    };
    let _ = crate::cursor_notes::take();
    plan_of(dated(), 2, |_| {}).execute_with_cursor_state(
        &mut source,
        &mut Secrets::default(),
        &mut SharedTime(clock),
        sink,
        &limits(),
        Mode::Extract,
        &BTreeMap::new(),
        BTreeMap::new(),
        true,
        control,
        None,
    )
}

#[test]
fn no_refused_unit_keeps_the_cursor_past_unread_rows() {
    let mut sink = Committing {
        refuses_after: Some(1),
        ..Committing::default()
    };
    read_unsorted(&mut sink, None).unwrap();
    // The cursor goes back though the unit being read would be refused: it is judged later.
    assert_eq!(
        sink.made(),
        [(json!("2026-09-02"), 2, 1), (json!("2026-09-01"), 4, 1)]
    );
}

/// The cursor and the number of objects of every commit the control store is asked for.
#[derive(Default)]
struct Pointer {
    commits: Vec<(Value, usize)>,
}

impl LeaseSupervisor for Pointer {
    fn before_effect(&mut self, _: DateTime<Utc>) -> Result<()> {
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

    fn commit_checkpoint(
        &mut self,
        _: &str,
        _: &crate::mapping::OutputIdentity,
        objects: Vec<crate::commit::ObjectRef>,
        checkpoint: &CursorCheckpoint,
        _: &dyn Fn() -> DateTime<Utc>,
        _: &dyn Fn() -> Option<Duration>,
    ) -> Result<Option<u64>> {
        self.commits.push((checkpoint.value.clone(), objects.len()));
        Ok(Some(self.commits.len() as u64))
    }
}

#[test]
fn the_cursor_goes_back_alone_where_the_control_store_publishes() {
    let mut sink = Committing {
        staged: true,
        ..Committing::default()
    };
    let mut control = Pointer::default();
    read_unsorted(&mut sink, Some(&mut control)).unwrap();
    assert_eq!(
        control.commits,
        [(json!("2026-09-02"), 0), (json!("2026-09-01"), 0)]
    );
    // The put-back took no unit from the sink: its rows wait for the next commit.
    assert_eq!(sink.units, 1);
}

#[test]
fn a_cursor_that_cannot_go_back_says_how_to_read_the_rows() {
    let mut sink = Committing {
        fails_after: Some(1),
        ..Committing::default()
    };
    let error = read_unsorted(&mut sink, None).err().unwrap();
    assert_eq!(error.primary_error(), &ExecutionError::Sink);
    let message = error.to_string();
    assert!(
        message.ends_with(
            "`clyote repair pipeline <pipeline>.items --from 2026-09-01T00:00:00Z --plan`"
        ),
        "{message}"
    );
    assert!(message.len() <= 160, "{message}");
}

#[test]
fn an_unsorted_source_still_ends_complete() {
    let (outcome, sink, _) = run(&UNSORTED);
    assert_eq!(outcome.unwrap().next_cursor_states[&0], json!("2026-09-05"));
    assert_eq!(sink.ids, [1, 2, 3, 4, 5, 6]);
}

#[test]
fn a_crash_after_the_cursor_went_back_loses_no_row() {
    // The source stops answering after the late record.
    let (outcome, sink, _) = run(&UNSORTED[..3]);
    assert!(outcome.is_err());
    let (cursor, _, _) = sink.made().pop().unwrap();
    // The next run reads from the start again, the late record with it.
    assert_eq!(cursor, json!("2026-09-01"));
}

#[test]
fn newest_first_marked_oldest_first_never_commits_a_page() {
    let (outcome, sink, notes) = run(&[&[(1, 5), (2, 4)], &[(3, 3), (4, 2)], &[(5, 1)]]);
    assert_eq!(outcome.unwrap().next_cursor_states[&0], json!("2026-09-05"));
    assert!(sink.commits.is_empty(), "{:?}", sink.made());
    assert_eq!(notes.len(), 1);
}

#[test]
fn lookback_never_moves_the_cursor_back() {
    let mut cursor = dated();
    cursor["lookback_window"] = json!("P5D");
    let (outcome, sink, _) = read(
        &plan_of(cursor, 2, |_| {}),
        pages(&[&[(1, 1), (2, 2)], &[(3, 3), (4, 4)], &[(5, 6)]]),
        BTreeMap::from([(0, json!("2026-09-05"))]),
        false,
    );
    outcome.unwrap();
    // Nothing is committed while the pages are still before the cursor the run began from.
    assert_eq!(sink.made(), [(json!("2026-09-05"), 4, 0)]);
}

#[test]
fn a_source_that_ignores_the_start_gets_no_commit_below_it() {
    let plan = plan_of(
        json!({
            "type":"CountCursor","cursor_field":"id","oldest_first":true,"start_value":100,
            "start_value_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"since"}
        }),
        2,
        |_| {},
    );
    let (outcome, sink, _) = read(
        &plan,
        pages(&[&[(50, 1), (60, 1)], &[(70, 1), (80, 1)], &[(5, 1)]]),
        BTreeMap::new(),
        false,
    );
    outcome.unwrap();
    // A commit at 60 would have the put-back move the cursor forward, to 100.
    assert!(sink.commits.is_empty(), "{:?}", sink.made());
}

#[test]
fn a_put_back_never_goes_behind_the_committed_cursor() {
    let mut cursor = dated();
    cursor["step"] = json!("P10D");
    cursor["cursor_granularity"] = json!("P1D");
    cursor["lookback_window"] = json!("P14D");
    cursor["end_time_option"] =
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
    let (outcome, sink, _) = read(
        &plan_of(cursor, 2, |_| {}),
        pages(&[
            // Behind the committed cursor: the first window commits nothing.
            &[(1, 2), (2, 3)],
            &[],
            &[(3, 16), (4, 17)],
            &[(5, 18), (6, 19)],
            &[(7, 12)],
            &[],
        ]),
        BTreeMap::from([(0, json!("2026-09-15"))]),
        false,
    );
    outcome.unwrap();
    let cursors: Vec<Value> = sink.made().into_iter().map(|made| made.0).collect();
    assert_eq!(cursors[..2], [json!("2026-09-17"), json!("2026-09-15")]);
}

#[test]
fn a_streamed_page_is_never_cut() {
    let mut plan = plan_of(dated(), 5, |source| {
        source["streams"][0]["reader"]["decoder"] = json!({"type":"JsonlDecode"});
        source["streams"][0]["reader"]["record_select"]["extractor"]["field_path"] = json!([]);
    });
    plan.set_resources(ResourceLimits {
        batch_records: 2,
        ..ResourceLimits::default()
    })
    .unwrap();
    plan.set_body_prefetch_bytes(0);
    let lines = |first: u64| {
        (first..first + 5)
            .map(|id| format!("{{\"id\":{id},\"date\":\"2026-09-{id:02}\"}}\n"))
            .collect::<String>()
    };
    let (outcome, sink, _) = read(
        &plan,
        vec![lines(1), lines(6), lines(11), String::new()],
        BTreeMap::new(),
        true,
    );
    outcome.unwrap();
    assert_eq!(sink.ids.len(), 15);
    let rows: Vec<usize> = sink.commits.iter().map(|(_, rows)| *rows).collect();
    assert_eq!(rows, [5, 10]);
}

#[test]
fn an_incrementing_cursor_commits_between_pages() {
    let plan = plan_of(
        json!({
            "type":"CountCursor","cursor_field":"id","oldest_first":true,
            "start_value_option":{"type":"RequestOption","inject_into":"request_parameter","field_name":"since"}
        }),
        2,
        |_| {},
    );
    let (outcome, sink, _) = read(
        &plan,
        pages(&[&[(1, 1), (2, 1)], &[(3, 1)]]),
        BTreeMap::new(),
        false,
    );
    outcome.unwrap();
    assert_eq!(sink.made(), [(json!(2), 2, 1)]);
    assert_eq!(sink.commits[0].0.kind, CursorStateKind::Incrementing);
}

#[test]
fn a_commit_between_pages_stores_an_ordinary_checkpoint() {
    let (outcome, sink, _) = run(&[&[(1, 1), (2, 2)], &[(3, 3)]]);
    outcome.unwrap();
    let stored = serde_json::to_value(&sink.commits[0].0).unwrap();
    // A commit between two pages is an ordinary checkpoint: no field of its own.
    let mut fields: Vec<&str> = stored
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "boundary_records",
            "identity",
            "kind",
            "schema_version",
            "sync_mode",
            "value"
        ]
    );
    assert_eq!(
        stored["schema_version"],
        crate::commit::CURSOR_STATE_SCHEMA_VERSION
    );
}

#[test]
fn window_commits_at_no_page() {
    let days: [&[(u64, u32)]; 3] = [&[(1, 1), (2, 2)], &[(3, 3), (4, 4)], &[(5, 5)]];
    for (pipeline, between_pages) in [
        (json!({}), true),
        (json!({"commit_granularity":"window"}), false),
    ] {
        let mut plan = plan_of(dated(), 2, |_| {});
        plan.set_commit_pace(&pipeline);
        // With no `step` there is no window to end, so `window` is refused.
        assert_eq!(plan.can_checkpoint(0), between_pages, "{pipeline}");
        let (outcome, sink, _) = read(&plan, pages(&days), BTreeMap::new(), false);
        outcome.unwrap();
        assert_eq!(!sink.commits.is_empty(), between_pages, "{pipeline}");
    }
}

#[test]
fn a_stream_not_marked_commits_only_where_it_did() {
    let mut cursor = dated();
    cursor.as_object_mut().unwrap().remove("oldest_first");
    let (outcome, sink, _) = read(
        &plan_of(cursor, 2, |_| {}),
        pages(&[&[(1, 1), (2, 2)], &[(3, 3)]]),
        BTreeMap::new(),
        false,
    );
    outcome.unwrap();
    assert!(sink.commits.is_empty(), "{:?}", sink.made());
}

/// The dated stream, reading to a limit instead of stopping near it.
fn plan_without_soft_stop() -> ExecutionPlan {
    let mut plan = plan_of(dated(), 2, |_| {});
    plan.set_interval_policy(&json!({"limits":{"soft_stop":1}}));
    plan
}

#[test]
fn a_limit_after_a_commit_succeeds_with_windows_remaining() {
    // Two pages fit five records; the third is refused. The second page ends inside a day, so
    // the commit before it is the last one and its two rows are dropped.
    let (outcome, sink, _) = read_within(
        &plan_without_soft_stop(),
        pages(&[&[(1, 1), (2, 2)], &[(3, 3), (4, 3)], &[(5, 3), (6, 3)]]),
        BTreeMap::new(),
        false,
        &Limits {
            records: 5,
            ..limits()
        },
    );
    let outcome = outcome.unwrap();
    assert!(outcome.report.windows_remaining);
    assert_eq!(outcome.report.records, 2);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-02"));
    assert_eq!(sink.ids, [1, 2]);
    assert_eq!(sink.made(), [(json!("2026-09-02"), 2, 1)]);
}

/// The dated stream behind a state switch: with a cursor the run reads the incremental branch,
/// whose dates the full branch cannot read.
fn delegated(oldest_first: bool) -> ExecutionPlan {
    plan_of(dated(), 2, |source| {
        let mut full = source["streams"][0].clone();
        full["cursor_sync"]["datetime_format"] = json!("%Y%m%d");
        full["cursor_sync"]["start_datetime"] = json!("20260901");
        let mut incremental = source["streams"][0].clone();
        if !oldest_first {
            incremental["cursor_sync"]["oldest_first"] = json!(false);
        }
        source["streams"][0] = json!({
            "type":"StateSwitchStream",
            "name": full["name"].clone(),
            "full_refresh_stream": full,
            "incremental_stream": incremental
        });
    })
}

#[test]
fn a_limit_on_the_incremental_branch_goes_back_to_its_commit() {
    let mut plan = delegated(true);
    plan.set_interval_policy(&json!({"limits":{"soft_stop":1}}));
    let (outcome, sink, _) = read_within(
        &plan,
        pages(&[&[(1, 1), (2, 2)], &[(3, 3), (4, 3)], &[(5, 3), (6, 3)]]),
        BTreeMap::from([(0, json!("2026-09-01"))]),
        false,
        &Limits {
            records: 5,
            ..limits()
        },
    );
    let outcome = outcome.unwrap();
    assert!(outcome.report.windows_remaining);
    assert_eq!(outcome.next_cursor_states[&0], json!("2026-09-02"));
    assert_eq!(sink.ids, [1, 2]);
}

#[test]
fn often_needs_a_safe_point_on_the_incremental_branch() {
    for (oldest_first, accepted) in [(true, true), (false, false)] {
        let mut plan = delegated(oldest_first);
        plan.set_commit_pace(&json!({"commit_granularity":"often"}));
        assert_eq!(
            plan.refuse_often_without_a_safe_point().is_ok(),
            accepted,
            "oldest_first={oldest_first}"
        );
    }
}

#[test]
fn a_limit_before_any_commit_fails_as_before() {
    let (outcome, sink, _) = read_within(
        &plan_of(dated(), 2, |_| {}),
        pages(&[&[(1, 2), (2, 2)], &[(3, 2), (4, 2)]]),
        BTreeMap::new(),
        false,
        &Limits {
            records: 3,
            ..limits()
        },
    );
    assert_eq!(
        outcome.err().unwrap().primary_error(),
        &ExecutionError::Budget
    );
    assert!(sink.commits.is_empty(), "{:?}", sink.made());
}

#[test]
fn max_runs_finishes_a_jira_first_load() {
    // Twenty issues, oldest change first, and runs that may take ten records each.
    let issues: Vec<(u64, u32)> = (1..=20).map(|day| (u64::from(day), day)).collect();
    let limits = Limits {
        records: 10,
        ..limits()
    };
    let plan = plan_of(dated(), 2, |_| {});
    let mut states: BTreeMap<usize, Value> = BTreeMap::new();
    let mut written = BTreeSet::new();
    let mut runs = 0;
    loop {
        // The source lists what changed at or after the cursor.
        let from = states
            .get(&0)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        let left: Vec<(u64, u32)> = issues
            .iter()
            .copied()
            .filter(|(_, day)| format!("2026-09-{day:02}") >= from)
            .collect();
        let mut chunks: Vec<&[(u64, u32)]> = left.chunks(2).collect();
        chunks.push(&[]);
        let (outcome, sink, _) = read_within(&plan, pages(&chunks), states.clone(), false, &limits);
        let outcome = outcome.unwrap();
        written.extend(sink.ids);
        states = outcome.next_cursor_states;
        runs += 1;
        if !outcome.report.windows_remaining {
            break;
        }
        assert!(runs < 5, "no progress: {states:?}");
    }
    assert_eq!(runs, 3);
    assert_eq!(written, (1..=20).collect());
}

#[test]
fn empty_windows_do_not_make_transactions() {
    let mut cursor = dated();
    cursor["step"] = json!("P1D");
    cursor["cursor_granularity"] = json!("P1D");
    cursor["end_datetime"] = json!("2026-09-05");
    cursor["end_time_option"] =
        json!({"type":"RequestOption","inject_into":"request_parameter","field_name":"end"});
    let mut plan = plan_of(cursor, 2, |_| {});
    plan.set_commit_pace(&json!({}));
    // Only the first of the five days has records.
    let (outcome, sink, _) = read(
        &plan,
        pages(&[&[(1, 1), (2, 1)], &[], &[], &[], &[], &[]]),
        BTreeMap::new(),
        false,
    );
    assert_eq!(outcome.unwrap().next_cursor_states[&0], json!("2026-09-05"));
    assert_eq!(sink.made(), [(json!("2026-09-01"), 2, 2)]);
}
