//! A source that reads three tables by their cursor, over single runs with a limit of 10 rows: each
//! stream gets its turn, and what the run learns for it costs no statement more.

use std::collections::BTreeSet;
use std::sync::{LazyLock, PoisonError};

use clyote_clickhouse::control::STATUS_SUCCEEDED;
use clyote_core::destinations::{DestinationRuntime, RunInvocation};
use clyote_core::execution::{ExecutionOutcome, Limits, RowNulls, SyncMode};
use clyote_core::sources::{
    CursorKind, CursorValue, RecordShape, SelectedSourceStream, SourceAdapter, SourceCursorKind,
    SourceDocumentPlan, SourceRunContext, SourceStreamDefinition, Step, TableCursor, TableRead,
    TableStream,
};

use super::buffered_run::{SteppingClock, Token, limits};
use super::*;

const STREAMS: [&str; 3] = ["a", "b", "c"];
const LIMIT: usize = 10;

/// The tables of one test, each row as `(seq, id)`, and the order in which the runs read them.
#[derive(Default)]
struct Database {
    tables: [Vec<(i64, i64)>; 3],
    read: Vec<String>,
}

static DATABASES: LazyLock<Mutex<BTreeMap<String, Database>>> = LazyLock::new(Mutex::default);

fn with_database<T>(name: &str, act: impl FnOnce(&mut Database) -> T) -> T {
    let mut databases = DATABASES.lock().unwrap_or_else(PoisonError::into_inner);
    act(databases.entry(name.to_owned()).or_default())
}

struct Tables;

impl SourceAdapter for Tables {
    fn source_type(&self) -> &'static str {
        "test-tables"
    }

    fn record_shape(&self) -> RecordShape {
        RecordShape::Table
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["database"],
                "properties": {"database": {"type": "string"}}
            }
        }))
    }

    fn compile_source_document(
        &self,
        _: &Value,
        _: &Value,
    ) -> Result<SourceDocumentPlan, clyote_core::Diagnostic> {
        Ok(SourceDocumentPlan {
            adapter_plan: json!({"tables": STREAMS}),
            streams: STREAMS
                .iter()
                .map(|name| SourceStreamDefinition {
                    name: (*name).to_owned(),
                    namespace: None,
                    json_schema: Some(json!({"type": "object", "properties": columns()})),
                    supported_sync_modes: vec![SyncMode::Incremental],
                    primary_key: vec![vec!["id".to_owned()]],
                    cursor_field: Some("seq".to_owned()),
                    cursor_kind: Some(SourceCursorKind::Incrementing),
                    partitioned_cursor_state: false,
                })
                .collect(),
            selected_streams: (0..STREAMS.len())
                .map(|source_index| SelectedSourceStream {
                    source_index,
                    sync_mode: SyncMode::Incremental,
                })
                .collect(),
        })
    }

    fn execute(
        &self,
        mut context: SourceRunContext<'_>,
    ) -> Result<ExecutionOutcome, ExecutionError> {
        let name = context.config["database"].as_str().unwrap().to_owned();
        let mut outcome = ExecutionOutcome::new();
        let mut read = TableRead::new(&context);
        let order = TableRead::order(&mut context);
        let names: Vec<&str> = order
            .iter()
            .map(|stream| STREAMS[stream.source_index])
            .collect();
        with_database(&name, |database| database.read.push(names.concat()));
        for stream in order {
            let index = stream.source_index;
            let committed = context
                .committed_cursor_states
                .get(&index)
                .map(|state| state.as_i64().unwrap());
            let rows = with_database(&name, |database| database.tables[index].clone());
            let rows = rows
                .iter()
                .filter(|(seq, _)| committed.is_none_or(|committed| *seq > committed));
            context
                .sink
                .columns(index, &["id".to_owned(), "seq".to_owned()])?;
            read.open(
                &mut context,
                TableStream {
                    index,
                    table: STREAMS[index],
                    cursor: Some(TableCursor {
                        field: "seq",
                        kind: CursorKind::Incrementing,
                        committed: committed.map(CursorValue::Integer),
                    }),
                },
            );
            loop {
                let mut step = Step::More;
                for (seq, id) in rows.clone().take(read.row_limit().unwrap_or(usize::MAX)) {
                    let record = json!({"id": id, "seq": seq});
                    step = read.row(&mut context, &mut outcome, record, 20, RowNulls::default())?;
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
            }
            read.finish(&mut context, &mut outcome)?;
        }
        Ok(outcome)
    }
}

fn columns() -> Value {
    json!({"id": {"type": "integer"}, "seq": {"type": "integer"}})
}

/// A Pipeline of the three tables of the database `name`, and the server it writes to.
struct Loads {
    name: &'static str,
    loaded: clyote_core::ValidatedConfiguration,
    _documents: Documents,
    server: Arc<Mutex<Server>>,
    runs: usize,
}

impl Loads {
    /// Each table with as many rows as `rows` says, each of its own value.
    fn new(name: &'static str, rows: [i64; 3]) -> Self {
        clyote_core::secrets::register_syntax(Arc::new(clyote_core::secrets::EnvSyntax));
        let _ = clyote_clickhouse::register();
        let _ = clyote_core::sources::register(Arc::new(Tables));
        with_database(name, |database| {
            *database = Database {
                tables: rows.map(|last| (1..=last).map(|id| (id, id)).collect()),
                read: Vec::new(),
            };
        });
        let documents = Documents::new(name);
        let directory = documents.directory("documents");
        let write = |file: &str, text: &str| {
            let path = directory.join(file);
            std::fs::write(&path, text).unwrap();
            path
        };
        let streams: String = STREAMS
            .iter()
            .map(|name| format!("  - name: {name}\n    sync_mode: incremental\n"))
            .collect();
        let loaded = fixture_pipeline::load(
            &write("source.yaml", "api_version: clyote/v1\nkind: test-tables\n"),
            &write(
                "pipeline.yaml",
                &format!("id: three-tables\nstreams:\n{streams}config: {{database: {name}}}\n"),
            ),
            &write(
                "destination.yaml",
                &destination_with("append", &columns(), ""),
            ),
        )
        .unwrap_or_else(|failure| panic!("configuration invalid: {failure:?}"));
        Self {
            name,
            loaded,
            _documents: documents,
            server: Arc::default(),
            runs: 0,
        }
    }

    fn attempt(&mut self, run_id: &str, attempt_id: &str) -> RunResult {
        // A claim that was not released has run out.
        self.server.lock().unwrap().now_ms += 3_600_000;
        self.attempt_at_once(run_id, attempt_id)
    }

    fn attempt_at_once(&mut self, run_id: &str, attempt_id: &str) -> RunResult {
        self.runs += 1;
        let mut http = SourceHttp::new(Vec::new(), answering(&self.server));
        let _ = clyote_core::sources::turns::take();
        ClickHouseRuntime.run(
            RunInvocation {
                loaded: &self.loaded,
                run_id,
                attempt_id,
                owner: &format!("owner-{attempt_id}"),
                limits: &Limits {
                    records: LIMIT,
                    ..limits()
                },
                deadline_seconds: 60,
                instance: None,
                control_bucket: "",
                control_database: None,
                http: &mut http,
                secrets: &mut Token,
                clock: &mut SteppingClock::fine_from_seconds(FIRST + 1000 * self.runs as i64),
                cancellation: &NotCancelled,
            },
            None,
        )
    }

    /// A run with a new key.
    fn run(&mut self) -> RunResult {
        let next = self.runs + 1;
        self.attempt(&format!("run-{next}"), &format!("attempt-{next}"))
    }

    /// The order the last run read its tables in.
    fn order(&self) -> String {
        with_database(self.name, |database| database.read.last().unwrap().clone())
    }

    /// The rows of each table that arrived, each `(table, id)` once.
    fn arrived(&self) -> BTreeSet<(String, i64)> {
        let server = self.server.lock().unwrap();
        let rows: Vec<(String, i64)> = server
            .placed
            .iter()
            .zip(&server.target)
            .map(|(table, row)| (table.clone(), row["id"].as_i64().unwrap()))
            .collect();
        let distinct: BTreeSet<_> = rows.iter().cloned().collect();
        assert_eq!(rows.len(), distinct.len(), "a row arrived twice");
        distinct
    }

    fn fail_once(&self, needle: &'static str) {
        self.server.lock().unwrap().faults.push(Fault {
            needle,
            status: 500,
            applied: false,
        });
    }

    /// The statements the last run sent, from its own first one.
    fn statements_of(&mut self, run: impl FnOnce(&mut Self) -> RunResult) -> Vec<String> {
        self.server.lock().unwrap().statements.clear();
        succeeded(run(self));
        self.server.lock().unwrap().statements.clone()
    }
}

#[test]
fn a_run_begins_with_the_stream_that_waited_the_longest() {
    let mut loads = Loads::new("turns", [100, 5, 25]);
    let mut orders = Vec::new();
    for _ in 0..5 {
        assert!(succeeded(loads.run()).windows_remaining);
        orders.push(loads.order());
    }
    // `b` is at its end after the second run, and `a` and `c` take their turns.
    assert_eq!(orders, ["abc", "bca", "abc", "cab", "abc"]);
    while succeeded(loads.run()).windows_remaining {}
    assert_eq!(loads.arrived().len(), 130);
    // Nothing waits any more.
    succeeded(loads.run());
    assert_eq!(loads.order(), "abc");
}

/// The runs of a chain all begin with the same stream, so the last runs can name only the two that
/// always fill them, and `c` waited in all.
#[test]
fn chains_serve_every_stream_in_turn() {
    let mut loads = Loads::new("chains", [1000, 1000, 5]);
    let mut orders = Vec::new();
    for _ in 0..5 {
        let chain = clyote_core::sources::turns::Chain::begin();
        for _ in 0..4 {
            assert!(succeeded(loads.run()).windows_remaining);
            orders.push(loads.order());
            chain.keep();
        }
    }
    let first: Vec<&str> = orders.iter().step_by(4).map(String::as_str).collect();
    assert_eq!(first, ["abc", "bca", "cab", "bac", "abc"]);
    let of_c = |(table, _): &(String, i64)| table.contains("\"c\"");
    assert_eq!(loads.arrived().iter().filter(|row| of_c(row)).count(), 5);
}

#[test]
fn the_turn_costs_no_statement_more() {
    let mut loads = Loads::new("statements", [25, 5, 5]);
    let controls = |statements: &[String]| {
        statements
            .iter()
            .filter(|statement| statement.starts_with("SELECT"))
            .filter(|statement| statement.contains("`clyote_control`"))
            .count()
    };
    // The record of the run, the generation and the cursor of each stream, and the markers.
    for _ in 0..4 {
        let sent = loads.statements_of(Loads::run);
        assert_eq!(controls(&sent), 1 + 3 + 3 + 1, "{sent:#?}");
        let log = sent.iter().filter(|sent| sent.contains("lease_log"));
        let read = log.filter(|sent| sent.starts_with("SELECT count()"));
        assert_eq!(
            read.count(),
            1 + 3,
            "one for the claim and one for each stream"
        );
    }
    // The stored run is the answer to its key, as before.
    let sent = loads.statements_of(|loads| loads.attempt("run-4", "attempt-again"));
    assert_eq!(controls(&sent), 2, "{sent:#?}");
}

#[test]
fn a_server_that_refuses_the_question_still_gets_its_rows() {
    let mut loads = Loads::new("refused-question", [25, 5, 5]);
    succeeded(loads.run());
    loads.fail_once("SELECT run_id, status, if(");
    succeeded(loads.run());
    assert_eq!(loads.order(), "abc", "the order of the file");
    // And so does one whose records do not read.
    for row in &mut loads.server.lock().unwrap().control {
        if row.status == STATUS_SUCCEEDED {
            row.payload = "[".to_owned();
        }
    }
    succeeded(loads.run());
    assert_eq!(loads.order(), "abc");
}

#[test]
fn a_stream_that_is_always_refused_does_not_stop_the_others() {
    let mut loads = Loads::new("always-refused", [0, 0, 0]);
    // 11 rows of one value fit no run of 10.
    with_database(loads.name, |database| {
        database.tables[0] = (1..=11).map(|id| (1, id)).collect();
    });
    let mut last = [0; 3];
    for run in 1..=20_i64 {
        // `b` fills each run, and `c` has a new row in each.
        with_database(loads.name, |database| {
            database.tables[1].extend((1..=12).map(|row| (run * 100 + row, run * 100 + row)));
            database.tables[2].push((run, run));
        });
        let before = loads.arrived();
        if let Err(failure) = loads.run() {
            assert!(
                matches!(
                    failure,
                    RunFailure::Execution("CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT")
                ),
                "{failure:?}"
            );
            let line = clyote_core::sources::failure::take_refused_source().unwrap();
            assert!(line.contains("max_records"), "{line}");
            assert!(loads.order().starts_with('a'), "{}", loads.order());
        }
        for (table, _) in loads.arrived().difference(&before) {
            let index = STREAMS
                .iter()
                .position(|name| table.contains(&format!("\"{name}\"")) || table.ends_with(name))
                .unwrap_or_else(|| panic!("{table}"));
            last[index] = run;
        }
        for stream in [1, 2] {
            assert!(
                run - last[stream] <= 4,
                "{} waits: {last:?} at {run}",
                STREAMS[stream]
            );
        }
    }
    assert_eq!(last[0], 0);
}

#[test]
fn a_run_started_again_with_its_key_in_another_order_loses_and_repeats_nothing() {
    for needle in [
        // The source is read, and nothing is published.
        "`clyote_lease_log`",
        // The intent of a stream is written, and its rows are not.
        ") SELECT `",
        // The rows are, and the marker that says so is not.
        "\"status\":\"published\"",
        "\"status\":\"succeeded\"",
    ] {
        for skipped in 0..3 {
            let mut loads = Loads::new("same-key", [25, 15, 5]);
            succeeded(loads.run());
            let fault = Fault {
                needle,
                status: 500,
                applied: false,
            };
            loads.server.lock().unwrap().later = Some((skipped, fault));
            let failed = loads.attempt("again", "first").is_err();
            loads.server.lock().unwrap().later = None;
            // The claim itself did not fail, so the source was read in turn.
            if with_database(loads.name, |database| database.read.len()) == 2 {
                assert_eq!(loads.order(), "bca");
                let again = loads.attempt("again", "second");
                assert!(succeeded(again).windows_remaining);
                if failed && with_database(loads.name, |database| database.read.len()) == 3 {
                    assert_eq!(loads.order(), "cab", "the next in turn");
                }
            }
            loads.arrived();
            while succeeded(loads.run()).windows_remaining {}
            assert_eq!(loads.arrived().len(), 45, "{needle} {skipped}");
        }
    }
}

/// The key of a run that succeeded, started again after another run failed, gives the stored result
/// and reads nothing, so the failed run still counts.
#[test]
fn a_stored_result_keeps_the_count_of_the_failed_runs() {
    let mut loads = Loads::new("stored-result", [100, 100, 100]);
    succeeded(loads.run());
    assert_eq!(loads.order(), "abc");
    with_database(loads.name, |database| {
        database.tables[1] = (1..=11).map(|id| (1, id)).collect();
    });
    assert!(loads.run().is_err());
    assert_eq!(loads.order(), "bca");
    for again in ["again", "once-more"] {
        succeeded(loads.attempt("run-1", again));
    }
    let read = with_database(loads.name, |database| database.read.len());
    assert_eq!(read, 2, "a stored result reads nothing");
    // And its claim is over: the next run starts at once.
    succeeded(loads.attempt_at_once("run-5", "attempt-5"));
    assert_eq!(loads.order(), "cab");
}

/// An attempt that found the claim of another is no run: it read nothing, so it moves no start.
#[test]
fn attempts_refused_with_lease_held_are_no_failed_runs() {
    let mut loads = Loads::new("refused-attempts", [100, 100, 100]);
    succeeded(loads.run());
    assert_eq!(loads.order(), "abc");
    // A killed run leaves its claim. Here the source is refused, and the release is lost.
    with_database(loads.name, |database| {
        database.tables[1] = (1..=11).map(|id| (1, id)).collect();
    });
    assert!(loads.run().is_err());
    assert_eq!(loads.order(), "bca");
    let mut server = loads.server.lock().unwrap();
    let release = server.claims.pop().unwrap();
    assert!(release.released && !release.withdrawn);
    drop(server);
    for again in 0..4 {
        let held = loads.attempt_at_once("run-2", &format!("again-{again}"));
        assert!(
            matches!(held, Err(RunFailure::Execution("lease_held"))),
            "{held:?}"
        );
    }
    // One failed run, so the start moves by one.
    succeeded(loads.attempt("run-2", "later"));
    assert_eq!(loads.order(), "cab");
    // And a run that failed and released its claim still counts.
    with_database(loads.name, |database| {
        database.tables[1] = (1..=100).map(|id| (id, id)).collect();
    });
    let _ = clyote_core::sources::turns::take();
    loads.fail_once(") SELECT `");
    assert!(loads.run().is_err());
    assert_eq!(loads.order(), "bac");
    succeeded(loads.run());
    assert_eq!(loads.order(), "acb");
}
