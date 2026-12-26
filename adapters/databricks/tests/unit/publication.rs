//! The recovery decision table of a separate-mode statement. Every row names the inputs and the
//! decision; an append is retried only when the target's history shows it did not change. And the
//! refusals of a control store that does not belong with the warehouse's control row, against a
//! loopback server.

use std::time::{Duration, Instant};

use clyote_core::commit::{
    CommitPointer, ExternalCommittedOutput, ExternalStreamView, ExternalTableRef, SourceSyncMode,
    WriteMode,
};
use clyote_core::mapping::OutputIdentity;
use serde_json::json;

use crate::auth::Auth;
use crate::control::{Config, digest};
use crate::publication::{Publisher, RecoveryDecision, decide_recovery};
use crate::sql_api::{SqlApi, SqlError};

use super::loopback::{Never, serve};

#[test]
fn the_recovery_table_decides_every_case() {
    // done, terminal failure, target unchanged, confirmed quiescent, append, expected
    let rows = [
        (
            true,
            false,
            false,
            false,
            false,
            RecoveryDecision::Completed,
        ),
        (true, true, false, true, true, RecoveryDecision::Completed),
        (false, true, false, false, false, RecoveryDecision::Retry),
        (false, false, false, true, false, RecoveryDecision::Retry),
        (false, false, false, false, false, RecoveryDecision::Wait),
        (false, true, true, false, true, RecoveryDecision::Retry),
        (false, true, false, false, true, RecoveryDecision::Wait),
        (false, false, true, true, true, RecoveryDecision::Retry),
        (false, false, false, true, true, RecoveryDecision::Wait),
        (false, false, true, false, true, RecoveryDecision::Wait),
    ];
    for (done, failed, unchanged, confirmed, append, expected) in rows {
        assert_eq!(
            decide_recovery(done, failed, unchanged, confirmed, append),
            expected,
            "done={done} failed={failed} unchanged={unchanged} confirmed={confirmed} append={append}"
        );
    }
}

const PIPELINE: &str = "orders";
const STREAM: &str = "[null,\"orders\"]";

fn answer(columns: &[&str], rows: &[&[&str]]) -> String {
    let columns: Vec<_> = columns
        .iter()
        .enumerate()
        .map(|(position, name)| json!({"name": name, "position": position}))
        .collect();
    json!({
        "statement_id": "stmt",
        "status": {"state": "SUCCEEDED"},
        "manifest": {"total_chunk_count": 1, "truncated": false, "schema": {"columns": columns}},
        "result": {"data_array": rows},
    })
    .to_string()
}

fn output(mode: WriteMode) -> ExternalCommittedOutput {
    ExternalCommittedOutput {
        stream: STREAM.to_owned(),
        identity: OutputIdentity {
            schema: "a".repeat(64),
            format: "b".repeat(64),
        },
        target: ExternalTableRef {
            project: "main".to_owned(),
            dataset: "raw".to_owned(),
            table: "clyote_orders".to_owned(),
        },
        mode,
        source_mode: SourceSyncMode::Incremental,
        records: 1,
        evolution: None,
    }
}

/// A pointer that says the rows of the stream were committed to the table of [`output`].
fn committed() -> CommitPointer {
    let output = output(WriteMode::Append);
    let mut pointer = CommitPointer::default();
    pointer.external_streams.insert(
        output.stream,
        ExternalStreamView {
            identity: output.identity,
            target: output.target,
        },
    );
    pointer
}

/// What `prepare` says of a control row with `run_key` beside `pointer`, and the statements sent
/// up to then. The server answers the control table, its owner and its row; with `goes_on`, it
/// refuses the statement that follows, which a row that is accepted gets to.
fn prepared(
    run_key: &str,
    pointer: &CommitPointer,
    mode: WriteMode,
    goes_on: bool,
) -> (SqlError, Vec<String>) {
    let owner = digest(PIPELINE);
    let mut script = vec![
        (200, answer(&[], &[])),
        (200, answer(&["key", "value"], &[&["clyote.owner", &owner]])),
        (200, answer(&["format"], &[&["delta"]])),
        (
            200,
            answer(
                &["holder", "version", "run_key", "committed"],
                &[&["holder", "3", run_key, "true"]],
            ),
        ),
    ];
    if goes_on {
        script.push((400, "{}".to_owned()));
    }
    let (base, server) = serve(script);
    let config = Config::parse(&json!({
        "type": "databricks",
        "host": "https://dbc.example.cloud.databricks.com",
        "warehouse_id": "warehouse-1",
        "catalog": "main",
        "target_schema": "raw",
        "staging_bucket": "acme-staging",
        "staging_prefix": "clyote",
        "pat_secret": "env:TOKEN",
        "publication": "separate",
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}},
    }))
    .expect("the destination");
    let mut api = SqlApi::new(base, "warehouse-1".into(), Auth::Pat("pat".into()), false)
        .expect("the loopback client builds");
    let error = Publisher {
        config: &config,
        api: &mut api,
        end: Instant::now() + Duration::from_secs(20),
        cancel: &Never,
    }
    .prepare(PIPELINE, &[output(mode)], pointer)
    .expect_err("the script ends before the tables are prepared");
    let sent = server.join().expect("the server");
    (
        error,
        sent.into_iter().map(|request| request.body).collect(),
    )
}

#[test]
fn a_committed_control_row_with_an_empty_control_store_is_refused_before_a_target_table() {
    let (error, sent) = prepared(
        "run-key",
        &CommitPointer::default(),
        WriteMode::Append,
        false,
    );
    assert_eq!(error, SqlError::ControlMoved);
    assert_eq!(error.code(), "CLY-CONTROL-MOVED");
    assert_eq!(sent.len(), 4, "{sent:?}");
    assert!(
        sent.iter()
            .all(|statement| !statement.contains("INSERT") && !statement.contains("clyote_orders")),
        "{sent:?}"
    );
}

#[test]
fn a_control_store_that_appended_to_a_table_the_warehouse_never_committed_is_refused() {
    let (error, sent) = prepared("", &committed(), WriteMode::Append, false);
    assert_eq!(error, SqlError::ControlMoved);
    assert_eq!(sent.len(), 4, "{sent:?}");
}

#[test]
fn a_first_run_a_later_run_and_a_replacement_go_on() {
    let rows = [
        // A first run: neither holds anything.
        ("", CommitPointer::default(), WriteMode::Append),
        // A later run: both hold the history.
        ("run-key", committed(), WriteMode::Append),
        // A replacement reads everything, whatever the control store holds.
        ("", committed(), WriteMode::Overwrite),
    ];
    for (run_key, pointer, mode) in rows {
        let (error, sent) = prepared(run_key, &pointer, mode, true);
        assert_eq!(error, SqlError::Rejected, "{run_key:?} {mode:?}");
        assert_eq!(sent.len(), 5, "{sent:?}");
        assert!(sent[4].contains("clyote_orders"), "{sent:?}");
    }
}

/// What `holds_rows` says for a server that answers `script`, and the statements it was sent.
fn asked_for_rows(script: Vec<(u16, String)>) -> (bool, Vec<String>) {
    let (base, server) = serve(script);
    let config = Config::parse(&json!({
        "type": "databricks",
        "host": "https://dbc.example.cloud.databricks.com",
        "warehouse_id": "warehouse-1",
        "catalog": "main",
        "target_schema": "raw",
        "staging_bucket": "acme-staging",
        "staging_prefix": "clyote",
        "pat_secret": "env:TOKEN",
        "publication": "separate",
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}},
    }))
    .expect("the destination");
    let mut api = SqlApi::new(base, "warehouse-1".into(), Auth::Pat("pat".into()), false)
        .expect("the loopback client builds");
    let holds = Publisher {
        config: &config,
        api: &mut api,
        end: Instant::now() + Duration::from_secs(20),
        cancel: &Never,
    }
    .holds_rows("clyote_orders")
    .expect("the warehouse answers");
    let sent = server.join().expect("the server");
    (
        holds,
        sent.into_iter().map(|request| request.body).collect(),
    )
}

#[test]
fn only_a_table_that_is_there_and_has_a_row_holds_rows() {
    let there = (200, answer(&["table_name"], &[&["clyote_orders"]]));
    let (holds, sent) = asked_for_rows(vec![(200, answer(&["table_name"], &[]))]);
    assert!(!holds, "a table that is not there");
    assert_eq!(sent.len(), 1, "{sent:?}");
    let (holds, sent) = asked_for_rows(vec![there.clone(), (200, answer(&["1"], &[]))]);
    assert!(!holds, "a table with no row");
    assert_eq!(sent.len(), 2, "{sent:?}");
    let (holds, _) = asked_for_rows(vec![there, (200, answer(&["1"], &[&["1"]]))]);
    assert!(holds);
}
