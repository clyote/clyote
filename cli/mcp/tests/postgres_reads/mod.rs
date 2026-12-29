//! `query`, `export` and `status` over stdio on a destination that needs a secret: a disposable
//! loopback PostgreSQL, and a DuckDB file of a Pipeline with a stage.
//!
//! The PostgreSQL tests are ignored by default: each needs `CLYOTE_TEST_POSTGRES_DISPOSABLE=1`
//! and `CLYOTE_TEST_POSTGRES_PORT`. `dev/scripts/test-postgres-local.sh` runs them one at a time.

use serde_json::{Value, json};

use super::source::{BEARER_TOKEN, MockSource};
use super::{Session, assert_no_credential, codes, edit, install, scenario_dir, write};

const LOCAL: &str =
    "destination:\n  manifest: local\n  config:\n    path: data\n    format: parquet\n";
const PIPELINE: &str = "pipelines/pipeline.yaml";
const WRONG: &str = "wrong-password-9f27c1";

fn port() -> u16 {
    assert_eq!(
        std::env::var("CLYOTE_TEST_POSTGRES_DISPOSABLE").as_deref(),
        Ok("1"),
        "set CLYOTE_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
    );
    std::env::var("CLYOTE_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .expect("CLYOTE_TEST_POSTGRES_PORT must be an explicit nonzero port")
}

fn password() -> String {
    std::env::var("CLYOTE_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "clyote-test".to_owned())
}

/// The three reads of the Pipeline.
fn reads() -> [(&'static str, Value); 3] {
    [
        (
            "query",
            json!({"pipeline": PIPELINE, "sql": "SELECT count(*) AS n FROM raw.items"}),
        ),
        ("export", json!({"pipeline": PIPELINE})),
        ("status", json!({"pipeline": PIPELINE})),
    ]
}

#[test]
#[ignore = "needs a disposable loopback PostgreSQL: CLYOTE_TEST_POSTGRES_DISPOSABLE=1 and CLYOTE_TEST_POSTGRES_PORT"]
fn query_export_and_status_read_a_postgres_destination_over_stdio() {
    let port = port();
    let password = password();
    let dir = scenario_dir("postgres-reads");
    let work = dir.join("work");
    let source = MockSource::start();
    install(&work, "bearer", &source);
    let schema = format!("mcp_reads_{}", std::process::id());
    let pipeline = work.join(PIPELINE);
    edit(
        &pipeline,
        LOCAL,
        &format!(
            "destination:\n  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: clyote_test\n    username: clyote_test\n    ssl_mode: disable\n    target_schema: {schema}\n  secrets:\n    password_secret: env:PGPASS\n"
        ),
    );
    edit(
        &pipeline,
        "  write_mode: overwrite\n",
        "  write_mode: overwrite\n  table_prefix: clyote\n",
    );
    let secrets = ["--secret-env", "FASE1_SECRET", "--secret-env", "PGPASS"];
    let envs = [
        ("FASE1_SECRET", BEARER_TOKEN),
        ("PGPASS", password.as_str()),
    ];
    // A run needs no list. A read hands the password over, so it does.
    let writer: Vec<&str> = ["--allow-effects"].into_iter().chain(secrets).collect();
    let mut unlisted = Session::start(&dir, &writer, &envs);
    let ran = unlisted.call("run", json!({"pipeline": PIPELINE}));
    assert_eq!(ran["isError"], false, "{ran}");
    let mut entry = String::new();
    for (tool, arguments) in reads() {
        let refused = unlisted.call(tool, arguments);
        assert_eq!(
            codes(&refused),
            ["CLY-MCP-NOT-ALLOWED"],
            "{tool}: {refused}"
        );
        let message = refused["structuredContent"]["diagnostics"][0]["message"]
            .as_str()
            .unwrap();
        entry = message
            .rsplit_once("--allow-destination-location ")
            .map(|(_, entry)| entry.trim_end_matches('.').to_owned())
            .unwrap_or_default();
        assert_eq!(
            entry,
            format!("127.0.0.1:{port}/clyote_test/{schema}"),
            "{tool}: {message}"
        );
    }
    unlisted.finish();
    // The entry of the refusal, pasted, is what lets the reads through.
    let listed: Vec<&str> = secrets
        .into_iter()
        .chain(["--allow-destination-location", entry.as_str()])
        .collect();

    let mut session = Session::start(&dir, &listed, &envs);
    let answers: Vec<Value> = reads()
        .into_iter()
        .map(|(tool, arguments)| {
            let answer = session.call(tool, arguments);
            assert_eq!(answer["isError"], false, "{tool}: {answer}");
            answer
        })
        .collect();
    // `export` stops reading at its limit, so it says that there are more rows and not how many;
    // `query` counts them all.
    let exported = &answers[1]["structuredContent"];
    let returned = exported["records"].as_array().map_or(0, Vec::len) as u64;
    assert!(returned > 0, "{}", answers[1]);
    assert_eq!(exported["rows"], returned, "{}", answers[1]);
    assert_eq!(exported["more_rows"], true, "{}", answers[1]);
    let counted = &answers[0]["structuredContent"]["records"][0]["n"];
    assert!(
        counted.as_u64().is_some_and(|counted| counted > returned),
        "{}",
        answers[0]
    );
    session.finish();

    // The password from a line of `.env`, first the right one and then a wrong one, which no
    // answer and no log holds.
    let only_names = [("FASE1_SECRET", BEARER_TOKEN)];
    write(&work, ".env", &format!("PGPASS={password}\n"));
    let mut session = Session::start(&dir, &listed, &only_names);
    let [(tool, arguments), ..] = reads();
    let read = session.call(tool, arguments);
    assert_eq!(read["isError"], false, "{read}");
    session.finish();

    write(&work, ".env", &format!("PGPASS={WRONG}\n"));
    let audit = dir.join("wrong-audit.jsonl");
    let audit_path = audit.display().to_string();
    let audited: Vec<&str> = listed
        .iter()
        .copied()
        .chain(["--audit-log", audit_path.as_str()])
        .collect();
    let mut session = Session::start(&dir, &audited, &only_names);
    for (tool, arguments) in reads() {
        let answer = session.call(tool, arguments);
        assert_eq!(answer["isError"], true, "{tool}: {answer}");
    }
    let (transcript, log) = session.finish();
    let written = std::fs::read(&audit).unwrap();
    assert_no_credential(
        &[
            ("the answers", &transcript),
            ("the log", &[log.as_slice(), b"."].concat()),
            ("the audit log", &written),
        ],
        &[WRONG],
    );
}

/// The read of a stage goes to the `clyote-transform` beside the server when there is one, and the
/// package sweep leaves one built without `duckdb` there. Such a build has nothing to read with.
#[test]
fn query_and_export_read_a_duckdb_pipeline_with_a_stage_over_stdio() {
    let dir = scenario_dir("duckdb-stage");
    let work = dir.join("work");
    let source = MockSource::start();
    install(&work, "bearer", &source);
    let pipeline = work.join(PIPELINE);
    edit(
        &pipeline,
        LOCAL,
        "destination:\n  manifest: duckdb\n  config:\n    path: data/warehouse.duckdb\ntransform:\n  clean:\n    destination:\n      manifest: local\n      config:\n        path: clean\n        format: parquet\n    inputs:\n      - stream: items\n    outputs:\n      clean_items:\n        sql: clean.sql\n        primary_key: [id]\n        schema: {type: object}\n",
    );
    write(&work, "pipelines/clean.sql", "SELECT * FROM items\n");
    let mut session = Session::start(
        &dir,
        &["--allow-effects", "--secret-env", "FASE1_SECRET"],
        &[("FASE1_SECRET", BEARER_TOKEN)],
    );
    let ran = session.call("run", json!({"pipeline": PIPELINE, "step": "extract"}));
    assert_eq!(ran["isError"], false, "{ran}");
    for (tool, arguments) in [
        (
            "query",
            json!({"pipeline": PIPELINE, "sql": "SELECT count(*) AS n FROM raw.items"}),
        ),
        ("export", json!({"pipeline": PIPELINE})),
    ] {
        let answer = session.call(tool, arguments);
        if codes(&answer) == ["CLY-TYPE-NOT-COMPILED"] {
            eprintln!("not run: the tools beside the server are built without duckdb");
            break;
        }
        assert_eq!(answer["isError"], false, "{tool}: {answer}");
    }
    session.finish();
}
