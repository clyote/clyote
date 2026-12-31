//! A table larger than one run may read, from each server into a local directory: `--max-runs`
//! loads it in parts that end between two values of the cursor.

use std::io::BufRead;
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::{Bundle, Orders, id, ids, text};

/// The rows of the table, and the most a run may read.
const ROWS: i64 = 5_000;
const LIMIT: i64 = 1_000;

/// Writes the rows `from..=to` with the `batch` and the `seen_at` that `value` gives for each id.
fn insert(server: &mut dyn Orders, from: i64, to: i64, value: &dyn Fn(i64) -> (String, String)) {
    let table = server.table();
    let ids: Vec<i64> = (from..=to).collect();
    for part in ids.chunks(1_000) {
        let rows: Vec<String> = part
            .iter()
            .map(|id| {
                let (batch, at) = value(*id);
                format!("({id}, 'new', {batch}, {at})")
            })
            .collect();
        server.sql(&format!(
            "INSERT INTO {table} (id, status, batch, seen_at) VALUES {}",
            rows.join(", ")
        ));
    }
}

/// `orders` with 5,000 rows: `batch` holds one value for seven rows, and so does `seen_at`, whose
/// values are a few microseconds apart. 1,000 is no multiple of seven, so every stop falls inside
/// a value. `column` is the type of `seen_at`.
fn fill(server: &mut dyn Orders, column: &str) {
    let table = server.table();
    server.sql(&format!("DELETE FROM {table}"));
    server.sql(&format!("ALTER TABLE {table} ADD batch INT NULL"));
    server.sql(&format!("ALTER TABLE {table} ADD seen_at {column} NULL"));
    insert(server, 1, ROWS, &shared);
}

/// The `batch` and the `seen_at` of a row that shares both with six others.
fn shared(id: i64) -> (String, String) {
    let value = id / 7;
    let at = format!("'2026-01-02 10:00:00.{:06}'", value * 3);
    (value.to_string(), at)
}

/// A Pipeline that reads `orders` by `cursor`, at most 1,000 rows in a run.
fn bundle(name: &str, server: &dyn Orders, cursor: &str, write_mode: &str) -> Bundle {
    let cursor = format!("{}={cursor}", server.stream());
    let bundle = Bundle::create(
        name,
        server,
        &["--cursor", &cursor, "--write-mode", write_mode],
    );
    limit(&bundle, "max_records", LIMIT);
    bundle
}

/// Gives the Pipeline one limit, in place of the ones it has.
fn limit(bundle: &Bundle, key: &str, value: i64) {
    let written = bundle.written();
    let mut lines: Vec<String> = Vec::new();
    let mut inside = None;
    for line in written.lines() {
        let indent = line.len() - line.trim_start().len();
        if inside.is_some_and(|limits| indent > limits) {
            continue;
        }
        inside = (line.trim_start() == "limits:").then_some(indent);
        if inside.is_some() {
            continue;
        }
        if line.trim_start() == "output:" {
            let indent = &line[..indent];
            lines.push(format!("{indent}limits:"));
            lines.push(format!("{indent}  {key}: {value}"));
        }
        lines.push(line.to_owned());
    }
    let edited = lines.join("\n") + "\n";
    assert!(edited.contains(&format!("{key}: {value}")), "{written}");
    std::fs::write(bundle.pipeline(), edited).expect("write");
}

/// The ids of every committed row.
fn read(bundle: &Bundle) -> Vec<i64> {
    let rows: Vec<Value> = bundle
        .clyote(&["export", "shop", "--jsonl", "--max-records", "100000"])
        .lines()
        .map(|line| {
            let record: Value = serde_json::from_str(line).expect("one record a line");
            if record["id"].is_i64() {
                return json!({"id": record["id"]});
            }
            let source = record["_clyote_record_json"].as_str().expect("the record");
            let row: Value = serde_json::from_str(source).expect("a JSON record");
            json!({"id": id(&row)})
        })
        .collect();
    ids(&rows)
}

/// Every id from 1 to `last` is committed, and once.
#[track_caller]
fn assert_each_once(bundle: &Bundle, last: i64) {
    let read = read(bundle);
    assert_eq!(read.len() as i64, last, "rows");
    assert!(read.iter().copied().eq(1..=last), "each key once");
}

/// Runs until no work remains.
fn load(bundle: &Bundle) {
    let printed = bundle.clyote(&["run", "shop", "--max-runs", "20", "--json"]);
    assert!(!printed.contains("\"windows_remaining\":true"), "{printed}");
}

/// Both kinds of cursor, over values that rows share, with rows appended and with one row kept
/// for each key.
pub(super) fn in_parts(server: &mut dyn Orders, column: &str) {
    fill(server, column);
    for cursor in ["id", "batch", "seen_at"] {
        for write_mode in ["append", "append_deduped"] {
            let bundle = bundle(
                &format!("{cursor}-{write_mode}"),
                server,
                cursor,
                write_mode,
            );
            let first = bundle.clyote(&["run", "shop", "--json"]);
            assert!(first.contains("\"windows_remaining\":true"), "{first}");
            let part = read(&bundle).len() as i64;
            assert!((LIMIT - 6..=LIMIT).contains(&part), "{cursor}: {part} rows");
            load(&bundle);
            assert_each_once(&bundle, ROWS);
            // Nothing is left, and nothing is read twice.
            load(&bundle);
            assert_each_once(&bundle, ROWS);
        }
    }
}

/// Rows written while a load is between two of its parts, a NULL cursor there, and a run that is
/// killed there.
pub(super) fn between_parts(server: &mut dyn Orders, column: &str) {
    fill(server, column);
    let table = server.table();
    for cursor in ["batch", "seen_at"] {
        let bundle = bundle(&format!("between-{cursor}"), server, cursor, "append");
        bundle.run();
        // At the end, and in the middle of what later parts have yet to read.
        insert(server, ROWS + 1, ROWS + 50, &|id| shared(id + 700));
        insert(server, ROWS + 51, ROWS + 60, &|_| shared(4_000));

        server.sql(&format!(
            "INSERT INTO {table} (id, status) VALUES ({}, 'new')",
            ROWS + 61
        ));
        let printed = bundle.refused(&["run", "shop", "--max-runs", "20"]);
        assert!(
            printed.contains("CLY-SOURCE-CURSOR-NULL") && printed.contains("1 row holds NULL"),
            "{printed}"
        );
        assert!(
            (read(&bundle).len() as i64) <= LIMIT,
            "nothing more is read"
        );
        server.sql(&format!("DELETE FROM {table} WHERE id = {}", ROWS + 61));

        load(&bundle);
        assert_each_once(&bundle, ROWS + 60);
        server.sql(&format!("DELETE FROM {table} WHERE id > {ROWS}"));
    }

    let bundle = bundle("killed", server, "seen_at", "append");
    limit(&bundle, "max_records", 100);
    let mut child = bundle
        .command(&["run", "shop", "--max-runs", "60"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the binary starts");
    let ended = std::io::BufReader::new(child.stderr.take().expect("the log"))
        .lines()
        .map_while(Result::ok)
        .filter(|line| line.contains("clyote_run_terminal"))
        .take(3)
        .count();
    child.kill().expect("kill the run");
    child.wait().expect("the end of the run");
    assert_eq!(ended, 3);
    assert!((read(&bundle).len() as i64) < ROWS);
    // The next one goes on when the lease of the killed run is over.
    let started = Instant::now();
    loop {
        let output = bundle.output(&["run", "shop", "--max-runs", "60"]);
        if output.status.success() {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(240),
            "{}{}",
            text(&output.stdout),
            text(&output.stderr)
        );
        std::thread::sleep(Duration::from_secs(2));
    }
    assert_each_once(&bundle, ROWS);
}

/// One value of more rows than a run may read, and a whole table of them: each is refused with
/// the stream, the limit and the setting, and another attempt is not offered.
pub(super) fn over_the_limit(server: &mut dyn Orders, column: &str) {
    fill(server, column);
    let table = server.table();
    server.sql(&format!(
        "UPDATE {table} SET batch = 200, seen_at = '2026-01-02 11:00:00' WHERE id > 700 AND id <= 2000"
    ));
    server.sql(&format!(
        "UPDATE {table} SET batch = batch + 1000, seen_at = '2026-01-02 12:00:00' WHERE id > 2000"
    ));
    server.sql(&format!("DELETE FROM {table} WHERE id > 2500"));
    for cursor in ["batch", "seen_at"] {
        let bundle = bundle(&format!("over-{cursor}"), server, cursor, "append");
        let printed = bundle.refused(&["run", "shop", "--max-runs", "20", "--json"]);
        for part in [
            "CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT",
            "\"retryable\":false",
            "orders",
            &format!("column {cursor}"),
            "limits.max_records (1000)",
            "clyote_run_budget_refused",
        ] {
            assert!(printed.contains(part), "{part}: {printed}");
        }
        // The rows before the value are committed, and none of the value.
        assert_each_once(&bundle, 700);
        limit(&bundle, "max_records", 1_300);
        load(&bundle);
        assert_each_once(&bundle, 2_500);
    }

    let whole = Bundle::create("over-whole", server, &[]);
    limit(&whole, "max_records", LIMIT);
    let printed = whole.refused(&["run", "shop", "--max-runs", "20", "--json"]);
    for part in [
        "CLY-SOURCE-READ-OVER-LIMIT",
        "\"retryable\":false",
        "limits.max_records (1000)",
        "clyote_run_budget_refused",
    ] {
        assert!(printed.contains(part), "{part}: {printed}");
    }
    let output = whole.output(&["export", "shop", "--jsonl"]);
    assert!(text(&output.stdout).is_empty(), "nothing is committed");
}
