//! An incremental read of a table larger than one run may read, through the binary: `--max-runs`
//! loads it in parts, from DuckDB into DuckDB.
#![cfg(feature = "duckdb")]

use std::{
    collections::BTreeSet,
    io::BufRead,
    path::PathBuf,
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);

const MANIFEST: &str = "api_version: clyote/v1
kind: duckdb
streams:
  - name: orders
    primary_key: [id]
    cursor_field: seq
    json_schema:
      type: object
      properties:
        id: {type: integer}
        seq: {type: integer}
        note: {type: [string, \"null\"]}
";

struct Project(PathBuf);

impl Project {
    /// A database whose table `orders` is what `rows`, a query of `id`, `seq` and `note`, gives.
    fn new(rows: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-large-table-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("pipelines")).unwrap();
        std::fs::create_dir_all(dir.join("manifests/shop")).unwrap();
        let project = Self(dir.canonicalize().unwrap());
        std::fs::write(project.0.join("manifests/shop/manifest.yaml"), MANIFEST).unwrap();
        project.source(&format!("CREATE TABLE orders AS {rows}"));
        project
    }

    fn source(&self, sql: &str) {
        clyote_duckdb::open(self.0.join("source.duckdb"))
            .expect("open the source")
            .execute_batch(sql)
            .expect("write the source");
    }

    /// The Pipeline `orders`, with the lines of its `limits` block.
    fn pipeline(&self, sync_mode: &str, write_mode: &str, limits: &str) {
        std::fs::write(
            self.0.join("pipelines/orders.yaml"),
            format!(
                "api_version: clyote/v1
kind: pipeline
id: orders

extract:
  source:
    manifest: shop
    config:
      path: {source}
  destination:
    manifest: duckdb
    config:
      path: {written}
  streams:
    - name: orders
      sync_mode: {sync_mode}
  output:
    write_mode: {write_mode}
  limits:
{limits}",
                source = self.0.join("source.duckdb").display(),
                written = self.0.join("written.duckdb").display(),
            ),
        )
        .unwrap();
    }

    /// Write the Pipeline's rows as JSON lines into the directory `written` instead.
    #[cfg(feature = "localfs")]
    fn write_to_a_directory(&self) {
        let path = self.0.join("pipelines/orders.yaml");
        let text = std::fs::read_to_string(&path).unwrap();
        let written = self.0.join("written.duckdb").display().to_string();
        let directory = format!("{}\n      format: jsonl", self.0.join("written").display());
        let text = text
            .replace("manifest: duckdb", "manifest: local")
            .replace(&written, &directory);
        std::fs::write(&path, text).unwrap();
    }

    fn command(&self, key: &str, arguments: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
        command
            .args(["run", "--json", "--idempotency-key", key])
            .args(arguments)
            .arg("--pipeline")
            .arg(self.0.join("pipelines/orders.yaml"))
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .current_dir(&self.0);
        command
    }

    fn run(&self, key: &str, arguments: &[&str]) -> Output {
        self.command(key, arguments).output().expect("run clyote")
    }

    /// The `id` of every row in the table the destination wrote; none before it has one.
    fn written(&self) -> Vec<i64> {
        self.written_in("orders")
    }

    fn written_in(&self, stream: &str) -> Vec<i64> {
        let path = self.0.join("written.duckdb");
        if !path.exists() {
            return Vec::new();
        }
        let database = clyote_duckdb::open(&path).expect("open what was written");
        let select = format!("SELECT id FROM clyote_main_{stream} ORDER BY id");
        let Ok(mut statement) = database.prepare(&select) else {
            return Vec::new();
        };
        statement
            .query_map([], |row| row.get::<_, i64>(0))
            .expect("read the ids")
            .map(|id| id.expect("an id"))
            .collect()
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The result of a run: the last JSON document of standard output.
fn result(output: &Output) -> Value {
    let text = String::from_utf8_lossy(&output.stdout);
    serde_json::from_str(&text)
        .or_else(|_| serde_json::from_str(text.lines().last().unwrap_or_default()))
        .unwrap_or_else(|error| panic!("{error}: {}", said(output)))
}

/// Every id from 1 to `last`, each once.
#[track_caller]
fn assert_each_once(ids: &[i64], last: i64) {
    let distinct: BTreeSet<i64> = ids.iter().copied().collect();
    assert_eq!(
        (ids.len() as i64, distinct.len() as i64),
        (last, last),
        "rows and distinct keys"
    );
    assert_eq!(distinct.last(), Some(&last));
}

const FIVE_THOUSAND: &str =
    "SELECT range AS id, range AS seq, 'note ' || range AS note FROM range(1, 5001)";
const A_THOUSAND: &str = "    max_records: 1000\n";

fn loads_five_thousand_rows(write_mode: &str) {
    let project = Project::new(FIVE_THOUSAND);
    project.pipeline("incremental", write_mode, A_THOUSAND);
    let output = project.run("load", &["--max-runs", "20"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    assert_each_once(&project.written(), 5000);
    let result = result(&output);
    assert_eq!(result["runs"], 5, "{result}");
    assert!(result["windows_remaining"].is_null(), "{result}");
}

#[test]
fn append_loads_a_table_past_the_record_limit() {
    loads_five_thousand_rows("append");
}

#[test]
fn append_deduped_loads_a_table_past_the_record_limit() {
    loads_five_thousand_rows("append_deduped");
}

/// The result of a run that ended with `code`.
#[track_caller]
fn ended(output: &Output, code: i32) -> Value {
    assert_eq!(output.status.code(), Some(code), "{}", said(output));
    result(output)
}

#[test]
fn a_run_without_max_runs_commits_a_part_and_says_that_work_remains() {
    let project = Project::new(FIVE_THOUSAND);
    project.pipeline("incremental", "append", A_THOUSAND);
    let first = ended(&project.run("one", &[]), 0);
    assert_eq!(first["windows_remaining"], true, "{first}");
    assert_eq!(project.written().len(), 1000);
    let second = ended(&project.run("two", &[]), 0);
    assert_eq!(second["windows_remaining"], true, "{second}");
    assert_each_once(&project.written(), 2000);
}

#[test]
fn a_run_under_its_limits_commits_once_and_leaves_nothing() {
    let project =
        Project::new("SELECT range AS id, range AS seq, NULL AS note FROM range(1, 1001)");
    project.pipeline("incremental", "append", A_THOUSAND);
    let result = ended(&project.run("load", &["--max-runs", "20"]), 0);
    assert!(result["runs"].is_null(), "one run: {result}");
    assert!(result["windows_remaining"].is_null(), "{result}");
    assert_each_once(&project.written(), 1000);
}

#[test]
fn rows_that_share_a_value_across_the_stop_stay_together() {
    // Seven rows for each value: 1,000 is not a multiple of seven, so every stop falls inside one.
    let project =
        Project::new("SELECT range AS id, range // 7 AS seq, NULL AS note FROM range(1, 5001)");
    for write_mode in ["append", "append_deduped"] {
        let _ = std::fs::remove_file(project.0.join("written.duckdb"));
        project.pipeline("incremental", write_mode, A_THOUSAND);
        let result = ended(&project.run(write_mode, &["--max-runs", "20"]), 0);
        assert_eq!(result["runs"], 6, "{result}");
        assert_each_once(&project.written(), 5000);
    }
}

#[test]
fn one_value_of_more_rows_than_the_limit_is_refused_and_named() {
    // 10 rows, then 1,500 of one value, then 10.
    let project = Project::new(
        "SELECT range AS id, CASE WHEN range <= 10 THEN 1 WHEN range <= 1510 THEN 2 ELSE 3 END AS seq, NULL AS note FROM range(1, 1521)",
    );
    project.pipeline("incremental", "append", A_THOUSAND);
    let output = project.run("load", &["--max-runs", "20"]);
    let result = ended(&output, 3);
    let said = said(&output);
    assert_eq!(
        result["code"], "CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT",
        "{said}"
    );
    assert_eq!(result["retryable"], false, "{said}");
    for part in ["main.orders", "column seq", "limits.max_records (1000)"] {
        assert!(said.contains(part), "{part}: {said}");
    }
    // What came before it is committed, and nothing of it.
    assert_each_once(&project.written(), 10);

    // A limit that holds the value reads on from there.
    project.pipeline("incremental", "append", "    max_records: 1500\n");
    ended(&project.run("more", &["--max-runs", "20"]), 0);
    assert_each_once(&project.written(), 1520);
}

#[test]
fn a_null_cursor_is_refused_in_every_part() {
    let project = Project::new(FIVE_THOUSAND);
    project.pipeline("incremental", "append", A_THOUSAND);
    ended(&project.run("one", &[]), 0);
    project.source("INSERT INTO orders VALUES (5001, NULL, 'no cursor')");
    let output = project.run("two", &["--max-runs", "20"]);
    let result = ended(&output, 3);
    assert_eq!(
        result["code"],
        "CLY-SOURCE-CURSOR-NULL",
        "{}",
        said(&output)
    );
    assert_each_once(&project.written(), 1000);
    project.source("UPDATE orders SET seq = 5001 WHERE seq IS NULL");
    ended(&project.run("three", &["--max-runs", "20"]), 0);
    assert_each_once(&project.written(), 5001);
}

#[test]
fn rows_added_between_two_parts_are_loaded() {
    let project = Project::new(FIVE_THOUSAND);
    project.pipeline("incremental", "append", "    max_records: 1000\n");
    ended(&project.run("one", &[]), 0);
    // At the end, and at a value that later parts have yet to read.
    project.source("INSERT INTO orders SELECT range, range, 'late' FROM range(5001, 5101)");
    project.source("INSERT INTO orders SELECT range, 3000, 'late' FROM range(5101, 5151)");
    ended(&project.run("two", &["--max-runs", "20"]), 0);
    assert_each_once(&project.written(), 5150);
}

#[test]
fn a_where_and_the_limits_of_bytes_and_pages_end_a_part_too() {
    for limits in [
        "    max_total_bytes: 30000\n    max_response_bytes: 20000\n",
        "    max_pages: 2\n",
    ] {
        let project = Project::new(FIVE_THOUSAND);
        project.pipeline("incremental", "append", limits);
        let path = project.0.join("pipelines/orders.yaml");
        let text = std::fs::read_to_string(&path).unwrap();
        let text = text.replace(
            "      sync_mode",
            "      where: id % 2 = 0\n      sync_mode",
        );
        std::fs::write(&path, text).unwrap();
        let output = project.run("load", &["--max-runs", "20"]);
        let result = ended(&output, 0);
        assert!(result["runs"].as_u64().unwrap() > 2, "{result}");
        let written = project.written();
        assert_eq!(written.len(), 2500);
        assert!(written.iter().zip(1..).all(|(id, at)| *id == 2 * at));
    }
}

#[test]
fn a_full_refresh_past_the_limit_still_commits_nothing() {
    let project = Project::new(FIVE_THOUSAND);
    for write_mode in ["append", "overwrite"] {
        project.pipeline("full_refresh", write_mode, A_THOUSAND);
        let output = project.run(write_mode, &["--max-runs", "20"]);
        let result = ended(&output, 3);
        let said = said(&output);
        assert_eq!(result["code"], "CLY-SOURCE-READ-OVER-LIMIT", "{said}");
        assert_eq!(result["retryable"], false, "{said}");
        assert!(said.contains("limits.max_records (1000)"), "{said}");
        assert!(project.written().is_empty());
        assert_stored_refusal(&project, write_mode);
    }
}

/// The run of `key` was refused: its record has the code every release reads, and the same key
/// again is told, as the run was, that another attempt ends the same way.
#[track_caller]
fn assert_stored_refusal(project: &Project, key: &str) {
    let stored = ended(&project.run(key, &[]), 3);
    assert_eq!(stored["reused"], true, "{stored}");
    assert_eq!(stored["code"], "execution_failed", "{stored}");
    assert_eq!(
        (&stored["retryable"], &stored["retry_class"]),
        (&Value::Bool(false), &Value::from("input")),
        "{stored}"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn a_refused_run_into_a_directory_is_told_so_again_for_its_key() {
    let project = Project::new(FIVE_THOUSAND);
    project.pipeline("full_refresh", "append", A_THOUSAND);
    project.write_to_a_directory();
    let refused = ended(&project.run("load", &[]), 3);
    assert_eq!(refused["code"], "CLY-SOURCE-READ-OVER-LIMIT", "{refused}");
    assert_stored_refusal(&project, "load");
}

/// Start a chain under `key`, and kill it as soon as its part number `parts` ended.
#[track_caller]
fn kill_after(project: &Project, key: &str, parts: usize) {
    let mut child = project
        .command(key, &["--max-runs", "60"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("start clyote");
    // Each part ends with this event.
    let mut log = std::io::BufReader::new(child.stderr.take().unwrap())
        .lines()
        .map_while(Result::ok);
    let ended_parts = log
        .by_ref()
        .filter(|line| line.contains("clyote_run_terminal"))
        .take(parts)
        .count();
    // The log is read until the process is stopped: a run that cannot write to it ends by itself.
    let rest = std::thread::spawn(move || log.for_each(drop));
    let ended = child.try_wait().expect("the state of the run");
    child.kill().expect("kill the run");
    child.wait().expect("the end of the run");
    rest.join().expect("the rest of the log");
    assert_eq!(ended_parts, parts);
    assert!(
        ended.is_none(),
        "the run ended before it was killed: {ended:?}"
    );
}

/// A table of the source whose readers wait at a named pipe until the test opens the other end, so
/// a run can be stopped in the middle of its read on a machine of any speed.
#[cfg(unix)]
struct Gate<'a> {
    project: &'a Project,
    table: &'static str,
    pipe: PathBuf,
}

#[cfg(unix)]
impl<'a> Gate<'a> {
    fn before(project: &'a Project, table: &'static str) -> Self {
        let pipe = project.0.join("gate");
        let made = Command::new("mkfifo").arg(&pipe).status();
        assert!(made.expect("run mkfifo").success());
        project.source(&format!(
            "ALTER TABLE {table} RENAME TO stored;
             CREATE VIEW {table} AS SELECT id, seq, note FROM stored
             WHERE (SELECT max(length(content)) FROM read_text('{}')) >= 0;",
            pipe.display()
        ));
        let path = project.0.join("pipelines/orders.yaml");
        let text = std::fs::read_to_string(&path).unwrap();
        let database = "source.duckdb\n";
        assert!(text.contains(database));
        let outside = format!("{database}      external_files: true\n");
        std::fs::write(&path, text.replace(database, &outside)).unwrap();
        Self {
            project,
            table,
            pipe,
        }
    }

    /// Wait until `child` reads the table. It goes on when what this returns is dropped.
    #[track_caller]
    fn reached_by(&self, child: &mut std::process::Child) -> std::fs::File {
        let (opened, reached) = std::sync::mpsc::channel();
        let pipe = self.pipe.clone();
        // The pipe opens when a reader has opened it too.
        std::thread::spawn(move || {
            let _ = opened.send(std::fs::OpenOptions::new().write(true).open(pipe));
        });
        match reached.recv_timeout(Duration::from_secs(60)) {
            Ok(end) => end.expect("open the pipe"),
            Err(_) => {
                let ended = child.try_wait();
                let _ = child.kill();
                panic!("the run did not read the table in 60 seconds: {ended:?}");
            }
        }
    }

    /// Start a run or a chain, and kill it in its first read of the table after `parts` of its
    /// runs ended.
    #[track_caller]
    fn kill_after(&self, key: &str, arguments: &[&str], parts: usize) {
        let log = self.project.0.join("killed.log");
        let mut child = self
            .project
            .command(key, arguments)
            .stdout(std::process::Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .expect("start clyote");
        loop {
            let waits = self.reached_by(&mut child);
            // What the process logged before it came to the pipe is in the file.
            let logged = std::fs::read_to_string(&log).unwrap();
            if logged.matches("\"clyote_run_terminal\"").count() == parts {
                child.kill().expect("kill the run");
                child.wait().expect("the end of the run");
                drop(waits);
                return;
            }
        }
    }

    /// Put the table back.
    fn open(self) {
        let table = self.table;
        self.project.source(&format!(
            "DROP VIEW {table}; ALTER TABLE stored RENAME TO {table}"
        ));
    }
}

/// Run `key` until it succeeds, once the lease of a killed run is free.
fn run_once_free(project: &Project, key: &str) -> Output {
    let started = Instant::now();
    loop {
        let output = project.run(key, &["--max-runs", "60"]);
        // 75: another run holds the lease.
        if output.status.code() != Some(75) || started.elapsed() > Duration::from_secs(180) {
            break output;
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

#[test]
fn a_run_killed_between_two_parts_loses_and_repeats_nothing() {
    let project = Project::new(FIVE_THOUSAND);
    project.pipeline("incremental", "append", "    max_records: 100\n");
    kill_after(&project, "killed", 3);
    let written = project.written();
    assert!((300..5000).contains(&written.len()), "{}", written.len());
    assert_each_once(&written, written.len() as i64);

    // Another job goes on.
    ended(&run_once_free(&project, "next"), 0);
    assert_each_once(&project.written(), 5000);
}

#[cfg(feature = "localfs")]
#[test]
fn a_directory_also_gets_a_part_and_the_event_names_the_limit() {
    let project = Project::new(FIVE_THOUSAND);
    project.pipeline("incremental", "append", A_THOUSAND);
    project.write_to_a_directory();
    let loaded = ended(&project.run("load", &["--max-runs", "20"]), 0);
    assert_eq!(loaded["runs"], 5, "{loaded}");

    project.source("INSERT INTO orders SELECT range, 6000, NULL FROM range(5001, 6502)");
    let output = project.run("over", &["--max-runs", "20"]);
    assert_eq!(output.status.code(), Some(3), "{}", said(&output));
    let text = String::from_utf8_lossy(&output.stderr).into_owned();
    let event: Value = text
        .lines()
        .filter(|line| line.contains("clyote_run_budget_refused"))
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap_or_else(|| panic!("no event: {text}"));
    assert_eq!(event["limit"], "records", "{event}");
    let remedy = event["remedy"].as_str().unwrap();
    assert!(remedy.contains("limits.max_records (1000)"), "{event}");
}

#[test]
fn streams_that_share_the_limit_each_reach_their_end() {
    let project = Project::new(FIVE_THOUSAND);
    project.source(
        "CREATE TABLE events AS SELECT id, id // 5 AS seq, note FROM orders WHERE id <= 2500",
    );
    let (head, stream) = MANIFEST.split_once("  - name: orders").unwrap();
    std::fs::write(
        project.0.join("manifests/shop/manifest.yaml"),
        format!("{head}  - name: orders{stream}  - name: events{stream}"),
    )
    .unwrap();
    project.pipeline("incremental", "append", A_THOUSAND);
    let path = project.0.join("pipelines/orders.yaml");
    let text = std::fs::read_to_string(&path).unwrap();
    let one = "      sync_mode: incremental\n";
    let both = format!("{one}    - name: events\n{one}");
    std::fs::write(&path, text.replace(one, &both)).unwrap();
    let result = ended(&project.run("load", &["--max-runs", "20"]), 0);
    assert!(result["windows_remaining"].is_null(), "{result}");
    assert_each_once(&project.written(), 5000);
    assert_each_once(&project.written_in("events"), 2500);
}

/// The Pipeline `orders` with two more streams that one run reads to their end: `visits`, 300
/// rows read by a cursor, and `kinds`, 7 rows read whole.
fn beside_two_small_tables(limits: &str) -> Project {
    let project = Project::new(FIVE_THOUSAND);
    project.source(
        "CREATE TABLE kinds AS FROM orders WHERE id <= 7;
         CREATE TABLE visits AS FROM orders WHERE id <= 300;",
    );
    let (head, stream) = MANIFEST.split_once("  - name: orders").unwrap();
    let streams = ["orders", "visits", "kinds"].map(|name| format!("  - name: {name}{stream}"));
    std::fs::write(
        project.0.join("manifests/shop/manifest.yaml"),
        format!("{head}{}", streams.concat()),
    )
    .unwrap();
    project.pipeline("incremental", "append", limits);
    let path = project.0.join("pipelines/orders.yaml");
    let text = std::fs::read_to_string(&path).unwrap();
    let orders = "    - name: orders\n";
    let first = "    - name: visits\n      sync_mode: incremental\n    - name: kinds\n      sync_mode: full_refresh\n";
    std::fs::write(&path, text.replace(orders, &format!("{first}{orders}"))).unwrap();
    project
}

#[track_caller]
fn assert_three_tables_once(project: &Project) {
    assert_each_once(&project.written_in("kinds"), 7);
    assert_each_once(&project.written_in("visits"), 300);
    assert_each_once(&project.written(), 5000);
}

#[test]
fn a_chain_reads_again_no_stream_that_it_read_to_its_end() {
    let project = beside_two_small_tables(A_THOUSAND);
    let result = ended(&project.run("load", &["--max-runs", "20"]), 0);
    assert_eq!(result["runs"], 6, "{result}");
    assert!(result["windows_remaining"].is_null(), "{result}");
    assert_three_tables_once(&project);
    // The same command again finds its runs, and writes nothing.
    let again = ended(&project.run("load", &["--max-runs", "20"]), 0);
    assert_eq!(
        (&again["runs"], &again["reused"]),
        (&result["runs"], &Value::Bool(true))
    );
    assert_three_tables_once(&project);
}

#[test]
fn a_chain_started_again_with_its_key_leaves_out_what_its_stored_runs_ended() {
    let project = beside_two_small_tables(A_THOUSAND);
    // The first run reads the two small tables to their end, so a chain that stops after it has
    // no later run that says so.
    for runs in ["1", "3"] {
        let part = ended(&project.run("load", &["--max-runs", runs]), 0);
        assert_eq!(part["windows_remaining"], true, "{part}");
    }
    let result = ended(&project.run("load", &["--max-runs", "20"]), 0);
    assert_eq!(result["runs"], 6, "{result}");
    assert_three_tables_once(&project);
}

/// The first run ends two streams, so the unfinished run that the kill leaves reads fewer than the
/// Pipeline names. The chain goes on with its key only when it reads what that run did.
#[cfg(unix)]
#[track_caller]
fn assert_goes_on_when_killed_after(parts: usize) {
    // The lease of the killed run lasts as long as its deadline.
    let limits = format!("{A_THOUSAND}    deadline_seconds: 20\n");
    let project = beside_two_small_tables(&limits);
    let gate = Gate::before(&project, "orders");
    gate.kill_after("load", &["--max-runs", "60"], parts);
    gate.open();
    assert_eq!(project.written().len(), parts * 1000 - 307);
    let result = ended(&run_once_free(&project, "load"), 0);
    assert_eq!(result["runs"], 6, "{result}");
    assert_three_tables_once(&project);
}

#[cfg(unix)]
#[test]
fn a_chain_killed_in_the_run_after_a_stream_ended_goes_on_with_its_key() {
    assert_goes_on_when_killed_after(1);
}

#[cfg(unix)]
#[test]
fn a_chain_killed_a_run_later_goes_on_with_its_key() {
    assert_goes_on_when_killed_after(2);
}

const THREE: [&str; 3] = ["big", "mid", "small"];

/// The Pipeline `orders` of three streams in the order of [`THREE`], each empty, with runs of 100
/// rows.
fn three_streams() -> Project {
    let project = Project::new("SELECT 1 AS id, 1 AS seq, NULL AS note WHERE false");
    let (head, stream) = MANIFEST.split_once("  - name: orders").unwrap();
    let streams = THREE.map(|name| format!("  - name: {name}{stream}"));
    std::fs::write(
        project.0.join("manifests/shop/manifest.yaml"),
        format!("{head}{}", streams.concat()),
    )
    .unwrap();
    for name in THREE {
        project.source(&format!("CREATE TABLE {name} AS FROM orders"));
    }
    // The lease of a killed run lasts as long as its deadline.
    let limits = "    max_records: 100\n    deadline_seconds: 20\n";
    project.pipeline("incremental", "append", limits);
    let path = project.0.join("pipelines/orders.yaml");
    let text = std::fs::read_to_string(&path).unwrap();
    let one = "    - name: orders\n      sync_mode: incremental\n";
    let all = THREE.map(|name| one.replace("orders", name));
    std::fs::write(&path, text.replace(one, &all.concat())).unwrap();
    project
}

impl Project {
    /// `rows` more rows in the table `stream`, each of a value of its own.
    fn grow(&self, stream: &str, rows: usize) {
        self.source(&format!(
            "INSERT INTO {stream} SELECT last + range, last + range, NULL
             FROM range(1, {rows} + 1), (SELECT coalesce(max(id), 0) AS last FROM {stream})"
        ));
    }

    /// The `id` of each row that arrived, in the table of the database or in the files of the
    /// directory, each once.
    #[track_caller]
    fn arrived(&self, stream: &str) -> Vec<i64> {
        let mut ids = self.written_in(stream);
        let mut folders = vec![self.0.join("written/data")];
        while let Some(folder) = folders.pop() {
            for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    folders.push(path);
                } else if path.parent().unwrap().ends_with(format!("main.{stream}"))
                    && path.extension().is_some_and(|kind| kind == "jsonl")
                {
                    let text = std::fs::read_to_string(&path).unwrap();
                    ids.extend(text.lines().map(|line| {
                        serde_json::from_str::<Value>(line).unwrap()["id"]
                            .as_i64()
                            .unwrap()
                    }));
                }
            }
        }
        ids.sort_unstable();
        // The cursor takes the rows in order, so nothing is lost when none is missing below the
        // last and nothing is repeated when there are no more than that.
        if let Some(last) = ids.last() {
            assert_each_once(&ids, *last);
        }
        ids
    }

    fn arrived_in_all(&self) -> [usize; 3] {
        THREE.map(|stream| self.arrived(stream).len())
    }
}

/// The event that says with which stream the run began, when that was not the first of the file.
fn began_with(output: &Output) -> Option<(String, String)> {
    let text = String::from_utf8_lossy(&output.stderr);
    let mut events = text
        .lines()
        .filter(|line| line.contains("\"clyote_stream_turn\""))
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    let event = events.next()?;
    assert!(events.next().is_none(), "said once: {text}");
    let field = |name: &str| event[name].as_str().unwrap().to_owned();
    Some((field("stream"), field("reason")))
}

/// Single runs, one after another with a new key each, while `big` always has more than a run
/// may read.
fn serves_every_stream_in_turn(project: &Project) {
    project.grow("mid", 150);
    project.grow("small", 10);
    let mut orders = Vec::new();
    for run in 1..=6 {
        project.grow("big", 300);
        let output = project.run(&format!("run-{run}"), &[]);
        assert_eq!(ended(&output, 0)["windows_remaining"], true);
        let began = began_with(&output);
        orders.push(began.map_or("main/big".to_owned(), |(stream, reason)| {
            assert_eq!(reason, "waited");
            stream
        }));
        project.arrived_in_all();
    }
    // A stream without new rows is at its end, so it waits for nothing.
    assert_eq!(
        orders,
        [
            "main/big",
            "main/mid",
            "main/small",
            "main/mid",
            "main/big",
            "main/big"
        ]
    );
    assert_eq!(project.arrived_in_all()[1..], [150, 10]);
}

#[test]
fn single_runs_into_a_database_serve_every_stream_in_turn() {
    serves_every_stream_in_turn(&three_streams());
}

#[cfg(feature = "localfs")]
#[test]
fn single_runs_into_a_directory_serve_every_stream_in_turn() {
    let project = three_streams();
    project.write_to_a_directory();
    serves_every_stream_in_turn(&project);
}

/// Commands with `--max-runs 4`, one after another, while `big` and `mid` always have more rows than
/// a whole chain may read: `small`, the last of the file, has its turn.
fn chains_serve_every_stream_in_turn(project: &Project) {
    project.grow("small", 50);
    let mut began = Vec::new();
    for command in 1..=6 {
        project.grow("big", 500);
        project.grow("mid", 500);
        let output = project.run(&format!("command-{command}"), &["--max-runs", "4"]);
        assert_eq!(ended(&output, 0)["windows_remaining"], true);
        began.push(began_with(&output).map_or("main/big".to_owned(), |(stream, _)| stream));
    }
    assert_eq!(
        began,
        [
            "main/big",
            "main/mid",
            "main/small",
            "main/mid",
            "main/big",
            "main/mid"
        ]
    );
    let [big, mid, small] = project.arrived_in_all();
    assert_eq!((big + mid, small), (6 * 400 - 50, 50));
}

#[test]
fn chains_into_a_database_serve_every_stream_in_turn() {
    chains_serve_every_stream_in_turn(&three_streams());
}

#[cfg(feature = "localfs")]
#[test]
fn chains_into_a_directory_serve_every_stream_in_turn() {
    let project = three_streams();
    project.write_to_a_directory();
    chains_serve_every_stream_in_turn(&project);
}

/// A value of `mid` fits no run, `big` always fills one, and `small` has one new row in each.
#[test]
fn a_stream_that_is_always_refused_does_not_stop_the_others() {
    let project = three_streams();
    project.source("INSERT INTO mid SELECT range, 1, NULL FROM range(1, 102)");
    let mut last = [0; 3];
    for run in 1..=12 {
        project.grow("big", 300);
        project.grow("small", 1);
        let before = project.arrived_in_all();
        let output = project.run(&format!("run-{run}"), &[]);
        if output.status.code() != Some(0) {
            let refused = ended(&output, 3);
            assert_eq!(refused["code"], "CLY-SOURCE-CURSOR-VALUE-OVER-LIMIT");
            assert_eq!(began_with(&output).unwrap().0, "main/mid");
        }
        let after = project.arrived_in_all();
        for stream in [0, 2] {
            if after[stream] > before[stream] {
                last[stream] = run;
            }
            // Two runs, of which one is refused, for each of the two others.
            assert!(run - last[stream] <= 4, "{last:?} at {run}");
        }
    }
    assert_eq!(project.arrived_in_all()[1], 0);
}

/// A chain keeps the order of its first run: what it can load is loaded before the value that no
/// run can hold ends it.
#[test]
fn a_chain_loads_the_other_streams_before_it_is_refused() {
    let project = three_streams();
    project.source("INSERT INTO big SELECT range, 1, NULL FROM range(1, 102)");
    project.grow("mid", 250);
    project.grow("small", 250);
    // The file names the refused stream first, so the first chain reads nothing.
    ended(&project.run("one", &["--max-runs", "20"]), 3);
    assert_eq!(project.arrived_in_all(), [0; 3]);
    let second = project.run("two", &["--max-runs", "20"]);
    ended(&second, 3);
    assert_eq!(
        began_with(&second),
        Some(("main/mid".to_owned(), "last_run_failed".to_owned()))
    );
    assert_eq!(project.arrived_in_all(), [0, 250, 250]);
}

/// A run that began with `mid` is killed while it reads, and its key comes again: it reads in
/// another order, and nothing of the first attempt is kept or missed.
#[cfg(unix)]
fn goes_on_in_another_order(project: &Project) {
    for stream in THREE {
        project.grow(stream, 250);
    }
    ended(&project.run("one", &[]), 0);
    assert_eq!(project.arrived_in_all(), [100, 0, 0]);
    let gate = Gate::before(project, "mid");
    gate.kill_after("two", &[], 0);
    gate.open();
    let started = Instant::now();
    let output = loop {
        let output = project.run("two", &[]);
        if output.status.code() != Some(75) || started.elapsed() > Duration::from_secs(120) {
            break output;
        }
        std::thread::sleep(Duration::from_secs(1));
    };
    ended(&output, 0);
    assert_eq!(
        began_with(&output),
        Some(("main/small".to_owned(), "last_run_failed".to_owned()))
    );
    assert_eq!(project.arrived_in_all(), [100, 0, 100]);
    ended(&project.run("rest", &["--max-runs", "20"]), 0);
    assert_eq!(project.arrived_in_all(), [250; 3]);
}

#[cfg(unix)]
#[test]
fn a_killed_run_starts_again_in_another_order_into_a_database() {
    goes_on_in_another_order(&three_streams());
}

#[cfg(all(unix, feature = "localfs"))]
#[test]
fn a_killed_run_starts_again_in_another_order_into_a_directory() {
    let project = three_streams();
    project.write_to_a_directory();
    goes_on_in_another_order(&project);
}
