//! One load of `clyote run pipeline` into a ClickHouse server: a DuckDB table larger than one run may
//! read, loaded by its cursor with `--max-runs`, stopped in the middle and gone on with its key.
//!
//! Ignored by default: it needs a disposable server in `CLYOTE_TEST_CLICKHOUSE_URL`, whose `default`
//! user has no password and may make users. The `clickhouse` job of .github/workflows/full-sweep.yml runs it.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::{BINARY, scratch, text};

const ROWS: u64 = 20_000;
/// The rows one run may read, so a whole load is a chain of more than twenty runs.
const ROWS_OF_A_RUN: u64 = 1_000;
/// The deadline of each run. The claim of a run that was killed ends this long after, and a minute.
const DEADLINE: u64 = 20;
const KEY: &str = "load-1";
/// The password of the user the test makes: a reference to an empty variable is refused, and the
/// `default` user of the disposable server has none.
const PASSWORD: &str = "clyote-test";

/// The disposable server, over its HTTP interface.
struct Server {
    url: String,
    address: String,
}

impl Server {
    fn named() -> Self {
        let url = std::env::var("CLYOTE_TEST_CLICKHOUSE_URL")
            .expect("CLYOTE_TEST_CLICKHOUSE_URL names the server");
        let address = url
            .strip_prefix("http://")
            .expect("a plain http:// address")
            .trim_end_matches('/')
            .to_owned();
        Self { url, address }
    }

    /// What the server answers to `sql`. HTTP/1.0 has no chunks, so the body ends with the socket.
    fn ask(&self, sql: &str) -> String {
        let mut socket = TcpStream::connect(&self.address).expect("the server answers");
        socket
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        write!(
            socket,
            "POST / HTTP/1.0\r\nHost: {}\r\nContent-Length: {}\r\n\r\n{sql}",
            self.address,
            sql.len()
        )
        .unwrap();
        let mut answer = Vec::new();
        socket.read_to_end(&mut answer).unwrap();
        let answer = text(&answer);
        let (head, body) = answer.split_once("\r\n\r\n").expect("an HTTP answer");
        assert!(
            head.lines().next().unwrap_or_default().contains(" 200 "),
            "{sql}: {answer}"
        );
        body.trim_end().to_owned()
    }

    fn tables_of(&self, prefix: &str) -> Vec<String> {
        self.ask(&format!(
            "SELECT name FROM system.tables WHERE database = 'default' AND startsWith(name, '{prefix}_') ORDER BY name FORMAT TSVRaw"
        ))
        .lines()
        .map(str::to_owned)
        .collect()
    }

    /// The rows of `table` and its distinct ids; none before the table is there.
    fn rows(&self, prefix: &str, table: &str) -> (u64, u64) {
        if !self.tables_of(prefix).iter().any(|name| name == table) {
            return (0, 0);
        }
        let counted = self.ask(&format!(
            "SELECT count(), uniqExact(id) FROM `{table}` FORMAT TSVRaw"
        ));
        let (rows, ids) = counted.split_once('\t').expect("two numbers");
        (rows.parse().unwrap(), ids.parse().unwrap())
    }
}

/// The project of the test, and the user and the tables of its prefix, which are dropped at the end.
struct Project {
    directory: PathBuf,
    server: Server,
    prefix: String,
}

impl Project {
    fn new() -> Self {
        let project = Self {
            directory: scratch("clickhouse-chain"),
            server: Server::named(),
            prefix: format!("clyote_it_chain_{}", std::process::id()),
        };
        let user = &project.prefix;
        for statement in [
            format!("CREATE USER {user} IDENTIFIED BY '{PASSWORD}'"),
            format!("GRANT ALL ON default.* TO {user}"),
            format!("GRANT SELECT ON system.* TO {user}"),
        ] {
            project.server.ask(&statement);
        }
        project.fill_the_source();
        project.write(
            "manifests/shop/manifest.yaml",
            "api_version: clyote/v1
kind: duckdb
streams:
  - name: shop_orders
    primary_key: [id]
    cursor_field: seq
    json_schema:
      type: object
      properties:
        id: {type: integer}
        seq: {type: integer}
        note: {type: [string, \"null\"]}
",
        );
        project.write(
            "pipelines/orders.yaml",
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: orders
extract:
  source:
    manifest: shop
    config:
      path: {source}
  destination:
    manifest: clickhouse
    config:
      url: {url}
      database: default
      allow_insecure_loopback: true
    secrets:
      user_secret: env:E2E_CLICKHOUSE_USER
      password_secret: env:E2E_CLICKHOUSE_PASSWORD
  streams:
    - name: shop_orders
      sync_mode: incremental
  output:
    write_mode: append
    table_prefix: {prefix}
  limits:
    max_records: {ROWS_OF_A_RUN}
    deadline_seconds: {DEADLINE}
",
                source = project.directory.join("source.duckdb").display(),
                url = project.server.url,
                prefix = project.prefix,
            ),
        );
        project
    }

    fn write(&self, name: &str, contents: &str) {
        let path = self.directory.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    /// The table `shop_orders` of `source.duckdb`, which a first Pipeline loads from a file. Seven rows
    /// share each value of the cursor.
    fn fill_the_source(&self) {
        let rows: String = (1..=ROWS)
            .map(|id| format!("{{\"id\": {id}, \"seq\": {}, \"note\": \"n\"}}\n", id / 7))
            .collect();
        self.write("rows/orders.jsonl", &rows);
        self.write(
            "manifests/rows/manifest.yaml",
            &format!(
                "api_version: clyote/v1
kind: files
format: jsonl
streams:
  - name: orders
    path: file://{}/
",
                self.directory.join("rows").display()
            ),
        );
        self.write(
            "pipelines/fill.yaml",
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: fill
extract:
  source:
    manifest: rows
  destination:
    manifest: duckdb
    config:
      path: {}
  streams:
    - name: orders
      sync_mode: incremental
  output:
    write_mode: append
    table_prefix: shop
    schema:
      type: object
      properties:
        id: {{type: integer}}
        seq: {{type: integer}}
        note: {{type: string}}
",
                self.directory.join("source.duckdb").display()
            ),
        );
        let output = self.command("fill", &[]).output().unwrap();
        assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    }

    /// `clyote run pipeline` of a Pipeline of the project. A debug build checks the destinations of
    /// its requests as a release build does.
    fn command(&self, pipeline: &str, arguments: &[&str]) -> Command {
        let mut command = Command::new(BINARY);
        command
            .args(["run", "pipeline"])
            .arg(self.directory.join(format!("pipelines/{pipeline}.yaml")))
            .arg("--json")
            .args(arguments)
            .env("CLYOTE_TEST_EGRESS_STRICT", "1")
            .env("E2E_CLICKHOUSE_USER", &self.prefix)
            .env("E2E_CLICKHOUSE_PASSWORD", PASSWORD)
            .current_dir(&self.directory)
            .stdin(Stdio::null());
        command
    }

    fn chain(&self) -> Command {
        self.command("orders", &["--max-runs", "60", "--idempotency-key", KEY])
    }

    /// The name of the one table of the stream: its namespace and its name, as a JSON list.
    fn table(&self) -> String {
        format!("{}_[\"main\",\"shop_orders\"]", self.prefix)
    }

    fn loaded(&self) -> (u64, u64) {
        self.server.rows(&self.prefix, &self.table())
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        // A test that failed keeps its tables and its files for a person to look at.
        if std::thread::panicking() {
            return;
        }
        for table in self.server.tables_of(&self.prefix) {
            self.server.ask(&format!("DROP TABLE `{table}` SYNC"));
        }
        self.server.ask(&format!("DROP USER {}", self.prefix));
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn said(output: &Output) -> String {
    format!("{}{}", text(&output.stdout), text(&output.stderr))
}

/// The result of a run that ended well: the last JSON document of standard output.
#[track_caller]
fn result(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(0), "{}", said(output));
    let text = text(&output.stdout);
    serde_json::from_str(&text)
        .or_else(|_| serde_json::from_str(text.lines().last().unwrap_or_default()))
        .unwrap_or_else(|error| panic!("{error}: {}", said(output)))
}

/// Every row is in the table once: after a chain that was killed and started again with its key,
/// and after a third start, which finds every run of the chain done.
#[test]
#[ignore = "needs a disposable ClickHouse server in CLYOTE_TEST_CLICKHOUSE_URL"]
fn a_chain_that_was_killed_goes_on_with_its_key_and_loads_every_row_once() {
    let project = Project::new();

    let log = project.directory.join("killed.log");
    let mut chain = project
        .chain()
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let started = Instant::now();
    while project.loaded().0 < 3 * ROWS_OF_A_RUN {
        assert!(
            chain.try_wait().unwrap().is_none() && started.elapsed() < Duration::from_secs(120),
            "the chain ended or wrote nothing: {:?}\n{}",
            project.loaded(),
            std::fs::read_to_string(&log).unwrap_or_default()
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    chain.kill().unwrap();
    chain.wait().unwrap();
    // The last statement of the killed run may still be at work on the server.
    std::thread::sleep(Duration::from_secs(2));
    let (rows, ids) = project.loaded();
    assert!(rows < ROWS, "killed in the middle, with {rows} rows");
    assert_eq!(rows, ids, "no row twice");

    // The killed run keeps its claim until it ends by itself: until then a start is refused.
    let started = Instant::now();
    let output = loop {
        let output = project.chain().output().unwrap();
        let waits = ["lease_held", "append_in_flight", "pipeline_active"]
            .iter()
            .any(|code| said(&output).contains(code));
        if output.status.success() || !waits {
            break output;
        }
        assert!(
            started.elapsed() < Duration::from_secs(DEADLINE + 120),
            "{}",
            said(&output)
        );
        std::thread::sleep(Duration::from_secs(5));
    };
    let ended = result(&output);
    assert!(ended["windows_remaining"].is_null(), "{ended}");
    assert_eq!(project.loaded(), (ROWS, ROWS), "{ended}");

    let again = result(&project.chain().output().unwrap());
    assert!(again["windows_remaining"].is_null(), "{again}");
    assert_eq!(project.loaded(), (ROWS, ROWS), "{again}");

    // The load made the table of the stream and the two tables of its own, and left no other.
    assert_eq!(
        project.server.tables_of(&project.prefix),
        [
            project.table(),
            format!("{}_control", project.prefix),
            format!("{}_lease_log", project.prefix)
        ]
    );
}
