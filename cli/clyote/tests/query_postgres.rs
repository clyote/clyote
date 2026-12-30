//! A Pipeline that loads into PostgreSQL and the same one that loads into `local`, run and read
//! through the binary: `query` and `export` give the same rows from both, the SQL never reaches
//! the server, and a refusal names what is missing without a password.
//!
//! Ignored by default: each test needs `CLYOTE_TEST_POSTGRES_DISPOSABLE=1` and
//! `CLYOTE_TEST_POSTGRES_PORT`, the disposable server the other PostgreSQL tests use (role and
//! database `clyote_test`). `dev/scripts/test-postgres-local.sh` runs them one at a time.

use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use serde_json::{Map, Value, json};
use tiny_http::{Header, Response, Server};

const PASSWORD_VARIABLE: &str = "CLYOTE_TEST_PG_PASSWORD";
const ROLE_PASSWORD: &str = "query-reader-7b1e";
/// The rows of the big table: more than one page of a scan.
const BIG: i64 = 5_000;

fn password() -> String {
    std::env::var("CLYOTE_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "clyote-test".to_owned())
}

fn server_port() -> u16 {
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

fn admin() -> postgres::Client {
    postgres::Config::new()
        .host("127.0.0.1")
        .port(server_port())
        .user("clyote_test")
        .password(password())
        .dbname("clyote_test")
        .connect(postgres::NoTls)
        .expect("connect to the disposable server")
}

/// Every kind of column the destination makes, nulls included.
fn items() -> Value {
    // A double whose shortest spelling, `1e23`, hides digits: `export --out` writes its rows from
    // what the database gives.
    let large: Value = serde_json::from_str("99999999999999991611392.0").expect("a number");
    json!([
        {"id": 1, "label": "bulbasaur \"one\"\ttab", "whole": 9_007_199_254_740_993_i64,
         "plain": 12.5, "price": 1234.56, "flag": true, "born": "2026-06-01",
         "wall": "2026-06-01T10:11:12", "seen_at": "2026-06-01T10:11:12Z", "clock": "10:11:12",
         "tags": ["a", "b"], "extra": {"b": 2, "a": [1, {"c": null}]}},
        {"id": 2, "label": null, "whole": null, "plain": null, "price": null, "flag": null,
         "born": null, "wall": null, "seen_at": null, "clock": null, "tags": null, "extra": null},
        {"id": 3, "label": "", "whole": -5, "plain": large, "price": -0.01, "flag": false,
         "born": "1969-12-31", "wall": "1969-12-31T23:59:59", "seen_at": "2026-01-02T03:04:05+02:00",
         "clock": "00:00:00", "tags": [], "extra": {}},
    ])
}

/// A loopback source of the three streams of the manifest.
struct Source {
    authority: String,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Source {
    fn start() -> Self {
        let server = Server::http("127.0.0.1:0").expect("a loopback server");
        let port = server.server_addr().to_ip().expect("an IP address").port();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let big = Value::Array(
            (1..=BIG)
                .map(|id| json!({"id": id, "body": format!("row {id}")}))
                .collect(),
        )
        .to_string();
        let items = items().to_string();
        let handle = std::thread::spawn(move || {
            while !flag.load(Ordering::SeqCst) {
                let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(50)) else {
                    continue;
                };
                let body = if request.url().starts_with("/items") {
                    items.clone()
                } else if request.url().starts_with("/big") {
                    big.clone()
                } else {
                    "[]".to_owned()
                };
                let header =
                    Header::from_bytes("content-type", "application/json").expect("a header");
                let _ = request.respond(Response::from_string(body).with_header(header));
            }
        });
        Self {
            authority: format!("127.0.0.1:{port}"),
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// A bundle with the Pipeline `pg`, which loads into a schema of its own, and `flat`, which loads
/// the same into a directory. The schema and the role are dropped at the end.
struct Project {
    dir: PathBuf,
    schema: String,
    role: String,
    _source: Source,
}

impl Project {
    fn new(label: &str) -> Self {
        let port = server_port();
        let dir = super::scratch(&format!("query-pg-{label}"))
            .canonicalize()
            .expect("the directory");
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("a clock")
            .subsec_nanos();
        let schema = format!("query_{label}_{}_{nonce}", std::process::id());
        let role = format!("{schema}_reader");
        let project = Self {
            dir,
            schema,
            role,
            _source: Source::start(),
        };
        let authority = &project._source.authority;
        project.write(
            "manifests/shop-api/manifest.yaml",
            &format!(
                "api_version: clyote/v1
kind: manifest
id: shop-api
version: 0.1.0
base_url: http://{authority}/
check: {{stream_names: [items]}}
streams:
  - name: items
    path: items
    primary_key: [id]
    records_path: []
    schema:
      type: object
      required: [id]
      properties:
        id: {{type: integer}}
        label: {{type: [string, \"null\"]}}
        whole: {{type: [integer, \"null\"]}}
        plain: {{type: [number, \"null\"]}}
        price: {{type: [number, \"null\"], format: decimal, x-clyote-precision: 12, x-clyote-scale: 2}}
        flag: {{type: [boolean, \"null\"]}}
        born: {{type: [string, \"null\"], format: date}}
        wall: {{type: [string, \"null\"], format: date-time-local}}
        seen_at: {{type: [string, \"null\"], format: date-time}}
        clock: {{type: [string, \"null\"], format: time}}
        tags: {{type: [array, \"null\"], items: {{type: string}}}}
        extra: {{type: [object, \"null\"]}}
  - name: big
    path: big
    primary_key: [id]
    records_path: []
    schema:
      type: object
      required: [id]
      properties:
        id: {{type: integer}}
        body: {{type: string}}
  - name: nothing
    path: nothing
    primary_key: [id]
    records_path: []
    schema:
      type: object
      required: [id]
      properties:
        id: {{type: integer}}
"
            ),
        );
        let postgres = format!(
            "  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: clyote_test\n    username: clyote_test\n    ssl_mode: disable\n    target_schema: {}\n  secrets:\n    password_secret: env:{PASSWORD_VARIABLE}\n",
            project.schema
        );
        let flat = "  manifest: local\n  config:\n    path: data\n    format: parquet\n";
        for (id, destination, prefix) in [
            ("pg", postgres.as_str(), "  table_prefix: clyote\n"),
            ("flat", flat, ""),
        ] {
            project.write(
                &format!("pipelines/{id}/pipeline.yaml"),
                &format!(
                    "api_version: clyote/v1
kind: pipeline
id: {id}
source:
  manifest: shop-api
  network:
    insecure_http_hosts: [\"{authority}\"]
destination:
{destination}output:
  write_mode: overwrite
{prefix}streams:
  - name: items
    sync_mode: full_refresh
  - name: big
    sync_mode: full_refresh
  - name: nothing
    sync_mode: full_refresh
"
                ),
            );
        }
        project
    }

    fn write(&self, relative: &str, text: &str) {
        let path = self.dir.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    }

    /// `clyote` with `args`, the destination's password variable holding `secret`.
    fn clyote_with(&self, secret: &str, args: &[&str]) -> Output {
        self.command(secret, args)
            .output()
            .expect("the binary starts")
    }

    fn command(&self, secret: &str, args: &[&str]) -> Command {
        let mut command = Command::new(super::BINARY);
        command
            .args(args)
            .current_dir(&self.dir)
            .stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        command.env(PASSWORD_VARIABLE, secret);
        command
    }

    fn succeeds(&self, args: &[&str]) -> String {
        let output = self.clyote_with(&password(), args);
        let stdout = super::text(&output.stdout);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{args:?}: {stdout}{}",
            super::text(&output.stderr)
        );
        stdout
    }

    /// The exit code, and standard output and error together, of a command that is refused.
    fn refused(&self, secret: &str, args: &[&str]) -> (Option<i32>, String) {
        let output = self.clyote_with(secret, args);
        let said = format!(
            "{}{}",
            super::text(&output.stdout),
            super::text(&output.stderr)
        );
        assert_ne!(output.status.code(), Some(0), "{args:?}: {said}");
        assert!(!said.contains(secret), "{args:?}: {said}");
        (output.status.code(), said)
    }

    fn json(&self, args: &[&str]) -> Value {
        let stdout = self.succeeds(args);
        serde_json::from_str(&stdout).unwrap_or_else(|error| panic!("{args:?}: {error}: {stdout}"))
    }

    fn rows(&self, pipeline: &str, sql: &str) -> Value {
        self.json(&["query", "pipeline", pipeline, sql, "--json"])
    }

    /// The records of the stream `items` that `export --jsonl` prints, in the order of `id`,
    /// without the columns the writer adds.
    fn exported(&self, pipeline: &str) -> Vec<Map<String, Value>> {
        let mut records: Vec<Map<String, Value>> = self
            .succeeds(&[
                "export", "pipeline", pipeline, "--stream", "items", "--jsonl",
            ])
            .lines()
            .map(|line| serde_json::from_str::<Map<String, Value>>(line).expect("a record"))
            .map(|record| {
                record
                    .into_iter()
                    .filter(|(name, _)| !name.starts_with("_clyote_"))
                    .collect()
            })
            .collect();
        records.sort_by_key(|record| record["id"].as_i64());
        records
    }

    /// Points `pg` at the role that may only sign in.
    fn sign_in_as_reader(&self) {
        admin()
            .batch_execute(&format!(
                "CREATE ROLE \"{}\" LOGIN PASSWORD '{ROLE_PASSWORD}'",
                self.role
            ))
            .expect("a role");
        let path = self.dir.join("pipelines/pg/pipeline.yaml");
        let pipeline = std::fs::read_to_string(&path)
            .expect("the Pipeline")
            .replace("username: clyote_test", &format!("username: {}", self.role));
        std::fs::write(path, pipeline).expect("write");
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let mut client = admin();
        let _ = client.batch_execute(&format!(
            "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
            self.schema
        ));
        let _ = client.batch_execute(&format!(
            "DROP OWNED BY \"{0}\"; DROP ROLE \"{0}\"",
            self.role
        ));
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn rows_loaded_into_postgres_are_read_as_those_of_a_local_destination() {
    let project = Project::new("rows");
    let (code, said) = project.refused(
        &password(),
        &["query", "pipeline", "pg", "SELECT * FROM items"],
    );
    assert_eq!(code, Some(2), "{said}");
    assert!(said.contains("CLY-QUERY-TABLE-NOT-COMMITTED"), "{said}");
    let made: bool = admin()
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[&project.schema],
        )
        .expect("the catalog")
        .get(0);
    assert!(!made, "a query makes nothing");

    let stdout = project.succeeds(&["run", "pipeline", "pg"]);
    assert!(
        stdout.contains("Next: clyote query pipeline pg "),
        "{stdout}"
    );
    project.succeeds(&["run", "pipeline", "flat"]);

    for sql in [
        "SELECT id, label, whole, plain, price, flag, born, wall, seen_at, clock, tags, extra FROM items ORDER BY id",
        "SELECT sum(plain) AS plain, sum(price) AS price, sum(id) AS ids, count(*) AS n FROM items",
        "SELECT * FROM nothing",
        "SELECT a.id, b.body FROM items a JOIN big b ON a.id = b.id ORDER BY a.id",
        "SELECT count(*) AS n, sum(a.id) AS ids FROM big a JOIN big b ON a.id = b.id",
        "SELECT id, body FROM big ORDER BY id",
    ] {
        let postgres = project.rows("pg", sql);
        let flat = project.rows("flat", sql);
        // The empty table has the columns of the writer, which name the run.
        if sql == "SELECT * FROM nothing" {
            assert_eq!(postgres["rows"], 0, "{postgres}");
            assert_eq!(flat["rows"], 0, "{flat}");
        } else {
            assert_eq!(postgres, flat, "{sql}");
        }
    }
    // A scan that needs one row, then a whole one over the same connection.
    let two = project.rows(
        "pg",
        "SELECT 'first' AS scan, id AS n FROM (SELECT id FROM big LIMIT 1) AS first_row \
         UNION ALL SELECT 'whole', count(*) FROM big",
    );
    assert_eq!(two["rows"], 2, "{two}");
    let whole = two["records"]
        .as_array()
        .expect("records")
        .iter()
        .find(|record| record["scan"] == "whole")
        .unwrap_or_else(|| panic!("the whole scan: {two}"));
    assert_eq!(whole["n"], BIG, "{two}");

    let listed = project.json(&["query", "pipeline", "pg", "--json"]);
    let count = |name: &str| {
        listed["tables"]
            .as_array()
            .expect("tables")
            .iter()
            .find(|table| table["name"] == format!("raw.{name}") || table["name"] == name)
            .unwrap_or_else(|| panic!("{name}: {listed}"))["rows"]
            .clone()
    };
    assert_eq!(count("items"), 3);
    assert_eq!(count("big"), BIG);
    assert_eq!(count("nothing"), 0);

    assert_eq!(project.exported("pg"), project.exported("flat"));
    let report = project.json(&["--json", "export", "pipeline", "pg", "--out", "files"]);
    assert_eq!(report["totals"]["records"], 3 + BIG, "{report}");

    // A limit reads one row past it and does not count the table: there is no total to give.
    // At the number of rows, the table was read to its end and there is one.
    for (limit, total) in [(10, "\"total\":null"), (BIG, "")] {
        let limit = limit.to_string();
        let output = project.clyote_with(
            &password(),
            &[
                "--json", "export", "pipeline", "pg", "--stream", "big", "--jsonl", "--limit",
                &limit,
            ],
        );
        let rows = super::text(&output.stdout).lines().count().to_string();
        let said = super::text(&output.stderr);
        assert_eq!(rows, limit, "{said}");
        assert_eq!(said.contains("\"total\""), !total.is_empty(), "{said}");
        assert!(said.contains(total), "{said}");
    }
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_query_over_postgres_sends_no_sql_and_says_why_it_cannot_read() {
    let project = Project::new("refusals");
    project.succeeds(&["run", "pipeline", "pg"]);
    // Only the committed tables have a name: nothing else of the server can be asked.
    for sql in [
        "SELECT * FROM pg_catalog.pg_authid",
        "SELECT * FROM pg_stat_activity",
        "SELECT pg_sleep(1) FROM items",
        "SELECT * FROM clyote_control_objects",
        "DELETE FROM items",
        "SELECT 1; SELECT 2",
    ] {
        let (code, said) = project.refused(&password(), &["query", "pipeline", "pg", sql]);
        assert!(matches!(code, Some(2 | 3)), "{sql}: {said}");
    }

    let (_, said) = project.refused(
        "wrong-password-93ac",
        &["query", "pipeline", "pg", "SELECT * FROM items"],
    );
    assert!(said.contains("destination_connection_failed"), "{said}");
    let (_, said) = project.refused(
        "wrong-password-93ac",
        &["export", "pipeline", "pg", "--jsonl"],
    );
    assert!(said.contains("destination_connection_failed"), "{said}");
    // A server is not a file that was looked at: `check` signs in.
    let (_, said) = project.refused(
        "wrong-password-93ac",
        &["check", "pipeline", "pg", "--only", "destination"],
    );
    assert!(said.contains("destination_connection_failed"), "{said}");

    project.sign_in_as_reader();
    let schema = &project.schema;
    let role = &project.role;
    admin()
        .batch_execute(&format!(
            "GRANT USAGE ON SCHEMA \"{schema}\" TO \"{role}\"; \
             GRANT SELECT ON \"{schema}\".clyote_control_objects, \"{schema}\".clyote_items TO \"{role}\""
        ))
        .expect("the documented rights");
    let output = project.clyote_with(
        ROLE_PASSWORD,
        &["query", "pipeline", "pg", "SELECT id FROM items", "--json"],
    );
    let said = format!(
        "{}{}",
        super::text(&output.stdout),
        super::text(&output.stderr)
    );
    assert_eq!(output.status.code(), Some(0), "{said}");
    assert!(!said.contains(ROLE_PASSWORD), "{said}");
    let (code, said) = project.refused(
        ROLE_PASSWORD,
        &["query", "pipeline", "pg", "SELECT id FROM big"],
    );
    assert_eq!(code, Some(3), "{said}");
    assert!(said.contains("clyote_big"), "{said}");
    assert!(said.contains("SELECT"), "{said}");
}

/// The tables are let go of before the first row is printed: a reader of the output that is slow
/// holds no lock and no transaction on the server.
#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_query_holds_no_table_while_it_prints() {
    let project = Project::new("held");
    project.succeeds(&["run", "pipeline", "pg"]);
    // More than a pipe holds, so the command waits at its printing until it is read.
    let args = [
        "query",
        "pipeline",
        "pg",
        "SELECT id, body FROM big",
        "--limit",
        "5000",
        "--json",
    ];
    let mut child = project
        .command(&password(), &args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the binary starts");
    let mut out = child.stdout.take().expect("a pipe");
    let mut first = [0_u8; 1];
    out.read_exact(&mut first).expect("the start of the result");
    let held: i64 = admin()
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_class c ON c.oid = l.relation JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND l.mode = 'AccessShareLock' AND l.pid <> pg_catalog.pg_backend_pid()",
            &[&project.schema],
        )
        .expect("the locks")
        .get(0);
    let mut rest = Vec::new();
    out.read_to_end(&mut rest).expect("the result");
    assert!(child.wait().expect("the command ends").success());
    assert!(rest.len() > 1 << 16, "{} bytes", rest.len());
    assert_eq!(held, 0);
}

/// The warning of rounded numbers is about the columns a query reads: a database gives every
/// column of a row, and one the SQL leaves out is not in the answer.
#[test]
#[ignore = "requires the disposable PostgreSQL 16 fixture"]
fn a_rounded_number_is_warned_of_only_where_the_query_reads_its_column() {
    let project = Project::new("rounded");
    project.succeeds(&["run", "pipeline", "pg"]);
    // 2^53 + 1, which a double does not hold.
    admin()
        .batch_execute(&format!(
            "UPDATE \"{}\".clyote_items SET plain = 9007199254740993 WHERE id = 1",
            project.schema
        ))
        .expect("a number past 2^53");
    for sql in ["SELECT id FROM items", "SELECT count(*) AS n FROM items"] {
        let answer = project.rows("pg", sql);
        assert!(answer.get("warnings").is_none(), "{sql}: {answer}");
    }
    for sql in [
        "SELECT plain FROM items",
        "SELECT * FROM items",
        "SELECT id FROM items WHERE plain > 0",
    ] {
        let answer = project.rows("pg", sql);
        let said = answer["warnings"].to_string();
        assert!(said.contains("of the column plain of "), "{sql}: {answer}");
    }
}
