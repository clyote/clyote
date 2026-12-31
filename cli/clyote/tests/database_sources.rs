//! `create pipeline`, `check`, `run` and `export` of the `clyote` binary over a real database
//! server: whole tables, a `cursor_field` of integers and of dates, change capture, and the values
//! each read delivers.
//!
//! Every test is ignored by default: it needs a disposable server, which the `mysql`, `mssql` and
//! `postgres` jobs of .github/workflows/gate.yml start. `dev/scripts/test-mysql-local.sh`,
//! `test-mssql-local.sh` and `test-postgres-local.sh` run them by name.

use std::path::PathBuf;
use std::process::{Command, Output, Stdio};

use serde_json::Value;

use super::{BINARY, scratch, text};

#[path = "database_sources/parts.rs"]
mod parts;

/// The variable the Pipeline reads the password of the source from.
const PASSWORD: &str = "E2E_SOURCE_PASSWORD";
/// The variable a Pipeline with `protect` reads the hash key from.
const PROTECT_KEY: &str = "E2E_PROTECT_KEY";

/// A table `orders(id, status)` of a test's own, holding the rows 1, 2 and 3.
trait Orders {
    /// The source type.
    fn kind(&self) -> &'static str;
    /// The values of the source, each NAME=VALUE.
    fn source_values(&self) -> Vec<String>;
    /// Columns of the server's own types, which every read of `orders` keeps digit by digit.
    fn values(&self) -> Vec<Column>;
    /// The column of `values()` that a change of another column arrives without, until the server
    /// is told to write the whole old row.
    fn left_out(&self) -> Option<&'static str> {
        None
    }
    /// Creates the other relations a capture is asked to read.
    fn relations(&mut self) -> Vec<Relation> {
        Vec::new()
    }
    fn password(&self) -> String;
    /// The table as SQL names it.
    fn table(&self) -> String;
    /// The table as `--stream` names it.
    fn stream(&self) -> String;
    fn sql(&mut self, statement: &str);

    /// Creates the table and its three rows.
    fn fill(&mut self) {
        let table = self.table();
        self.sql(&format!(
            "CREATE TABLE {table} (id INT PRIMARY KEY, status VARCHAR(20) NOT NULL)"
        ));
        self.sql(&format!(
            "INSERT INTO {table} (id, status) VALUES (1, 'new'), (2, 'paid'), (3, 'sent')"
        ));
    }
}

/// A column added to `orders`, and the value its row 1 holds.
struct Column {
    /// The definition, whose first word is the name.
    definition: &'static str,
    /// The value as SQL writes it.
    literal: String,
    /// The same value as the JSON text a record holds.
    json: String,
}

impl Column {
    fn new(definition: &'static str, literal: impl Into<String>, json: impl Into<String>) -> Self {
        Self {
            definition,
            literal: literal.into(),
            json: json.into(),
        }
    }

    fn name(&self) -> &'static str {
        self.definition.split(' ').next().unwrap_or_default()
    }
}

/// A stream, and for a relation a capture refuses, the code and a name the refusal gives. A stream
/// that is not refused delivers the rows 1, 2 and 3.
type Relation = (String, Option<(&'static str, String)>);

/// The environment variable `name`, which the test needs.
fn required(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

/// The port of a server, after the caller said the server is a throwaway one.
fn disposable_port(disposable: &str, port: &str) -> u16 {
    assert_eq!(
        required(disposable),
        "1",
        "set {disposable}=1 for an owned disposable fixture"
    );
    required(port).parse().expect("a port")
}

/// A bundle in a directory of the test, with the Pipeline `shop` that `create pipeline` wrote.
struct Bundle {
    dir: PathBuf,
    password: String,
}

impl Bundle {
    /// `create pipeline` for the table, into a local directory, then `check` of what it wrote.
    fn create(name: &str, server: &dyn Orders, more: &[&str]) -> Self {
        let bundle = Self::unchecked(name, server, &server.stream(), more);
        bundle.clyote(&["check", "shop"]);
        bundle
    }

    /// `create pipeline` alone, for one stream of the server.
    fn unchecked(name: &str, server: &dyn Orders, stream: &str, more: &[&str]) -> Self {
        let kind = server.kind();
        let bundle = Self {
            dir: scratch(&format!("{kind}-{name}")),
            password: server.password(),
        };
        let path = format!("path={}", bundle.dir.join("data").display());
        let secret = format!("password=env:{PASSWORD}");
        let values = server.source_values();
        let mut args = vec![
            "create", "pipeline", "--dir", ".", "shop", "--yes", "--source", kind,
        ];
        for value in &values {
            args.extend(["--source-value", value]);
        }
        args.extend(["--source-secret", &secret, "--stream", stream]);
        args.extend(["--destination", "local", "--destination-value", &path]);
        args.extend(["--destination-value", "format=parquet"]);
        args.extend(more);
        bundle.clyote(&args);
        bundle
    }

    /// Runs the binary in the bundle.
    fn output(&self, args: &[&str]) -> Output {
        self.command(args).output().expect("the binary starts")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&self.dir)
            .stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        command.env(PASSWORD, &self.password);
        command.env(PROTECT_KEY, "e2e-protect-key-0123456789abcdef");
        command
    }

    /// Runs the binary in the bundle, requires success and returns its standard output.
    fn clyote(&self, args: &[&str]) -> String {
        let output = self.output(args);
        assert!(
            output.status.success(),
            "{args:?}: {}\n{}{}",
            output.status,
            text(&output.stdout),
            text(&output.stderr)
        );
        text(&output.stdout)
    }

    /// Runs the binary in the bundle, requires a failure and returns all it printed.
    fn refused(&self, args: &[&str]) -> String {
        let output = self.output(args);
        let printed = format!("{}{}", text(&output.stdout), text(&output.stderr));
        assert!(!output.status.success(), "{args:?} passed: {printed}");
        printed
    }

    fn pipeline(&self) -> PathBuf {
        self.dir.join("pipelines/shop/pipeline.yaml")
    }

    fn written(&self) -> String {
        std::fs::read_to_string(self.pipeline()).expect("the Pipeline")
    }

    fn run(&self) {
        self.clyote(&["run", "shop"]);
    }

    /// The committed records, oldest first, as `export` reads them: each with what its record
    /// column holds, which is the row as the source read it.
    fn exported(&self) -> Vec<(Value, Value)> {
        self.exported_with(&[])
    }

    /// [`Self::exported`] with more options of `export`.
    fn exported_with(&self, more: &[&str]) -> Vec<(Value, Value)> {
        let mut args = vec!["export", "shop", "--jsonl", "--max-records", "1000"];
        args.extend(more);
        self.clyote(&args)
            .lines()
            .map(|line| {
                let record: Value = serde_json::from_str(line).expect("one record a line");
                let source = record["_clyote_record_json"].as_str().expect("the record");
                let row = serde_json::from_str(source).expect("a JSON record");
                (record, row)
            })
            .collect()
    }

    /// The last record of the row 1, as the source read it.
    fn row_one(&self) -> Value {
        let mut rows = self.exported().into_iter().map(|(_, row)| row);
        rows.rfind(|row| id(row) == 1).expect("the row 1 was read")
    }

    /// The source rows of the committed records, oldest first: the columns the Pipeline
    /// declares, and the others from the record column.
    fn rows(&self) -> Vec<Value> {
        self.exported()
            .into_iter()
            .map(|(record, mut row)| {
                for (name, value) in record.as_object().expect("an object") {
                    if !name.starts_with("_clyote_") {
                        row[name] = value.clone();
                    }
                }
                row
            })
            .collect()
    }

    /// Makes the Pipeline hash the primary key `id`: lines no flag of `create pipeline` gives.
    fn hash_id(&self) {
        let written = self.written();
        let mut lines = Vec::new();
        for line in written.lines() {
            let indent = &line[..line.len() - line.trim_start().len()];
            lines.push(line.to_owned());
            if line.trim_start().starts_with("sync_mode:") {
                lines.push(format!("{indent}protect:\n{indent}  id: hash"));
            } else if line.trim_start() == "output:" {
                lines.push(format!("{indent}  protect_key: env:{PROTECT_KEY}"));
            }
        }
        let edited = lines.join("\n") + "\n";
        assert!(
            edited.contains("id: hash") && edited.contains("protect_key:"),
            "{written}"
        );
        std::fs::write(self.pipeline(), edited).expect("write");
    }

    /// Makes the Pipeline read `orders` by its `id` column and keep what it has read: the lines no
    /// flag of `create pipeline` gives.
    fn read_by_id(&self) {
        let written = self.written();
        let lines: Vec<String> = written
            .lines()
            .map(|line| {
                let indent = &line[..line.len() - line.trim_start().len()];
                match line.trim_start() {
                    "sync_mode: full_refresh" => {
                        format!("{indent}sync_mode: incremental\n{indent}cursor_field: id")
                    }
                    "write_mode: overwrite" => format!("{indent}write_mode: append"),
                    _ => line.to_owned(),
                }
            })
            .collect();
        let edited = lines.join("\n") + "\n";
        assert!(
            edited.contains("cursor_field: id") && edited.contains("write_mode: append"),
            "{written}"
        );
        std::fs::write(self.pipeline(), edited).expect("write");
    }

    /// Gives the stream `key` with `value`, in place of the one it has. The value is written as
    /// JSON, which YAML reads.
    fn keep_in_stream(&self, key: &str, value: &Value) {
        let written = self.written();
        let prefix = format!("{key}:");
        let mut lines = Vec::new();
        for line in written.lines() {
            if line.trim_start().starts_with(&prefix) {
                continue;
            }
            let indent = &line[..line.len() - line.trim_start().len()];
            lines.push(line.to_owned());
            if line.trim_start().starts_with("sync_mode:") {
                lines.push(format!("{indent}{prefix} {value}"));
            }
        }
        let edited = lines.join("\n") + "\n";
        assert!(edited.contains(&format!("{prefix} ")), "{written}");
        std::fs::write(self.pipeline(), edited).expect("write");
    }
}

/// Whether a file under `dir` holds `text`.
fn holds(dir: &std::path::Path, text: &str) -> bool {
    std::fs::read_dir(dir).expect("a folder").any(|entry| {
        let path = entry.expect("an entry").path();
        if path.is_dir() {
            return holds(&path, text);
        }
        let bytes = std::fs::read(path).expect("a file");
        bytes
            .windows(text.len())
            .any(|part| part == text.as_bytes())
    })
}

fn id(row: &Value) -> i64 {
    row["id"].as_i64().unwrap_or_else(|| panic!("no id: {row}"))
}

/// The ids of `rows`, in order of id.
fn ids(rows: &[Value]) -> Vec<i64> {
    let mut ids: Vec<i64> = rows.iter().map(id).collect();
    ids.sort_unstable();
    ids
}

/// The change operation and the id of each row, sorted.
fn operations(rows: &[Value]) -> Vec<(String, i64)> {
    let mut operations: Vec<(String, i64)> = rows
        .iter()
        .map(|row| {
            let operation = row["_clyote_cdc_op"].as_str().unwrap_or_default();
            (operation.to_owned(), id(row))
        })
        .collect();
    operations.sort();
    operations
}

/// The id and the status of each row, sorted.
fn versions(rows: &[Value]) -> Vec<(i64, String)> {
    let mut versions: Vec<(i64, String)> = rows
        .iter()
        .map(|row| {
            let status = row["status"].as_str().unwrap_or_default();
            (id(row), status.to_owned())
        })
        .collect();
    versions.sort();
    versions
}

/// Each run replaces the rows with the table as it is.
fn whole_tables(server: &mut dyn Orders) -> Bundle {
    let bundle = Bundle::create("whole", server, &[]);
    bundle.run();
    assert_eq!(ids(&bundle.rows()), [1, 2, 3]);
    let table = server.table();
    server.sql(&format!("DELETE FROM {table} WHERE id = 2"));
    server.sql(&format!(
        "INSERT INTO {table} (id, status) VALUES (4, 'new')"
    ));
    bundle.run();
    assert_eq!(ids(&bundle.rows()), [1, 3, 4]);
    bundle
}

/// A run reads only the rows past the last `id` it read.
fn by_cursor(server: &mut dyn Orders) {
    let bundle = Bundle::create("cursor", server, &[]);
    bundle.read_by_id();
    bundle.clyote(&["check", "shop"]);
    bundle.run();
    bundle.run();
    assert_eq!(ids(&bundle.rows()), [1, 2, 3]);
    let table = server.table();
    server.sql(&format!(
        "INSERT INTO {table} (id, status) VALUES (4, 'new')"
    ));
    bundle.run();
    assert_eq!(ids(&bundle.rows()), [1, 2, 3, 4]);
}

/// A listed column the table no longer has ends the run by its name, not as a failed request.
#[cfg(any(feature = "mysql", feature = "mssql"))]
fn missing_column(server: &mut dyn Orders, more: &[&str]) {
    let table = server.table();
    server.sql(&format!("ALTER TABLE {table} ADD note VARCHAR(20) NULL"));
    let bundle = Bundle::create("missing-column", server, more);
    bundle.keep_in_stream("columns", &serde_json::json!(["id", "status", "note"]));
    server.sql(&format!("ALTER TABLE {table} DROP COLUMN note"));
    let printed = bundle.refused(&["run", "shop"]);
    assert!(
        printed.contains("CLY-COLUMNS-UNKNOWN") && printed.contains("has no column note"),
        "{printed}"
    );
    assert!(!printed.contains("CLY-SOURCE-HTTP"), "{printed}");
}

/// A `where` reads the rows it keeps and no other, on a first read and past the cursor. Its text
/// is in nothing a run prints or writes, and `check` refuses a column the server does not know.
fn filtered(server: &mut dyn Orders) {
    let bundle = Bundle::create("where", server, &[]);
    bundle.read_by_id();
    // An OR beside the cursor condition: without its parentheses a second run would read again.
    let condition = "status = 'new' OR status = 'sent' OR status = 'canary-7f3'";
    bundle.keep_in_stream("where", &Value::from(condition));
    bundle.clyote(&["check", "shop"]);
    let run = || {
        let output = bundle.output(&["run", "shop"]);
        let printed = format!("{}{}", text(&output.stdout), text(&output.stderr));
        assert!(output.status.success(), "{printed}");
        assert!(!printed.contains("canary-7f3"), "{printed}");
    };
    run();
    assert_eq!(ids(&bundle.rows()), [1, 3]);
    let table = server.table();
    server.sql(&format!(
        "INSERT INTO {table} (id, status) VALUES (4, 'paid'), (5, 'new')"
    ));
    run();
    assert_eq!(ids(&bundle.rows()), [1, 3, 5]);
    assert!(!holds(&bundle.dir.join("data"), "canary-7f3"));

    bundle.keep_in_stream("where", &Value::from("missing_column = 'canary-7f3'"));
    let printed = bundle.refused(&["check", "shop"]);
    assert!(printed.contains("CLY-WHERE-REFUSED-BY-SOURCE"), "{printed}");
    assert!(!printed.contains("canary-7f3"), "{printed}");
}

/// A run reads the rows at or past the last date it read and leaves out those it delivered, and
/// a deduplicating write keeps the last version of each row. `column` is the type of the date
/// column, and `last` the latest date the first run reads.
fn by_date(server: &mut dyn Orders, column: &str, last: &str) {
    let table = server.table();
    server.sql(&format!("ALTER TABLE {table} ADD updated_at {column} NULL"));
    server.sql(&format!(
        "UPDATE {table} SET updated_at = '2026-01-01 10:00:00'"
    ));
    server.sql(&format!(
        "UPDATE {table} SET updated_at = '{last}' WHERE id = 3"
    ));
    let cursor = format!("{}=updated_at", server.stream());
    let appended = Bundle::create(
        "dated",
        server,
        &["--cursor", &cursor, "--write-mode", "append"],
    );
    let written = appended.written();
    assert!(
        written.contains("cursor_kind: datetime") && written.contains("write_mode: append"),
        "{written}"
    );
    // A table with a primary key, read by a column, keeps one row for each key unasked.
    let latest = Bundle::create("latest", server, &["--cursor", &cursor]);
    let written = latest.written();
    assert!(
        written.contains("primary_key") && written.contains("write_mode: append_deduped"),
        "{written}"
    );
    appended.run();
    latest.run();
    appended.run();
    assert_eq!(
        ids(&appended.rows()),
        [1, 2, 3],
        "a run with nothing new adds no row"
    );

    // A row that moves to a later date, and a new one at the last date read.
    server.sql(&format!(
        "UPDATE {table} SET status = 'shipped', updated_at = '2026-01-03 10:00:00' WHERE id = 1"
    ));
    server.sql(&format!(
        "INSERT INTO {table} (id, status, updated_at) VALUES (4, 'new', '{last}')"
    ));
    appended.run();
    latest.run();
    let version = |id: i64, status: &str| (id, status.to_owned());
    assert_eq!(
        versions(&appended.rows()[3..]),
        [version(1, "shipped"), version(4, "new")]
    );

    // A row that changes again while its date stays.
    server.sql(&format!(
        "UPDATE {table} SET status = 'returned' WHERE id = 1"
    ));
    appended.run();
    latest.run();
    assert_eq!(versions(&appended.rows()[5..]), [version(1, "returned")]);
    appended.run();
    assert_eq!(
        appended.rows().len(),
        6,
        "a run with nothing new adds no row"
    );

    assert_eq!(
        versions(&latest.rows()),
        [
            version(1, "returned"),
            version(2, "paid"),
            version(3, "sent"),
            version(4, "new")
        ]
    );

    // A row without a date refuses every later run: no cursor would ever read it.
    server.sql(&format!(
        "INSERT INTO {table} (id, status) VALUES (5, 'new')"
    ));
    let printed = appended.refused(&["run", "shop"]);
    assert!(
        printed.contains("CLY-SOURCE-CURSOR-NULL") && printed.contains("1 row holds NULL"),
        "{printed}"
    );
    assert_eq!(appended.rows().len(), 6, "a refused run adds no row");
}

/// The first run takes a snapshot; each later run appends one row for each change.
fn changes(server: &mut dyn Orders) {
    let bundle = Bundle::create(
        "changes",
        server,
        &["--source-value", "replication_method=cdc"],
    );
    let written = bundle.written();
    assert!(
        written.contains("sync_mode: incremental") && written.contains("write_mode: append"),
        "{written}"
    );
    let snapshot = |key: i64| ("r".to_owned(), key);
    bundle.run();
    assert_eq!(
        operations(&bundle.rows()),
        [snapshot(1), snapshot(2), snapshot(3)]
    );
    let table = server.table();
    server.sql(&format!(
        "UPDATE {table} SET status = 'shipped' WHERE id = 1"
    ));
    server.sql(&format!("DELETE FROM {table} WHERE id = 2"));
    server.sql(&format!(
        "INSERT INTO {table} (id, status) VALUES (4, 'new')"
    ));
    // A sample reads the table as it is, loads nothing and takes no change from the run after it.
    bundle.clyote(&["run", "shop", "--sample"]);
    let sampled: Vec<Value> = bundle
        .exported_with(&["--sample"])
        .into_iter()
        .map(|(_, row)| row)
        .collect();
    assert_eq!(
        operations(&sampled),
        [snapshot(1), snapshot(3), snapshot(4)]
    );
    assert_eq!(bundle.rows().len(), 3, "a sample loads no row");
    bundle.run();
    let rows = bundle.rows();
    assert_eq!(rows.len(), 6, "{rows:?}");
    let read = &rows[3..];
    assert_eq!(
        operations(read),
        [
            ("c".to_owned(), 4),
            ("d".to_owned(), 2),
            ("u".to_owned(), 1)
        ]
    );
    assert!(
        read.iter()
            .any(|row| id(row) == 1 && row["status"] == "shipped"),
        "{read:?}"
    );
    bundle.run();
    assert_eq!(bundle.rows().len(), 6, "a run with nothing new adds no row");
}

/// A hashed primary key has one value in the snapshot, in an update and in a delete, so that a
/// deleted row still names the row it deletes.
fn hashed_key(server: &mut dyn Orders) {
    let bundle = Bundle::create(
        "hashed",
        server,
        &["--source-value", "replication_method=cdc"],
    );
    bundle.hash_id();
    bundle.run();
    let table = server.table();
    server.sql(&format!(
        "UPDATE {table} SET status = 'shipped' WHERE id = 1"
    ));
    server.sql(&format!("DELETE FROM {table} WHERE id = 2"));
    bundle.run();
    let rows = bundle.rows();
    assert_eq!(rows.len(), 5, "{rows:?}");
    let key = |column: &str, value: &str| {
        let row = rows
            .iter()
            .find(|row| row[column] == value)
            .unwrap_or_else(|| panic!("no row with {column} {value}: {rows:?}"));
        let key = row["id"].as_str().unwrap_or_else(|| panic!("{row}"));
        assert!(
            key.len() == 64 && key.bytes().all(|byte| byte.is_ascii_hexdigit()),
            "{row}"
        );
        key.to_owned()
    };
    // The rows of the snapshot are told apart by their status.
    assert_eq!(key("status", "new"), key("_clyote_cdc_op", "u"));
    assert_eq!(key("status", "paid"), key("_clyote_cdc_op", "d"));
}

/// Adds the columns of `values()` to `orders` and gives its row 1 their values.
fn add_values(server: &mut dyn Orders) {
    let table = server.table();
    let values = server.values();
    for column in &values {
        let definition = column.definition;
        server.sql(&format!("ALTER TABLE {table} ADD {definition} NULL"));
    }
    let set: Vec<String> = values
        .iter()
        .map(|column| format!("{} = {}", column.name(), column.literal))
        .collect();
    server.sql(&format!(
        "UPDATE {table} SET {} WHERE id = 1",
        set.join(", ")
    ));
}

/// `record` holds every value of `values`, digit by digit, and none for the column `left_out`.
fn assert_values(record: &Value, values: &[Column], left_out: Option<&str>, read: &str) {
    for column in values {
        let name = column.name();
        if left_out == Some(name) {
            assert!(record[name].is_null(), "{read}: {name}");
        } else {
            let expected: Value = serde_json::from_str(&column.json).expect("JSON");
            assert_eq!(record[name], expected, "{read}: {name}");
        }
    }
}

/// A table read, the first snapshot of a capture and a change of another column deliver the values
/// the server holds, and each other relation delivers its rows or is refused. Returns the capture.
fn keeps_values(server: &mut dyn Orders) -> Bundle {
    let capture = ["--source-value", "replication_method=cdc"];
    let whole = Bundle::create("values", server, &[]);
    let captured = Bundle::create("captured", server, &capture);
    // Added after `create pipeline`, so that no typed column of the destination holds them.
    add_values(server);
    let values = server.values();
    whole.run();
    assert_values(&whole.row_one(), &values, None, "table read");

    let left_out = server.left_out();
    if let Some(name) = left_out {
        let printed = captured.clyote(&["check", "shop"]);
        assert!(
            printed.contains("REPLICA IDENTITY FULL") && printed.contains(name),
            "{printed}"
        );
    }
    captured.run();
    assert_values(&captured.row_one(), &values, None, "snapshot");

    let table = server.table();
    server.sql(&format!(
        "UPDATE {table} SET status = 'shipped' WHERE id = 1"
    ));
    let output = captured.output(&["run", "shop"]);
    let printed = format!("{}{}", text(&output.stdout), text(&output.stderr));
    assert!(output.status.success(), "{printed}");
    let change = captured.row_one();
    assert_eq!(change["status"], "shipped");
    assert_values(&change, &values, left_out, "change");
    if let Some(name) = left_out {
        assert!(
            printed.contains("arrived without a value") && printed.contains(name),
            "{printed}"
        );
        server.sql(&format!("ALTER TABLE {table} REPLICA IDENTITY FULL"));
        server.sql(&format!(
            "UPDATE {table} SET status = 'returned' WHERE id = 1"
        ));
        captured.run();
        let change = captured.row_one();
        assert_eq!(change["status"], "returned");
        assert_values(&change, &values, None, "change with the whole old row");
    }

    for (index, (stream, refusal)) in server.relations().into_iter().enumerate() {
        // A slot of its own: the Pipelines of a test share their name.
        let slot = "replication_slot=clyote_cdc_relations";
        let more = [capture[0], capture[1], "--source-value", slot];
        let bundle = Bundle::unchecked(&format!("relation{index}"), server, &stream, &more);
        match refusal {
            Some((code, named)) => {
                for command in ["check", "run"] {
                    let printed = bundle.refused(&[command, "shop"]);
                    assert!(
                        printed.contains(code) && printed.contains(&named),
                        "{printed}"
                    );
                }
            }
            None => {
                bundle.clyote(&["check", "shop"]);
                bundle.run();
                assert_eq!(ids(&bundle.rows()), [1, 2, 3]);
            }
        }
    }
    captured
}

#[cfg(feature = "mysql")]
mod mysql {
    use mysql_async::{Conn, Opts, OptsBuilder, prelude::Queryable};

    use super::{
        Bundle, Column, Orders, by_cursor, by_date, changes, disposable_port, filtered, hashed_key,
        keeps_values, missing_column, operations, parts, required, whole_tables,
    };
    use serde_json::Value;

    /// A database of the test's own, dropped whatever the outcome.
    struct Mysql {
        runtime: tokio::runtime::Runtime,
        conn: Conn,
        port: u16,
        database: String,
    }

    impl Mysql {
        fn new(name: &str) -> Self {
            let port = disposable_port("CLYOTE_TEST_MYSQL_DISPOSABLE", "CLYOTE_TEST_MYSQL_PORT");
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            let options: Opts = OptsBuilder::default()
                .ip_or_hostname("127.0.0.1")
                .tcp_port(port)
                .user(Some("root"))
                .pass(Some(required("CLYOTE_TEST_MYSQL_PASSWORD")))
                .prefer_socket(false)
                .ssl_opts(None::<mysql_async::SslOpts>)
                .into();
            let conn = runtime.block_on(Conn::new(options)).expect("MySQL");
            let mut server = Self {
                runtime,
                conn,
                port,
                database: format!("e2e_{name}_{}", std::process::id()),
            };
            let database = server.database.clone();
            server.sql(&format!("DROP DATABASE IF EXISTS {database}"));
            server.sql(&format!("CREATE DATABASE {database}"));
            server.fill();
            server
        }
    }

    impl Orders for Mysql {
        fn kind(&self) -> &'static str {
            "mysql"
        }

        fn source_values(&self) -> Vec<String> {
            vec![
                "host=127.0.0.1".to_owned(),
                format!("port={}", self.port),
                format!("database={}", self.database),
                "username=root".to_owned(),
                "ssl_mode=disable".to_owned(),
            ]
        }

        fn values(&self) -> Vec<Column> {
            let amount = "123456789012345678.0123456789";
            vec![
                Column::new("amount DECIMAL(38,10)", amount, amount),
                Column::new(
                    "note VARCHAR(40) CHARACTER SET latin1",
                    "'Jos\u{e9}'",
                    "\"Jos\u{e9}\"",
                ),
                Column::new(
                    "document JSON",
                    "JSON_OBJECT('amount', CAST(9.90 AS DECIMAL(10,2)), \
                     'at', CAST('2026-01-02 03:04:05' AS DATETIME))",
                    r#"{"amount":9.90,"at":"2026-01-02 03:04:05.000000"}"#,
                ),
            ]
        }

        fn password(&self) -> String {
            required("CLYOTE_TEST_MYSQL_PASSWORD")
        }

        fn table(&self) -> String {
            format!("{}.orders", self.database)
        }

        fn stream(&self) -> String {
            self.table()
        }

        fn sql(&mut self, statement: &str) {
            self.runtime
                .block_on(self.conn.query_drop(statement))
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
    }

    impl Drop for Mysql {
        fn drop(&mut self) {
            let statement = format!("DROP DATABASE IF EXISTS {}", self.database);
            let _ = self
                .runtime
                .block_on(self.conn.query_drop(statement.as_str()));
        }
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_reads_whole_tables() {
        whole_tables(&mut Mysql::new("whole"));
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_names_a_missing_column() {
        missing_column(&mut Mysql::new("missing"), &[]);
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_names_a_missing_column_in_changes() {
        missing_column(
            &mut Mysql::new("missing_changes"),
            &["--source-value", "replication_method=cdc"],
        );
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_reads_by_cursor() {
        by_cursor(&mut Mysql::new("cursor"));
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_reads_filtered_rows() {
        filtered(&mut Mysql::new("where"));
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_reads_in_parts() {
        parts::in_parts(&mut Mysql::new("in_parts"), "DATETIME(6)");
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_goes_on_between_parts() {
        parts::between_parts(&mut Mysql::new("between_parts"), "DATETIME(6)");
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_refuses_a_value_over_the_limit() {
        parts::over_the_limit(&mut Mysql::new("over_the_limit"), "DATETIME(6)");
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_reads_by_date() {
        // Whole seconds, so two changes of a row can hold one date.
        by_date(&mut Mysql::new("date"), "DATETIME", "2026-01-02 10:00:00");
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_captures_changes() {
        changes(&mut Mysql::new("changes"));
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_hashes_a_key_in_changes() {
        hashed_key(&mut Mysql::new("hashed"));
    }

    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_keeps_values() {
        let mut server = Mysql::new("values");
        let captured = keeps_values(&mut server);
        // A table renamed away from its stream is refused, not read as one without changes.
        let read = captured.rows().len();
        let table = server.table();
        let renamed = format!("{}.orders_before", server.database);
        server.sql(&format!("RENAME TABLE {table} TO {renamed}"));
        let printed = captured.refused(&["run", "shop"]);
        assert!(printed.contains("CLY-MYSQL-CDC-TABLE-MISSING"), "{printed}");
        assert_eq!(captured.rows().len(), read, "a refused run adds no row");
    }

    /// `SELECT *` leaves an INVISIBLE column out, and every row of the log carries it: the first
    /// copy and a later change both hold it.
    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_captures_changes_of_an_invisible_column() {
        let mut server = Mysql::new("invisible");
        let table = server.table();
        server.sql(&format!(
            "ALTER TABLE {table} ADD note VARCHAR(20) NULL INVISIBLE"
        ));
        server.sql(&format!("UPDATE {table} SET note = 'first' WHERE id = 1"));
        let bundle = Bundle::create(
            "invisible",
            &server,
            &["--source-value", "replication_method=cdc"],
        );
        bundle.run();
        assert_eq!(bundle.row_one()["note"], "first", "first copy");

        server.sql(&format!("UPDATE {table} SET note = 'later' WHERE id = 1"));
        bundle.run();
        assert_eq!(bundle.row_one()["note"], "later", "change");
    }

    /// A row of the binlog holds its values by position, and the server writes no column names by
    /// default: a column added at the end passes, and a dropped one is refused until the state is
    /// reset.
    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_captures_changes_of_an_altered_table() {
        let mut server = Mysql::new("altered");
        let bundle = Bundle::create(
            "altered",
            &server,
            &["--source-value", "replication_method=cdc"],
        );
        bundle.run();
        let table = server.table();

        server.sql(&format!(
            "INSERT INTO {table} (id, status) VALUES (4, 'new')"
        ));
        server.sql(&format!("ALTER TABLE {table} ADD note VARCHAR(20) NULL"));
        server.sql(&format!(
            "INSERT INTO {table} (id, status, note) VALUES (5, 'new', 'late')"
        ));
        bundle.run();
        let rows = bundle.rows();
        let added: Vec<(i64, &Value, &Value)> = rows[3..]
            .iter()
            .map(|row| (super::id(row), &row["status"], &row["note"]))
            .collect();
        let new = Value::from("new");
        assert_eq!(
            added,
            [(4, &new, &Value::Null), (5, &new, &Value::from("late"))]
        );

        server.sql(&format!(
            "INSERT INTO {table} (id, status, note) VALUES (6, 'new', 'last')"
        ));
        server.sql(&format!("ALTER TABLE {table} DROP COLUMN status"));
        let printed = bundle.refused(&["run", "shop"]);
        assert!(
            printed.contains("CLY-SOURCE-CDC-COLUMNS-CHANGED")
                && printed.contains("column status no longer in the table"),
            "{printed}"
        );
        assert_eq!(bundle.rows().len(), 5, "a refused run adds no row");

        let stream = format!("{}/orders", server.database);
        bundle.clyote(&["reset", "state", "shop", "--stream", &stream, "--yes"]);
        bundle.run();
        let rows = bundle.rows();
        let snapshot: Vec<(String, i64)> = (1..=6).map(|key| ("r".to_owned(), key)).collect();
        assert_eq!(operations(&rows[5..]), snapshot);
        assert_eq!(rows.iter().filter(|row| row["note"] == "last").count(), 1);
    }

    /// A compressed transaction is read whole, a `TRUNCATE` is a marker row, and a change the
    /// binlog holds as a statement refuses the run instead of being passed.
    #[test]
    #[ignore = "needs a disposable MySQL server: dev/scripts/test-mysql-local.sh"]
    fn mysql_captures_compressed_changes_and_truncates() {
        let mut server = Mysql::new("truncated");
        let bundle = Bundle::create(
            "truncated",
            &server,
            &["--source-value", "replication_method=cdc"],
        );
        bundle.run();
        let table = server.table();

        server.sql("SET SESSION binlog_transaction_compression = ON");
        server.sql("BEGIN");
        server.sql(&format!(
            "INSERT INTO {table} (id, status) VALUES (4, 'new')"
        ));
        server.sql(&format!("UPDATE {table} SET status = 'paid' WHERE id = 1"));
        server.sql("COMMIT");
        server.sql("SET SESSION binlog_transaction_compression = OFF");
        bundle.run();
        assert_eq!(
            operations(&bundle.rows()[3..]),
            [("c".to_owned(), 4), ("u".to_owned(), 1)]
        );

        server.sql(&format!("TRUNCATE TABLE {table}"));
        server.sql(&format!(
            "INSERT INTO {table} (id, status) VALUES (5, 'new')"
        ));
        bundle.run();
        let rows = bundle.rows();
        let after: Vec<(&Value, &Value)> = rows[5..]
            .iter()
            .map(|row| (&row["_clyote_cdc_op"], &row["id"]))
            .collect();
        assert_eq!(
            after,
            [
                (&Value::from("t"), &Value::Null),
                (&Value::from("c"), &Value::from(5))
            ]
        );

        server.sql("SET SESSION binlog_format = STATEMENT");
        server.sql(&format!(
            "INSERT INTO {table} (id, status) VALUES (6, 'new')"
        ));
        server.sql("SET SESSION binlog_format = ROW");
        let printed = bundle.refused(&["run", "shop"]);
        assert!(
            printed.contains("CLY-SOURCE-CDC-LOG-UNREADABLE"),
            "{printed}"
        );
        assert_eq!(bundle.rows().len(), 7, "a refused run adds no row");

        let stream = format!("{}/orders", server.database);
        bundle.clyote(&["reset", "state", "shop", "--stream", &stream, "--yes"]);
        bundle.run();
        let snapshot = [("r".to_owned(), 5), ("r".to_owned(), 6)];
        assert_eq!(operations(&bundle.rows()[7..]), snapshot);
    }
}

#[cfg(feature = "mssql")]
mod mssql {
    use tiberius::{AuthMethod, Client, Config, EncryptionLevel};
    use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

    use super::{
        Column, Orders, by_cursor, by_date, changes, disposable_port, filtered, hashed_key,
        keeps_values, missing_column, parts, required, whole_tables,
    };

    /// A database of the test's own with Change Tracking and snapshot isolation, dropped whatever
    /// the outcome.
    struct SqlServer {
        runtime: tokio::runtime::Runtime,
        client: Client<Compat<tokio::net::TcpStream>>,
        port: u16,
        database: String,
    }

    impl SqlServer {
        fn new(name: &str) -> Self {
            let port = disposable_port("CLYOTE_TEST_MSSQL_DISPOSABLE", "CLYOTE_TEST_MSSQL_PORT");
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("a runtime");
            let mut config = Config::new();
            config.host("127.0.0.1");
            config.port(port);
            config.encryption(EncryptionLevel::NotSupported);
            config.authentication(AuthMethod::sql_server(
                "sa",
                required("CLYOTE_TEST_MSSQL_PASSWORD"),
            ));
            let client = runtime
                .block_on(async {
                    let socket = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
                    Client::connect(config, socket.compat_write())
                        .await
                        .map_err(std::io::Error::other)
                })
                .expect("SQL Server");
            let mut server = Self {
                runtime,
                client,
                port,
                database: format!("e2e_{name}_{}", std::process::id()),
            };
            let database = server.database.clone();
            server.sql(&format!("DROP DATABASE IF EXISTS {database}"));
            server.sql(&format!("CREATE DATABASE {database}"));
            server.sql(&format!(
                "ALTER DATABASE {database} SET CHANGE_TRACKING = ON"
            ));
            server.sql(&format!(
                "ALTER DATABASE {database} SET ALLOW_SNAPSHOT_ISOLATION ON"
            ));
            server.fill();
            let table = server.table();
            server.sql(&format!("ALTER TABLE {table} ENABLE CHANGE_TRACKING"));
            server
        }
    }

    impl Orders for SqlServer {
        fn kind(&self) -> &'static str {
            "mssql"
        }

        fn source_values(&self) -> Vec<String> {
            vec![
                "host=127.0.0.1".to_owned(),
                format!("port={}", self.port),
                format!("database={}", self.database),
                "username=sa".to_owned(),
                "ssl_mode=disable".to_owned(),
            ]
        }

        fn values(&self) -> Vec<Column> {
            let amount = "123456789012345678.0123456789";
            let price = "922337203685477.5807";
            vec![
                Column::new("amount DECIMAL(38,10)", amount, amount),
                Column::new("price MONEY", price, price),
                // DATETIME stores ticks of 1/300 second: .007 is one it holds.
                Column::new(
                    "seen DATETIME",
                    "'2026-01-02T03:04:05.007'",
                    r#""2026-01-02T03:04:05.007000Z""#,
                ),
                Column::new(
                    "moment DATETIME2(6)",
                    "'2026-01-02T03:04:05.123456'",
                    r#""2026-01-02T03:04:05.123456Z""#,
                ),
            ]
        }

        fn password(&self) -> String {
            required("CLYOTE_TEST_MSSQL_PASSWORD")
        }

        fn table(&self) -> String {
            format!("{}.dbo.orders", self.database)
        }

        fn stream(&self) -> String {
            "dbo.orders".to_owned()
        }

        fn sql(&mut self, statement: &str) {
            self.runtime
                .block_on(async {
                    self.client
                        .simple_query(statement)
                        .await?
                        .into_results()
                        .await
                })
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
    }

    impl Drop for SqlServer {
        fn drop(&mut self) {
            let statement = format!("DROP DATABASE IF EXISTS {}", self.database);
            let _ = self.runtime.block_on(async {
                self.client
                    .simple_query(statement)
                    .await?
                    .into_results()
                    .await
            });
        }
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_reads_whole_tables() {
        whole_tables(&mut SqlServer::new("whole"));
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_names_a_missing_column() {
        missing_column(&mut SqlServer::new("missing"), &[]);
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_reads_by_cursor() {
        by_cursor(&mut SqlServer::new("cursor"));
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_reads_filtered_rows() {
        filtered(&mut SqlServer::new("where"));
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_reads_in_parts() {
        parts::in_parts(&mut SqlServer::new("in_parts"), "datetime2(6)");
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_goes_on_between_parts() {
        parts::between_parts(&mut SqlServer::new("between_parts"), "datetime2(6)");
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_refuses_a_value_over_the_limit() {
        parts::over_the_limit(&mut SqlServer::new("over_the_limit"), "datetime2(6)");
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_reads_by_date() {
        // Seven fraction digits, one more than the state keeps.
        let last = "2026-01-02 10:00:00.1234567";
        by_date(&mut SqlServer::new("date"), "datetime2(7)", last);
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_captures_changes() {
        changes(&mut SqlServer::new("changes"));
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_hashes_a_key_in_changes() {
        hashed_key(&mut SqlServer::new("hashed"));
    }

    #[test]
    #[ignore = "needs a disposable SQL Server: dev/scripts/test-mssql-local.sh"]
    fn mssql_keeps_values() {
        keeps_values(&mut SqlServer::new("values"));
    }
}

// The PostgreSQL tests also run a transform stage and `query` over what was read.
#[cfg(all(feature = "postgres", feature = "transform"))]
mod postgresql {
    use postgres::{Client, Config, NoTls};
    use serde_json::{Value, json};

    use super::{
        Bundle, Column, Orders, Relation, by_cursor, by_date, changes, disposable_port, filtered,
        hashed_key, keeps_values, operations, parts, required, whole_tables,
    };

    /// 10 KB of text the server cannot compress into the row, so it stores it out of line.
    fn large_text() -> String {
        let mut state = 1u32;
        (0..10_240)
            .map(|_| {
                state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                char::from(b'a' + ((state >> 16) % 26) as u8)
            })
            .collect()
    }

    /// A schema of the test's own, dropped whatever the outcome.
    struct Postgres {
        client: Client,
        port: u16,
        /// The role and the database, which share a name on each fixture.
        account: &'static str,
        password: String,
        schema: String,
    }

    impl Postgres {
        fn new(name: &str, port: u16, account: &'static str, password: String) -> Self {
            let client = Config::new()
                .host("127.0.0.1")
                .port(port)
                .user(account)
                .password(&password)
                .dbname(account)
                .connect(NoTls)
                .expect("PostgreSQL");
            let mut server = Self {
                client,
                port,
                account,
                password,
                schema: format!("e2e_{name}_{}", std::process::id()),
            };
            let schema = server.schema.clone();
            server.sql(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
            server.sql(&format!("CREATE SCHEMA {schema}"));
            server.fill();
            server
        }

        /// The fixture every PostgreSQL test of the job shares.
        fn shared(name: &str) -> Self {
            let port = disposable_port(
                "CLYOTE_TEST_POSTGRES_DISPOSABLE",
                "CLYOTE_TEST_POSTGRES_PORT",
            );
            let password = std::env::var("CLYOTE_TEST_POSTGRES_PASSWORD")
                .unwrap_or_else(|_| "clyote-test".to_owned());
            Self::new(name, port, "clyote_test", password)
        }

        /// The server started with `wal_level=logical`, which change capture needs.
        fn logical(name: &str) -> Self {
            let port =
                disposable_port("CLYOTE_TEST_POSTGRES_DISPOSABLE", "CLYOTE_TEST_PG_CDC_PORT");
            let password = required("CLYOTE_TEST_PG_CDC_PASSWORD");
            Self::new(name, port, "postgres", password)
        }
    }

    impl Orders for Postgres {
        fn kind(&self) -> &'static str {
            "postgres"
        }

        fn source_values(&self) -> Vec<String> {
            vec![
                "host=127.0.0.1".to_owned(),
                format!("port={}", self.port),
                format!("database={}", self.account),
                format!("username={}", self.account),
                "ssl_mode=disable".to_owned(),
            ]
        }

        fn values(&self) -> Vec<Column> {
            let amount = "123456789012345678.0123456789";
            let body = large_text();
            vec![
                Column::new("amount numeric(38,10)", amount, amount),
                Column::new("body text", format!("'{body}'"), format!("\"{body}\"")),
            ]
        }

        fn left_out(&self) -> Option<&'static str> {
            Some("body")
        }

        fn relations(&mut self) -> Vec<Relation> {
            let parent = format!("{}.events", self.schema);
            let partition = format!("{parent}_low");
            self.sql(&format!(
                "CREATE TABLE {parent} (id INT PRIMARY KEY, status VARCHAR(20) NOT NULL) \
                 PARTITION BY RANGE (id)"
            ));
            self.sql(&format!(
                "CREATE TABLE {partition} PARTITION OF {parent} FOR VALUES FROM (0) TO (100)"
            ));
            self.sql(&format!(
                "INSERT INTO {parent} (id, status) VALUES (1, 'new'), (2, 'paid'), (3, 'sent')"
            ));
            let refusal = ("CLY-POSTGRES-CDC-RELATION-UNSUPPORTED", partition.clone());
            vec![(parent, Some(refusal)), (partition, None)]
        }

        fn password(&self) -> String {
            self.password.clone()
        }

        fn table(&self) -> String {
            format!("{}.orders", self.schema)
        }

        fn stream(&self) -> String {
            self.table()
        }

        fn sql(&mut self, statement: &str) {
            self.client
                .batch_execute(statement)
                .unwrap_or_else(|error| panic!("{statement}: {error}"));
        }
    }

    impl Drop for Postgres {
        fn drop(&mut self) {
            // A slot nobody reads keeps the write-ahead log for good.
            let _ = self.client.batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {} CASCADE;
                 SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots
                 WHERE slot_name LIKE 'clyote\\_cdc\\_%' AND database = current_database() AND NOT active",
                self.schema
            ));
        }
    }

    fn query(bundle: &Bundle, sql: &str) -> Value {
        let answer = bundle.clyote(&["query", "shop", sql, "--json"]);
        let answer: Value = serde_json::from_str(answer.trim()).expect("one object");
        answer["records"].clone()
    }

    /// Adds a transform stage that counts the rows of `orders`, runs it and reads both tables.
    fn transform_and_query(bundle: &Bundle) {
        let stage = "
transform:
  counted:
    inputs:
      - stream: orders
    outputs:
      counted:
        sql: counted.sql
        primary_key: [total]
        schema: {type: object, required: [total], properties: {total: {type: integer}}}
    output:
      write_mode: overwrite
";
        std::fs::write(bundle.pipeline(), bundle.written() + stage).expect("write");
        std::fs::write(
            bundle.dir.join("pipelines/shop/counted.sql"),
            "SELECT COUNT(*) AS total FROM orders\n",
        )
        .expect("write");
        bundle.run();
        assert_eq!(
            query(bundle, "SELECT total FROM counted"),
            json!([{"total": 3}])
        );
        assert_eq!(
            query(bundle, "SELECT COUNT(*) AS n FROM orders"),
            json!([{"n": 3}])
        );
    }

    #[test]
    #[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
    fn postgres_reads_whole_tables() {
        let mut server = Postgres::shared("whole");
        let bundle = whole_tables(&mut server);
        transform_and_query(&bundle);
    }

    #[test]
    #[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
    fn postgres_reads_by_cursor() {
        by_cursor(&mut Postgres::shared("cursor"));
    }

    #[test]
    #[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
    fn postgres_reads_filtered_rows() {
        filtered(&mut Postgres::shared("where"));
    }

    #[test]
    #[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
    fn postgres_reads_in_parts() {
        parts::in_parts(&mut Postgres::shared("in_parts"), "timestamptz");
    }

    #[test]
    #[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
    fn postgres_goes_on_between_parts() {
        parts::between_parts(&mut Postgres::shared("between_parts"), "timestamptz");
    }

    #[test]
    #[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
    fn postgres_refuses_a_value_over_the_limit() {
        parts::over_the_limit(&mut Postgres::shared("over_the_limit"), "timestamptz");
    }

    #[test]
    #[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
    fn postgres_reads_by_date() {
        let last = "2026-01-02 10:00:00.123456";
        by_date(&mut Postgres::shared("date"), "timestamp", last);
    }

    #[test]
    #[ignore = "needs a PostgreSQL server with wal_level=logical: dev/scripts/test-postgres-local.sh"]
    fn postgres_captures_changes() {
        changes(&mut Postgres::logical("changes"));
    }

    #[test]
    #[ignore = "needs a PostgreSQL server with wal_level=logical: dev/scripts/test-postgres-local.sh"]
    fn postgres_hashes_a_key_in_changes() {
        hashed_key(&mut Postgres::logical("hashed"));
    }

    #[test]
    #[ignore = "needs a PostgreSQL server with wal_level=logical: dev/scripts/test-postgres-local.sh"]
    fn postgres_captures_values() {
        keeps_values(&mut Postgres::logical("values"));
    }

    /// A change written after `RENAME COLUMN` holds a column that `columns:` lists under another
    /// name: the run stops and keeps its position, and a reset with the new name reads the rows.
    #[test]
    #[ignore = "needs a PostgreSQL server with wal_level=logical: dev/scripts/test-postgres-local.sh"]
    fn postgres_refuses_a_renamed_column_until_the_state_is_reset() {
        let mut server = Postgres::logical("renamed");
        let bundle = Bundle::create(
            "renamed",
            &server,
            &["--source-value", "replication_method=cdc"],
        );
        bundle.keep_in_stream("columns", &json!(["id", "status"]));
        bundle.run();
        let position = || {
            let state = bundle.clyote(&["show", "state", "shop", "--json"]);
            let state: Value = serde_json::from_str(&state).expect("a JSON state");
            state["streams"][0]["cursor"]["value"].clone()
        };
        let kept = position();
        assert!(!kept.is_null(), "the first run keeps a position");

        let table = server.table();
        server.sql(&format!(
            "ALTER TABLE {table} RENAME COLUMN status TO state"
        ));
        server.sql(&format!(
            "UPDATE {table} SET state = 'shipped' WHERE id = 1"
        ));
        let printed = bundle.refused(&["run", "shop"]);
        assert!(
            printed.contains("CLY-POSTGRES-CDC-COLUMNS-CHANGED"),
            "{printed}"
        );
        assert_eq!(position(), kept, "a refused run keeps the position");
        assert_eq!(bundle.rows().len(), 3, "a refused run adds no row");

        bundle.keep_in_stream("columns", &json!(["id", "state"]));
        let stream = format!("{}/orders", server.schema);
        bundle.clyote(&["reset", "state", "shop", "--stream", &stream, "--yes"]);
        bundle.run();
        let rows = bundle.rows();
        let snapshot: Vec<(String, i64)> = (1..=3).map(|key| ("r".to_owned(), key)).collect();
        assert_eq!(operations(&rows[3..]), snapshot);
        assert_eq!(bundle.row_one()["state"], "shipped");
    }
}
