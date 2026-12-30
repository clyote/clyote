//! What the reader of `query` and `export` must never do, against a disposable loopback server:
//! write, read another table than the one the pipeline wrote, give fewer or more rows than the
//! table holds, or go on over a second connection.
//!
//! Every test is ignored by default: it needs `CLYOTE_TEST_POSTGRES_DISPOSABLE=1` and
//! `CLYOTE_TEST_POSTGRES_PORT`, a server whose role `clyote_test` owns the database `clyote_test`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::channel;

use clyote_core::commit::ExternalTableRef;
use postgres::NoTls;

use super::*;
use crate::destination::PgControlStore;

const PIPELINE: &str = "orders";

fn password() -> String {
    std::env::var("CLYOTE_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "clyote-test".to_owned())
}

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

fn connect(user: &str, password: &str) -> Client {
    postgres::Config::new()
        .host("127.0.0.1")
        .port(port())
        .user(user)
        .password(password)
        .dbname("clyote_test")
        .connect(NoTls)
        .expect("connect to the disposable server")
}

fn admin() -> Client {
    connect("clyote_test", &password())
}

fn unique(label: &str) -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock")
        .subsec_nanos();
    format!(
        "{label}_{}_{nonce}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    )
}

/// The settings of a reader of `schema` that signs in as `user`.
fn settings(schema: &str, user: &str) -> DestinationConfig {
    DestinationConfig::parse(&json!({
        "type": "postgres",
        "host": "127.0.0.1",
        "port": port(),
        "database": "clyote_test",
        "username": user,
        "password_secret": "env:CLYOTE_TEST_PG_PASSWORD",
        "ssl_mode": "disable",
        "target_schema": schema,
        "write_mode": "append",
        "schema": {"type": "object"},
    }))
    .expect("a destination")
}

/// A schema of one test with its control table, as a run leaves it; dropped at the end.
struct World {
    schema: String,
}

impl World {
    fn new(label: &str) -> Self {
        let schema = unique(label);
        let store = PgControlStore::connect(&settings(&schema, "clyote_test"), &password())
            .expect("the control table");
        drop(store);
        Self { schema }
    }

    fn name(&self, table: &str) -> String {
        format!("\"{}\".\"{table}\"", self.schema)
    }

    fn execute(&self, sql: &str) {
        admin()
            .batch_execute(&sql.replace("{s}", &format!("\"{}\"", self.schema)))
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }

    /// A table of `id` and `body` with the mark of `pipeline`, holding `rows` rows of the ids from
    /// 1, each with `body_bytes` bytes of body.
    fn table(&self, table: &str, pipeline: &str, rows: usize, body_bytes: usize) {
        let name = self.name(table);
        self.execute(&format!(
            "CREATE TABLE {name} (id bigint NOT NULL, body text); \
             COMMENT ON TABLE {name} IS 'clyote:v1:{pipeline}'; \
             INSERT INTO {name} SELECT n, repeat('x', {body_bytes}) FROM generate_series(1, {rows}) AS n;"
        ));
    }

    fn target(&self, table: &str) -> ExternalTableRef {
        ExternalTableRef {
            project: "clyote_test".into(),
            dataset: self.schema.clone(),
            table: table.into(),
        }
    }

    fn open(&self) -> Reader {
        Reader::open(&settings(&self.schema, "clyote_test"), &password())
            .expect("a reader")
            .expect("a control table")
    }
}

impl Drop for World {
    fn drop(&mut self) {
        let _ = admin().batch_execute(&format!(
            "DROP SCHEMA IF EXISTS \"{}\" CASCADE",
            self.schema
        ));
    }
}

/// A role of one test that signs in and nothing more; dropped with what it was granted.
struct Role(String);

const ROLE_PASSWORD: &str = "reader-only-9f3c";

impl Role {
    fn new() -> Self {
        let name = unique("reader");
        admin()
            .batch_execute(&format!(
                "CREATE ROLE \"{name}\" LOGIN PASSWORD '{ROLE_PASSWORD}'"
            ))
            .expect("a role");
        Self(name)
    }
}

impl Drop for Role {
    fn drop(&mut self) {
        let _ = admin().batch_execute(&format!("DROP OWNED BY \"{0}\"; DROP ROLE \"{0}\"", self.0));
    }
}

fn asked(target: &ExternalTableRef) -> CommittedTable<'_> {
    CommittedTable {
        pipeline_id: PIPELINE,
        target,
    }
}

/// The pages of a new scan of `target`.
fn pages(reader: &mut Reader, target: &ExternalTableRef) -> Result<Vec<Vec<Value>>, String> {
    let scan = reader.scan(asked(target))?;
    let mut pages = Vec::new();
    while let Some(page) = reader.page(scan)? {
        pages.push(page);
    }
    reader.close(scan);
    Ok(pages)
}

fn ids<'a>(rows: impl IntoIterator<Item = &'a Value>) -> Vec<i64> {
    let mut ids: Vec<i64> = rows
        .into_iter()
        .map(|row| row["id"].as_i64().expect("an id"))
        .collect();
    ids.sort_unstable();
    ids
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_reader_connection_is_refused_a_write_by_the_server() {
    let world = World::new("write");
    world.table("t", PIPELINE, 1, 1);
    let mut reader = world.open();
    let insert = format!("INSERT INTO {} VALUES (2, 'y')", world.name("t"));
    {
        let mut client = held(&reader.client).expect("the connection");
        let refused = client.batch_execute(&insert).expect_err("a write");
        assert_eq!(refused.code(), Some(&SqlState::READ_ONLY_SQL_TRANSACTION));
        // Outside the transaction of the reader the connection still writes nothing.
        client.batch_execute("ROLLBACK").expect("rollback");
        let refused = client.batch_execute(&insert).expect_err("a write");
        assert_eq!(refused.code(), Some(&SqlState::READ_ONLY_SQL_TRANSACTION));
    }
    assert_eq!(
        reader
            .control()
            .create_immutable("a", b"a".to_vec(), Duration::from_secs(1)),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        reader
            .control()
            .compare_and_swap("a", None, b"a".to_vec(), Duration::from_secs(1)),
        Err(CommitError::StoreFailure)
    );
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn only_the_table_the_pipeline_wrote_in_the_destination_is_read() {
    let world = World::new("which");
    let other = World::new("elsewhere");
    world.table("t", PIPELINE, 2, 1);
    world.table("theirs", "another", 2, 1);
    // A table of the right name and mark in a schema the destination does not name.
    other.table("t", PIPELINE, 5, 1);
    world.execute(&format!(
        "CREATE TABLE {{s}}.unmarked (id bigint, body text); \
         CREATE VIEW {{s}}.seen AS SELECT * FROM {}; \
         COMMENT ON VIEW {{s}}.seen IS 'clyote:v1:{PIPELINE}';",
        other.name("t")
    ));
    let mut reader = world.open();
    assert_eq!(reader.rows(asked(&world.target("t"))), Ok(2));
    for table in ["theirs", "unmarked", "seen"] {
        let target = world.target(table);
        let refused = reader.schema(asked(&target)).expect_err(table);
        assert!(
            refused.contains("is not a table that"),
            "{table}: {refused}"
        );
        assert!(reader.rows(asked(&target)).is_err(), "{table}");
        assert!(reader.scan(asked(&target)).is_err(), "{table}");
    }
    // Another pipeline may not read it either, though it was checked a moment ago.
    let target = world.target("t");
    let another = CommittedTable {
        pipeline_id: "another",
        target: &target,
    };
    assert!(reader.schema(another).is_err());
    for target in [
        other.target("t"),
        ExternalTableRef {
            project: "postgres".into(),
            ..world.target("t")
        },
    ] {
        let refused = reader.schema(asked(&target)).expect_err("another place");
        assert!(refused.contains("nothing was read"), "{refused}");
    }
    assert_eq!(reader.schema(asked(&world.target("absent"))), Ok(None));
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_schema_no_run_wrote_is_not_read_and_nothing_is_made() {
    let schema = unique("never");
    assert!(
        Reader::open(&settings(&schema, "clyote_test"), &password())
            .expect("an answer")
            .is_none()
    );
    let made: bool = admin()
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
            &[&schema],
        )
        .expect("the catalog")
        .get(0);
    assert!(!made);
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_user_needs_usage_and_select_and_is_told_what_is_missing() {
    let world = World::new("rights");
    world.table("t", PIPELINE, 3, 1);
    world.table("hidden", PIPELINE, 3, 1);
    let role = Role::new();
    let user = &role.0;
    let config = settings(&world.schema, user);
    world.execute(&format!("GRANT USAGE ON SCHEMA {{s}} TO \"{user}\""));
    let refused = Reader::open(&config, ROLE_PASSWORD)
        .err()
        .expect("no right on the control table");
    assert!(refused.contains("clyote_control_objects"), "{refused}");
    assert!(refused.contains("SELECT"), "{refused}");
    assert!(!refused.contains(ROLE_PASSWORD), "{refused}");
    world.execute(&format!(
        "GRANT SELECT ON {{s}}.clyote_control_objects, {{s}}.t TO \"{user}\""
    ));
    let mut reader = Reader::open(&config, ROLE_PASSWORD)
        .expect("the documented rights")
        .expect("a control table");
    assert_eq!(
        ids(pages(&mut reader, &world.target("t"))
            .expect("rows")
            .iter()
            .flatten()),
        [1, 2, 3]
    );
    let refused = reader
        .schema(asked(&world.target("hidden")))
        .expect_err("no right on this table");
    assert!(refused.contains("hidden"), "{refused}");
    assert!(refused.contains("SELECT"), "{refused}");
    let refused = Reader::open(&config, "wrong-password-41d2")
        .err()
        .expect("a wrong password");
    assert!(
        refused.contains("destination_connection_failed"),
        "{refused}"
    );
    assert!(!refused.contains("wrong-password-41d2"), "{refused}");
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_row_policy_gives_a_refusal_and_not_fewer_rows() {
    let world = World::new("policy");
    world.table("t", PIPELINE, 3, 1);
    let role = Role::new();
    let user = &role.0;
    world.execute(&format!(
        "GRANT USAGE ON SCHEMA {{s}} TO \"{user}\"; \
         GRANT SELECT ON {{s}}.clyote_control_objects, {{s}}.t TO \"{user}\"; \
         ALTER TABLE {{s}}.t ENABLE ROW LEVEL SECURITY; \
         CREATE POLICY first_only ON {{s}}.t FOR SELECT TO \"{user}\" USING (id = 1);"
    ));
    // The policy does hide rows from this user on an ordinary connection.
    let seen: i64 = connect(user, ROLE_PASSWORD)
        .query_one(&format!("SELECT count(*) FROM {}", world.name("t")), &[])
        .expect("a count")
        .get(0);
    assert_eq!(seen, 1);
    let open = || {
        Reader::open(&settings(&world.schema, user), ROLE_PASSWORD)
            .expect("a reader")
            .expect("a control table")
    };
    let refused = open()
        .rows(asked(&world.target("t")))
        .expect_err("a count of some rows");
    assert!(refused.contains("row policy"), "{refused}");
    let refused = pages(&mut open(), &world.target("t")).expect_err("some rows");
    assert!(refused.contains("row policy"), "{refused}");
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn the_rows_of_a_table_that_inherits_are_not_read() {
    let world = World::new("inherits");
    world.table("t", PIPELINE, 2, 1);
    world.execute(
        "CREATE TABLE {s}.child () INHERITS ({s}.t); INSERT INTO {s}.child VALUES (99, 'theirs');",
    );
    let with_children: i64 = admin()
        .query_one(&format!("SELECT count(*) FROM {}", world.name("t")), &[])
        .expect("a count")
        .get(0);
    assert_eq!(with_children, 3);
    let mut reader = world.open();
    let target = world.target("t");
    assert_eq!(reader.rows(asked(&target)), Ok(2));
    assert_eq!(
        ids(pages(&mut reader, &target).expect("rows").iter().flatten()),
        [1, 2]
    );
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn an_overwrite_between_two_pages_and_two_tables_is_not_seen() {
    let world = World::new("snapshot");
    world.table("first", PIPELINE, 200, 1);
    world.table("second", PIPELINE, 3, 1);
    world.execute(
        "INSERT INTO {s}.clyote_control_objects (path, generation, bytes) VALUES ('pointer', 1, 'before')",
    );
    let mut reader = world.open();
    let first = world.target("first");
    let scan = reader.scan(asked(&first)).expect("a scan");
    let mut rows = reader.page(scan).expect("a page").expect("rows");
    assert_eq!(rows.len(), 64);
    // As a run publishes: the rows of both tables and the pointer in one transaction.
    world.execute(
        "BEGIN; \
         DELETE FROM {s}.first; INSERT INTO {s}.first VALUES (1000, 'new'); \
         DELETE FROM {s}.second; INSERT INTO {s}.second VALUES (2000, 'new'); \
         UPDATE {s}.clyote_control_objects SET generation = 2, bytes = 'after' WHERE path = 'pointer'; \
         COMMIT;",
    );
    while let Some(page) = reader.page(scan).expect("a page") {
        rows.extend(page);
    }
    assert_eq!(ids(&rows), (1..=200).collect::<Vec<_>>());
    let second = world.target("second");
    assert_eq!(
        ids(pages(&mut reader, &second).expect("rows").iter().flatten()),
        [1, 2, 3]
    );
    let pointer = reader
        .control()
        .read("pointer", Duration::from_secs(5))
        .expect("a read")
        .expect("the record");
    assert_eq!(pointer.bytes, b"before");
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_table_rewritten_since_the_snapshot_is_refused_and_never_read_as_empty() {
    let world = World::new("widened");
    world.table("t", PIPELINE, 3, 1);
    let mut reader = world.open();
    // A second transaction with a snapshot as old as the reader's.
    let mut old = admin();
    old.batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1 FROM pg_class LIMIT 1")
        .expect("a snapshot");
    world.execute("ALTER TABLE {s}.t ALTER COLUMN id TYPE numeric USING id::numeric");
    // This is what the check is for: to the older snapshot the rewritten table is empty.
    let seen: i64 = old
        .query_one(&format!("SELECT count(*) FROM {}", world.name("t")), &[])
        .expect("a count")
        .get(0);
    assert_eq!(seen, 0);
    drop(old);
    assert_eq!(
        reader.schema(asked(&world.target("t"))),
        Err(CHANGED.to_owned())
    );
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_table_a_run_is_changing_is_given_up_and_the_run_goes_on() {
    let world = World::new("waiting");
    world.table("first", PIPELINE, 1, 1);
    world.table("second", PIPELINE, 1, 1);
    let mut reader = world.open();
    assert!(
        reader
            .schema(asked(&world.target("first")))
            .expect("the first table")
            .is_some()
    );
    let (locked, heard) = channel();
    let schema = world.schema.clone();
    // A run that changes the second table, then the first, which the reader holds.
    let run = std::thread::spawn(move || -> Result<(), postgres::Error> {
        let mut client = admin();
        client.batch_execute(&format!(
            "BEGIN; ALTER TABLE \"{schema}\".second ADD COLUMN more text"
        ))?;
        locked.send(()).expect("the test listens");
        client.batch_execute(&format!(
            "ALTER TABLE \"{schema}\".first ADD COLUMN more text; COMMIT"
        ))
    });
    heard.recv().expect("the run holds the second table");
    let mut watch = admin();
    let waiting = (0..200).any(|_| {
        std::thread::sleep(Duration::from_millis(20));
        watch
            .query_one(
                "SELECT count(*) > 0 FROM pg_locks WHERE NOT granted AND relation = to_regclass($1::text)",
                &[&world.name("first")],
            )
            .expect("the locks")
            .get(0)
    });
    assert!(waiting, "the run waits for the first table");
    let started = Instant::now();
    assert_eq!(
        reader.schema(asked(&world.target("second"))),
        Err(CHANGED.to_owned())
    );
    assert!(started.elapsed() >= LOCK_WAIT);
    assert!(started.elapsed() < Duration::from_secs(20));
    drop(reader);
    run.join()
        .expect("the run thread")
        .expect("the run is not ended");
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_connection_the_server_ends_is_not_opened_again() {
    let world = World::new("ended");
    world.table("t", PIPELINE, 200, 1);
    let role = Role::new();
    let user = &role.0;
    world.execute(&format!(
        "GRANT USAGE ON SCHEMA {{s}} TO \"{user}\"; \
         GRANT SELECT ON {{s}}.clyote_control_objects, {{s}}.t TO \"{user}\""
    ));
    let mut reader = Reader::open(&settings(&world.schema, user), ROLE_PASSWORD)
        .expect("a reader")
        .expect("a control table");
    let target = world.target("t");
    let scan = reader.scan(asked(&target)).expect("a scan");
    assert!(reader.page(scan).expect("a page").is_some());
    let mut watch = admin();
    let mut sessions = || -> i64 {
        watch
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE usename = $1",
                &[user],
            )
            .expect("the sessions")
            .get(0)
    };
    assert_eq!(sessions(), 1);
    admin()
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1",
            &[user],
        )
        .expect("terminate");
    assert!(
        (0..200).any(|_| {
            std::thread::sleep(Duration::from_millis(20));
            sessions() == 0
        }),
        "the server ends the session"
    );
    assert_eq!(reader.page(scan), Err(LOST.to_owned()));
    assert_eq!(reader.rows(asked(&target)), Err(LOST.to_owned()));
    assert_eq!(reader.scan(asked(&target)), Err(LOST.to_owned()));
    assert!(
        reader
            .control()
            .read("pointer", Duration::from_secs(5))
            .is_err()
    );
    assert_eq!(sessions(), 0, "no second connection");
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn pages_of_large_rows_hold_fewer_of_them() {
    let world = World::new("pages");
    world.table("t", PIPELINE, 300, 2_048);
    let target = world.target("t");
    let mut reader = world.open();
    let sizes: Vec<usize> = pages(&mut reader, &target)
        .expect("rows")
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(sizes, [64, 236]);
    reader.page_bytes = 64 * 1024;
    let read = pages(&mut reader, &target).expect("rows");
    assert_eq!(ids(read.iter().flatten()), (1..=300).collect::<Vec<_>>());
    assert!(
        read.iter().all(|page| page.len() <= 32),
        "{:?}",
        read.iter().map(Vec::len).collect::<Vec<_>>()
    );
}

/// The rows asked for are counted by the rows before them: a page of wider ones is still held to
/// its bytes, and the rows it leaves are read by the next one.
#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn rows_wider_than_the_ones_before_are_held_to_the_bytes_of_a_page() {
    let world = World::new("wider");
    world.table("t", PIPELINE, 64, 1);
    world.execute(
        "INSERT INTO {s}.\"t\" SELECT n, repeat('x', 8192) FROM generate_series(65, 200) AS n",
    );
    let target = world.target("t");
    let mut reader = world.open();
    reader.page_bytes = 64 * 1024;
    let read = pages(&mut reader, &target).expect("rows");
    let sizes: Vec<usize> = read.iter().map(Vec::len).collect();
    assert_eq!(sizes[..2], [64, 8], "{sizes:?}");
    assert!(sizes[2..].iter().all(|size| *size <= 8), "{sizes:?}");
    assert_eq!(ids(read.iter().flatten()), (1..=200).collect::<Vec<_>>());
}

/// A page asked for by narrow rows meets wide ones: it stops asking once its bytes are full, and
/// the rows it received and left are read again, none lost and none twice.
#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_page_whose_bytes_are_full_asks_the_server_for_no_more_rows() {
    let world = World::new("steps");
    world.table("t", PIPELINE, 64, 1);
    world.execute(
        "INSERT INTO {s}.\"t\" SELECT n, repeat('x', 8192) FROM generate_series(65, 2112) AS n",
    );
    let target = world.target("t");
    let mut reader = world.open();
    reader.page_bytes = 64 * 1024;
    let scan = reader.scan(asked(&target)).expect("a scan");
    let mut rows = reader.page(scan).expect("a page").expect("rows");
    assert_eq!((rows.len(), reader.received), (64, 64));
    let second = reader.page(scan).expect("a page").expect("rows");
    assert_eq!(second.len(), 8);
    assert_eq!(reader.received - 64, FETCH_ROWS);
    rows.extend(second);
    while let Some(page) = reader.page(scan).expect("a page") {
        rows.extend(page);
    }
    assert_eq!(ids(&rows), (1..=2112).collect::<Vec<_>>());
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn a_control_record_is_given_up_when_its_time_is_over() {
    let world = World::new("held");
    let mut reader = world.open();
    let long = Duration::from_secs(30);
    assert_eq!(within(&reader.cancel, long, || 1), Some(1));
    // The time ends between two statements, where the server takes a cancellation as nothing:
    // that the work ended well does not say the cancellation is behind it.
    let slept = within(&reader.cancel, Duration::from_millis(10), || {
        std::thread::sleep(Duration::from_millis(500));
    });
    assert_eq!(slept, None);
    let mut holder = admin();
    holder
        .batch_execute(&format!(
            "BEGIN; LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
            world.name("clyote_control_objects")
        ))
        .expect("the control table is held");
    let started = Instant::now();
    let read = reader.control().read("pointer", Duration::from_secs(1));
    assert!(read.is_err(), "{read:?}");
    // Well before the 120 seconds that the server itself waits for a lock.
    assert!(started.elapsed() < Duration::from_secs(30));
    // The cancellation may still be on its way: no other statement is sent on the connection.
    holder.batch_execute("ROLLBACK").expect("the table is free");
    assert!(held(&reader.client).is_err());
    assert!(
        reader
            .control()
            .read("pointer", Duration::from_secs(30))
            .is_err()
    );
}

#[test]
#[ignore = "requires a disposable loopback PostgreSQL"]
fn the_statement_a_reader_waits_for_is_cancelled_from_another_thread() {
    let world = World::new("cancel");
    let reader = world.open();
    let cancel = reader.canceller().expect("a canceller");
    let client = Arc::clone(&reader.client);
    let waiting = std::thread::spawn(move || {
        let mut client = held(&client).expect("the connection");
        let stopped = client
            .batch_execute("SELECT pg_catalog.pg_sleep(60)")
            .expect_err("a cancelled statement");
        stopped.code().cloned()
    });
    // The statement is on its way before the cancellation is.
    std::thread::sleep(std::time::Duration::from_secs(1));
    cancel();
    assert_eq!(
        waiting.join().expect("the thread"),
        Some(SqlState::QUERY_CANCELED)
    );
}

#[test]
fn a_page_asks_for_as_many_rows_as_its_bytes_take() {
    assert_eq!(next_rows(64, 64 * 16, 1 << 26), PAGE_ROWS);
    assert_eq!(next_rows(64, 64 * 2_048, 64 * 1_024), 32);
    assert_eq!(next_rows(1, 1 << 30, 1 << 26), 1);
    assert_eq!(next_rows(0, 0, 1 << 26), PAGE_ROWS);
}

#[test]
fn a_column_is_read_by_the_type_the_catalog_names() {
    assert_eq!(Read::of("numeric(12,2)"), Read::Decimal(12, 2));
    assert_eq!(Read::of("numeric"), Read::Numeric);
    assert_eq!(Read::of("time without time zone"), Read::Time);
    assert_eq!(Read::of("bytea"), Read::Text);
    assert_eq!(Read::of("jsonb"), Read::Json);
    assert_eq!(Read::Text.selected("a\"b"), "\"a\"\"b\"::pg_catalog.text");
}

#[test]
fn a_numeric_is_read_as_the_nearest_double_and_a_whole_number_it_changes_is_told() {
    let read = |text: &str| {
        nearest_double(text).map(|(number, changed)| {
            let exact = clyote_core::mapping::value_forms::exact_number_as_f64(&number);
            (exact.expect("a writer takes what a read gives"), changed)
        })
    };
    assert_eq!(read("1.5"), Some((1.5, false)));
    assert_eq!(
        read("-9007199254740992"),
        Some((-9_007_199_254_740_992.0, false))
    );
    assert_eq!(
        read("9007199254740993"),
        Some((9_007_199_254_740_992.0, true))
    );
    assert_eq!(
        read("-9007199254740993.00"),
        Some((-9_007_199_254_740_992.0, true))
    );
    // A fraction is a double's to round.
    assert_eq!(
        read("12345678901234567890.5"),
        Some((1.234_567_890_123_456_7e19, false))
    );
    assert_eq!(read("100000000000000000000000"), Some((1e23, true)));
    assert_eq!(read("99999999999999991611392"), Some((1e23, false)));
    for no_double in [
        "NaN",
        "Infinity",
        &format!("1{}", "0".repeat(400)),
        &format!("0.{}1", "0".repeat(400)),
    ] {
        assert_eq!(read(no_double), None, "{no_double}");
    }
}
