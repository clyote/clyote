//! DuckDB neither downloads an extension nor loads one by itself, on every connection that Clyote
//! opens, and what Clyote uses works without that: the extensions inside the library.

use super::*;
use duckdb::types::Value;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// A directory of one test, removed with it.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-duckdb-extensions-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("a scratch directory");
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A loopback server that stands for the extension repository: it counts the connections made to
/// it and closes each one.
struct Repository {
    address: String,
    connections: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    server: Option<std::thread::JoinHandle<()>>,
}

impl Repository {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback listener");
        listener.set_nonblocking(true).expect("nonblocking");
        let address = format!("http://{}", listener.local_addr().expect("the address"));
        let connections = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let server = std::thread::spawn({
            let (connections, stop) = (connections.clone(), stop.clone());
            move || {
                // Read the flag first, so that a connection made before it was set is counted.
                loop {
                    let last = stop.load(Ordering::SeqCst);
                    while listener.accept().is_ok() {
                        connections.fetch_add(1, Ordering::SeqCst);
                    }
                    if last {
                        break;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(10));
                }
            }
        });
        Self {
            address,
            connections,
            stop,
            server: Some(server),
        }
    }

    /// Point `connection` at this repository and at an empty extension directory.
    fn serve(&self, connection: &Connection, directory: &Path) {
        connection
            .execute_batch(&format!(
                "SET custom_extension_repository = '{address}';
                 SET autoinstall_extension_repository = '{address}';
                 SET extension_directory = '{directory}';",
                address = self.address,
                directory = directory.display(),
            ))
            .expect("the repository settings");
    }

    fn connections_made(mut self) -> usize {
        self.stop.store(true, Ordering::SeqCst);
        self.server
            .take()
            .expect("the server")
            .join()
            .expect("the server thread");
        self.connections.load(Ordering::SeqCst)
    }
}

/// A function of the `fts` extension and a file that only `httpfs` reads: neither is inside the
/// library, and DuckDB loads both by itself when it may.
fn statements_that_need_another_extension(address: &str) -> [String; 2] {
    [
        "SELECT stem('running', 'porter')".to_owned(),
        format!("SELECT * FROM '{address}/rows.csv'"),
    ]
}

fn assert_secured(connection: &Connection, opened_by: &str) {
    for setting in ["autoinstall_known_extensions", "autoload_known_extensions"] {
        let on: bool = connection
            .query_row(
                &format!("SELECT current_setting('{setting}')::BOOLEAN"),
                [],
                |row| row.get(0),
            )
            .expect("the setting");
        assert!(!on, "{opened_by}: {setting} is on");
    }
}

fn assert_store_secured(store: &DuckDbControlStore, opened_by: &str) {
    let shared = store.connection();
    let connection = shared.lock().expect("the connection");
    assert_secured(&connection, opened_by);
}

#[test]
fn every_connection_neither_installs_nor_loads_an_extension_by_itself() {
    let scratch = Scratch::new("settings");
    let database = scratch.0.join("store.duckdb");
    assert_secured(&open_in_memory().unwrap(), "open_in_memory");
    assert_secured(&open(scratch.0.join("plain.duckdb")).unwrap(), "open");
    assert_store_secured(&DuckDbControlStore::in_memory().unwrap(), "in_memory");
    assert_store_secured(&DuckDbControlStore::open(&database).unwrap(), "store open");
    let resources = Resources {
        threads: Some(1),
        ..Resources::default()
    };
    assert_store_secured(
        &DuckDbControlStore::open_with_resources(&database, &resources).unwrap(),
        "open_with_resources",
    );
    assert_store_secured(
        &DuckDbControlStore::open_read_only(&database).unwrap(),
        "open_read_only",
    );
    for read_only in [true, false] {
        let config = serde_json::json!({
            "path": database.to_str().unwrap(),
            "read_only": read_only,
        });
        let connection = source::open_source_connection(config.as_object().unwrap()).unwrap();
        assert_secured(&connection, "the source");
    }
}

#[test]
fn a_function_of_an_extension_outside_the_library_fails_without_a_network_call() {
    let scratch = Scratch::new("outside");
    let repository = Repository::start();
    let connection = open_in_memory().unwrap();
    repository.serve(&connection, &scratch.0);
    for statement in statements_that_need_another_extension(&repository.address) {
        let outcome = connection.query_row(&statement, [], |row| row.get::<_, Value>(0));
        assert!(outcome.is_err(), "{statement} ran");
    }
    assert_eq!(repository.connections_made(), 0);
}

/// The repository of the test above does see a download when DuckDB is left to install: without
/// this, no connection would prove nothing.
#[test]
fn the_same_statement_reaches_for_the_network_when_duckdb_may_install() {
    let scratch = Scratch::new("control");
    let repository = Repository::start();
    let connection = Connection::open_in_memory().unwrap();
    connection
        .execute_batch(
            "SET autoinstall_known_extensions = true; SET autoload_known_extensions = true;",
        )
        .unwrap();
    repository.serve(&connection, &scratch.0);
    let [statement, _] = statements_that_need_another_extension(&repository.address);
    assert!(connection.execute_batch(&statement).is_err());
    assert!(repository.connections_made() > 0);
}

#[test]
fn what_is_inside_the_library_works_without_loading_by_itself() {
    let scratch = Scratch::new("inside");
    let connection = open_in_memory().unwrap();
    let one = |statement: &str| -> String {
        connection
            .query_row(&format!("SELECT ({statement})::VARCHAR"), [], |row| {
                row.get(0)
            })
            .unwrap_or_else(|error| panic!("{statement}: {error}"))
    };
    // `icu`: time-zone arithmetic.
    assert_eq!(one("now() - INTERVAL '1 day' < now()"), "true");
    assert_eq!(
        one("timezone('America/Sao_Paulo', TIMESTAMPTZ '2026-01-01 12:00:00+00')"),
        "2026-01-01 09:00:00"
    );
    // `json`.
    assert_eq!(one(r#"'{"a": "b"}'::JSON ->> 'a'"#), "b");
    // `parquet`, written and read back.
    let file = scratch.0.join("rows.parquet");
    connection
        .execute_batch(&format!(
            "COPY (SELECT 42 AS a) TO '{}' (FORMAT PARQUET)",
            file.display()
        ))
        .unwrap();
    assert_eq!(
        one(&format!("SELECT a FROM read_parquet('{}')", file.display())),
        "42"
    );
}
