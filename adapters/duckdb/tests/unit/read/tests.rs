use std::path::PathBuf;

use clyote_core::commit::ExternalTableRef;

use super::*;

struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("clyote-duckdb-read-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        Self(root)
    }

    fn path(&self, relative: &str) -> String {
        self.0.join(relative).to_str().unwrap().to_owned()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The table `name`, as a commit pointer names it.
fn named(name: &str) -> ExternalTableRef {
    ExternalTableRef {
        project: "shop".into(),
        dataset: "clyote".into(),
        table: name.into(),
    }
}

/// `target` as the reader is asked for it.
fn asked(target: &ExternalTableRef) -> CommittedTable<'_> {
    CommittedTable {
        pipeline_id: "orders",
        target,
    }
}

/// The rows of `table`, as a fresh scan of it gives them first, and whether more follow.
fn first_page(tables: &mut Tables, table: &str) -> (Vec<Value>, bool) {
    let target = named(table);
    let scan = tables.scan(asked(&target)).unwrap();
    let page = tables.page(scan).unwrap().unwrap();
    let more = tables.page(scan).unwrap().is_some();
    tables.close(scan);
    (page, more)
}

/// A database as a run leaves it: the control table and the statements of the test.
fn written(path: &str, sql: &str) {
    let store = DuckDbControlStore::open_with_resources(path, &Resources::default()).unwrap();
    let connection = store.connection();
    connection.lock().unwrap().execute_batch(sql).unwrap();
}

#[test]
fn the_folder_of_the_database_is_made_by_the_write() {
    let folder = Folder::new("made");
    let path = folder.path("warehouse/2026/shop.duckdb");
    assert_eq!(unreachable(&path), None);
    assert!(!folder.0.join("warehouse").exists());
    written(&path, "SELECT 1");
    assert!(folder.0.join("warehouse/2026/shop.duckdb").is_file());
}

#[test]
fn a_database_behind_a_file_is_named_with_its_path() {
    let folder = Folder::new("behind");
    std::fs::write(folder.0.join("notes"), "x").unwrap();
    let reason = unreachable(&folder.path("notes/shop.duckdb")).unwrap();
    assert!(reason.contains("is a file, not a folder"), "{reason}");
    assert!(reason.contains(&folder.path("notes")), "{reason}");
}

#[test]
fn a_file_that_is_not_a_database_is_said() {
    let folder = Folder::new("other");
    std::fs::write(
        folder.0.join("shop.duckdb"),
        "not a database, only some text",
    )
    .unwrap();
    let reason = unreachable(&folder.path("shop.duckdb")).unwrap();
    assert!(reason.contains(&folder.path("shop.duckdb")), "{reason}");
}

#[test]
fn a_database_held_by_another_program_is_said() {
    let reason = open_reason(
        Path::new("/srv/shop.duckdb"),
        "IO Error: Could not set lock on file \"/srv/shop.duckdb\": Conflicting lock is held",
    );
    assert_eq!(
        reason,
        "/srv/shop.duckdb is open in another program. Close it there, then run the command again."
    );
}

#[test]
fn the_committed_rows_are_read_as_a_local_destination_holds_them() {
    let folder = Folder::new("rows");
    let path = folder.path("shop.duckdb");
    written(
        &path,
        "CREATE TABLE clyote_orders (id BIGINT, \"at\" TIMESTAMPTZ, price DECIMAL(10,2), \
         day DATE, name VARCHAR, _clyote_record_json VARCHAR); \
         INSERT INTO clyote_orders VALUES \
         (1, '2026-01-02 03:04:05+00', 12.50, '2026-01-02', 'a', '{\"id\":1}'), \
         (2, NULL, NULL, NULL, NULL, '{\"id\":2}'), \
         (3, NULL, NULL, NULL, 'c', '{\"id\":3}'); \
         DELETE FROM clyote_orders WHERE id = 2;",
    );
    let mut tables = Tables::open(&path, &Resources::default()).unwrap().unwrap();
    assert_eq!(tables.rows(asked(&named("clyote_orders"))), Ok(2));
    let schema = tables
        .schema(asked(&named("clyote_orders")))
        .unwrap()
        .unwrap();
    assert_eq!(
        schema["properties"]["id"],
        json!({"type": ["integer", "null"]})
    );
    assert_eq!(
        schema["properties"]["at"],
        json!({"type": ["string", "null"], "format": "date-time"})
    );
    assert_eq!(schema["properties"].get(PAYLOAD_COLUMN), None);
    assert_eq!(tables.schema(asked(&named("clyote_missing"))), Ok(None));
    let (rows, more) = first_page(&mut tables, "clyote_orders");
    assert!(!more);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id"], json!(1));
    assert_eq!(rows[0]["at"], json!("2026-01-02T03:04:05Z"));
    assert_eq!(rows[0]["price"].as_f64(), Some(12.5));
    assert_eq!(rows[0]["day"], json!("2026-01-02"));
    assert_eq!(rows[0][PAYLOAD_COLUMN], json!("{\"id\":1}"));
    assert_eq!(rows[1]["name"], json!("c"));
}

#[test]
fn a_table_replaced_by_a_view_of_a_file_reads_nothing() {
    let folder = Folder::new("view");
    let path = folder.path("shop.duckdb");
    let other = folder.path("other.csv");
    std::fs::write(&other, "secret\n1\n").unwrap();
    written(
        &path,
        &format!("CREATE VIEW clyote_orders AS SELECT * FROM read_csv('{other}');"),
    );
    let mut tables = Tables::open(&path, &Resources::default()).unwrap().unwrap();
    assert!(tables.rows(asked(&named("clyote_orders"))).is_err());
}

#[test]
fn a_database_no_run_wrote_has_nothing_to_read() {
    let folder = Folder::new("none");
    assert!(
        Tables::open(&folder.path("shop.duckdb"), &Resources::default())
            .unwrap()
            .is_none()
    );
    assert!(!folder.0.join("shop.duckdb").exists());
}

/// Every row of `table`, page by page, and how many pages that took. It always ends.
fn every_row(tables: &mut Tables, table: &str) -> (Vec<Value>, usize) {
    let target = named(table);
    let scan = tables.scan(asked(&target)).unwrap();
    let mut rows = Vec::new();
    for pages in 0..100 {
        let Some(page) = tables.page(scan).unwrap() else {
            tables.close(scan);
            return (rows, pages);
        };
        rows.extend(page);
    }
    panic!("the pages of {table} do not end");
}

fn numbers(rows: &[Value]) -> Vec<i64> {
    let mut numbers: Vec<i64> = rows.iter().map(|row| row["n"].as_i64().unwrap()).collect();
    numbers.sort_unstable();
    numbers
}

/// Two scans of one table are two reads: neither moves the other.
#[test]
fn two_scans_of_one_table_each_give_every_row() {
    let folder = Folder::new("scans");
    let path = folder.path("shop.duckdb");
    written(
        &path,
        "CREATE TABLE clyote_orders AS SELECT range AS n FROM range(5);",
    );
    let mut tables = Tables::open(&path, &Resources::default()).unwrap().unwrap();
    tables.page_bytes = 1;
    let target = named("clyote_orders");
    let first = tables.scan(asked(&target)).unwrap();
    let second = tables.scan(asked(&target)).unwrap();
    assert_ne!(first, second);
    let one = tables.page(first).unwrap().unwrap();
    let (mut left, mut right) = (one.clone(), Vec::new());
    while let Some(page) = tables.page(second).unwrap() {
        right.extend(page);
    }
    while let Some(page) = tables.page(first).unwrap() {
        left.extend(page);
    }
    assert_eq!(numbers(&left), [0, 1, 2, 3, 4]);
    assert_eq!(numbers(&right), [0, 1, 2, 3, 4]);
    // A scan that was closed gives nothing more.
    let third = tables.scan(asked(&target)).unwrap();
    tables.close(third);
    assert_eq!(tables.page(third), Ok(None));
}

/// `rowid` is the name DuckDB gives the position of a row. A column of the person with that
/// name takes its place, whatever it holds.
#[test]
fn a_column_named_rowid_loses_no_row_and_the_read_ends() {
    let folder = Folder::new("rowid");
    let path = folder.path("shop.duckdb");
    written(
        &path,
        "CREATE TABLE clyote_text (n BIGINT, rowid VARCHAR); \
         INSERT INTO clyote_text VALUES (1, 'b7f0'), (2, NULL), (3, 'b7f0'); \
         CREATE TABLE clyote_numbers (n BIGINT, \"RowId\" BIGINT); \
         INSERT INTO clyote_numbers VALUES \
         (1, 9223372036854775807), (2, NULL), (3, 1), (4, 1000000000000);",
    );
    let mut tables = Tables::open(&path, &Resources::default()).unwrap().unwrap();
    let (rows, _) = every_row(&mut tables, "clyote_text");
    assert_eq!(numbers(&rows), [1, 2, 3]);
    assert_eq!(rows[0]["rowid"], json!("b7f0"));
    assert_eq!(rows[1]["rowid"], Value::Null);
    let (rows, _) = every_row(&mut tables, "clyote_numbers");
    assert_eq!(numbers(&rows), [1, 2, 3, 4]);
    assert_eq!(rows[0]["RowId"], json!(i64::MAX));
    // A second read of the same table gives the same rows.
    assert_eq!(every_row(&mut tables, "clyote_numbers").0.len(), 4);
}

#[test]
fn a_page_ends_before_the_row_that_takes_it_past_its_bytes() {
    let folder = Folder::new("bytes");
    let path = folder.path("shop.duckdb");
    written(
        &path,
        "CREATE TABLE clyote_orders AS \
         SELECT range AS n, repeat('x', 100) AS body FROM range(10); \
         DELETE FROM clyote_orders WHERE n = 4;",
    );
    let mut tables = Tables::open(&path, &Resources::default()).unwrap().unwrap();
    assert_eq!(every_row(&mut tables, "clyote_orders").1, 1);
    // Two rows of 116 bytes fit in 300.
    tables.page_bytes = 300;
    let (rows, pages) = every_row(&mut tables, "clyote_orders");
    assert_eq!(numbers(&rows), [0, 1, 2, 3, 5, 6, 7, 8, 9]);
    assert_eq!(pages, 5);
    // A row larger than a page makes a page alone.
    tables.page_bytes = 1;
    let (rows, pages) = every_row(&mut tables, "clyote_orders");
    assert_eq!((rows.len(), pages), (9, 9));
}

#[test]
fn a_file_named_like_the_main_schema_is_read() {
    let folder = Folder::new("main");
    for (number, name) in ["Main.duckdb", "MAIN.duckdb", "main.duckdb"]
        .into_iter()
        .enumerate()
    {
        let path = folder.path(&format!("{number}/{name}"));
        written(
            &path,
            "CREATE TABLE clyote_orders (n BIGINT); INSERT INTO clyote_orders VALUES (1);",
        );
        let mut tables = Tables::open(&path, &Resources::default()).unwrap().unwrap();
        assert_eq!(tables.rows(asked(&named("clyote_orders"))), Ok(1), "{name}");
        assert_eq!(
            numbers(&every_row(&mut tables, "clyote_orders").0),
            [1],
            "{name}"
        );
    }
}

#[test]
fn the_tables_are_read_without_the_proxy_of_the_machine() {
    const PROXY: &str = "http://user:word@proxy.example:3128";
    if std::env::var("HTTP_PROXY").as_deref() != Ok(PROXY) {
        // The engine takes the proxy from the environment, so the test runs again with one.
        let (_, module) = module_path!().split_once("::").unwrap();
        let name = format!("{module}::the_tables_are_read_without_the_proxy_of_the_machine");
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name])
            .env("HTTP_PROXY", PROXY)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{said}");
        assert!(said.contains("1 passed"), "{said}");
        return;
    }
    let folder = Folder::new("proxy");
    let path = folder.path("shop.duckdb");
    written(&path, "SELECT 1");
    let tables = Tables::open(&path, &Resources::default()).unwrap().unwrap();
    for setting in ["http_proxy", "http_proxy_username", "http_proxy_password"] {
        let seen: Option<String> = tables
            .connection()
            .unwrap()
            .query_row(&format!("SELECT current_setting('{setting}')"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(seen.unwrap_or_default(), "", "{setting}");
    }
}

#[test]
fn a_view_in_the_place_of_the_control_table_is_refused() {
    let folder = Folder::new("control");
    let path = folder.path("shop.duckdb");
    Connection::open(&path)
        .unwrap()
        .execute_batch(
            "CREATE VIEW clyote_control_objects AS \
             SELECT 'a' AS path, 1 AS generation, ''::BLOB AS bytes, now() AS updated_at;",
        )
        .unwrap();
    assert!(DuckDbControlStore::open_existing_read_only(&path).is_err());
    assert!(DuckDbControlStore::open_existing(&path).is_err());
    assert!(DuckDbControlStore::open(&path).is_err());
    assert!(Tables::open(&path, &Resources::default()).is_err());
}

/// A database that is read only is not called unreadable: it is read, and only a run would fail.
#[cfg(unix)]
#[test]
fn a_read_only_file_is_said_to_be_read_and_not_written() {
    use std::os::unix::fs::PermissionsExt;
    let path =
        std::env::temp_dir().join(format!("clyote-duckdb-mode-{}.duckdb", std::process::id()));
    let _ = std::fs::remove_file(&path);
    drop(crate::DuckDbControlStore::open(&path).unwrap());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o444)).unwrap();
    // The superuser writes any file.
    if std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .is_err()
    {
        let reason = super::unreachable(path.to_str().unwrap()).expect("a reason");
        assert!(reason.contains("can be read, but not written"), "{reason}");
    }
    let _ = std::fs::remove_file(&path);
}
