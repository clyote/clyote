use std::path::PathBuf;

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
    assert_eq!(tables.rows("clyote_orders"), Ok(2));
    let schema = tables.schema("clyote_orders").unwrap().unwrap();
    assert_eq!(
        schema["properties"]["id"],
        json!({"type": ["integer", "null"]})
    );
    assert_eq!(
        schema["properties"]["at"],
        json!({"type": ["string", "null"], "format": "date-time"})
    );
    assert_eq!(schema["properties"].get(PAYLOAD_COLUMN), None);
    assert_eq!(tables.schema("clyote_missing"), Ok(None));
    let (rows, next) = tables.page("clyote_orders", None).unwrap();
    assert_eq!(next, None);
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
    assert!(tables.rows("clyote_orders").is_err());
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
