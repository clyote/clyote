use super::*;
use clyote_core::execution::InstanceLimits;

fn instance(mib: u64) -> InstanceLimits {
    InstanceLimits {
        memory_bytes: mib * 1024 * 1024,
        cpus: 2,
    }
}

fn duckdb_destination(resources: crate::Resources) -> crate::DestinationConfig {
    crate::DestinationConfig {
        path: "/data/clyote.duckdb".to_owned(),
        table_prefix: String::new(),
        write_mode: "append".to_owned(),
        schema: serde_json::json!({"type": "object"}),
        stream_schemas: Default::default(),
        reject_empty_overwrite: Some(false),
        resources,
    }
}

#[test]
fn without_a_detected_instance_a_duckdb_destination_keeps_its_own_resources() {
    let own = crate::Resources {
        memory_limit_bytes: Some(128 * 1024 * 1024),
        ..Default::default()
    };
    assert_eq!(
        duckdb_resources_with(None, &duckdb_destination(own.clone())),
        own
    );
    assert!(duckdb_resources_with(None, &duckdb_destination(Default::default())).is_empty());
}

#[test]
fn a_detected_instance_fills_the_unset_duckdb_fields_and_keeps_the_document_ones() {
    let destination = duckdb_destination(crate::Resources {
        memory_limit_bytes: Some(128 * 1024 * 1024),
        ..Default::default()
    });
    assert_eq!(
        duckdb_resources_with(Some(instance(512)), &destination),
        crate::Resources {
            memory_limit_bytes: Some(128 * 1024 * 1024),
            threads: Some(1),
            temp_directory: None,
            max_temp_directory_bytes: Some(64 * 1024 * 1024),
        }
    );
    // Nothing set by the document: the 512 MiB profile's own limit, one thread, 64 MiB of spill.
    assert_eq!(
        duckdb_resources_with(Some(instance(512)), &duckdb_destination(Default::default())),
        crate::Resources {
            memory_limit_bytes: Some(74 * 1024 * 1024),
            threads: Some(1),
            temp_directory: None,
            max_temp_directory_bytes: Some(64 * 1024 * 1024),
        }
    );
}

/// The name on the `Committed DuckDB table:` line is pasted into a query as it is.
#[test]
fn a_committed_table_is_named_as_a_query_takes_it() {
    let connection = duckdb::Connection::open_in_memory().unwrap();
    for (table, said) in [
        ("clyote_issues", "clyote_issues"),
        ("clyote_pull-requests", "\"clyote_pull-requests\""),
        ("2026_orders", "\"2026_orders\""),
    ] {
        assert_eq!(query_name(table), said);
        connection
            .execute_batch(&format!(
                "CREATE TABLE {} (id INTEGER)",
                crate::quote_identifier(table)
            ))
            .unwrap();
        let rows: i64 = connection
            .query_row(&format!("SELECT count(*) FROM {said}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(rows, 0, "{said}");
    }
}

#[test]
fn a_store_opened_only_to_read_makes_no_control_table() {
    use clyote_core::commit::CommitControlPort;
    let root = std::env::temp_dir().join(format!("clyote-duckdb-to-read-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("shop.duckdb");
    duckdb::Connection::open(&path)
        .unwrap()
        .execute_batch("CREATE TABLE kept (id BIGINT)")
        .unwrap();
    let document =
        serde_json::to_vec(&json!({"type": "duckdb", "path": path.to_str().unwrap()})).unwrap();
    let open = |access| {
        let secrets = || -> Result<Box<dyn clyote_core::execution::SecretBackend>, &'static str> {
            Err("secrets_unused")
        };
        DuckDbRuntime.open_store(StoreRequest {
            destination_bytes: &document,
            bucket: "",
            prefix: "",
            access,
            secrets: &secrets,
        })
    };
    let tables = || -> i64 {
        duckdb::Connection::open(&path)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM information_schema.tables \
                 WHERE table_name = 'clyote_control_objects'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    let timeout = std::time::Duration::from_secs(5);

    assert!(open(StoreAccess::ReadOnly).unwrap().is_none());
    assert_eq!(tables(), 0);

    open(StoreAccess::Create)
        .unwrap()
        .expect("a store")
        .create_immutable("runs/one", vec![1], timeout)
        .unwrap();
    // Two readers of one command share a connection, and neither writes.
    let mut first = open(StoreAccess::ReadOnly).unwrap().expect("a store");
    let mut second = open(StoreAccess::ReadOnly).unwrap().expect("a store");
    assert!(first.read("runs/one", timeout).unwrap().is_some());
    assert!(second.read("runs/one", timeout).unwrap().is_some());
    assert!(
        first
            .create_immutable("runs/two", vec![2], timeout)
            .is_err()
    );
    drop((first, second));

    // A reader beside a store that writes takes its connection, and still writes nothing.
    let mut writer = open(StoreAccess::Create).unwrap().expect("a store");
    let mut reader = open(StoreAccess::ReadOnly).unwrap().expect("a store");
    assert!(reader.read("runs/one", timeout).unwrap().is_some());
    assert!(
        reader
            .create_immutable("runs/two", vec![2], timeout)
            .is_err()
    );
    assert!(
        reader
            .compare_and_swap("runs/two", None, vec![2], timeout)
            .is_err()
    );
    assert!(writer.read("runs/two", timeout).unwrap().is_none());
    writer
        .create_immutable("runs/two", vec![2], timeout)
        .unwrap();
    drop((writer, reader));
    let _ = std::fs::remove_dir_all(&root);
}
