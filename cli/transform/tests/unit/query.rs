//! `clyote query`: which table a name stands for, which columns are printed, and the refusals.
use std::collections::BTreeSet;
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clyote_core::transform::Tool;
use clyote_runtime::suggest::Asked;
use clyote_transform::{LimitKind, TableName, TransformError};

use super::{Place, Table, chosen, give_up, printed_columns, refusal_of};

const SHOP: Asked<'static> = Asked::Pipeline {
    name: "shop",
    sample: false,
};

fn stream(name: &str) -> Table {
    Table {
        name: name.to_owned(),
        place: Place::Stream {
            key: clyote_core::commit::stream_key(None, name),
        },
        alias: None,
    }
}

fn staged(tool: Tool, id: &str, name: &str) -> Table {
    Table {
        name: name.to_owned(),
        place: Place::Stage {
            tool,
            id: id.to_owned(),
        },
        alias: None,
    }
}

fn named(names: &[&str]) -> BTreeSet<TableName> {
    names.iter().map(|name| TableName::bare(*name)).collect()
}

/// The stream `name` of the namespace `namespace`.
fn spaced(namespace: &str, name: &str) -> Table {
    Table {
        name: name.to_owned(),
        place: Place::Stream {
            key: clyote_core::commit::stream_key(Some(namespace), name),
        },
        alias: None,
    }
}

/// What a query that names `schema.table` is told.
fn refused(tables: &[Table], schema: &str, table: &str) -> String {
    let named = BTreeSet::from([TableName::within(schema, table)]);
    chosen(tables, &named, SHOP)
        .expect_err("no table has the name")
        .message
}

#[test]
fn only_the_tables_the_sql_names_are_chosen() {
    let tables = [
        stream("orders"),
        stream("customers"),
        staged(Tool::Transform, "clean", "orders_clean"),
    ];
    let found =
        chosen(&tables, &named(&["orders", "orders_clean"]), SHOP).expect("both are tables");
    assert_eq!(
        found.keys().map(ToString::to_string).collect::<Vec<_>>(),
        ["orders", "orders_clean"]
    );
}

#[test]
fn a_shared_name_is_refused_only_when_the_sql_uses_it() {
    let tables = [
        stream("orders"),
        stream("customers"),
        staged(Tool::Transform, "clean", "orders"),
    ];
    assert!(chosen(&tables, &named(&["customers"]), SHOP).is_ok());
    let refused = chosen(&tables, &named(&["orders"]), SHOP).expect_err("two tables are `orders`");
    assert_eq!(refused.code, "CLY-QUERY-TABLE-AMBIGUOUS");
    assert!(
        refused.message.contains("the stream orders"),
        "{}",
        refused.message
    );
    assert!(
        refused
            .message
            .contains("the table orders of the transform stage clean"),
        "{}",
        refused.message
    );
    assert!(
        refused.message.contains(
            "Write raw.orders or transformed.orders: clyote query pipeline shop \"SELECT * FROM raw.orders LIMIT 10\""
        ),
        "{}",
        refused.message
    );
}

#[test]
fn an_unknown_name_and_a_name_sql_cannot_use_are_refused() {
    let tables = [stream("orders"), stream("Line-Items")];
    let refused = chosen(&tables, &named(&["refunds"]), SHOP).expect_err("no such table");
    assert_eq!(refused.code, "CLY-QUERY-TABLE-UNKNOWN");
    assert!(refused.message.contains("orders"), "{}", refused.message);
    assert!(!refused.ran);
    let refused = chosen(&tables, &named(&["line-items"]), SHOP).expect_err("not an identifier");
    assert_eq!(refused.code, "CLY-QUERY-TABLE-UNKNOWN");
    assert!(
        refused.message.contains("Write raw.\"Line-Items\""),
        "{}",
        refused.message
    );
}

#[test]
fn a_table_never_committed_names_the_command_that_commits_it() {
    assert_eq!(stream("orders").command(SHOP), "`clyote run pipeline shop`");
    assert_eq!(
        staged(Tool::Transform, "clean", "t").command(SHOP),
        "`clyote run pipeline shop.clean`"
    );
    assert!(
        staged(Tool::Enrich, "notes", "t")
            .command(SHOP)
            .starts_with("`clyote run pipeline shop.notes --with-enrich`")
    );
    let sampled = Asked::Pipeline {
        name: "shop",
        sample: true,
    };
    assert_eq!(
        stream("orders").command(sampled),
        "`clyote run pipeline shop --sample`"
    );
    assert_eq!(
        stream("orders").command(Asked::Source("shop-api")),
        "`clyote run source shop-api --sample`"
    );
}

#[test]
fn a_column_the_writer_adds_is_printed_only_when_named_or_alone_in_json() {
    let names: Vec<String> = ["id", "_clyote_raw_id", "_clyote_enrich_status"]
        .map(str::to_owned)
        .to_vec();
    assert_eq!(printed_columns(&names, "SELECT * FROM t", true), [0, 2]);
    assert_eq!(printed_columns(&names, "SELECT * FROM t", false), [0, 1, 2]);
    assert_eq!(
        printed_columns(&names, "SELECT id, _clyote_raw_id FROM t", true),
        [0, 1, 2]
    );
    // Two tables of a join both carry it: left out, so that the names stay apart.
    let joined: Vec<String> = ["id", "_clyote_raw_id", "name", "_clyote_raw_id"]
        .map(str::to_owned)
        .to_vec();
    assert_eq!(
        printed_columns(&joined, "SELECT * FROM a, b", false),
        [0, 2]
    );
}

#[test]
fn a_passed_limit_and_a_passed_deadline_have_their_codes() {
    let limit = |kind| {
        refusal_of(TransformError::LimitExceeded {
            kind,
            max: 10,
            actual: None,
            output: None,
        })
    };
    assert_eq!(
        limit(LimitKind::MemoryBytes).code,
        "CLY-QUERY-LIMIT-EXCEEDED"
    );
    assert_eq!(limit(LimitKind::InputRows).code, "CLY-QUERY-LIMIT-EXCEEDED");
    assert_eq!(limit(LimitKind::Duration).code, "CLY-QUERY-TIMEOUT");
    assert!(limit(LimitKind::MemoryBytes).ran);
}

/// A stage and a query over a database source, in the builds that read one.
#[cfg(any(
    feature = "bigquery",
    feature = "mssql",
    feature = "mysql",
    feature = "postgres"
))]
mod over_a_database {
    use super::super::{QueryArgs, execute};

    /// What a command wrote.
    #[derive(Default)]
    struct Written {
        out: String,
        err: String,
    }

    impl clyote_runtime::result::Console for Written {
        fn out(&mut self, line: &str) {
            self.out.push_str(line);
            self.out.push('\n');
        }

        fn err(&mut self, line: &str) {
            self.err.push_str(line);
            self.err.push('\n');
        }

        fn err_raw(&mut self, text: &str) {
            self.err.push_str(text);
        }
    }

    /// A Pipeline over the database source `kind`, with a transform stage over its one table, is
    /// loaded by the stage check and by `query`, which compile the source and open no connection: the
    /// query gets as far as finding that no run committed the table.
    fn a_database_source_loads(kind: &str, source: &str) {
        let dir = std::env::temp_dir().join(format!("clyote-query-{kind}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let folder = dir.join("pipelines/orders");
        std::fs::create_dir_all(&folder).expect("a directory");
        std::fs::create_dir_all(dir.join("manifests").join(kind)).expect("a directory");
        let shipped = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../../sources/{kind}/manifest.yaml"));
        std::fs::copy(
            shipped,
            dir.join("manifests").join(kind).join("manifest.yaml"),
        )
        .expect("the shipped manifest");
        let pipeline = folder.join("pipeline.yaml");
        std::fs::write(
        &pipeline,
        format!(
            "api_version: clyote/v1\nkind: pipeline\nid: orders\nsource:\n  manifest: {kind}\n{source}destination:\n  manifest: local\n  config:\n    path: data\n    format: parquet\nstreams:\n  - name: orders\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  schema: {{type: object}}\ntransform:\n  counted:\n    inputs:\n      - stream: orders\n    outputs:\n      counted:\n        sql: counted.sql\n        primary_key: [total]\n        schema: {{type: object, required: [total], properties: {{total: {{type: integer}}}}}}\n    output:\n      write_mode: overwrite\n"
        ),
    )
    .expect("a Pipeline");
        std::fs::write(
            folder.join("counted.sql"),
            "SELECT COUNT(*) AS total FROM orders\n",
        )
        .expect("the SQL of the stage");

        crate::command::load_documents_offline(Some(&pipeline), Some("counted"))
            .unwrap_or_else(|failure| panic!("{kind}: the stage does not load: {failure}"));

        let args = QueryArgs {
            pipeline: Some(pipeline),
            sql: Some("SELECT * FROM orders".to_owned()),
            ..QueryArgs::default()
        };
        let mut written = Written::default();

        let code = execute(&args, &mut written);

        assert_eq!(code, 2, "{kind}: {}", written.err);
        assert!(
            written.err.contains("CLY-QUERY-TABLE-NOT-COMMITTED"),
            "{kind}: {}",
            written.err
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[cfg(feature = "postgres")]
    #[test]
    fn a_stage_and_a_query_load_over_a_postgres_source() {
        a_database_source_loads(
            "postgres",
            "  config: {host: db.example.test, database: app, username: reader}\n  secrets: {password: env:EXAMPLE_PASSWORD}\n",
        );
    }

    #[cfg(feature = "mysql")]
    #[test]
    fn a_stage_and_a_query_load_over_a_mysql_source() {
        a_database_source_loads(
            "mysql",
            "  config: {host: db.example.test, database: app, username: reader}\n  secrets: {password: env:EXAMPLE_PASSWORD}\n",
        );
    }

    #[cfg(feature = "mssql")]
    #[test]
    fn a_stage_and_a_query_load_over_a_sql_server_source() {
        a_database_source_loads(
            "mssql",
            "  config: {host: db.example.test, database: app, username: reader}\n  secrets: {password: env:EXAMPLE_PASSWORD}\n",
        );
    }

    #[cfg(feature = "bigquery")]
    #[test]
    fn a_stage_and_a_query_load_over_a_bigquery_source() {
        a_database_source_loads("bigquery", "  config: {project: example, dataset: app}\n");
    }
}

#[test]
fn a_table_is_named_as_the_stream_or_as_the_database_calls_it() {
    let mut orders = stream("orders");
    orders.alias = Some("clyote_orders".to_owned());
    let mut items = stream("Line-Items");
    items.alias = Some("clyote_line_items".to_owned());
    let tables = [orders, items];
    let found = chosen(
        &tables,
        &named(&["orders", "clyote_orders", "clyote_line_items"]),
        SHOP,
    )
    .expect("each name is one table");
    let of = |name: &str| found[&TableName::bare(name)].name.as_str();
    assert_eq!(of("orders"), "orders");
    assert_eq!(of("clyote_orders"), "orders");
    assert_eq!(of("clyote_line_items"), "Line-Items");
}

#[test]
fn the_exact_name_wins_over_the_name_of_the_database() {
    let mut orders = stream("orders");
    orders.alias = Some("clyote_orders".to_owned());
    let tables = [orders, staged(Tool::Transform, "clean", "clyote_orders")];
    let found = chosen(&tables, &named(&["clyote_orders"]), SHOP).expect("the stage's table");
    assert_eq!(
        found[&TableName::bare("clyote_orders")].name,
        "clyote_orders"
    );
}

#[test]
fn the_part_in_front_settles_a_name_that_two_tables_have() {
    let tables = [
        stream("orders"),
        staged(Tool::Transform, "clean", "orders"),
        staged(Tool::Enrich, "notes", "orders"),
    ];
    let named = BTreeSet::from([
        TableName::within("raw", "orders"),
        TableName::within("transformed", "orders"),
        TableName::within("enriched", "orders"),
    ]);
    let found = chosen(&tables, &named, SHOP).expect("one table in each part");
    let place = |schema: &str| &found[&TableName::within(schema, "orders")].place;
    assert!(matches!(place("raw"), Place::Stream { .. }));
    assert!(matches!(place("transformed"), Place::Stage { id, .. } if id == "clean"));
    assert!(matches!(place("enriched"), Place::Stage { id, .. } if id == "notes"));
}

#[test]
fn a_step_is_not_a_second_word_for_its_part() {
    let tables = [
        stream("orders"),
        staged(Tool::Transform, "clean", "orders_clean"),
    ];
    assert_eq!(
        refused(&tables, "transform", "orders_clean"),
        "`transform` is a step; its tables are in `transformed`: clyote query pipeline shop \"SELECT * FROM transformed.orders_clean LIMIT 10\""
    );
    assert_eq!(
        refused(&tables, "extract", "anything"),
        "`extract` is a step; its tables are in `raw`: clyote query pipeline shop \"SELECT * FROM raw.orders LIMIT 10\""
    );
    assert_eq!(
        refused(&tables, "enrich", "orders"),
        "`enrich` is a step; its tables are in `enriched`, and this Pipeline has none there. This lists the tables: clyote query pipeline shop"
    );
}

#[test]
fn a_table_asked_under_another_part_is_told_where_it_is() {
    let tables = [
        stream("orders"),
        staged(Tool::Transform, "clean", "orders_clean"),
    ];
    assert_eq!(
        refused(&tables, "raw", "orders_clean"),
        "No table is named `raw.orders_clean`; it is `transformed.orders_clean`: clyote query pipeline shop \"SELECT * FROM transformed.orders_clean LIMIT 10\""
    );
    assert_eq!(
        refused(&tables, "raw", "refunds"),
        "No table is named `raw.refunds`. This lists the tables: clyote query pipeline shop"
    );
    assert_eq!(
        refused(&tables, "public", "orders"),
        "No table is named `public.orders`. This lists the tables: clyote query pipeline shop"
    );
}

#[test]
fn two_namespaces_with_one_stream_are_read_by_their_full_names() {
    let tables = [spaced("sales", "items"), spaced("ops", "items")];
    let named = BTreeSet::from([
        TableName::within("raw", "sales/items"),
        TableName::within("raw", "ops/items"),
    ]);
    assert_eq!(chosen(&tables, &named, SHOP).expect("two tables").len(), 2);
    let message = refused(&tables, "raw", "items");
    assert!(
        message.contains("Write raw.\"sales/items\" or raw.\"ops/items\": "),
        "{message}"
    );
    let message = refused(&tables, "sales", "items");
    assert!(
        message.contains("is `raw.\"sales/items\"`: clyote query pipeline shop 'SELECT * FROM raw.\"sales/items\" LIMIT 10'"),
        "{message}"
    );
}

#[test]
fn two_stages_that_write_one_name_are_said_to() {
    let tables = [
        staged(Tool::Transform, "one", "totals"),
        staged(Tool::Transform, "two", "totals"),
    ];
    let message = refused(&tables, "transformed", "totals");
    assert!(message.contains("Two stages write it"), "{message}");
}

/// What a command wrote, for the tests that need no database source.
#[derive(Default)]
struct Out(String);

impl clyote_runtime::result::Console for Out {
    fn out(&mut self, line: &str) {
        self.0.push_str(line);
        self.0.push('\n');
    }

    fn err(&mut self, _: &str) {}

    fn err_raw(&mut self, _: &str) {}
}

#[test]
fn a_destination_a_query_does_not_read_is_refused_with_every_type_it_reads() {
    let dir = std::env::temp_dir().join(format!("clyote-query-unread-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let folder = dir.join("pipelines/orders");
    std::fs::create_dir_all(&folder).expect("a directory");
    std::fs::create_dir_all(dir.join("manifests/orders-api")).expect("a directory");
    std::fs::write(
        dir.join("manifests/orders-api/manifest.yaml"),
        "api_version: clyote/v1\nkind: manifest\nid: orders-api\nversion: 0.1.0\nbase_url: https://api.example.test/\nauth:\n  type: none\nstreams:\n  - name: orders\n    path: orders\n    method: GET\n    records_path: [items]\n    schema:\n      type: object\n      properties:\n        id: {type: integer}\n",
    )
    .expect("a manifest");
    let pipeline = folder.join("pipeline.yaml");
    std::fs::write(
        &pipeline,
        "api_version: clyote/v1\nkind: pipeline\nid: orders\nsource:\n  manifest: orders-api\ndestination:\n  manifest: devnull\nstreams:\n  - name: orders\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n",
    )
    .expect("a Pipeline");

    let mut written = Out::default();
    let code = super::execute(
        &super::QueryArgs {
            pipeline: Some(pipeline),
            sql: Some("SELECT * FROM orders".to_owned()),
            json: true,
            ..super::QueryArgs::default()
        },
        &mut written,
    );

    assert_eq!(code, 2, "{}", written.0);
    assert!(
        written.0.contains("CLY-STAGE-DESTINATION-UNSUPPORTED"),
        "{}",
        written.0
    );
    // A build that reads the tables of DuckDB or PostgreSQL says so too, after the object stores.
    let mut types = vec!["local", "gcs", "s3", "azure_blob"];
    types.extend(
        clyote_core::destinations::registered_runtime_types()
            .into_iter()
            .filter(|kind| matches!(*kind, "duckdb" | "postgres")),
    );
    let last = types.pop().expect("a type");
    let types: Vec<String> = types.iter().map(|kind| format!("`{kind}`")).collect();
    let named = format!(
        "A query reads a {} or `{last}` destination, not `devnull`.",
        types.join(", ")
    );
    assert!(written.0.contains(&named), "{}", written.0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A query that ran out of time does not wait for the page a thread of it still reads: the
/// statement is cancelled. A database nothing uses is released.
#[test]
fn a_database_whose_page_is_being_read_is_cancelled_and_not_waited_for() {
    let database = Arc::new(Mutex::new(()));
    let reading = Arc::clone(&database);
    let (holds, held) = channel();
    let (finish, finished) = channel();
    let page = std::thread::spawn(move || {
        let _page = reading.lock().expect("the database");
        holds.send(()).expect("the test waits");
        // Cancelling is what ends the page, as the error of the server would.
        finished.recv_timeout(Duration::from_secs(30)).is_ok()
    });
    held.recv().expect("the page is being read");
    let cancel: Box<dyn FnOnce() + Send> = Box::new(move || {
        let _ = finish.send(());
    });
    give_up(&database, Some(cancel), |()| {
        panic!("a database in use is not released")
    });
    assert!(
        page.join().expect("the page"),
        "the statement was cancelled"
    );
    let mut released = false;
    give_up(&database, None, |()| released = true);
    assert!(released);
}
