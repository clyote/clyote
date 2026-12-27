//! What `create pipeline` chooses for a database: the names of its tables, and whole tables or only
//! changes. No server is read: every table is named with `--stream`.
use super::*;

/// The shipped manifest of the source type `id`.
fn shipped(id: &str) -> Value {
    let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../../sources/{id}/manifest.yaml"));
    clyote_core::parse_config_yaml(&std::fs::read(file).expect("the shipped manifest"))
        .expect("the manifest is YAML")
}

#[test]
fn a_table_of_a_schema_is_named_with_its_namespace() {
    assert_eq!(
        with_namespace("mysql", "shop.orders:incremental"),
        "shop/orders:incremental"
    );
    assert_eq!(with_namespace("postgres", "public/orders"), "public/orders");
    assert_eq!(with_namespace("mssql", "orders"), "orders");
    assert_eq!(with_namespace("sheets", "Q1.2024"), "Q1.2024");
}

#[test]
fn the_database_types_with_change_capture_offer_it() {
    for (id, offers) in [
        ("bigquery", true),
        ("duckdb", false),
        ("files", false),
        ("mssql", true),
        ("mysql", true),
        ("postgres", true),
        ("sheets", false),
    ] {
        assert_eq!(
            offers_changes(&shipped(id)["config_schema"]),
            offers,
            "{id}"
        );
    }
}

#[test]
fn the_streams_a_manifest_declares_are_offered_in_the_modes_of_its_type() {
    let named = |id: &str| -> Vec<(String, Vec<String>)> {
        declared_streams(id, &shipped(id))
            .into_iter()
            .map(|stream| (stream.name, stream.modes))
            .collect()
    };
    assert_eq!(
        named("files"),
        [("orders".to_owned(), vec!["incremental".to_owned()])]
    );
    assert_eq!(
        named("sheets"),
        [("Orders".to_owned(), vec!["full_refresh".to_owned()])]
    );
    assert!(named("mysql").is_empty());
}

/// A terminal that answers each question with the next of these.
struct Answers(Vec<&'static str>, Vec<String>);

impl Prompter for Answers {
    fn ask(&mut self, question: &str) -> Option<String> {
        self.1.push(question.to_owned());
        (!self.0.is_empty()).then(|| self.0.remove(0).to_owned())
    }
    fn tell(&mut self, _: &str) {}
}

fn catalog() -> Value {
    json!({"streams": [
        {"name": "orders", "namespace": "shop", "primary_key": [["id"]], "json_schema": {"properties": {
            "id": {"type": "integer"},
            "note": {"type": ["string", "null"]},
            "paid_on": {"type": "string", "format": "date"},
            "updated_at": {"type": ["string", "null"], "format": "date-time"}
        }}},
        {"name": "logs", "namespace": "shop", "primary_key": [], "json_schema": {"properties": {
            "at": {"type": "string", "format": "date-time"}
        }}}
    ]})
}

fn tables(names: &[&str]) -> Vec<Chosen> {
    names
        .iter()
        .map(|name| Chosen {
            stream: Offered {
                name: (*name).to_owned(),
                namespace: Some("shop".to_owned()),
                modes: vec!["full_refresh".to_owned(), "incremental".to_owned()],
            },
            mode: "full_refresh".to_owned(),
        })
        .collect()
}

/// The streams a plan writes for `names`, read by `cursors`; `read` is whether the source had to
/// be read for it.
struct Planned {
    result: Result<Vec<Value>, String>,
    /// The key columns the output schema declares.
    keys: Value,
    cursors: Vec<String>,
    read: bool,
}

fn planned(
    kind: &str,
    names: &[&str],
    cursors: &[&str],
    deduped: bool,
    answers: &mut Answers,
) -> Planned {
    let mut chosen = tables(names);
    let mut cursors: Vec<String> = cursors.iter().map(|text| (*text).to_owned()).collect();
    let mut read = false;
    let mut keys = Value::Null;
    let reads = Reads {
        kind,
        changes: false,
        declared: false,
        requests: &[],
        mode: None,
        deduped,
        cursor_ranks: kind == "duckdb",
        keys_wanted: false,
        ask_columns: !answers.0.is_empty(),
    };
    let result = plan_reads(
        &reads,
        &mut chosen,
        &mut cursors,
        || {
            read = true;
            Ok(catalog())
        },
        answers,
    )
    .map(|planned| {
        keys = Value::Object(planned.key_columns.clone());
        chosen
            .iter()
            .zip(&planned.tables)
            .map(|(item, table)| {
                let mut stream = json!({"name": item.stream.name, "sync_mode": item.mode});
                table.write(&mut stream);
                stream
            })
            .collect()
    })
    .map_err(|problems| problems[0].text());
    Planned {
        result,
        keys,
        cursors,
        read,
    }
}

fn silent() -> Answers {
    Answers(Vec::new(), Vec::new())
}

#[test]
fn a_cursor_takes_its_kind_from_the_column_of_the_source() {
    for (kind, name) in [("mysql", "shop.orders"), ("postgres", "orders")] {
        let cursor = format!("{name}=updated_at");
        let plan = planned(kind, &["orders"], &[&cursor], false, &mut silent());
        assert!(plan.read);
        assert_eq!(
            plan.result.unwrap(),
            [
                json!({"name": "orders", "sync_mode": "incremental", "cursor_field": "updated_at", "cursor_kind": "datetime"})
            ]
        );
    }
    let plan = planned("mssql", &["orders"], &["orders=id"], false, &mut silent());
    assert_eq!(
        plan.result.unwrap(),
        [json!({"name": "orders", "sync_mode": "incremental", "cursor_field": "id"})]
    );
}

#[test]
fn a_cursor_that_says_its_kind_reads_nothing_of_the_source() {
    let plan = planned(
        "mysql",
        &["orders"],
        &["orders=updated_at:datetime"],
        false,
        &mut silent(),
    );
    assert!(!plan.read);
    assert_eq!(plan.result.unwrap()[0]["cursor_kind"], "datetime");
}

#[test]
fn a_deduplicating_write_takes_the_key_of_the_table_or_says_what_is_missing() {
    let plan = planned(
        "postgres",
        &["orders"],
        &["orders=updated_at:datetime"],
        true,
        &mut silent(),
    );
    assert!(plan.read);
    assert_eq!(plan.result.unwrap()[0]["primary_key"], json!(["id"]));
    // The write finds the key among typed columns only.
    assert_eq!(plan.keys, json!({"id": {"type": ["integer", "null"]}}));
    // Whole tables need it too.
    let plan = planned("mysql", &["orders"], &[], true, &mut silent());
    assert_eq!(
        plan.result.unwrap(),
        [json!({"name": "orders", "sync_mode": "full_refresh", "primary_key": ["id"]})]
    );
    let plan = planned("postgres", &["logs"], &["logs=at"], true, &mut silent());
    let refused = plan.result.unwrap_err();
    assert!(
        refused.contains("shop/logs has no primary key"),
        "{refused}"
    );
}

/// With no `--write-mode`, into a destination that can keep one row for each key, a table read by
/// a column takes its key; a table without one, and a table read whole, stay as they are.
#[test]
fn a_table_read_by_a_column_takes_its_key_without_being_asked() {
    let mut chosen = tables(&["orders", "logs"]);
    let mut cursors = vec![
        "orders=updated_at:datetime".to_owned(),
        "logs=at:datetime".to_owned(),
    ];
    let mut read = false;
    let reads = Reads {
        kind: "postgres",
        changes: false,
        declared: false,
        requests: &[],
        mode: None,
        deduped: false,
        cursor_ranks: false,
        keys_wanted: true,
        ask_columns: false,
    };
    let plan = plan_reads(
        &reads,
        &mut chosen,
        &mut cursors,
        || {
            read = true;
            Ok(catalog())
        },
        &mut silent(),
    )
    .unwrap();
    assert!(read && !plan.unread);
    assert!(plan.tables[0].keyed() && !plan.tables[1].keyed());
    assert_eq!(
        Value::Object(plan.tables[0].wanted_columns().clone()),
        json!({"id": {"type": ["integer", "null"]}})
    );
    assert!(plan.key_columns.is_empty());

    // A source that cannot be read gives no key, and is no refusal.
    let mut chosen = tables(&["orders"]);
    let plan = plan_reads(
        &reads,
        &mut chosen,
        &mut vec!["orders=updated_at:datetime".to_owned()],
        || Err("unreachable".to_owned()),
        &mut silent(),
    )
    .unwrap();
    assert!(plan.unread && !plan.tables[0].keyed());
}

#[test]
fn a_key_column_has_one_type_that_keeps_it_exact() {
    let table = |name: &str, key: Value, kind: &str| {
        json!({"name": name, "namespace": "shop", "primary_key": key,
            "json_schema": {"properties": {"id": {"type": kind}}}})
    };
    let keys = |first: &str, second: Value, kind: &str| {
        let catalog = json!({"streams": [
            table("orders", json!([["id"]]), first),
            table("logs", second, kind),
        ]});
        let chosen = tables(&["orders", "logs"]);
        let mut planned = [TableRead::default(), TableRead::default()];
        key_columns(&catalog, &chosen, &mut planned, false)
    };
    assert!(keys("string", json!([["id"]]), "string").is_ok());
    let refused = keys("integer", json!([["id"]]), "string").unwrap_err();
    assert!(refused.contains("create a Pipeline for each"), "{refused}");
    let refused = keys("number", json!([["id"]]), "number").unwrap_err();
    assert!(refused.contains("is not an integer or a text"), "{refused}");
}

/// Of a source that reads in no order, the row of one key is chosen by its cursor column, which
/// the output schema has to declare: a table of a database declares no column without it.
#[test]
fn the_column_a_table_is_read_by_is_declared_where_rows_are_ranked_by_it() {
    let plan = planned("duckdb", &["orders"], &["orders=id"], true, &mut silent());
    assert_eq!(plan.keys, json!({"id": {"type": ["integer", "null"]}}));
    let table = |name: &str, seq: Value| {
        json!({"name": name, "namespace": "shop", "primary_key": [["id"]],
            "json_schema": {"properties": {"id": {"type": "integer"}, "seq": seq}}})
    };
    let catalog = json!({"streams": [
        table("orders", json!({"type": "integer"})),
        table("logs", json!({"type": ["string", "null"], "format": "date-time"})),
    ]});
    let read = |column: &str| TableRead {
        column: Some((column.to_owned(), false)),
        ..TableRead::default()
    };
    // One table: the key and the cursor.
    let mut tables_read = [read("seq")];
    let columns = key_columns(&catalog, &tables(&["orders"]), &mut tables_read, true).unwrap();
    assert_eq!(
        Value::Object(columns),
        json!({"id": {"type": ["integer", "null"]}, "seq": {"type": ["integer", "null"]}})
    );
    let mut tables_read = [read("seq")];
    wanted_keys(&catalog, &tables(&["logs"]), &mut tables_read, true);
    assert_eq!(
        tables_read[0].wanted_columns()["seq"],
        json!({"type": ["string", "null"], "format": "date-time"})
    );
    // Two tables whose `seq` differs share one schema: asked for, it is refused, and else the
    // tables are appended and said to be.
    let both = tables(&["orders", "logs"]);
    let mut tables_read = [read("seq"), read("seq")];
    let refused = key_columns(&catalog, &both, &mut tables_read, true).unwrap_err();
    assert!(
        refused.contains("ranks the rows of shop/orders by column seq"),
        "{refused}"
    );
    let mut tables_read = [read("seq"), read("seq")];
    wanted_keys(&catalog, &both, &mut tables_read, true);
    assert!(
        tables_read
            .iter()
            .all(|read| !read.keyed() && read.unkept())
    );
}

#[test]
fn a_cursor_that_cannot_be_is_refused() {
    for (kind, names, cursor, said) in [
        (
            "mysql",
            &["orders"][..],
            "orders=note",
            "no integer, date or timestamp column note",
        ),
        (
            "mysql",
            &["orders"][..],
            "other=id",
            "names none of the selected tables",
        ),
        ("mysql", &["orders"][..], "orders", "expects NAME=COLUMN"),
        (
            "duckdb",
            &["orders"][..],
            "orders=updated_at",
            "integer column only",
        ),
        ("files", &["orders"][..], "orders=id", "reads none"),
        (
            "mysql",
            &["orders", "logs"][..],
            "orders=id",
            "--cursor shop/logs=COLUMN",
        ),
    ] {
        // The table without a cursor is asked as incremental.
        let mut chosen = tables(names);
        for item in chosen.iter_mut().skip(1) {
            item.mode = "incremental".to_owned();
        }
        let reads = Reads {
            kind,
            changes: false,
            declared: false,
            requests: &[],
            mode: None,
            deduped: false,
            cursor_ranks: false,
            keys_wanted: false,
            ask_columns: false,
        };
        let problems = plan_reads(
            &reads,
            &mut chosen,
            &mut vec![cursor.to_owned()],
            || Ok(catalog()),
            &mut silent(),
        )
        .expect_err(cursor);
        let text = problems[0].text();
        assert!(text.contains(said), "{kind} {cursor}: {text}");
    }
}

#[test]
fn the_column_of_each_table_is_asked_and_kept_for_the_command() {
    let mut answers = Answers(vec!["", "at"], Vec::new());
    let plan = planned("mysql", &["orders", "logs"], &[], false, &mut answers);
    let streams = plan.result.unwrap();
    assert_eq!(streams[0]["cursor_field"], "updated_at");
    assert_eq!(streams[1]["cursor_field"], "at");
    assert_eq!(
        plan.cursors,
        ["shop/orders=updated_at:datetime", "shop/logs=at:datetime"]
    );
    assert!(
        answers.1[0].contains("one of id, paid_on, updated_at [updated_at]"),
        "{}",
        answers.1[0]
    );
}

#[cfg(all(feature = "mysql", feature = "localfs"))]
mod written {
    use super::super::super::{CreateArgs, create, summary};
    use super::*;
    use clap::Parser;

    #[derive(Parser)]
    struct Wrapper {
        #[command(flatten)]
        args: CreateArgs,
    }

    /// A terminal that answers the question about changes, and nothing else.
    struct Changes(usize);

    impl Prompter for Changes {
        fn ask(&mut self, question: &str) -> Option<String> {
            self.0 += 1;
            assert!(question.contains("only new or updated rows"), "{question}");
            Some("changes".to_owned())
        }
        fn tell(&mut self, _: &str) {}
    }

    /// `create pipeline shop` over a `mysql` source in a new folder, with `extra` flags.
    fn shop(extra: &[&str], prompter: &mut Changes, terminal: bool) -> (String, String) {
        crate::register_for_validation().expect("destinations register");
        let dir =
            std::env::temp_dir().join(format!("clyote-create-database-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).expect("a folder");
        let folder = dir.to_string_lossy().into_owned();
        let path = format!("path={folder}/data");
        let mut argv = vec![
            "create",
            "shop",
            "--source",
            "mysql",
            "--source-value",
            "host=db.example.test",
            "--source-value",
            "database=shop",
            "--source-value",
            "username=reader",
            "--source-secret",
            "password=env:SHOP_DB_PASSWORD",
            "--destination",
            "local",
            "--destination-value",
            &path,
            "--destination-value",
            "format=parquet",
            "--stream",
            "shop.orders",
            "--dir",
            &folder,
        ];
        argv.extend_from_slice(extra);
        let done = create(Wrapper::parse_from(argv).args, prompter, terminal)
            .map_err(|problems| problems[0].text())
            .expect("the Pipeline is written");
        let pipeline = std::fs::read_to_string(dir.join("pipelines/shop/pipeline.yaml"))
            .expect("the Pipeline");
        let _ = std::fs::remove_dir_all(&dir);
        (pipeline, summary(&done))
    }

    #[test]
    fn changes_are_written_incremental_and_append_and_said() {
        for (extra, terminal, questions) in [
            (
                &["--source-value", "replication_method=cdc", "--yes"][..],
                false,
                0,
            ),
            (&[][..], true, 1),
        ] {
            let mut prompter = Changes(0);
            let (pipeline, said) = shop(extra, &mut prompter, terminal);
            assert_eq!(prompter.0, questions);
            assert!(
                pipeline.contains(
                    "    - name: orders\n      namespace: shop\n      sync_mode: incremental\n"
                ),
                "{pipeline}"
            );
            assert!(pipeline.contains("replication_method: cdc\n"), "{pipeline}");
            assert!(pipeline.contains("write_mode: append\n"), "{pipeline}");
            assert!(
                said.contains("Write mode append: each change is a row"),
                "{said}"
            );
        }
    }

    #[test]
    fn a_table_whose_key_cannot_be_read_is_appended_and_says_why() {
        let (pipeline, said) = shop(
            &["--cursor", "shop.orders=updated_at:datetime", "--yes"],
            &mut Changes(0),
            false,
        );
        for line in [
            "sync_mode: incremental\n",
            "cursor_field: updated_at\n",
            "cursor_kind: datetime\n",
            "write_mode: append\n",
        ] {
            assert!(pipeline.contains(line), "{line}: {pipeline}");
        }
        // No key could be read: no password is set.
        assert!(
            said.contains("Write mode append: each run adds the new and updated rows"),
            "{said}"
        );
        assert!(
            said.contains("Warning: the source could not be read, so the primary keys of the tables are not known"),
            "{said}"
        );
    }

    #[test]
    fn whole_tables_replace_the_rows_of_the_last_run() {
        let (pipeline, _) = shop(&["--yes"], &mut Changes(0), false);
        assert!(pipeline.contains("sync_mode: full_refresh\n"), "{pipeline}");
        assert!(pipeline.contains("write_mode: overwrite\n"), "{pipeline}");
    }
}
