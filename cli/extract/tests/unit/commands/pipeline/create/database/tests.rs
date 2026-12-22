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
            assert!(question.contains("only what changed"), "{question}");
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
    fn whole_tables_replace_the_rows_of_the_last_run() {
        let (pipeline, _) = shop(&["--yes"], &mut Changes(0), false);
        assert!(pipeline.contains("sync_mode: full_refresh\n"), "{pipeline}");
        assert!(pipeline.contains("write_mode: overwrite\n"), "{pipeline}");
    }
}
