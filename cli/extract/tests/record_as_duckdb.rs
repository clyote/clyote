//! `destination.record_as` through the binary, into DuckDB: the table each value writes.
#![cfg(all(feature = "duckdb", feature = "http"))]

#[path = "support/record_as.rs"]
mod support;

use std::path::Path;

use support::{Api, Workspace, record_as_line, rendered};

/// One text column of the query's rows.
fn texts(database: &Path, sql: &str) -> Vec<Option<String>> {
    let database = clyote_duckdb::open(database).expect("open the database file");
    let mut statement = database.prepare(sql).expect("prepare the query");
    let mut rows = Vec::new();
    for row in statement
        .query_map([], |row| row.get::<_, Option<String>>(0))
        .expect("run the query")
    {
        rows.push(row.expect("a row"));
    }
    rows
}

fn column(database: &Path, expression: &str) -> Vec<Option<String>> {
    texts(
        database,
        &format!("SELECT CAST({expression} AS VARCHAR) FROM clyote_orders ORDER BY id"),
    )
}

fn columns(database: &Path) -> Vec<String> {
    texts(
        database,
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'clyote_orders' ORDER BY column_name",
    )
    .into_iter()
    .flatten()
    .collect()
}

fn text(value: &str) -> Option<String> {
    Some(value.to_owned())
}

#[test]
fn a_sample_shows_the_opened_columns_and_no_kept_text() {
    let workspace = Workspace::new("duckdb-sample");
    let api = Api::start(&workspace);
    workspace.pipeline(
        &api.source(),
        &format!(
            "    manifest: duckdb\n{}    config:\n      path: {}\n",
            record_as_line("flat"),
            workspace.0.join("sample.duckdb").display()
        ),
        "incremental",
        "    write_mode: append\n",
    );
    for command in [
        &["sample", "--show", "2"][..],
        &["sample", "--show", "2", "--json"],
    ] {
        let output = workspace.clyote(command);
        let said = rendered(&output);
        assert!(output.status.success(), "{said}");
        assert!(said.contains("customer_address_city"), "{said}");
        assert!(!said.contains("record_text_"), "{said}");
    }
}

#[test]
fn each_value_writes_its_table_and_the_same_payload() {
    let workspace = Workspace::new("duckdb");
    let api = Api::start(&workspace);
    let written = ["fields", "json", "flat"].map(|word| {
        let database = workspace.0.join(format!("{word}.duckdb"));
        workspace.pipeline(
            &api.source(),
            &format!(
                "    manifest: duckdb\n{}    config:\n      path: {}\n",
                record_as_line(word),
                database.display()
            ),
            "incremental",
            "    write_mode: append\n",
        );
        let output = workspace.run(word);
        assert!(output.status.success(), "{word}: {}", rendered(&output));
        database
    });
    let [fields, json, flat] = written;

    let held = columns(&fields);
    assert!(held.iter().any(|name| name == "customer"), "{held:?}");

    let held = columns(&json);
    assert!(
        !held
            .iter()
            .any(|name| name.starts_with("customer") || name == "items"),
        "{held:?}"
    );

    let held = columns(&flat);
    assert!(!held.iter().any(|name| name == "customer"), "{held:?}");
    assert_eq!(column(&flat, "customer_name"), [text("Ana"), None]);
    assert_eq!(
        column(&flat, "customer_address_city"),
        [text("Recife"), None]
    );

    let payloads = column(&fields, "_clyote_record_json");
    assert_eq!(payloads.len(), 2);
    assert_eq!(column(&json, "_clyote_record_json"), payloads);
    assert_eq!(column(&flat, "_clyote_record_json"), payloads);
}

/// A table of a database, whose `customer` is an object by the declared schema.
const DATABASE_MANIFEST: &str = "api_version: clyote/v1
kind: duckdb
streams:
  - name: orders
    primary_key: [id]
    json_schema:
      type: object
      properties:
        id: {type: integer}
        customer:
          type: [object, \"null\"]
          properties:
            name: {type: string}
";

#[test]
fn a_duckdb_source_refuses_flat() {
    let workspace = Workspace::new("duckdb-source");
    workspace.write("manifests/orders-db/manifest.yaml", DATABASE_MANIFEST);
    let validate = |word: &str| {
        workspace.pipeline(
            "    manifest: orders-db\n    config:\n      path: source.duckdb",
            &format!(
                "    manifest: duckdb\n{}    config:\n      path: written.duckdb\n",
                record_as_line(word)
            ),
            "full_refresh",
            "    write_mode: append\n",
        );
        workspace.clyote(&["validate"])
    };

    let fields = validate("fields");
    assert!(fields.status.success(), "{}", rendered(&fields));
    let flat = validate("flat");
    assert!(!flat.status.success(), "{}", rendered(&flat));
    let said = rendered(&flat);
    assert!(said.contains("CLY-RECORD-AS-UNSUPPORTED"), "{said}");
    assert!(
        said.contains("This source gives an object as text"),
        "{said}"
    );
}
