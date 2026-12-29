use super::*;

fn declaring() -> Flags {
    Flags {
        declare: true,
        ..Flags::default()
    }
}

/// `schema` is optional, and with it written the first edit of the SQL's columns is refused.
#[test]
fn a_table_of_the_sources_own_streams_is_written_without_a_schema() {
    let stream = StreamInfo {
        name: "orders".to_owned(),
        schema: Some(json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "lines": {"type": "array"}},
        })),
        primary_key: vec![vec!["id".to_owned()]],
    };
    let built = build("shop", &[stream], &["orders".to_owned()], &Flags::default())
        .unwrap_or_else(|problem| panic!("{}", problem.message));
    assert_eq!(
        built.fields[1].1["shop_transform"],
        json!({"sql": "sql/shop_transform.sql", "primary_key": ["id"]})
    );
    assert!(!built.files[0].1.contains("the schema declares"));
}

/// The stage `create stage` writes must run: a table column holds one scalar type, so a column the
/// raw relation keeps as JSON text is declared as that text.
#[test]
fn an_array_or_object_column_is_declared_as_the_text_it_arrives_as() {
    let stream = StreamInfo {
        name: "characters".to_owned(),
        schema: Some(json!({
            "type": "object",
            "required": ["id", "episode"],
            "properties": {
                "id": {"type": "integer"},
                "name": {"type": "string"},
                "episode": {"type": "array", "items": {"type": "string"}},
                "origin": {"type": ["object", "null"]},
                "either": {"type": ["string", "integer"]},
            },
        })),
        primary_key: vec![vec!["id".to_owned()]],
    };

    let built = build("shows", &[stream], &["characters".to_owned()], &declaring())
        .unwrap_or_else(|problem| panic!("{}", problem.message));

    let outputs = &built.fields[1].1;
    let schema = &outputs["shows_transform"]["schema"];
    assert_eq!(
        schema["properties"],
        json!({
            "id": {"type": "integer"},
            "name": {"type": "string"},
            "episode": {"type": "string"},
            "origin": {"type": ["string", "null"]},
            "either": {"type": "string"},
        })
    );
    #[cfg(any(feature = "gcs", feature = "localfs"))]
    {
        let columns = clyote_formats::declared_table_schema(schema, false).expect("table columns");
        assert_eq!(columns.fields().len(), 5);
    }
    let sql = &built.files[0].1;
    assert!(sql.contains("\"episode\""), "{sql}");
    let note = sql
        .lines()
        .find(|line| line.contains("JSON text"))
        .expect("a comment that says so");
    assert!(
        note.starts_with("-- ")
            && ["`either`", "`episode`", "`origin`"]
                .iter()
                .all(|name| note.contains(name))
            && !note.contains("`name`"),
        "{note}"
    );
}

/// Names come from the source's own keys, so none of them may end a comment or a quoted name.
#[test]
fn a_name_with_a_line_break_or_a_quote_stays_a_name() {
    let name = "a\r\nDROP TABLE \"t\"".to_owned();
    let odd = Input {
        stream: "odd\nname".to_owned(),
        stage: None,
        pipeline: None,
        relation: "odd\nname".to_owned(),
    };
    let sql = starter_sql(
        &odd,
        std::slice::from_ref(&name),
        std::slice::from_ref(&name),
        true,
    );
    let comments: Vec<&str> = sql.lines().take_while(|line| *line != "SELECT").collect();
    assert_eq!(comments.len(), 3, "{sql}");
    assert!(comments.iter().all(|line| line.starts_with("-- ")), "{sql}");
    assert!(comments[2].contains("`a  DROP TABLE \"t\"`"), "{sql}");
    assert!(
        sql.ends_with("SELECT\n  \"a\r\nDROP TABLE \"\"t\"\"\"\nFROM \"odd\nname\"\n"),
        "{sql}"
    );
}

/// A stream without a key is refused with a line that names a column to give, and the schema of a
/// table says nothing about the dialect of a document or about other columns.
#[test]
fn the_key_refusal_names_the_id_and_the_table_schema_is_only_about_the_table() {
    let stream = |required: Value| StreamInfo {
        name: "character".to_owned(),
        schema: Some(json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "additionalProperties": true,
            "required": required,
            "properties": {"created": {"type": "string"}, "id": {"type": "integer"}},
        })),
        primary_key: Vec::new(),
    };
    let selected = ["character".to_owned()];

    let Err(problem) = build("chars", &[stream(json!([]))], &selected, &Flags::default()) else {
        panic!("a stream with no key is refused");
    };
    assert!(
        problem
            .message
            .ends_with("--transform-key chars_transform=id"),
        "{}",
        problem.message
    );

    let built = build("chars", &[stream(json!(["id"]))], &selected, &declaring())
        .unwrap_or_else(|problem| panic!("{}", problem.message));
    let schema = &built.fields[1].1["chars_transform"]["schema"];
    assert!(schema.get("$schema").is_none(), "{schema}");
    assert!(schema.get("additionalProperties").is_none(), "{schema}");
}

/// The table a stage of this file writes is read by its stage and its name, however the person
/// spells it, and never written as `<stage>--<table>`.
#[test]
fn the_table_of_a_stage_is_written_as_stage_and_table() {
    let stream = StreamInfo {
        name: "pokemon".to_owned(),
        schema: Some(json!({"type": "object", "properties": {"name": {"type": "string"}}})),
        primary_key: vec![vec!["name".to_owned()]],
    };
    let flags = |input: &str| Flags {
        inputs: vec!["pokemon".to_owned(), input.to_owned()],
        stage_tables: vec![StageTable {
            stage: "first".to_owned(),
            table: "clean".to_owned(),
            schema: None,
            primary_key: Vec::new(),
        }],
        ..Flags::default()
    };
    let selected = ["pokemon".to_owned()];

    for given in ["first:clean=cleaned", "first--clean:clean=cleaned"] {
        let built = build(
            "raw",
            std::slice::from_ref(&stream),
            &selected,
            &flags(given),
        )
        .unwrap_or_else(|problem| panic!("{}", problem.message));
        assert_eq!(
            built.fields[0].1,
            json!([{"stream": "pokemon"}, {"stage": "first", "table": "clean", "as": "cleaned"}]),
            "{given}"
        );
    }
    for wrong in ["first:other", "clean"] {
        let Err(problem) = build(
            "raw",
            std::slice::from_ref(&stream),
            &selected,
            &flags(wrong),
        ) else {
            panic!("{wrong} is refused");
        };
        assert_eq!(problem.code, "CLY-STAGE-INPUT-INVALID", "{wrong}");
    }
}

/// A stage that reads only the tables of stages starts from the first, with its declared columns
/// and key, and names its output apart from the tables the file already writes.
#[test]
fn a_stage_of_stage_tables_alone_starts_from_the_first() {
    let flags = Flags {
        inputs: vec!["first:clean".to_owned()],
        stage_tables: ["clean", "raw_transform"]
            .map(|table| StageTable {
                stage: "first".to_owned(),
                table: table.to_owned(),
                schema: Some(json!({"type": "object", "properties": {"name": {"type": "string"}}})),
                primary_key: vec!["name".to_owned()],
            })
            .into(),
        ..Flags::default()
    };

    let built =
        build("raw", &[], &[], &flags).unwrap_or_else(|problem| panic!("{}", problem.message));

    assert_eq!(
        built.fields[0].1,
        json!([{"stage": "first", "table": "clean"}])
    );
    let output = &built.fields[1].1["raw_transform_2"];
    assert_eq!(output["sql"], "sql/raw_transform_2.sql");
    assert_eq!(output["primary_key"], json!(["name"]));
    let sql = &built.files[0].1;
    assert!(
        sql.contains("table `clean` of stage `first`") && sql.ends_with("FROM clean\n"),
        "{sql}"
    );
}

/// The default table has the name of its stage, with the stream after it when the stage writes
/// several, and stays a name a table may have.
#[test]
fn the_default_table_has_the_name_of_its_stage() {
    let named = |id, several| default_table(id, "orders", several);
    assert_eq!(
        named("orders-clean", false).as_deref(),
        Some("orders_clean")
    );
    assert_eq!(named("pokemon_up", false).as_deref(), Some("pokemon_up"));
    assert_eq!(named("daily", true).as_deref(), Some("daily_orders"));
    assert_eq!(named("2026-report", false), None);
    assert_eq!(named(&"a".repeat(MAX_TABLE_NAME + 1), false), None);
}

fn keyed_orders() -> StreamInfo {
    StreamInfo {
        name: "orders".to_owned(),
        schema: Some(json!({
            "type": "object",
            "properties": {"id": {"type": "integer"}, "country": {"type": "string"}},
        })),
        primary_key: vec![vec!["id".to_owned()]],
    }
}

/// The SQL given for a table is written as given, whatever `=`, quotes and new lines it holds, and
/// the table takes no schema even where a starter would declare one.
#[test]
fn the_sql_given_is_the_file_of_a_table_that_needs_no_other_option() {
    let sql = "SELECT country, count(*) AS n\nFROM orders\nWHERE \"country\" <> 'a=b'\nGROUP BY 1";
    let flags = Flags {
        sql: vec![format!("countries={sql}")],
        keys: vec!["countries=country".to_owned()],
        ..declaring()
    };
    let built = build("shop", &[keyed_orders()], &["orders".to_owned()], &flags)
        .unwrap_or_else(|problem| panic!("{}", problem.message));
    assert_eq!(
        built.fields[1].1,
        json!({"countries": {"sql": "sql/countries.sql", "primary_key": ["country"]}})
    );
    assert_eq!(built.files.len(), 1);
    assert_eq!(built.files[0].1, format!("{sql}\n"));
}

#[test]
fn a_table_made_of_several_inputs_takes_its_key_by_name() {
    let mut users = keyed_orders();
    users.name = "users".to_owned();
    let flags = Flags {
        sql: vec!["joined=SELECT * FROM orders JOIN users USING (id)".to_owned()],
        ..Flags::default()
    };
    let selected = ["orders".to_owned(), "users".to_owned()];
    let refused = build("shop", &[keyed_orders(), users], &selected, &flags)
        .err()
        .expect("no key to take");
    assert!(
        refused.message.contains("--transform-key joined=COLUMN"),
        "{}",
        refused.message
    );
}

#[test]
fn a_table_and_its_input_in_the_wrong_order_are_said_in_the_right_one() {
    let flags = Flags {
        tables: vec!["orders=countries".to_owned()],
        ..Flags::default()
    };
    let refused = build("shop", &[keyed_orders()], &["orders".to_owned()], &flags)
        .err()
        .expect("the order is wrong");
    assert!(
        refused
            .message
            .ends_with("write --transform-table countries=orders"),
        "{}",
        refused.message
    );
}
