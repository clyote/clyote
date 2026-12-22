use super::*;

/// The stage `create stage` writes must run: a table column holds one scalar type, so a column the
/// raw relation keeps as JSON text is declared as that text.
#[test]
fn an_array_or_object_column_is_declared_as_the_text_it_arrives_as() {
    let stream = StreamInfo {
        name: "characters".to_owned(),
        schema: Some(json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "additionalProperties": true,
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

    let built = build(
        "shows",
        &[stream],
        &["characters".to_owned()],
        &Flags::default(),
    )
    .unwrap_or_else(|problem| panic!("{}", problem.message));

    let outputs = &built.fields[1].1;
    let schema = &outputs["characters"]["schema"];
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
    assert!(schema.get("$schema").is_none(), "{schema}");
    assert!(schema.get("additionalProperties").is_none(), "{schema}");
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
    let sql = starter_sql(
        "odd\nname",
        std::slice::from_ref(&name),
        std::slice::from_ref(&name),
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

/// A stream without a key is refused with the column that looks like one.
#[test]
fn the_key_proposed_is_the_column_that_looks_like_one() {
    let names = |columns: &[&str]| -> Vec<String> {
        columns.iter().map(|name| (*name).to_owned()).collect()
    };

    assert_eq!(suggested_key(&names(&["created", "id", "uuid"])), "id");
    assert_eq!(suggested_key(&names(&["created", "userid"])), "userid");
    assert_eq!(suggested_key(&names(&["created", "name"])), "COLUMN");
}
