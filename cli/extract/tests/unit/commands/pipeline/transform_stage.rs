use super::*;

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

    let built = build(
        "shows",
        &[stream],
        &["characters".to_owned()],
        &Flags::default(),
    )
    .unwrap_or_else(|problem| panic!("{}", problem.message));

    let outputs: Value = serde_json::from_str(&built.fields[1].1).expect("the outputs");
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
