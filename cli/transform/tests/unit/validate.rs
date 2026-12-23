use super::*;

fn spec(properties: Value) -> OutputSpec {
    OutputSpec {
        table: "characters".to_owned(),
        sql: "SELECT 1".to_owned(),
        primary_key: vec!["id".to_owned()],
        order_by: None,
        schema: json!({"type": "object", "properties": properties}),
    }
}

/// `validate` refuses the column types `run` refuses, and names each column and its type.
#[test]
fn a_column_no_table_holds_is_named_with_its_type() {
    let found = column_type_findings(&spec(json!({
        "id": {"type": "integer"},
        "episode": {"type": "array"},
        "origin": {"type": ["object", "null"]},
    })));

    let said: Vec<(&str, &str, &str)> = found
        .iter()
        .map(|finding| {
            (
                finding.diagnostic.code,
                finding.diagnostic.path.as_str(),
                finding.detail.as_deref().unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(said.len(), 2, "{said:?}");
    for (at, (column, kind)) in [("episode", "array"), ("origin", "object")]
        .into_iter()
        .enumerate()
    {
        let (code, path, detail) = said[at];
        assert_eq!(code, COLUMN_TYPE_UNSUPPORTED);
        assert!(
            path.ends_with(&format!("/schema/properties/{column}")),
            "{path}"
        );
        assert!(
            detail.contains(&format!("column `{column}` is declared as {kind}")),
            "{detail}"
        );
    }
    assert!(column_type_findings(&spec(json!({"id": {"type": "integer"}}))).is_empty());
}
