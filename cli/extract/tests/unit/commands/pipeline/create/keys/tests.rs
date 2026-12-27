use super::*;
use serde_json::json;

fn stream(key: &[&[&str]], cursor: Option<&str>, properties: Value) -> DiscoveredStream {
    DiscoveredStream {
        name: "quakes".to_owned(),
        namespace: None,
        json_schema: Some(json!({"type": "object", "properties": properties})),
        schema_is_dynamic: false,
        supported_sync_modes: Vec::new(),
        source_mode: None,
        primary_key: key
            .iter()
            .map(|path| path.iter().map(|part| (*part).to_owned()).collect())
            .collect(),
        cursor_field: cursor.map(str::to_owned),
    }
}

#[test]
fn a_key_is_one_typed_top_level_column_that_compares_exactly() {
    let columns = json!({
        "id": {"type": "string"},
        "number": {"type": ["integer", "null"]},
        "weight": {"type": "number"},
        "either": {"type": ["string", "integer"]},
        "time": {"type": "string", "format": "date-time"},
        "note": {"type": "string"}
    });
    let of = |key: &[&[&str]], cursor| of_manifest(&stream(key, cursor, columns.clone()));
    assert_eq!(of(&[], Some("time")), Key::Absent);
    assert_eq!(of(&[&["id"]], Some("time")), Key::Usable);
    assert_eq!(of(&[&["id"], &["number"]], None), Key::Usable);
    for (key, cursor) in [
        (&[&["weight"][..]][..], Some("time")),
        (&[&["either"]], Some("time")),
        (&[&["missing"]], Some("time")),
        (&[&["id", "part"]], Some("time")),
        // The cursor ranks the rows of one key, so it is a typed column.
        (&[&["id"]], Some("note")),
    ] {
        assert_eq!(of(key, cursor), Key::Unusable, "{key:?} {cursor:?}");
    }
}

#[test]
fn the_warnings_name_the_streams_and_what_to_do() {
    let named = |names: &[&str]| {
        names
            .iter()
            .map(|name| (*name).to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        held_back(&named(&["issues"]), &named(&["commits", "users"])),
        "Warning: issues has a primary key and is appended all the same, because this destination takes one write mode for all streams and commits and users cannot take append_deduped: a record read again adds a row. For one row for each key, create a second Pipeline that names only issues with --stream."
    );
    assert_eq!(
        refused(&named(&["a", "b", "c"])),
        "Warning: a, b and c have a primary key and are appended all the same, because append_deduped cannot keep that key or rank that cursor: a record read again adds a row."
    );
}
