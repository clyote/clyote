use serde_json::json;

use super::{aligned, boxed, column_lines, listing, of_records, schema_lines};

fn strings(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|cell| (*cell).to_owned()).collect()
}

#[test]
fn records_give_one_column_for_each_key_and_an_empty_cell_for_a_missing_one() {
    let first = json!({"id": 1, "name": "a\nb"});
    let second = json!({"id": 2, "tags": ["x"], "name": null});
    let (columns, rows) = of_records(&[&first, &second]);
    assert_eq!(columns, strings(&["id", "name", "tags"]));
    assert_eq!(
        rows,
        [strings(&["1", "a b", ""]), strings(&["2", "", "[\"x\"]"])]
    );
}

#[test]
fn a_table_for_people_leaves_out_the_columns_the_writer_adds() {
    let record = json!({
        "_clyote_extracted_at": "2026-12-01T00:00:00Z",
        "_clyote_enrich_model": "m",
        "_clyote_enrich_status": "ok",
        "_clyote_raw_id": "x",
        "id": 1,
    });
    let (columns, rows) = of_records(&[&record]);
    assert_eq!(columns, strings(&["_clyote_enrich_status", "id"]));
    assert_eq!(rows, [strings(&["ok", "1"])]);

    // A record with nothing else keeps what it has.
    let (columns, _) = of_records(&[&json!({"_clyote_raw_id": "x"})]);
    assert_eq!(columns, strings(&["_clyote_raw_id"]));
}

#[test]
fn a_key_or_a_value_of_a_source_sends_no_escape_sequence_to_the_terminal() {
    let record = json!({"na\u{1b}[31mme": "a\u{9b}2Jb"});
    let (columns, rows) = of_records(&[&record]);
    assert_eq!(columns, strings(&["na [31mme"]));
    assert_eq!(rows, [strings(&["a 2Jb"])]);

    let raw = vec![strings(&["na\u{1b}me"])];
    for lines in [boxed(&raw[0], &raw, 40), aligned(&raw)] {
        assert!(
            lines.iter().all(|line| !line.contains('\u{1b}')),
            "{lines:?}"
        );
    }
}

#[test]
fn a_table_fits_the_width_and_marks_what_it_cut() {
    let columns = strings(&["name", "url"]);
    let rows = vec![strings(&[
        "bulbasaur",
        "https://pokeapi.co/api/v2/pokemon/1/",
    ])];
    let lines = boxed(&columns, &rows, 30);
    assert!(
        lines.iter().all(|line| line.chars().count() <= 30),
        "{lines:#?}"
    );
    assert!(lines[3].contains("bulbasaur"), "{lines:#?}");
    assert!(lines[3].contains('…'), "{lines:#?}");

    let whole = boxed(&columns, &rows, 200);
    assert!(
        whole[3].contains("https://pokeapi.co/api/v2/pokemon/1/"),
        "{whole:#?}"
    );
}

#[test]
fn columns_that_cannot_fit_are_left_out_and_counted() {
    let columns: Vec<String> = (0..12).map(|at| format!("column{at}")).collect();
    let rows = vec![columns.clone()];
    let lines = boxed(&columns, &rows, 40);
    assert!(
        lines.iter().all(|line| line.chars().count() <= 40),
        "{lines:#?}"
    );
    assert!(lines[1].contains("+10 more"), "{lines:#?}");
}

#[test]
fn a_listing_is_aligned_at_a_terminal_and_tab_separated_elsewhere() {
    let rows = vec![strings(&["a", "x"]), strings(&["longer_id", "y"])];
    assert_eq!(
        listing(&["ID", "SOURCE"], rows.clone(), true),
        ["ID         SOURCE", "a          x", "longer_id  y"]
    );
    assert_eq!(
        listing(&["ID", "SOURCE"], rows, false),
        ["ID\tSOURCE", "a\tx", "longer_id\ty"]
    );
    assert_eq!(aligned(&[]), Vec::<String>::new());
}

#[test]
fn a_table_schema_is_one_line_for_each_column() {
    let schema = serde_json::json!({
        "type": "object",
        "required": ["id"],
        "properties": {
            "id": {"type": "integer"},
            "at": {"type": "string", "format": "date-time"},
            "note": {"type": ["string", "null"]},
        },
    });

    assert_eq!(
        schema_lines(&schema, true)[..2],
        ["Columns:", "  at    string (date-time)  may be null"]
    );
    assert_eq!(schema_lines(&schema, false)[..2], ["Schema:", "  {"]);
    assert_eq!(
        column_lines(&schema),
        [
            "at    string (date-time)  may be null",
            "id    integer",
            "note  string              may be null",
        ]
    );
}

#[test]
fn a_row_stored_whole_shows_the_keys_it_has() {
    let stored = json!({
        "_clyote_raw_id": "a",
        "_clyote_record_json": "{\"id\":1,\"name\":\"ada\"}",
    });
    let (columns, rows) = of_records(&[&stored]);
    assert_eq!(columns, strings(&["id", "name"]));
    assert_eq!(rows, [strings(&["1", "ada"])]);
    // A record with a column of its own is as it is, and the writer's columns are left out.
    let own = json!({"id": 2, "_clyote_record_json": "{\"other\":1}"});
    let (columns, _) = of_records(&[&own]);
    assert_eq!(columns, strings(&["id"]));
}
