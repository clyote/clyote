use super::{left_note, table_lines};

#[test]
fn a_table_of_exported_rows_has_no_control_column_and_says_how_to_read_them_whole() {
    let rows = vec![serde_json::json!({"_clyote_raw_id": "x", "id": 7})];
    let lines = table_lines(&[("items".to_owned(), rows)], 80);
    assert_eq!(lines, ["+----+", "| id |", "+----+", "| 7  |", "+----+"]);
    assert_eq!(table_lines(&[], 80), ["No committed row to read."]);

    assert_eq!(
        left_note(10, 826, true).unwrap(),
        "Printed 10 of 826 rows. For the full records, use --jsonl; for all of them, add --max-records 826, or write the files with --out DIR."
    );
    assert_eq!(
        left_note(5, 5, true).unwrap(),
        "Printed 5 of 5 rows. For the full records, use --jsonl."
    );
    assert_eq!(left_note(5, 5, false), None);
    assert_eq!(
        left_note(1, 5, false).unwrap(),
        "Printed 1 of 5 rows. For all of them, add --max-records 5, or write the files with --out DIR."
    );
}
