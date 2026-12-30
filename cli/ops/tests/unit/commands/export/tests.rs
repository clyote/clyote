use super::{StreamRows, left_note, sample_note, table_lines, what_was_left};
use clyote_runtime::samples::Record;

/// A stream of `total` committed rows of which `ids` were printed.
fn stream(label: &str, ids: &[u64], total: u64) -> StreamRows {
    StreamRows {
        label: label.to_owned(),
        records: ids
            .iter()
            .map(|id| serde_json::json!({"_clyote_raw_id": "x", "id": id}))
            .collect(),
        printed: ids.len() as u64,
        total: Some(total),
    }
}

#[test]
fn a_table_of_exported_rows_has_no_control_column_and_says_how_to_read_them_whole() {
    let lines = table_lines(&[stream("items", &[7], 1)], 80);
    assert_eq!(lines, ["+----+", "| id |", "+----+", "| 7  |", "+----+"]);
    assert_eq!(table_lines(&[], 80), ["No committed row to read."]);
    assert_eq!(
        table_lines(&[stream("items", &[], 0)], 80),
        ["No committed row to read."]
    );

    assert_eq!(
        left_note(10, Some(826), 826, true).unwrap(),
        "Printed 10 of 826 rows. For the full records, use --jsonl; for all of them, add --limit 826, or write the files with --out DIR."
    );
    assert_eq!(
        left_note(5, Some(5), 5, true).unwrap(),
        "Printed 5 of 5 rows. For the full records, use --jsonl."
    );
    assert_eq!(left_note(5, Some(5), 5, false), None);
    assert_eq!(
        left_note(1, Some(5), 5, false).unwrap(),
        "Printed 1 of 5 rows. For all of them, add --limit 5, or write the files with --out DIR."
    );
}

#[test]
fn a_table_of_several_streams_shows_each_one_and_how_many_of_its_rows() {
    let streams = [
        stream("orders", &[1], 30),
        stream("users", &[2], 1),
        stream("empty", &[], 0),
    ];
    let table = ["+----+", "| id |", "+----+"];
    let expected: Vec<&str> = [
        &["Stream orders:"][..],
        &table,
        &["| 1  |", "+----+", "1 of 30 rows.", "Stream users:"],
        &table,
        &[
            "| 2  |",
            "+----+",
            "1 of 1 rows.",
            "Stream empty:",
            "No committed row.",
        ],
    ]
    .concat();
    assert_eq!(table_lines(&streams, 80), expected);
    // The limit of a table is of each stream: the largest one says what prints them all.
    let note = what_was_left(&streams, true).unwrap();
    assert_eq!(
        note["message"],
        "Printed 2 of 31 rows. For the full records, use --jsonl; for all of them, add --limit 30, or write the files with --out DIR."
    );
    assert!(note.get("not_reached").is_none(), "{note}");
}

#[test]
fn json_lines_name_the_streams_their_limit_did_not_reach() {
    let mut streams = [
        stream("orders", &[1, 2], 30),
        stream("users\u{1b}[2J", &[], 4),
        stream("empty", &[], 0),
    ];
    let note = what_was_left(&streams, false).unwrap();
    assert_eq!(
        note,
        serde_json::json!({
            "severity": "WARNING",
            "printed": 2,
            "total": 34,
            "not_reached": ["users [2J"],
            "message": "Printed 2 of 34 rows. For all of them, add --limit 34, or write the files with --out DIR. Not reached: users [2J.",
        })
    );
    streams[1].printed = 4;
    streams[0].printed = 30;
    assert_eq!(what_was_left(&streams, false), None);
}

#[test]
fn a_program_always_gets_the_line_of_a_sample() {
    let sample = Record {
        pages: 1,
        ..Record::default()
    };
    let whole = sample_note(&[stream("items", &[7], 1)], false, &sample);
    assert_eq!(whole["severity"], "INFO");
    assert_eq!(whole["message"], sample.line());
    assert_eq!(whole["sample"], sample.to_json());

    let cut = sample_note(&[stream("items", &[7], 5)], false, &sample);
    assert_eq!(cut["severity"], "WARNING");
    assert_eq!(cut["sample"], sample.to_json());
}

#[test]
fn rows_that_were_not_counted_are_said_to_be_more_and_have_no_total() {
    let mut streams = [stream("orders", &[1, 2], 0), stream("users", &[], 0)];
    for stream in &mut streams {
        stream.total = None;
    }
    assert_eq!(
        what_was_left(&streams, false).unwrap(),
        serde_json::json!({
            "severity": "WARNING",
            "printed": 2,
            "total": null,
            "not_reached": ["users"],
            "message": "Printed 2 rows, and there are more. For all of them, write the files with --out DIR, or give a larger --limit. Not reached: users.",
        })
    );
    // One stream that was read to its end does not give the others a total.
    streams[1].total = Some(0);
    let note = what_was_left(&streams, false).unwrap();
    assert!(note["total"].is_null(), "{note}");
    assert!(note.get("not_reached").is_none(), "{note}");
    assert_eq!(
        table_lines(&streams, 80).last().map(String::as_str),
        Some("No committed row.")
    );
    assert!(table_lines(&streams, 80).contains(&"2 rows, and there are more.".to_owned()));
}
