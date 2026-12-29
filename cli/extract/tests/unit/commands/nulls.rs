use super::*;
use clyote_core::execution::FieldNulls;

fn field(name: &str, ids: usize) -> FieldNulls {
    let raw_ids = (0..ids)
        .map(|number| format!("id-{number}"))
        .collect::<Vec<_>>();
    FieldNulls {
        field: name.to_owned(),
        reason: NullReason::TypeMismatch,
        count: 12,
        find_rows: (ids > 0).then(|| query_command("orders", "items", &raw_ids)),
        raw_ids,
    }
}

fn stream(fields: Vec<FieldNulls>) -> StreamNulls {
    StreamNulls {
        rows: 12,
        fields,
        ..StreamNulls::default()
    }
}

#[test]
fn the_summary_says_one_line_a_field_with_the_command_that_finds_its_rows() {
    let nulls = Nulls::from([("items".to_owned(), stream(vec![field("amount", 20)]))]);
    let mut cut = cut_for_summary(nulls).remove("items").unwrap();
    cut.fields[0].find_rows = Some(query_command("orders", "items", &cut.fields[0].raw_ids));
    assert_eq!(
        summary_lines(&cut, "clyote show run r1 --pipeline orders"),
        [
            "  amount: 12 value(s) written as null (not the declared type). Find the rows: clyote query pipeline orders \"SELECT * FROM items WHERE _clyote_raw_id IN ('id-0','id-1','id-2')\""
        ]
    );
}

#[test]
fn the_summary_stops_at_five_fields_and_says_how_many_more_there_are() {
    let fields = (0..8)
        .map(|number| field(&format!("f{number}"), 1))
        .collect();
    let mut nulls = stream(fields);
    nulls.other_fields = 4;
    let lines = summary_lines(&nulls, "clyote show run r1 --pipeline orders");
    assert_eq!(lines.len(), 6);
    assert_eq!(
        lines[5],
        "  and 7 more field(s): clyote show run r1 --pipeline orders"
    );
}

#[test]
fn the_commands_are_written_as_the_cli_takes_them() {
    assert_eq!(
        show_run_command("orders", "r1"),
        "clyote show run r1 --pipeline orders"
    );
    assert_eq!(
        query_command("orders", "items", &["a".to_owned(), "b".to_owned()]),
        "clyote query pipeline orders \"SELECT * FROM items WHERE _clyote_raw_id IN ('a','b')\""
    );
}

#[test]
fn rows_that_cannot_be_named_or_queried_are_said_so() {
    let mut unnamed = field("amount", 0);
    let mut elsewhere = field("day", 2);
    elsewhere.find_rows = None;
    elsewhere.reason = NullReason::InvalidDate;
    unnamed.count = 3;
    let mut nulls = stream(vec![unnamed, elsewhere]);
    nulls.deduplicated = true;
    let lines = summary_lines(&nulls, "unused");
    assert_eq!(
        lines,
        [
            "  amount: 3 value(s) written as null (not the declared type). The rows cannot be named here.",
            "  day: 12 value(s) written as null (not a date or time). Find them in the destination by _clyote_raw_id: id-0, id-1 (a later row with the same key may have replaced it)",
        ]
    );
}

#[test]
fn a_status_lists_every_field_and_the_nulls_of_the_source_apart() {
    let mut nulls = stream(vec![field("amount", 4)]);
    nulls.null_in_source.insert("note".to_owned(), 2);
    let mut status = json!({});
    mark_result(
        &mut status,
        &Nulls::from([("[null,\"items\"]".to_owned(), nulls)]),
    );
    let lines = status_lines(&status);
    assert_eq!(lines[0], "Values written as null in items: 12 record(s).");
    assert!(lines[1].contains("'id-3'"), "{}", lines[1]);
    assert_eq!(
        lines[2],
        "Null at the source in items, in a field that does not declare it: note, 2 value(s)."
    );
    assert_eq!(
        lines[3],
        "A later row or run may have replaced a row named above."
    );
    assert!(status_lines(&json!({})).is_empty());
}

#[test]
fn no_control_character_of_a_field_name_reaches_a_line() {
    let mut nulls = stream(vec![field("amo\u{1b}[31munt", 1)]);
    nulls.null_in_source.insert("no\rte".to_owned(), 1);
    let summary = summary_lines(&nulls, "clyote show run r1 --pipeline orders");
    let mut status = json!({});
    mark_result(
        &mut status,
        &Nulls::from([("[null,\"items\"]".to_owned(), nulls)]),
    );
    let lines = [summary, status_lines(&status)].concat();
    assert!(
        lines.iter().any(|line| line.contains("amo [31munt")),
        "{lines:?}"
    );
    assert!(lines.iter().any(|line| line.contains("no te")), "{lines:?}");
    assert!(
        lines.iter().all(|line| !line.chars().any(char::is_control)),
        "{lines:?}"
    );
}
