use super::*;
use serde_json::json;

#[test]
fn the_payload_alone_says_whether_a_row_changed_and_a_row_without_one_is_compared_by_its_columns() {
    let row = |name: &str, payload: Option<&str>| {
        let mut row = json!({"id": 1, "name": name});
        if let Some(payload) = payload {
            row[PAYLOAD_COLUMN] = json!(payload);
        }
        row
    };
    let digest = |row: &Value| content_digest(row, true).unwrap();
    // The same record under other columns.
    assert_eq!(
        digest(&row("a", Some("{\"x\":1}"))),
        digest(&row("b", Some("{\"x\":1}")))
    );
    assert_ne!(
        digest(&row("a", Some("{\"x\":1}"))),
        digest(&row("a", Some("{\"x\":2}")))
    );
    // The payload is compared as text: one instant written another way is a change.
    assert_ne!(
        digest(&row("a", Some("{\"at\":\"2026-09-03T00:00:00Z\"}"))),
        digest(&row("a", Some("{\"at\":\"2026-09-03T00:00:00+00:00\"}")))
    );
    // Neither row holds a payload: a changed column is a change.
    assert_ne!(digest(&row("a", None)), digest(&row("b", None)));
    assert_eq!(digest(&row("a", None)), digest(&row("a", None)));
    // Only one does: the row is written again.
    assert_ne!(
        digest(&row("a", None)),
        digest(&row("a", Some("{\"x\":1}")))
    );
}
