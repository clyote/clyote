use super::*;
use serde_json::json;

const FILE: &str = "# the tickets\napi_version: clyote/v1\nkind: pipeline\nid: tickets-raw\n\nstreams:\n  - name: tickets   # the one\n    sync_mode: full_refresh\n";

fn stage() -> Vec<(String, Value)> {
    vec![
        ("inputs".to_owned(), json!([{"stream": "tickets"}])),
        (
            "outputs".to_owned(),
            json!({"tickets": {"sql": "sql/tickets.sql"}}),
        ),
    ]
}

/// The insertion of that stage, without comments.
fn insert(text: &str, tool: &str, id: &str) -> Result<String, Refused> {
    insert_stage(text, tool, id, &stage(), &[])
}

/// Every line of `before` is still in `after`, in order: only lines were inserted.
fn only_inserted(before: &str, after: &str) -> Vec<String> {
    let mut kept = before.lines().peekable();
    let mut inserted = Vec::new();
    for line in after.lines() {
        if kept.peek() == Some(&line) {
            kept.next();
        } else {
            inserted.push(line.to_owned());
        }
    }
    assert!(
        kept.next().is_none(),
        "a line of the file was changed or removed"
    );
    inserted
}

#[test]
fn a_stage_is_appended_when_the_tool_key_is_absent_and_every_other_byte_stays() {
    let after = insert(FILE, "transform", "tickets-raw-transform").unwrap();
    assert!(after.starts_with(FILE));
    assert_eq!(
        only_inserted(FILE, &after),
        [
            "",
            "transform:",
            "  tickets-raw-transform:",
            "    inputs:",
            "      - stream: tickets",
            "    outputs:",
            "      tickets:",
            "        sql: sql/tickets.sql",
        ]
    );
}

#[test]
fn a_file_without_a_final_newline_gets_one_before_the_stage() {
    let text = FILE.trim_end();
    let after = insert(text, "enrich", "a").unwrap();
    assert!(after.starts_with(text));
    assert!(after[text.len()..].starts_with("\n\nenrich:\n"));
}

#[test]
fn a_new_block_has_one_blank_line_before_it_in_both_forms_of_a_file() {
    for text in [
        "id: x\nstreams: []\n",
        "id: x\nstreams: []\n\n",
        "id: x\n\nextract:\n  streams:\n    - name: tickets\n",
    ] {
        let after = insert(text, "transform", "s").unwrap();
        let expected = format!("{}\n\ntransform:\n  s:\n", text.trim_end());
        assert!(after.starts_with(&expected), "{after}");
    }
}

const WITH_BLOCK: &str = "id: x\ntransform:   # stages\n  first:\n    inputs: [{\"stream\":\"a\"}]\n\n    # keep\n    outputs: {}\n  # trailing comment\n\nstreams: []\nlimits: {}\n";

#[test]
fn a_stage_goes_after_the_last_line_of_the_block_of_its_tool() {
    let after = insert(WITH_BLOCK, "transform", "second").unwrap();
    let inserted = only_inserted(WITH_BLOCK, &after);
    assert_eq!(inserted[0], "  second:");
    assert_eq!(inserted.len(), 6);
    // After the last line of the block (`outputs: {}`), before its trailing comment and the next key.
    let lines: Vec<&str> = after.lines().collect();
    let at = lines.iter().position(|line| *line == "  second:").unwrap();
    assert_eq!(lines[at - 1], "    outputs: {}");
    assert_eq!(lines[at + 6], "  # trailing comment");
}

#[test]
fn the_indent_of_the_block_is_the_one_the_file_uses() {
    let text = "transform:\n    first:\n        inputs: []\nid: x\n";
    let after = insert(text, "transform", "second").unwrap();
    assert!(
        after.contains("\n    second:\n        inputs:\n            - stream: tickets\n        outputs:\n            tickets:\n                sql:"),
        "{after}"
    );
}

#[test]
fn a_tool_key_in_flow_style_is_refused() {
    for text in [
        "id: x\ntransform: {first: {}}\n",
        "id: x\nenrich: {}\n",
        "{\"id\": \"x\"}",
    ] {
        let tool = if text.contains("enrich") {
            "enrich"
        } else {
            "transform"
        };
        let refused = insert(text, tool, "second").unwrap_err();
        assert_eq!(refused.code, "CLY-PIPELINE-ADD-FLOW-STYLE", "{text}");
    }
}

#[test]
fn crlf_files_keep_their_line_endings() {
    let text = FILE.replace('\n', "\r\n");
    let after = insert(&text, "transform", "s").unwrap();
    assert!(after.starts_with(&text));
    assert!(!after[text.len()..].contains("\n\n") && after[text.len()..].lines().count() == 8);
    assert!(after[text.len()..].replace("\r\n", "").find('\n').is_none());
}

/// A stage is written the way a person writes one: a block, commented, with every key of a mapping
/// and every item of a list on its own line.
#[test]
fn a_stage_is_block_yaml_with_its_comments() {
    let fields = vec![(
        "outputs".to_owned(),
        json!({"tickets": {
            "schema": {
                "type": "object",
                "required": ["id", "state"],
                "properties": {"state": {"type": ["string", "null"]}, "id": {"type": "integer"}},
            },
            "primary_key": ["id"],
            "sql": "sql/tickets.sql",
        }}),
    )];
    let notes = vec![(
        "outputs/tickets/primary_key".to_owned(),
        "Keep those that identify a row.".to_owned(),
    )];
    let after = insert_stage("id: x\n", "transform", "s", &fields, &notes).unwrap();
    assert_eq!(
        after,
        "id: x\n\ntransform:\n  s:\n    outputs:\n      tickets:\n        sql: sql/tickets.sql\n        # Keep those that identify a row.\n        primary_key:\n          - id\n        schema:\n          type: object\n          properties:\n            id:\n              type: integer\n            state:\n              type:\n                - string\n                - \"null\"\n          required:\n            - id\n            - state\n"
    );
    let read: Value = serde_saphyr::from_str(&after).unwrap();
    assert_eq!(read["transform"]["s"]["outputs"], fields[0].1);
}

/// What a person wrote on one line stays as they wrote it: only the new stage is written a key to
/// a line.
#[test]
fn a_column_the_file_writes_on_one_line_stays_as_written() {
    let text = "id: x\ntransform:\n  first:\n    # the columns\n    outputs:\n      a:\n        schema:\n          properties:\n            id: {type: integer}   # the key\n";
    let fields = vec![(
        "outputs".to_owned(),
        json!({"tickets": {"schema": {"properties": {"id": {"type": "integer"}}}}}),
    )];
    let after = insert_stage(text, "transform", "second", &fields, &[]).unwrap();
    assert!(after.starts_with(text), "{after}");
    assert_eq!(
        &after[text.len()..],
        "  second:\n    outputs:\n      tickets:\n        schema:\n          properties:\n            id:\n              type: integer\n"
    );
}
