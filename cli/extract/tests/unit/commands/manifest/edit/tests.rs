//! A manifest edited where its streams changed: comments, key order and layout stay.
use super::*;

fn parsed(text: &str) -> Value {
    clyote_core::parse_config_yaml(text.as_bytes()).unwrap()
}

const WRITTEN: &str = "\
# The shop's API.
api_version: clyote/v1
kind: manifest
id: shop
base_url: https://api.example.test/ # production

streams:
  # What was ordered.
  - name: orders
    path: orders # not /v2 yet
    params:
      limit: \"100\"
      status: open # only these
    schema:
      type: object
  - path: refunds
    name: refunds
    schema: {type: object}
# The end.
";

#[test]
fn comments_and_key_order_stay_where_blocks_are_added() {
    let before = parsed(WRITTEN);
    let mut after = before.clone();
    after["streams"][0]["pagination"] = json!({"type": "page_number", "page_size": 100});
    after["streams"][0]["params"] = json!({"status": "open"});
    after["streams"][0]["schema"]["properties"] = json!({"id": {"type": "integer"}});
    after["streams"][1]["schema"] =
        json!({"type": "object", "properties": {"id": {"type": "string"}}});

    let edited = rewrite(Path::new("manifest.yaml"), WRITTEN, &before, &after, true).unwrap();

    assert_eq!(parsed(&edited), after);
    let kept = [
        "# The shop's API.",
        "base_url: https://api.example.test/ # production",
        "  # What was ordered.\n  - name: orders\n    path: orders # not /v2 yet\n    params:\n      status: open # only these\n    schema:\n      type: object\n      properties:",
        "  - path: refunds\n    name: refunds\n    schema:",
        "# The end.",
    ];
    for text in kept {
        assert!(edited.contains(text), "{text:?} is not in:\n{edited}");
    }
    assert!(edited.find("    pagination:").unwrap() < edited.find("  - path: refunds").unwrap());
    assert!(edited.ends_with("# The end.\n"), "{edited}");
}

#[test]
fn items_at_the_column_of_their_key_are_edited() {
    let text = "id: shop\nstreams:\n- name: orders\n  path: orders # one\n  records_path:\n  - data\n- name: refunds\n  path: refunds\n";
    let before = parsed(text);
    let mut after = before.clone();
    after["streams"][0]["pagination"] = json!({"type": "link_header"});
    let edited = rewrite(Path::new("manifest.yaml"), text, &before, &after, true).unwrap();
    assert_eq!(parsed(&edited), after);
    assert!(
        edited.contains("path: orders # one\n  records_path:\n  - data\n  pagination:\n"),
        "{edited}"
    );
}

const FLOW: &str = "id: shop # ours\nstreams: [{name: orders, path: orders}]\n";

#[test]
fn flow_style_with_comments_is_not_rewritten_over_the_file() {
    let before = parsed(FLOW);
    let mut after = before.clone();
    after["streams"][0]["pagination"] = json!({"type": "link_header"});
    let refused = rewrite(Path::new("manifest.yaml"), FLOW, &before, &after, true).unwrap_err();
    assert!(refused.contains("CLY-MANIFEST-EDIT-REFUSED"), "{refused}");
    assert!(refused.contains("--out FILE"), "{refused}");
    // A copy elsewhere loses nothing of the file, so it is written whole.
    let copy = rewrite(Path::new("manifest.yaml"), FLOW, &before, &after, false).unwrap();
    assert_eq!(parsed(&copy), after);
    // Without a comment there is nothing to lose.
    let plain = FLOW.replace(" # ours", "");
    let written = rewrite(Path::new("manifest.yaml"), &plain, &before, &after, true).unwrap();
    assert_eq!(parsed(&written), after);
}

#[test]
fn a_comment_on_what_would_be_replaced_refuses() {
    let text = "id: shop\nstreams:\n  - name: orders\n    path: orders\n    params: {limit: \"10\"} # small pages\n";
    let before = parsed(text);
    let mut after = before.clone();
    after["streams"][0]
        .as_object_mut()
        .unwrap()
        .remove("params");
    let refused = rewrite(Path::new("manifest.yaml"), text, &before, &after, true).unwrap_err();
    assert!(refused.contains("CLY-MANIFEST-EDIT-REFUSED"), "{refused}");
}

#[test]
fn a_hash_inside_a_value_is_not_a_comment() {
    for line in [
        "path: \"items#all\"",
        "name: 'a # b'",
        "- \"a \\\" # b\"",
        "url: https://example.test/#top",
    ] {
        assert!(!line_has_comment(line), "{line}");
    }
    for line in ["# all of it", "path: items # one", "note: don't # really"] {
        assert!(line_has_comment(line), "{line}");
    }
}

#[test]
fn an_unchanged_manifest_keeps_its_text() {
    let before = parsed(FLOW);
    assert_eq!(
        rewrite(Path::new("manifest.yaml"), FLOW, &before, &before, true).unwrap(),
        FLOW
    );
}
