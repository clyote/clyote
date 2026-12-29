//! A manifest edited where its streams changed: comments, key order and layout stay.
use super::*;
use crate::commands::manifest::create::{CreateArgs, build};
use crate::commands::manifest::infer_schema::infer_stream_schema;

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
        "  # What was ordered.\n  - name: orders\n    path: orders # not /v2 yet\n    params:\n      status: open # only these\n    pagination:\n      type: page_number\n      page_size: 100\n    schema:\n      type: object\n      properties:",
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

/// `detect pagination`, then `detect schema`, on a manifest as `create manifest` writes it: what each
/// adds is in the same style, and `schema` stays last.
#[test]
fn a_created_manifest_is_completed_in_its_own_style() {
    let args = CreateArgs {
        id: Some("poke".to_owned()),
        base_url: Some("https://pokeapi.co/api/v2/".to_owned()),
        stream: vec!["pokemon=pokemon".to_owned()],
        records_path: vec!["pokemon=results".to_owned()],
        primary_key: vec!["pokemon=name".to_owned()],
        ..CreateArgs::default()
    };
    let created = build(&args).unwrap();
    let written = manifest_yaml(&created);
    assert_eq!(
        written,
        r#"api_version: clyote/v1
kind: manifest
id: poke
version: "0.1.0"
base_url: https://pokeapi.co/api/v2/
auth:
  type: none
check:
  stream_names:
    - pokemon
streams:
  - name: pokemon
    path: pokemon
    method: GET
    records_path:
      - results
    primary_key:
      - name
    schema:
      type: object
"#
    );

    let mut paged = created.clone();
    paged["streams"][0]["pagination"] = json!({"type": "next_url", "next_url_path": ["next"]});
    let detected = rewrite(Path::new("manifest.yaml"), &written, &created, &paged, true).unwrap();
    assert_eq!(
        detected,
        written.replace(
            "    schema:\n",
            "    pagination:\n      type: next_url\n      next_url_path:\n        - next\n    schema:\n"
        )
    );

    let mut typed = paged.clone();
    typed["streams"][0]["schema"] = infer_stream_schema(&[json!({
        "name": "bulbasaur",
        "url": "https://pokeapi.co/api/v2/pokemon/1/",
    })]);
    let inferred = rewrite(Path::new("manifest.yaml"), &detected, &paged, &typed, true).unwrap();
    assert_eq!(
        inferred,
        r##"api_version: clyote/v1
kind: manifest
id: poke
version: "0.1.0"
base_url: https://pokeapi.co/api/v2/
auth:
  type: none
check:
  stream_names:
    - pokemon
streams:
  - name: pokemon
    path: pokemon
    method: GET
    records_path:
      - results
    primary_key:
      - name
    pagination:
      type: next_url
      next_url_path:
        - next
    schema:
      $schema: "http://json-schema.org/draft-07/schema#"
      type: object
      additionalProperties: true
      properties:
        name:
          type: string
        url:
          type: string
"##
    );
    assert_eq!(parsed(&inferred), typed);
}
