use super::*;

#[test]
fn strict_json_keeps_decimal_and_large_numbers_as_numbers() {
    let text = r#"{"price":2.5,"rate":1.10,"exp":1e3,"neg":-0.25,"big":9007199254740993,"huge":18446744073709551617,"nested":[{"v":0.1}],"name":"x"}"#;
    let strict = parse_strict_json(text.as_bytes()).unwrap();
    let reference: Value = serde_json::from_str(text).unwrap();
    assert_eq!(strict, reference);
    assert!(strict["price"].is_number());
    assert!(strict["nested"][0]["v"].is_number());
    assert_eq!(strict["price"].as_f64(), Some(2.5));
    assert_eq!(
        serde_json::to_string(&strict).unwrap(),
        serde_json::to_string(&reference).unwrap()
    );
    assert!(
        parse_strict_json(br#"{"a":1.5,"a":2.5}"#).is_err(),
        "duplicate keys are still rejected"
    );
}

#[test]
fn yaml_duplicate_keys_are_rejected_without_echoing_input() {
    let err = parse_document(
        b"name: one\nname: two\n",
        "pipeline",
        Path::new("pipeline.yaml"),
    )
    .unwrap_err();
    assert_eq!(err.code, "CLY-DOCUMENT-MALFORMED");
    assert!(!err.message.contains("two"));
}

#[test]
fn json_duplicate_keys_are_rejected() {
    let err = parse_document(
        br#"{"pipeline_id":"safe","pipeline_id":"secret-canary"}"#,
        "pipeline",
        Path::new("pipeline.json"),
    )
    .unwrap_err();
    assert_eq!(err.code, "CLY-DOCUMENT-MALFORMED");
    assert!(
        !serde_json::to_string(&err)
            .unwrap()
            .contains("secret-canary")
    );
}

#[test]
fn canonical_hash_ignores_object_key_order_but_exact_hash_does_not() {
    let left: Value = serde_json::from_str(r#"{"a":1,"b":2}"#).unwrap();
    let right: Value = serde_json::from_str(r#"{"b":2,"a":1}"#).unwrap();
    assert_eq!(
        semantic_sha256(&left).unwrap(),
        semantic_sha256(&right).unwrap()
    );
    assert_ne!(sha256(br#"{"a":1,"b":2}"#), sha256(br#"{"b":2,"a":1}"#));
}

#[test]
fn golden_semantic_sha256_is_fixed_for_both_key_orders() {
    let left: Value =
        serde_json::from_str(r#"{"a":1,"b":[true,null,2.5],"c":{"y":"z","x":"w"}}"#).unwrap();
    let right: Value =
        serde_json::from_str(r#"{"c":{"x":"w","y":"z"},"b":[true,null,2.5],"a":1}"#).unwrap();
    let got = [
        semantic_sha256(&left).unwrap(),
        semantic_sha256(&right).unwrap(),
    ];
    assert_eq!(
        got,
        ["a8ab90cdea717e9fc30ed266557629fb3bee604daa6702662f8267f62b7d4e35"; 2]
    );
}

/// A syntax error, a tab and a repeated key say where, and never what the document holds.
#[test]
fn yaml_that_does_not_parse_names_the_line_and_the_column_and_no_content() {
    for (text, expected) in [
        ("id: zebra\nname: \"zebra\n", "line "),
        ("id: zebra\nsource:\n\tname: zebra\n", "line 3"),
        ("id: zebra\nname: a\nid: other\n", "line 3"),
    ] {
        for found in [
            parse_as_written(text.as_bytes(), "pipeline", Path::new("p.yaml")),
            parse_config_yaml(text.as_bytes()),
        ] {
            let message = found.expect_err(text).message;
            assert!(message.contains(expected), "{text:?}: {message}");
            assert!(message.contains("column "), "{text:?}: {message}");
            assert!(!message.contains("zebra"), "{text:?}: {message}");
        }
    }
}

#[test]
fn a_yaml_mistake_of_indentation_says_the_likely_cause_and_quotes_no_value() {
    let said = |yaml: &str| parse_config_yaml(yaml.as_bytes()).unwrap_err().message;
    let dedented = said(
        "source:\n  manifest: github\n  config:\n    key: canary-value\n streams:\n  - issues\n",
    );
    assert!(
        dedented.contains("Line 5 is indented 1 space, which matches no line above; `key:` on line 4 has 4 spaces."),
        "{dedented}"
    );
    let tab = said("source:\n\tmanifest: github\n");
    assert!(
        tab.contains("Line 2 is indented with a tab: use spaces."),
        "{tab}"
    );
    assert!(!dedented.contains("canary-value"), "{dedented}");
}
