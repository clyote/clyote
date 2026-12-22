use super::*;

#[test]
fn a_relative_server_url_is_resolved_against_the_address_of_the_document() {
    let document = json!({"servers": [{"url": "/api/v3"}]});
    let mut gaps = Vec::new();
    let address = Some("https://api.example.test/api/v3/openapi.json");
    assert_eq!(
        derive_url_base(&document, address, &mut gaps),
        "https://api.example.test/api/v3/"
    );
    assert!(gaps.is_empty(), "{gaps:?}");
    // In a file it means nothing.
    assert_eq!(
        derive_url_base(&document, None, &mut gaps),
        "https://api.example.invalid/"
    );
    assert_eq!(gaps.len(), 1);
}

#[test]
fn the_refusal_says_what_to_do_and_then_one_reason_on_each_line() {
    let mut gaps = vec!["url_base: replace placeholder".to_owned()];
    gaps.extend((0..22).map(|index| format!("skipped GET /a{index}: deprecated")));
    let text = no_stream(&gaps);
    let lines: Vec<&str> = text.lines().collect();
    assert!(
        lines[0].contains("create manifest NAME --url URL"),
        "{text}"
    );
    assert_eq!(lines[2], "  skipped GET /a0: deprecated");
    assert_eq!(lines.last(), Some(&"  and 2 more"));
    assert!(!text.contains("url_base"), "{text}");
    assert!(lines.iter().all(|line| line.len() <= 160), "{text}");
}
