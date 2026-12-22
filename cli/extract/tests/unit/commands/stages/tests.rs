use super::*;

fn document(name: &str, text: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!("stages-{name}-{}.yaml", Uuid::new_v4()));
    std::fs::write(
        &path,
        format!("api_version: clyote/v1\nkind: pipeline\nid: items\n{text}"),
    )
    .unwrap();
    path
}

#[test]
fn a_service_checks_no_stage_it_will_not_run_and_names_each() {
    let path = document(
        "served",
        "enrich:\n  later: {input: {stream: items}}\n  own-entry: {serve: true}\n",
    );

    let left = check_served(&path, &["own-entry".to_owned()]);

    assert_eq!(left, Ok(vec!["later".to_owned()]));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn only_a_pipeline_with_a_stage_has_stages() {
    assert!(has_stages(&json!({"transform": {"a": {}}})));
    assert!(has_stages(&json!({"enrich": {"b": {}}})));
    assert!(!has_stages(&json!({"streams": [{"name": "items"}]})));
}

#[test]
fn a_ceiling_over_estimated_tokens_says_about() {
    let line = |provider: &str| {
        let block = json!({
            "budget": {"max_tokens": 1000},
            "model": {"provider": provider, "pricing": {"input_text": 1.0, "output": 2.0}},
        });
        (kind::of(Tool::Enrich).ceiling)(&block)
            .expect("an enrich stage has a ceiling")
            .line()
    };

    assert!(line("vertex").starts_with("At most 1000 tokens"));
    assert!(line("chat_completions").starts_with("About 1000 tokens"));
    assert!(line("chat_completions").contains("may pass the limit"));
}
