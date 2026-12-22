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
