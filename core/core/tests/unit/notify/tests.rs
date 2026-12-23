use super::*;

fn codes(pipeline: &Value) -> Vec<(&'static str, String)> {
    let mut errors = Vec::new();
    validate(pipeline, &mut errors);
    errors
        .into_iter()
        .map(|error| (error.code, error.path))
        .collect()
}

#[test]
fn a_reference_with_and_without_events_is_accepted() {
    let pipeline = json!({"notify": [
        {"url": "env:ALERT_WEBHOOK_URL"},
        {"url": "projects/p/secrets/hook/versions/1", "on": ["recovery", "schema_change"]},
        {"url": "env:OTHER", "on": []},
        {"url": "env:THIRD", "on": null},
    ]});
    assert_eq!(codes(&pipeline), []);
    let on: Vec<Vec<Event>> = targets(&pipeline)
        .into_iter()
        .map(|target| target.on)
        .collect();
    assert_eq!(
        on,
        [
            vec![Event::Failure],
            vec![Event::Recovery, Event::SchemaChange],
            vec![Event::Failure],
            vec![Event::Failure],
        ]
    );
    assert_eq!(
        lines(&pipeline)[1],
        "Notify projects/p/secrets/hook/versions/1 on: recovery, schema_change"
    );
}

#[test]
fn a_literal_address_is_refused_and_never_repeated() {
    let pipeline = json!({"notify": [{"url": "https://hooks.example.invalid/T000/canary-token"}]});
    let mut errors = Vec::new();
    validate(&pipeline, &mut errors);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code, "CLY-INLINE-SECRET");
    assert_eq!(errors[0].path, "/notify/0/url");
    assert!(!errors[0].line().contains("canary-token"));
    assert!(targets(&pipeline).is_empty());
    assert!(described(&pipeline).is_none());
}

#[test]
fn what_is_not_a_target_is_refused_at_its_path() {
    let shape = "CLY-PIPELINE-FIELD-INVALID";
    for (value, expected) in [
        (json!({"url": "env:A"}), vec![(shape, "/notify")]),
        (json!([]), vec![(shape, "/notify")]),
        (json!(["env:A"]), vec![(shape, "/notify/0")]),
        (json!([{}]), vec![(shape, "/notify/0/url")]),
        (
            json!([{"url": "env:A", "on": "failure"}]),
            vec![(shape, "/notify/0/on")],
        ),
        (
            json!([{"url": "env:A", "on": ["success"]}]),
            vec![(shape, "/notify/0/on")],
        ),
        (
            json!([{"url": "env:A", "on": ["failure", "failure"]}]),
            vec![(shape, "/notify/0/on")],
        ),
        (
            json!([{"url": "env:A", "channel": "x"}]),
            vec![("CLY-DOCUMENT-UNKNOWN-FIELD", "/notify/0/channel")],
        ),
        (
            json!([{"url": "hooks.example.invalid/x"}]),
            vec![("CLY-SECRET-REFERENCE-INVALID", "/notify/0/url")],
        ),
        (
            json!([{"url": "env:CLYOTE_SERVE_AUTH_TOKEN"}]),
            vec![("CLY-SECRET-ENV-RESERVED", "/notify/0/url")],
        ),
    ] {
        let found = codes(&json!({"notify": value}));
        let found: Vec<(&str, &str)> = found
            .iter()
            .map(|(code, path)| (*code, path.as_str()))
            .collect();
        assert_eq!(found, expected, "{value}");
    }
    let many = vec![json!({"url": "env:A"}); MAX_TARGETS + 1];
    assert_eq!(codes(&json!({"notify": many}))[0].1, "/notify");
}
