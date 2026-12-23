use super::*;
use serde_json::json;

fn row() -> Map<String, Value> {
    json!({
        "body": "text",
        "customer_email": "a@example.test",
        "payload": {"customer": {"note": "late", "phone": "555"}, "items": [1, 2]},
    })
    .as_object()
    .unwrap()
    .clone()
}

fn allow(entries: &[&str]) -> Vec<String> {
    entries.iter().map(|e| (*e).to_owned()).collect()
}

#[test]
fn only_the_named_columns_remain() {
    let sent = project(&row(), &allow(&["body"]));
    assert_eq!(Value::Object(sent), json!({"body": "text"}));
}

#[test]
fn a_path_keeps_that_value_and_its_ancestors_only() {
    let sent = project(&row(), &allow(&["payload.customer.note"]));
    assert_eq!(
        Value::Object(sent),
        json!({"payload": {"customer": {"note": "late"}}})
    );
}

#[test]
fn a_whole_column_wins_over_a_path_into_it() {
    let sent = project(&row(), &allow(&["payload.customer.note", "payload"]));
    assert_eq!(sent.get("payload"), row().get("payload"));
}

#[test]
fn a_missing_path_adds_nothing_and_an_array_is_not_walked() {
    let sent = project(
        &row(),
        &allow(&["payload.customer.name", "payload.items.0", "nothing"]),
    );
    assert!(sent.is_empty(), "{sent:?}");
}

#[test]
fn entries_are_names_joined_by_dots() {
    assert_eq!(segments("a.b_c.d1"), Some(vec!["a", "b_c", "d1"]));
    for bad in ["", "a..b", "a b", "1a", ".a", "a.", "a-b"] {
        assert_eq!(segments(bad), None, "{bad}");
    }
    assert_eq!(segments(&["a"; 9].join(".")), None);
}

fn operation(kind: OperationKind, from: Source, metadata: Option<&str>) -> Operation {
    Operation {
        name: "op".to_owned(),
        kind,
        from,
        prompt: None,
        model: None,
        metadata: metadata.map(str::to_owned),
    }
}

/// The columns `from`, `metadata` and the prompt template name are all sent, so all are listed.
#[test]
fn what_is_sent_names_from_the_metadata_and_the_prompt_template() {
    let summary = operation(
        OperationKind::Summary,
        Source::Input("plan".to_owned()),
        Some("customer {{ email }} of {{ payload.customer.note }}"),
    );
    let prompt = "{% if input.tier %}{{ input.region }}{% endif %} {{ text }} {{ metadata }}";
    assert_eq!(
        sent_columns(None, [(&summary, Some(prompt))]),
        ["email", "payload", "plan", "region", "tier"]
    );
    // With a list, only what it lets through, as the list writes it.
    let listed = allow(&["plan", "payload.customer.note", "region", "body"]);
    assert_eq!(
        sent_columns(Some(&listed), [(&summary, Some(prompt))]),
        ["payload.customer.note", "plan", "region"]
    );
}

#[test]
fn a_template_that_takes_the_row_sends_every_column() {
    let spoken = operation(OperationKind::Summary, Source::Audio, None);
    for prompt in [
        "{{ input | tojson }}",
        "{% for name in input %}{{ name }}{% endfor %}",
        "{{ input[\"email\"] }}",
        "{{ debug() }}",
    ] {
        assert_eq!(
            sent_columns(None, [(&spoken, Some(prompt))]),
            ["the audio file", "every column"],
            "{prompt}"
        );
        assert_eq!(
            sent_columns(Some(&allow(&["body"])), [(&spoken, Some(prompt))]),
            ["the audio file", "body"],
            "{prompt}"
        );
    }
    // A file that is not a template is sent as written, and reads no column.
    let structured = operation(
        OperationKind::Structured {
            instructions: Vec::new(),
            response_schema: Value::Null,
            version_field: None,
        },
        Source::Input("body".to_owned()),
        None,
    );
    assert_eq!(
        sent_columns(None, [(&structured, Some("{{ input }}"))]),
        ["body"]
    );
}
