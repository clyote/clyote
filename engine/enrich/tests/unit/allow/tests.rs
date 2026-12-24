use super::*;
use serde_json::json;

use crate::block::{Classification, TaxonomyRef, VersionChange};
use crate::model::ModelPart;
use crate::prompt::{Inputs, PlannedOperation, render_operation};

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

/// What one template of an operation that reads `body` says it sends, and what it renders over
/// [`row`].
fn listed_and_rendered(
    kind: &OperationKind,
    prompt: Option<&str>,
    metadata: Option<&str>,
) -> (Vec<String>, String) {
    let operation = operation(kind.clone(), Source::Input("body".to_owned()), metadata);
    let listed = sent_columns(None, [(&operation, prompt)]);
    let plan = PlannedOperation {
        operation,
        digest: String::new(),
        prompt_text: prompt.map(str::to_owned),
        labels: None,
        taxonomy_version: None,
    };
    let columns = row();
    let inputs = Inputs {
        columns: &columns,
        allow: None,
        text: Some("text"),
    };
    let rendered = render_operation(&plan, &inputs, None).expect("renders");
    let out = match metadata {
        // The part after the text the operation reads.
        Some(_) => match &rendered.parts[1] {
            ModelPart::Text(text) => text.replace("Context about this item:\n", ""),
            ModelPart::Audio { .. } => panic!("metadata is text"),
        },
        None => rendered.system_instruction,
    };
    (listed, out)
}

fn classification() -> OperationKind {
    OperationKind::Classification(Classification {
        taxonomy: TaxonomyRef::File {
            path: "taxonomy.yaml".to_owned(),
        },
        multi_label: false,
        on_version_change: VersionChange::NewItemsOnly,
        propose: None,
        drift: None,
    })
}

#[test]
fn every_column_a_prompt_template_reaches_is_listed_and_given_to_it() {
    let email = ["body", "customer_email"];
    let all = ["every column"];
    let note = ["body", "payload"];
    for (prompt, listed, out) in [
        // A slice, also of a slice and as the argument of a filter.
        ("{{ input.customer_email[:3] }}", &email[..], "a@e"),
        ("{{ input.customer_email[:3][1:] }}", &email[..], "@e"),
        (
            "{{ 'x' | replace('x', input.customer_email[:1]) }}",
            &email[..],
            "a",
        ),
        (
            "{% filter replace('x', input.customer_email) %}x{% endfilter %}",
            &email[..],
            "a@example.test",
        ),
        (
            "{% set x | replace('x', input.customer_email) %}x{% endset %}{{ x }}",
            &email[..],
            "a@example.test",
        ),
        (
            "{% with payload = input.payload %}{{ payload.customer.note }}{% endwith %}",
            &note[..],
            "late",
        ),
        ("{{ input['customer_email'] }}", &all[..], "a@example.test"),
        (
            "{% for name in input %}{{ name }} {% endfor %}",
            &all[..],
            "body customer_email payload ",
        ),
        (
            "{% set row = input %}{{ row.customer_email }}",
            &all[..],
            "a@example.test",
        ),
        (
            "{% set input = input %}{{ input.customer_email }}",
            &all[..],
            "a@example.test",
        ),
    ] {
        for kind in [OperationKind::Summary, classification()] {
            let found = listed_and_rendered(&kind, Some(prompt), None);
            assert_eq!(found.0, listed, "{prompt}");
            assert_eq!(found.1, out, "{prompt}");
        }
    }
    let (listed, out) =
        listed_and_rendered(&OperationKind::Summary, Some("{{ input | tojson }}"), None);
    assert_eq!(listed, all);
    for value in ["a@example.test", "text", "late", "555"] {
        assert!(out.contains(value), "{out}");
    }
}

#[test]
fn every_column_a_metadata_template_reaches_is_listed_and_given_to_it() {
    for (metadata, listed, out) in [
        (
            "{{ customer_email[:3] }}",
            ["body", "customer_email"],
            "a@e",
        ),
        // The value of a `set` reads the row, whatever name it is bound to.
        (
            "{% set customer_email = customer_email[:1] %}{{ customer_email }}",
            ["body", "customer_email"],
            "a",
        ),
        (
            "{% for x in payload['items'] %}{{ x }}{% endfor %}",
            ["body", "payload"],
            "12",
        ),
    ] {
        let found = listed_and_rendered(&OperationKind::Summary, None, Some(metadata));
        assert_eq!(found.0, listed, "{metadata}");
        assert_eq!(found.1, out, "{metadata}");
    }
}

#[test]
fn a_template_is_given_the_columns_it_names_and_no_other() {
    let body = json!({"body": "text"});
    assert_eq!(
        Value::Object(Takes::by_prompt("{{ input.body }}").of(&row())),
        body
    );
    assert_eq!(
        Value::Object(Takes::by_metadata("{{ body }}").of(&row())),
        body
    );
    // A name the template binds itself is not a column.
    assert!(
        Takes::by_metadata("{% set body = 'x' %}{{ body }}")
            .of(&row())
            .is_empty()
    );
    assert_eq!(Takes::by_prompt("{{ debug() }}").of(&row()), row());
    assert_eq!(Takes::by_metadata("{{ debug() }}").of(&row()), row());
}
