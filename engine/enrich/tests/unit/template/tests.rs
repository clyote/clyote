use super::*;
use serde_json::json;

use crate::prompt;

const ENDLESS: &str =
    "{% for a in range(10000) %}{% for b in range(10000) %}x{% endfor %}{% endfor %}";

#[test]
fn a_nested_loop_ends_in_the_limit_error_of_the_item() {
    assert_eq!(render(ENDLESS, Value::from(())), Err(Failure::Limit));
    let error = prompt::render(ENDLESS, &json!({"text": "private words"})).unwrap_err();
    assert_eq!(error.code, "ENR-PROMPT-LIMIT");
    assert!(!error.retryable);
}

#[test]
fn a_normal_prompt_gives_the_same_text() {
    let template = "Call of {{ input.agent | upper }}.\n\
        {% for turn in input.turns %}- {{ turn.speaker }}: {{ turn.text }}\n{% endfor %}\
        {% if metadata %}{{ metadata }}{% endif %} {{ input.tags | join(\", \") }}\n";
    let context = json!({
        "input": {
            "agent": "a1",
            "turns": [{"speaker": "agent", "text": "Hello"}, {"speaker": "caller", "text": "Hi"}],
            "tags": ["billing", "late"],
        },
        "metadata": "inbound",
    });
    assert_eq!(
        prompt::render(template, &context).unwrap(),
        "Call of A1.\n- agent: Hello\n- caller: Hi\ninbound billing, late"
    );
}

#[test]
fn a_large_document_is_rendered_whole() {
    let document = "word ".repeat(2 * 1024 * 1024);
    let text = prompt::render("Read:\n{{ document }}", &json!({"document": document})).unwrap();
    assert_eq!(text.len(), "Read:\n".len() + document.len());
}

#[test]
fn a_text_over_the_output_limit_is_refused() {
    let context = minijinja::context! { block => "x".repeat(1024 * 1024) };
    assert_eq!(
        render("{% for i in range(65) %}{{ block }}{% endfor %}", context),
        Err(Failure::Limit)
    );
}

#[test]
fn a_template_over_the_source_limit_is_refused() {
    let source = "x".repeat(MAX_SOURCE_BYTES + 1);
    assert_eq!(check(&source), Err(Failure::Limit));
    assert_eq!(render(&source, Value::from(())), Err(Failure::Limit));
    assert!(variables(&source).is_empty());
    assert!(check(&source[..MAX_SOURCE_BYTES]).is_ok());
}

#[test]
fn a_name_that_is_not_there_stays_an_invalid_request() {
    let error = prompt::render("{{ missing }}", &json!({})).unwrap_err();
    assert_eq!(error.code, "invalid_request");
}
