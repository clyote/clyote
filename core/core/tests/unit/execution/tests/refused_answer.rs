//! What a source says when it refuses a request is shown with the error, short and masked.
use super::*;

fn said(body: Value) -> String {
    let (mut source, mut pipeline) = documents();
    pipeline["secrets"] = json!({"api_key":"projects/test/secrets/key/versions/latest"});
    source["streams"][0]["reader"]["request"]["request_auth"] = json!({
        "type":"ApiKeyAuth",
        "api_token":"{{ config['api_key'] }}",
        "inject_into":{"type":"RequestOption","inject_into":"request_parameter","field_name":"api_key"}
    });
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(403, body)]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let error = result.err().expect("the request was refused");
    let diagnostic = error.source_http_diagnostic().expect("an HTTP refusal");
    diagnostic
        .source_message
        .as_ref()
        .expect("what the source said")
        .as_str()
        .to_owned()
}

#[test]
fn a_refusal_shows_the_message_of_the_answer_on_one_line_with_secrets_masked() {
    let shown = said(json!({"error": {
        "type": "permission_error",
        "message": "The key does not have the required permissions:\n\u{1b}'rak_charge_read' SECRET-canary"
    }}));
    assert!(
        shown.starts_with("The key does not have the required permissions: 'rak_charge_read' "),
        "{shown}"
    );
    assert!(
        !shown.contains("SECRET-canary") && !shown.chars().any(char::is_control),
        "{shown}"
    );
}

#[test]
fn a_long_answer_is_cut_at_200_characters() {
    let shown = said(json!({"message": "x".repeat(500)}));
    assert_eq!(shown, "x".repeat(200));
}
