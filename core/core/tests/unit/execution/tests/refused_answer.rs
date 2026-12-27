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
    let shown = said(json!({"message": "ab ".repeat(200)}));
    assert_eq!(shown, "ab ".repeat(200)[..200]);
}

/// The message of the error when the token endpoint refuses the sign-in, with `rules` on the
/// stream.
fn said_of_a_refused_token(rules: Option<Value>) -> String {
    let (mut source, mut pipeline) = documents();
    pipeline["secrets"] = json!({
        "client_id":"projects/test/secrets/key/versions/latest",
        "client_secret":"projects/test/secrets/key/versions/latest"
    });
    let request = &mut source["streams"][0]["reader"]["request"];
    request["request_auth"] = json!({
        "type":"OAuth2Auth",
        "grant_type":"client_credentials",
        "client_id":"{{ config['client_id'] }}",
        "client_secret":"{{ config['client_secret'] }}",
        "token_refresh_endpoint":"https://auth.example.invalid/token"
    });
    if let Some(rules) = rules {
        request["error_rules"] = json!({"type":"ErrorRules","response_rules":rules});
    }
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(
        401,
        json!({"error":"invalid_client","error_description":"Unknown client SECRET-canary"}),
    )]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let error = result.err().expect("the sign-in was refused");
    assert_eq!(error.code(), "CLY-EXECUTION-OAUTH-TOKEN-ENDPOINT");
    let diagnostic = error.source_http_diagnostic().expect("an HTTP refusal");
    diagnostic
        .source_message
        .as_ref()
        .expect("what was said")
        .as_str()
        .to_owned()
}

#[test]
fn a_refused_token_request_shows_the_error_message_the_manifest_has_for_its_status() {
    let shown = said_of_a_refused_token(Some(json!([{
        "type":"ResponseRule",
        "http_codes":[401, 403],
        "action":"FAIL",
        "error_message":"The sign-in was refused. Check the client id and its secret."
    }])));
    assert_eq!(
        shown,
        "The sign-in was refused. Check the client id and its secret."
    );
}

#[test]
fn a_refused_token_request_without_a_manifest_message_shows_what_the_endpoint_said() {
    let shown = said_of_a_refused_token(None);
    assert!(
        shown.starts_with("Unknown client ") && !shown.contains("SECRET-canary"),
        "{shown}"
    );
}

#[test]
fn a_refused_session_login_shows_what_the_endpoint_said() {
    let (mut source, mut pipeline) = documents();
    pipeline["secrets"] = json!({"username":"projects/test/secrets/key/versions/latest"});
    source["streams"][0]["reader"]["request"]["request_auth"] = json!({
        "type":"SessionTokenAuth",
        "login_request":{"type":"Request","url":"https://auth.example.invalid/login",
            "http_method":"POST","request_body_json":{"user":"{{ config['username'] }}"}},
        "session_token_path":["token"],"expiration_duration":"PT2M",
        "request_authentication":{"type":"Bearer"}
    });
    let plan = compile(&source, &pipeline).unwrap();
    let mut http = Http::new(vec![(401, json!({"message":"Unknown user SECRET-canary"}))]);
    let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
    let error = result.err().expect("the login was refused");
    let diagnostic = error.source_http_diagnostic().expect("an HTTP refusal");
    let shown = diagnostic
        .source_message
        .as_ref()
        .expect("what was said")
        .as_str();
    assert!(
        shown.starts_with("Unknown user ") && !shown.contains("SECRET-canary"),
        "{shown}"
    );
}

// Nothing says that a text or a JSON without a message field is a message, and one unbroken run
// of characters can be a secret: neither is quoted.
#[test]
fn an_answer_that_names_no_message_is_not_quoted() {
    let (source, pipeline) = documents();
    let plan = compile(&source, &pipeline).unwrap();
    for body in [
        json!("body canary"),
        json!({"trace":"body canary"}),
        json!({"error":"BODY-CANARY"}),
        json!({"message":"BODY-CANARY"}),
    ] {
        let mut http = Http::new(vec![(403, body)]);
        let (result, _) = run(&plan, &mut http, Mode::Extract, &Limits::default());
        let error = result.err().expect("the request was refused");
        let diagnostic = error.source_http_diagnostic().expect("an HTTP refusal");
        assert!(diagnostic.source_message.is_none(), "{diagnostic:?}");
    }
}
