use super::*;

#[path = "../../support/fake_vertex.rs"]
mod fake_server;

use fake_server::{FakeVertex, Reply, TOKEN};

fn model(endpoint: &str, api_key_secret: Option<&str>) -> ChatModel {
    let mut model = ChatModel::new(ChatConfig {
        endpoint: endpoint.into(),
        api_key_secret: api_key_secret.map(str::to_owned),
        pricing: Pricing {
            input_text: 1.0,
            input_audio: 0.0,
            output: 2.0,
        },
        request_timeout: Duration::from_secs(5),
    })
    .unwrap();
    model.keys = |_, _| Some(TOKEN.to_owned());
    model
}

fn request() -> ModelRequest {
    ModelRequest {
        model: "example-model".into(),
        parts: vec![ModelPart::Text("A small grass species.".into())],
        system_instruction: "Label the text.".into(),
        response_schema: json!({"type":"OBJECT","properties":{"label":{"type":"STRING","nullable":true}},"required":["label"]}),
        seed: 7,
        max_output_tokens: 256,
        thinking_budget: 0,
        pipeline: "example-pipeline".into(),
        operation: "label".into(),
    }
}

fn completion(content: &str, finish_reason: &str) -> Value {
    json!({"model":"example-model-001",
        "choices":[{"finish_reason":finish_reason,"message":{"role":"assistant","content":content}}],
        "usage":{"prompt_tokens":1_000_000,"completion_tokens":500_000}})
}

#[test]
fn a_request_carries_the_schema_and_the_key_and_the_answer_is_priced() {
    let server = FakeVertex::start(vec![Reply::json(completion(
        r#"{"label":"grass"}"#,
        "stop",
    ))]);
    let base = format!("{}/v1/", server.endpoint);

    let response = model(&base, Some("env:EXAMPLE_KEY"))
        .generate(&request())
        .unwrap();

    assert_eq!(response.output, json!({"label":"grass"}));
    assert_eq!(response.model_version, "example-model-001");
    assert_eq!(response.cost_usd, 2.0);
    let seen = server.seen();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].method, "POST");
    assert_eq!(seen[0].path, "/v1/chat/completions");
    assert!(seen[0].authorized);
    let body = &seen[0].body;
    assert_eq!(body["model"], "example-model");
    assert_eq!(body["messages"][0]["content"], "Label the text.");
    assert_eq!(body["messages"][1]["content"], "A small grass species.");
    assert_eq!(body["response_format"]["type"], "json_schema");
    assert_eq!(
        body["response_format"]["json_schema"]["schema"]["properties"]["label"],
        json!({"anyOf":[{"type":"string"},{"type":"null"}]})
    );
}

#[test]
fn an_endpoint_without_a_key_gets_no_authorization() {
    let server = FakeVertex::start(vec![Reply::json(completion(r#"{"label":null}"#, "stop"))]);

    model(&server.endpoint, None).generate(&request()).unwrap();

    assert!(!server.seen()[0].authorized);
}

#[test]
fn unusable_answers_keep_their_charge_and_a_refused_key_stops() {
    for (reply, kind) in [
        (
            Reply::json(completion(r#"{"other":1}"#, "stop")),
            ModelErrorKind::InvalidOutput,
        ),
        (
            Reply::json(completion("{", "length")),
            ModelErrorKind::OutputTruncated,
        ),
        (
            Reply::json(completion("", "content_filter")),
            ModelErrorKind::Blocked,
        ),
    ] {
        let server = FakeVertex::start(vec![reply]);
        let error = model(&server.endpoint, None)
            .generate(&request())
            .unwrap_err();
        assert_eq!(error.kind, kind);
        assert_eq!(error.charge.unwrap().usage.input_tokens, 1_000_000);
    }
    let server = FakeVertex::start(vec![Reply {
        status: 401,
        body: "{}".into(),
        headers: Vec::new(),
    }]);
    let error = model(&server.endpoint, None)
        .generate(&request())
        .unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::Auth);
}

#[test]
fn tokens_are_estimated_without_a_call_and_audio_is_refused() {
    let server = FakeVertex::start(Vec::new());
    let mut model = model(&server.endpoint, None);

    assert!(model.count_tokens(&request()).unwrap().total_tokens > 0);
    let mut audio = request();
    audio.parts = vec![ModelPart::Audio {
        uri: "gs://example-bucket/audio.wav".into(),
        mime_type: "audio/wav".into(),
    }];
    assert_eq!(
        model.generate(&audio).unwrap_err().kind,
        ModelErrorKind::InvalidRequest
    );
    assert!(server.seen().is_empty());
}

#[test]
fn only_https_or_loopback_bases_are_endpoints() {
    for (endpoint, accepted) in [
        ("https://api.example.com/v1", true),
        ("http://localhost:8080/v1", true),
        ("http://127.0.0.1:8080", true),
        ("http://api.example.com/v1", false),
        ("http://127.0.0.1/v1", false),
        ("https://user@api.example.com/v1", false),
        ("https://api.example.com/v1?key=1", false),
    ] {
        assert_eq!(
            clyote_enrich::is_chat_base(endpoint),
            accepted,
            "{endpoint}"
        );
    }
}
