use super::*;
use crate::analysis;
use crate::block::{Analysis, Builtin, Unit};

fn model(provider: Provider, endpoint: Option<&str>) -> ModelConfig {
    ModelConfig {
        provider,
        project: "example-project".to_owned(),
        location: "us-central1".to_owned(),
        api_key_secret: None,
        name: "local-model".to_owned(),
        thinking_budget: None,
        pricing: None,
        endpoint: endpoint.map(str::to_owned),
        allow_custom_endpoint: false,
        allow_private_http: false,
    }
}

fn summary() -> Operation {
    Operation {
        name: "summary".to_owned(),
        kind: OperationKind::Summary,
        from: Source::Input("note".to_owned()),
        prompt: None,
        model: None,
        metadata: None,
    }
}

fn digest(provider: Provider, endpoint: Option<&str>) -> String {
    operation_digest(&model(provider, endpoint), &summary(), None, None)
}

#[test]
fn a_vertex_digest_holds_no_address_and_is_the_one_it_was() {
    let pinned = canonical_json(&json!({
        "digest_version": 2,
        "kind": "summary",
        "input": "text",
        "model": {"provider": "vertex", "name": "local-model", "thinking_budget": null},
        "prompt": {"builtin": "summary@1"},
        "response_schema": "summary@1",
        "generation": {"temperature": 0.0, "seed": 20_261_120},
        "settings": {},
    }));
    for endpoint in [None, Some("http://127.0.0.1:9000")] {
        assert_eq!(digest(Provider::Vertex, endpoint), text_digest(&pinned));
        assert_eq!(model_address(&model(Provider::Vertex, endpoint)), None);
    }
}

#[test]
fn a_chat_address_names_the_model_and_its_spellings_are_one() {
    let at = |endpoint| digest(Provider::ChatCompletions, Some(endpoint));
    let base = at("https://models.example.com/v1");

    for same in [
        "https://models.example.com/v1/",
        "https://Models.Example.com:443/v1",
    ] {
        assert_eq!(at(same), base, "{same}");
    }
    for other in [
        "https://models.example.com/v2",
        "https://models.example.com/V1",
        "https://models.example.com:8443/v1",
        "https://other.example.com/v1",
        "http://localhost:8080/v1",
    ] {
        assert_ne!(at(other), base, "{other}");
    }
}

#[test]
fn an_analysis_field_holds_the_address_of_a_chat_stage_only() {
    let operation = Operation {
        name: "analysis".to_owned(),
        kind: OperationKind::Analysis(Analysis {
            units: vec![Unit {
                name: "summary".to_owned(),
                builtin: Some(Builtin::Summary),
                properties: serde_json::Map::from_iter([(
                    "summary".to_owned(),
                    json!({"type": "string"}),
                )]),
                instructions: None,
            }],
            groups: Vec::new(),
        }),
        from: Source::Input("note".to_owned()),
        prompt: None,
        model: None,
        metadata: None,
    };
    let of = |provider, endpoint| {
        analysis::operation_digest(&model(provider, Some(endpoint)), &operation)
    };
    let (first, second) = (
        "https://models.example.com/v1",
        "https://other.example.com/v1",
    );
    assert_ne!(
        of(Provider::ChatCompletions, first),
        of(Provider::ChatCompletions, second)
    );
    assert_eq!(of(Provider::Vertex, first), of(Provider::Vertex, second));
}
