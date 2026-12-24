use std::sync::Arc;

use arrow::array::{Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use clyote_core::execution::ExecutionError;
use clyote_enrich::MemoryCache;
use clyote_runtime::derived::output::OutputSpec;
use clyote_runtime::derived::run::{OutputProducer, Relations};

use super::*;
use crate::enrich::{EnrichProducer, SharedLimit, SharedTotals};
use crate::validate::{ValidateArgs, check};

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
        allow_private_http: false,
        ollama: false,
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
fn an_address_nothing_listens_at_is_told_apart_from_a_slow_answer() {
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1", free.local_addr().unwrap());
    drop(free);
    let error = model(&endpoint, None).generate(&request()).unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::Unreachable);
    assert!(error.retryable());
}

#[test]
fn an_answer_to_a_prompt_that_ollama_cut_is_refused() {
    let counted = |tokens: u64| {
        let mut body = completion(r#"{"label":"grass"}"#, "stop");
        body["usage"]["prompt_tokens"] = json!(tokens);
        Reply::json(body)
    };
    let loaded = json!({"models": [{"name": "example-model:latest", "context_length": 4096}]});
    let ollama = |server: &FakeVertex| {
        let mut model = model(&format!("{}/v1", server.endpoint), None);
        model.config.ollama = true;
        model
    };
    let text = |words: usize| {
        let mut request = request();
        request.parts = vec![ModelPart::Text("grass ".repeat(words))];
        request
    };

    // 18,000 bytes counted as half of 4,096 tokens: the server read the end of it only.
    let server = FakeVertex::start(vec![counted(2_050), Reply::json(loaded)]);
    let error = ollama(&server).generate(&text(3_000)).unwrap_err();
    assert_eq!(error.kind, ModelErrorKind::ContextExceeded);
    assert_eq!(error.charge.unwrap().usage.input_tokens, 2_050);
    assert_eq!(server.seen()[1].path, "/api/ps");

    // A whole prompt counts as many tokens as its bytes ask for, and nothing more is asked.
    for (words, tokens) in [(3_000, 4_000), (1_300, 2_050)] {
        let server = FakeVertex::start(vec![counted(tokens)]);
        ollama(&server).generate(&text(words)).unwrap();
        assert_eq!(server.seen().len(), 1);
    }
}

#[test]
fn plain_http_beyond_loopback_needs_the_opt_in_and_takes_no_key() {
    let built = |endpoint: &str, opted_in: bool, key: bool| {
        ChatModel::new(ChatConfig {
            endpoint: endpoint.into(),
            api_key_secret: key.then(|| "env:EXAMPLE_KEY".to_owned()),
            pricing: Pricing {
                input_text: 0.0,
                input_audio: 0.0,
                output: 0.0,
            },
            request_timeout: Duration::from_secs(5),
            allow_private_http: opted_in,
            ollama: false,
        })
        .is_ok()
    };
    for endpoint in ["http://ollama:11434/v1", "http://192.168.1.20:11434/v1"] {
        assert!(built(endpoint, true, false), "{endpoint}");
        assert!(!built(endpoint, false, false), "{endpoint}");
        assert!(!built(endpoint, true, true), "{endpoint}");
    }
    for endpoint in ["http://8.8.8.8:11434/v1", "http://134744072:11434/v1"] {
        assert!(!built(endpoint, true, false), "{endpoint}");
    }
}

#[test]
fn the_list_of_models_says_whether_the_model_is_there_without_a_generation() {
    let listed = || Reply::json(json!({"data": [{"id": "example-model:latest"}]}));
    let no_list = Reply {
        status: 404,
        body: "{}".into(),
        headers: Vec::new(),
    };
    let server = FakeVertex::start(vec![listed(), listed(), no_list]);
    let mut model = model(&format!("{}/v1", server.endpoint), None);

    assert_eq!(model.lists("example-model").unwrap(), Some(true));
    assert_eq!(model.lists("other").unwrap(), Some(false));
    assert_eq!(model.lists("other").unwrap(), None);
    let seen = server.seen();
    assert!(
        seen.iter()
            .all(|seen| seen.method == "GET" && seen.path == "/v1/models")
    );
}

#[test]
fn a_refused_request_is_told_apart_from_a_refused_text() {
    use ModelErrorKind::{ModelNotFound, Permanent, RequestRejected};
    for (status, body, kind) in [
        (404, "{}", ModelNotFound),
        (
            400,
            r#"{"error":{"code":"model_not_found"}}"#,
            ModelNotFound,
        ),
        (
            400,
            r#"{"error":{"param":"response_format"}}"#,
            RequestRejected,
        ),
        (
            400,
            r#"{"error":{"code":"unsupported_parameter","param":"max_tokens"}}"#,
            RequestRejected,
        ),
        (
            400,
            r#"{"error":{"message":"\"example-model\" does not support chat"}}"#,
            RequestRejected,
        ),
        (
            400,
            r#"{"error":{"code":"context_length_exceeded","param":"messages"}}"#,
            Permanent,
        ),
        (
            400,
            r#"{"error":{"param":"max_tokens","message":"too large"}}"#,
            Permanent,
        ),
        (400, "not json", Permanent),
    ] {
        let server = FakeVertex::start(vec![Reply {
            status,
            body: body.into(),
            headers: Vec::new(),
        }]);
        let error = model(&server.endpoint, None)
            .generate(&request())
            .unwrap_err();
        assert_eq!(error.kind, kind, "{status} {body}");
    }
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

fn without_usage(content: &str) -> Value {
    let mut response = completion(content, "stop");
    response.as_object_mut().unwrap().remove("usage");
    response
}

#[test]
fn an_answer_without_usage_is_charged_as_the_estimate_and_the_whole_output() {
    let server = FakeVertex::start(vec![
        Reply::json(without_usage(r#"{"label":"grass"}"#)),
        Reply::json(without_usage(r#"{"other":1}"#)),
        Reply {
            status: 200,
            body: "not JSON".into(),
            headers: Vec::new(),
        },
    ]);
    let mut model = model(&server.endpoint, None);
    let expected = Usage {
        input_tokens: model.count_tokens(&request()).unwrap().total_tokens,
        input_audio_tokens: 0,
        output_tokens: 256,
        thoughts_tokens: 0,
    };

    let response = model.generate(&request()).unwrap();

    assert_eq!(response.output, json!({"label":"grass"}));
    assert_eq!(response.usage, expected);
    assert!(response.cost_usd > 0.0);
    for _ in 0..2 {
        let error = model.generate(&request()).unwrap_err();
        assert_eq!(error.kind, ModelErrorKind::InvalidOutput);
        assert_eq!(error.charge.unwrap().usage, expected);
    }
}

/// What one run of a chat stage over `rows` rows did, with `max_tokens` for its budget, against
/// an endpoint that sends no `usage`. Its table declares the input's `text` column as
/// `text_type`: the input is a view, so the offline check cannot know the column's type.
struct StageRun {
    result: Result<Vec<RecordBatch>, ExecutionError>,
    calls: usize,
    totals: crate::enrich::Totals,
    stopped_at_the_budget: bool,
}

fn run_stage(rows: usize, max_tokens: u64, text_type: &str) -> StageRun {
    let server = FakeVertex::start_with(Box::new(|_, _| {
        Reply::json(without_usage(
            r#"{"label":"plant","confidence":0.9,"rationale":"A plant."}"#,
        ))
    }));
    let dir = std::env::temp_dir().join(format!("enrich-chat-{}", uuid::Uuid::new_v4()));
    let destination = dir.join("dest");
    std::fs::create_dir_all(&destination).unwrap();
    std::fs::create_dir_all(dir.join("manifests/view")).unwrap();
    std::fs::create_dir_all(dir.join("pipelines")).unwrap();
    std::fs::write(
        dir.join("manifests/view/manifest.yaml"),
        format!(
            "api_version: clyote/v1\nkind: clyote-view\norigin:\n  pipeline_id: origin\n  path: {}\n  format: parquet\nstreams:\n  - name: notes\n",
            destination.display()
        ),
    )
    .unwrap();
    let schema = json!({
        "type": "object",
        "required": ["id", "kind_taxonomy_version", "_clyote_enrich_status"],
        "properties": {
            "id": {"type": "string"},
            "text": {"type": text_type},
            "kind": {"type": ["string", "null"]},
            "kind_taxonomy_version": {"type": ["string", "null"]},
            "_clyote_enrich_status": {"type": "string"}
        }
    });
    let pipeline = dir.join("pipelines/pipeline.yaml");
    std::fs::write(
        &pipeline,
        format!(
            r#"api_version: clyote/v1
kind: pipeline
id: notes-test
source:
  manifest: view
destination:
  manifest: local
  config:
    path: {destination}
    format: parquet
streams:
  - name: notes
    sync_mode: incremental
enrich:
  notes-test:
    input: {{stream: notes}}
    model:
      provider: chat_completions
      endpoint: {endpoint}/v1
      name: example-model
      pricing: {{input_text: 1.0, input_audio: 0.0, output: 2.0}}
    budget:
      max_tokens: {max_tokens}
      max_output_tokens_per_item: 1000
    rate:
      max_concurrency: 1
    outputs:
      note_kinds:
        primary_key: [id]
        operations:
          kind:
            kind: classification
            from: input.text
            taxonomy: {{name: note-kinds, version: 1}}
            labels: [{{id: animal, description: An animal.}}, {{id: plant, description: A plant.}}]
            on_version_change: new_items_only
        schema: {schema}
"#,
            destination = destination.display(),
            endpoint = server.endpoint,
        ),
    )
    .unwrap();
    let valid = check(&ValidateArgs {
        pipeline: Some(pipeline),
        ..ValidateArgs::default()
    })
    .unwrap();
    let totals = SharedTotals::default();
    let limit = SharedLimit::default();
    let mut producer = EnrichProducer::new(
        valid.block.clone(),
        "notes-test".to_owned(),
        crate::run::tables(&valid),
        Arc::new(MemoryCache::default()),
        crate::models::factory(&valid.block).unwrap(),
        totals.clone(),
    )
    .with_limits(None, limit.clone());
    let spec = OutputSpec {
        table: "note_kinds".to_owned(),
        sql: String::new(),
        primary_key: valid.block.outputs[0].primary_key.clone(),
        order_by: None,
        schema,
    };
    producer.prepare(std::slice::from_ref(&spec)).unwrap();
    let ids: Vec<String> = (0..rows).map(|row| format!("n{row}")).collect();
    let texts: Vec<String> = (0..rows)
        .map(|row| format!("A fern, note {row}."))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("text", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(StringArray::from(texts)),
        ],
    )
    .unwrap();
    let relations = Relations::from([("notes".to_owned(), vec![batch])]);
    let result = producer.produce(&relations, &spec, Duration::from_secs(30));
    let run = StageRun {
        result,
        calls: server.seen().len(),
        totals: totals.get(),
        stopped_at_the_budget: limit.get().is_some(),
    };
    std::fs::remove_dir_all(dir).unwrap();
    run
}

#[test]
fn an_endpoint_without_usage_is_asked_once_a_row_and_counts_against_the_budget() {
    let run = run_stage(3, 1_000_000, "string");

    let batches = run.result.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    let kinds = batches[0]
        .column_by_name("kind")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .unwrap();
    assert_eq!(kinds.len() - kinds.null_count(), batches[0].num_rows());
    assert_eq!(run.calls, 3);
    assert!(!run.stopped_at_the_budget);
    assert_eq!(run.totals.output_tokens, 3 * 1000);
    assert!(run.totals.input_tokens > 0);

    // A budget of one and a half calls: the second one is not made.
    let one_call = (run.totals.input_tokens + run.totals.output_tokens) / 3;
    let bounded = run_stage(3, one_call * 3 / 2, "string");

    assert!(bounded.result.is_err());
    assert!(bounded.stopped_at_the_budget);
    assert_eq!(bounded.calls, 1);
}

#[test]
fn a_row_that_does_not_fit_the_table_fails_as_one_that_no_repeat_can_pass() {
    // The offline check accepts the document: only the rows say that `text` is no integer.
    let run = run_stage(2, 1_000_000, "integer");

    let error = run.result.unwrap_err();
    assert_eq!(error, ExecutionError::OutputRowsInvalid);
    let class = clyote_core::execution::retry_class(None, Some(error.code()));
    assert!(!clyote_core::execution::is_retryable(class), "{class}");
    assert_eq!(run.calls, 2);
}

/// A key that cannot be read is not a refusal by the server: nothing is sent.
#[test]
fn a_key_that_cannot_be_read_sends_nothing_and_is_not_a_refusal() {
    let reads: [KeyReader; 3] = [
        |_, _| None,
        |_, _| Some("  ".to_owned()),
        |_, _| Some("chavé".to_owned()),
    ];
    for read in reads {
        let server = FakeVertex::start(Vec::new());
        let mut model = model(&server.endpoint, Some("env:MADE_UP_MODEL_KEY"));
        model.keys = read;
        let error = model.generate(&request()).unwrap_err();
        assert_eq!(error.kind, ModelErrorKind::KeyUnreadable);
        let error = model.lists("example-model").unwrap_err();
        assert_eq!(error.kind, ModelErrorKind::KeyUnreadable);
        assert!(server.seen().is_empty());
    }
}

#[test]
fn a_key_goes_to_a_private_model_server_and_never_to_a_metadata_address() {
    // Building the client sends nothing.
    for endpoint in [
        "https://10.20.0.4/v1",
        "https://[fd12::4]:8443/v1",
        "https://models.example.internal/v1",
    ] {
        assert!(
            model(endpoint, Some("env:EXAMPLE_KEY")).client().is_ok(),
            "{endpoint}"
        );
    }
    for endpoint in [
        "https://169.254.169.254/v1",
        "https://[fd00:ec2::254]/v1",
        "https://metadata.google.internal/v1",
    ] {
        let mut model = model(endpoint, Some("env:EXAMPLE_KEY"));
        let error = model.generate(&request()).unwrap_err();
        assert_eq!(error.kind, ModelErrorKind::Unreachable, "{endpoint}");
        assert!(model.client.is_none(), "{endpoint}");
    }
}
