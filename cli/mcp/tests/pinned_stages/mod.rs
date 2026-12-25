//! A Pipeline that reads an API and has a `transform` and an `enrich` stage, run pinned to the
//! bytes of its file, through the server and by hand. The model is a `chat_completions` stand-in
//! on loopback that answers from the schema of each request.

use super::*;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

const PIPELINE: &str = "pipelines/pipeline.yaml";
/// The options of a run of the extraction of [`PIPELINE`] alone.
const EXTRACTION: &[&str] = &["-s", "pipelines/pipeline.yaml.extract"];
const MODEL_KEY: &str = "SYNTHETIC_MODEL_KEY_7C1E";
const MISMATCH: &str = "CLY-RUN-PIPELINE-CONFIG-MISMATCH";

/// The stages, over the model at `endpoint`. The labels of `topic` are not written.
fn stages(endpoint: &str, classification: &str) -> String {
    format!(
        "transform:\n  counted:\n    inputs: [{{stream: items}}]\n    outputs:\n      item_count:\n        sql: transform/item_count.sql\n        primary_key: [items]\n        schema:\n          type: object\n          properties:\n            items: {{type: integer}}\n          required: [items]\nenrich:\n  notes:\n    input: {{stream: items}}\n    model:\n      provider: chat_completions\n      endpoint: {endpoint}\n      name: example-model\n      api_key_secret: env:MODEL_KEY\n      pricing: {{input_text: 1, input_audio: 0, output: 1}}\n    budget: {{max_tokens: 1000000}}\n    outputs:\n      summaries:\n        primary_key: [id]\n        operations:\n          summary: {{kind: summary, from: input.name}}\n{classification}"
    )
}

const CLASSIFICATION: &str = "          topic: {kind: classification, from: input.name, taxonomy: {file: taxonomies/topic.yaml}}\n";

/// The smallest value the JSON Schema `schema` accepts.
fn answer_to(schema: &Value) -> Value {
    if let Some(first) = schema["enum"].as_array().and_then(|values| values.first()) {
        return first.clone();
    }
    if let Some(options) = schema["anyOf"].as_array() {
        return options
            .iter()
            .find(|option| option["type"] != "null")
            .map_or(Value::Null, answer_to);
    }
    let kind = schema["type"].as_str().or_else(|| {
        schema["type"]
            .as_array()?
            .iter()
            .filter_map(Value::as_str)
            .find(|kind| *kind != "null")
    });
    match kind {
        Some("object") => Value::Object(
            schema["properties"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, property)| (name.clone(), answer_to(property)))
                .collect(),
        ),
        Some("array") => json!([answer_to(&schema["items"])]),
        Some("integer") => json!(1),
        Some("number") => json!(0.5),
        Some("boolean") => json!(true),
        _ => json!("alpha"),
    }
}

struct ChatStandIn {
    endpoint: String,
    /// The `Authorization` header of each request.
    keys: Arc<Mutex<Vec<String>>>,
    server: Arc<tiny_http::Server>,
    thread: Option<JoinHandle<()>>,
}

impl ChatStandIn {
    fn start() -> Self {
        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let port = server.server_addr().to_ip().unwrap().port();
        let keys = Arc::new(Mutex::new(Vec::new()));
        let (served, seen) = (Arc::clone(&server), Arc::clone(&keys));
        let thread = std::thread::spawn(move || {
            for mut request in served.incoming_requests() {
                let key = request
                    .headers()
                    .iter()
                    .find(|header| header.field.equiv("Authorization"))
                    .map(|header| header.value.as_str().to_owned())
                    .unwrap_or_default();
                seen.lock().unwrap().push(key);
                let mut body = String::new();
                std::io::Read::read_to_string(request.as_reader(), &mut body).unwrap();
                let body: Value = serde_json::from_str(&body).unwrap();
                let answer = answer_to(&body["response_format"]["json_schema"]["schema"]);
                let reply = json!({
                    "model": "example-model-001",
                    "choices": [{"finish_reason": "stop",
                                 "message": {"role": "assistant", "content": answer.to_string()}}],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 5},
                });
                let header =
                    tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                        .unwrap();
                let _ = request.respond(
                    tiny_http::Response::from_string(reply.to_string()).with_header(header),
                );
            }
        });
        Self {
            endpoint: format!("http://127.0.0.1:{port}/v1"),
            keys,
            server,
            thread: Some(thread),
        }
    }

    fn calls(&self) -> usize {
        self.keys.lock().unwrap().len()
    }
}

impl Drop for ChatStandIn {
    fn drop(&mut self) {
        self.server.unblock();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Write the Pipeline of the bearer fixture with its two stages into `work`, and return the digest
/// of the file.
fn write_pipeline(work: &Path, source: &MockSource, stages: &str) -> String {
    install(work, "bearer", source);
    write(
        work,
        "pipelines/transform/item_count.sql",
        "SELECT count(*) AS items FROM items",
    );
    let file = work.join(PIPELINE);
    let text = std::fs::read_to_string(&file).unwrap() + stages;
    std::fs::write(&file, &text).unwrap();
    clyote_core::digest::sha256_hex(text.as_bytes())
}

/// `clyote run --json <options>` of the Pipeline, by hand: whether it succeeded, and what it
/// wrote on both streams.
fn by_hand(work: &Path, options: &[&str], pin: &str, model_key: bool) -> (bool, String) {
    let mut command = Command::new(clyote_binary());
    command
        .current_dir(work)
        .env_clear()
        .envs(library_path())
        .env("CLYOTE_PIPELINE_CONFIG_SHA256", pin)
        .env("FASE1_SECRET", BEARER_TOKEN)
        .args(["run", "--json"])
        .args(options)
        .stdin(Stdio::null());
    if !options.contains(&"-s") {
        command.arg(PIPELINE);
    }
    if let Some(path) = std::env::var_os("PATH") {
        command.env("PATH", path);
    }
    if model_key {
        command.env("MODEL_KEY", MODEL_KEY);
    }
    let output = command.output().expect("run clyote");
    let said = [output.stdout, output.stderr].concat();
    (
        output.status.success(),
        String::from_utf8_lossy(&said).into_owned(),
    )
}

/// Every file below `directory`, one after another.
fn contents(directory: &Path, found: &mut Vec<u8>) {
    for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
        let path = entry.path();
        if path.is_dir() {
            contents(&path, found);
        } else {
            found.extend(std::fs::read(&path).unwrap_or_default());
        }
    }
}

fn server_for(dir: &Path, approved: &str) -> Session {
    Session::start(
        dir,
        &[
            "--allow-effects",
            "--secret-env",
            "FASE1_SECRET",
            "--secret-env",
            "MODEL_KEY",
            "--pass-env",
            "CLYOTE_ENRICH_MCP_PIPELINE_SHA256",
        ],
        &[
            ("FASE1_SECRET", BEARER_TOKEN),
            ("MODEL_KEY", MODEL_KEY),
            ("CLYOTE_ENRICH_MCP_PIPELINE_SHA256", approved),
        ],
    )
}

#[test]
fn a_pinned_pipeline_runs_its_stages_and_its_model_key_stays_inside() {
    let dir = scenario_dir("pinned-stages");
    let work = dir.join("work");
    let source = MockSource::start();
    let model = ChatStandIn::start();
    let approved = write_pipeline(&work, &source, &stages(&model.endpoint, ""));
    let wrong = "0".repeat(64);
    let mut printed = Vec::new();

    // The extraction alone, pinned: the approved file runs, another digest does not.
    let (ran, said) = by_hand(&work, EXTRACTION, &wrong, false);
    assert!(!ran && said.contains(MISMATCH), "{said}");
    let (ran, said) = by_hand(&work, EXTRACTION, &approved, false);
    assert!(ran, "{said}");

    // Each stage alone: another digest stops it before the model is called.
    for options in [
        &["--stage", "counted"][..],
        &["--stage", "notes", "--with-enrich"][..],
    ] {
        let (ran, said) = by_hand(&work, options, &wrong, true);
        assert!(!ran && said.contains(MISMATCH), "{options:?}: {said}");
        printed.push(said);
    }
    // A key that cannot be read stops the run before the first call, and says which.
    let (ran, said) = by_hand(
        &work,
        &["--stage", "notes", "--with-enrich"],
        &approved,
        false,
    );
    assert!(!ran, "{said}");
    assert!(
        said.contains("CLY-SECRET-BACKEND-UNAVAILABLE") && said.contains("MODEL_KEY"),
        "{said}"
    );
    assert_eq!(model.calls(), 0);

    // Through the server: the plan calls nobody, the confirmed call runs both stages.
    let mut session = server_for(&dir, &approved);
    let plan = session.call("run", json!({"pipeline": PIPELINE, "with_enrich": true}));
    assert_eq!(
        plan["structuredContent"]["status"], "confirm_required",
        "{plan}"
    );
    assert_eq!(model.calls(), 0);
    let ran = session.call(
        "run",
        json!({"pipeline": PIPELINE, "with_enrich": true, "confirm": "fase1-bearer:enrich", "max_runs": 1}),
    );
    assert_eq!(ran["structuredContent"]["status"], "ok", "{ran}");
    let listed = ran["structuredContent"]["stages"].as_array().unwrap();
    assert_eq!(listed.len(), 2, "{ran}");
    assert!(
        listed.iter().all(|stage| stage["status"] == "succeeded"),
        "{ran}"
    );
    let paid = model.calls();
    assert!(paid > 0);
    let bearer = format!("Bearer {MODEL_KEY}");
    assert!(model.keys.lock().unwrap().iter().all(|key| *key == bearer));

    // The stages alone, by hand and pinned to the same file: every answer is cached by now.
    for options in [
        &["--stage", "counted"][..],
        &["--stage", "notes", "--with-enrich"][..],
    ] {
        let (ran, said) = by_hand(&work, options, &approved, true);
        assert!(ran && !said.contains(MISMATCH), "{options:?}: {said}");
        printed.push(said);
    }
    assert_eq!(model.calls(), paid);

    // A sample never calls a model, and a stage that is not there is named with those that are.
    let refused = session.call("sample", json!({"pipeline": PIPELINE, "stage": "notes"}));
    assert_eq!(codes(&refused), ["CLY-MCP-ARGUMENT-INVALID"], "{refused}");
    let unknown = session.call("sample", json!({"pipeline": PIPELINE, "stage": "nope"}));
    let message = unknown["structuredContent"]["cause"]["message"]
        .as_str()
        .unwrap();
    assert!(message.contains("`counted`, `notes`"), "{unknown}");
    let sampled = session.call("sample", json!({"pipeline": PIPELINE, "stage": "counted"}));
    assert_eq!(
        sampled["structuredContent"]["output"]["outputs"][0]["records"],
        json!([{"items": 25}]),
        "{sampled}"
    );
    assert_eq!(model.calls(), paid);

    let (transcript, log) = session.finish();
    let mut kept = Vec::new();
    contents(&dir, &mut kept);
    let printed = printed.concat();
    let mut places: Vec<(&str, &[u8])> = vec![
        ("responses", &transcript),
        ("what the commands printed", printed.as_bytes()),
        ("files written", &kept),
    ];
    if !log.is_empty() {
        places.push(("server stderr", &log));
    }
    assert_no_credential(&places, &[BEARER_TOKEN, MODEL_KEY]);
}

#[test]
fn a_proposal_is_planned_before_it_is_paid_and_its_labels_are_asked_for_first() {
    let dir = scenario_dir("pinned-proposal");
    let work = dir.join("work");
    let source = MockSource::start();
    let model = ChatStandIn::start();
    let approved = write_pipeline(&work, &source, &stages(&model.endpoint, CLASSIFICATION));
    let (ran, said) = by_hand(&work, EXTRACTION, &approved, false);
    assert!(ran, "{said}");

    let mut session = server_for(&dir, &approved);
    let checked = session.call("validate", json!({"pipeline": PIPELINE}));
    let next = checked["structuredContent"]["next"].as_str().unwrap();
    assert!(
        next.contains("enrich_taxonomy_propose") && next.contains("`topic` of stage `notes`"),
        "{checked}"
    );
    let propose = json!({"pipeline": PIPELINE, "stage": "notes", "operation": "topic"});
    let plan = session.call("enrich_taxonomy_propose", propose.clone());
    let content = &plan["structuredContent"];
    assert_eq!(content["status"], "confirm_required", "{plan}");
    assert_eq!(
        content["confirm_required"], "fase1-bearer:taxonomy_propose",
        "{plan}"
    );
    assert_eq!(content["output"]["status"], "plan", "{plan}");
    assert!(content["output"]["calls"].as_u64() > Some(0), "{plan}");
    assert_eq!(model.calls(), 0);

    let mut confirmed = propose;
    confirmed["confirm"] = json!("fase1-bearer:taxonomy_propose");
    let drafted = session.call("enrich_taxonomy_propose", confirmed);
    assert_eq!(drafted["structuredContent"]["status"], "ok", "{drafted}");
    assert!(model.calls() > 0);
    let bearer = format!("Bearer {MODEL_KEY}");
    assert!(model.keys.lock().unwrap().iter().all(|key| *key == bearer));
    let (transcript, _) = session.finish();
    assert_no_credential(&[("responses", &transcript)], &[MODEL_KEY]);
}
