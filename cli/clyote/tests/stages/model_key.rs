//! The key of a `chat_completions` model that is only in the project's `.env`: every command that
//! calls the model reads it, and sends nothing when it is not there.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};

use super::BINARY;
use super::fake_vertex::{FakeVertex, Reply, Seen, TOKEN};

/// The variable the Pipeline reads the model's key from.
const KEY: &str = "STAGES_MODEL_KEY";

/// A value the answer schema of a request accepts.
fn filled(schema: &Value) -> Value {
    if let Some(first) = schema["anyOf"].get(0) {
        return filled(first);
    }
    if let Some(first) = schema["enum"].get(0) {
        return first.clone();
    }
    match schema["type"].as_str() {
        Some("object") => schema["properties"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, property)| (name.clone(), filled(property)))
            .collect::<serde_json::Map<_, _>>()
            .into(),
        Some("array") => json!([filled(&schema["items"])]),
        Some("number" | "integer") => json!(1),
        _ => json!("text"),
    }
}

fn answer(seen: &Seen) -> Reply {
    if seen.path.ends_with("/models") {
        return Reply::json(json!({"data": [{"id": "local-model"}]}));
    }
    let content = filled(&seen.body["response_format"]["json_schema"]["schema"]);
    Reply::json(json!({
        "model": "local-model",
        "choices": [{"finish_reason": "stop", "message": {"content": content.to_string()}}],
        "usage": {"prompt_tokens": 100, "completion_tokens": 10},
    }))
}

/// Labels written in the Pipeline: a run asks for each row.
const LABELS: &str = "
            taxonomy: {name: kinds, version: 1}
            labels: [{id: animal, description: An animal.}, {id: plant, description: A plant.}]";

/// Labels a model proposes from the rows.
const PROPOSED: &str = "
            taxonomy: {file: taxonomies/kinds.yaml}
            propose: {sample_size: 2, max_labels: 4, seed: 7}";

struct Project {
    dir: PathBuf,
    source: FakeVertex,
    model: FakeVertex,
}

impl Project {
    /// The source holds one row more at each request, so every run has a row to ask about.
    fn new(name: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("model-key-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let asked = AtomicUsize::new(0);
        let source = FakeVertex::start_with(Box::new(move |_, _| {
            let turn = asked.fetch_add(1, Ordering::SeqCst);
            Reply::json(
                (1..=turn + 2)
                    .map(|id| {
                        json!({"id": id, "name": format!("name {id}"),
                            "updated_at": format!("2026-06-{id:02}T00:00:00Z")})
                    })
                    .collect(),
            )
        }));
        let model = FakeVertex::start_with(Box::new(|seen, _| answer(seen)));
        let project = Self { dir, source, model };
        project.write(
            "manifests/items-api/manifest.yaml",
            &format!(
                "api_version: clyote/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: {}/
check: {{stream_names: [items]}}
streams:
  - name: items
    path: items
    primary_key: [id]
    records_path: []
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%dT%H:%M:%SZ\"
      start: \"2026-01-01T00:00:00Z\"
      start_param: since
    schema:
      type: object
      required: [id, name]
      properties:
        id: {{type: integer}}
        name: {{type: string}}
        updated_at: {{type: string, format: date-time}}
",
                project.source.endpoint
            ),
        );
        project.pipeline(LABELS);
        project
    }

    fn write(&self, relative: &str, text: &str) {
        let path = self.dir.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    }

    /// The Pipeline `items`, whose enrich stage `kinds` classifies each name with `taxonomy`.
    fn pipeline(&self, taxonomy: &str) {
        self.write(
            "pipelines/items/pipeline.yaml",
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: items
source:
  manifest: items-api
  network:
    allow_hosts: [127.0.0.1]
    insecure_http_hosts: [\"{}\"]
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  write_mode: append_deduped
streams:
  - name: items
    sync_mode: incremental
enrich:
  kinds:
    input: {{stream: items}}
    model:
      provider: chat_completions
      endpoint: {}/v1
      name: local-model
      api_key_secret: env:{KEY}
      pricing: {{input_text: 0.0, input_audio: 0.0, output: 0.0}}
    budget:
      max_tokens: 1000000
    outputs:
      items_enriched:
        primary_key: [id]
        operations:
          kind:
            kind: classification
            from: input.name{taxonomy}
",
                self.source.endpoint.trim_start_matches("http://"),
                self.model.endpoint
            ),
        );
    }

    /// Runs `clyote` with `args` in the project, with the key in no variable.
    fn clyote(&self, args: &[&str]) -> (Option<i32>, String) {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&self.dir)
            .env_remove(KEY)
            .stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        let output = command.output().expect("the binary starts");
        let mut said = String::from_utf8_lossy(&output.stdout).into_owned();
        said.push_str(&String::from_utf8_lossy(&output.stderr));
        (output.status.code(), said)
    }

    fn passes(&self, args: &[&str]) -> String {
        let (code, said) = self.clyote(args);
        assert_eq!(code, Some(0), "{args:?}: {said}");
        said
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The key is in `.env` alone. A run, a run of the part, `check` and `taxonomy propose` each send
/// it, though the run and the proposal build Pipelines of their own on the way to the model.
#[test]
fn a_model_key_in_dot_env_reaches_the_model_from_every_command() {
    let project = Project::new("present");
    project.write(".env", &format!("{KEY}={TOKEN}\n"));
    let sent = || {
        let seen = project.model.seen();
        assert!(seen.iter().all(|request| request.authorized), "{seen:?}");
        seen.len()
    };
    project.passes(&["run", "items"]);
    assert_eq!(sent(), 0);
    for args in [
        &["run", "items.kinds", "--with-enrich"][..],
        &["run", "items", "--with-enrich"],
        &["check", "items"],
    ] {
        let before = sent();
        project.passes(args);
        assert!(sent() > before, "{args:?}");
    }
    project.pipeline(PROPOSED);
    let before = sent();
    project.passes(&[
        "enrich",
        "taxonomy",
        "propose",
        "items.kinds",
        "--operation",
        "kind",
    ]);
    assert!(sent() > before);
}

/// With no key anywhere, each command says which one is missing before it calls anyone.
#[test]
fn a_model_key_that_is_nowhere_is_named_before_any_request() {
    let project = Project::new("absent");
    project.write(".env", "OTHER=1\n");
    for args in [
        &["run", "items", "--with-enrich"][..],
        &["run", "items.kinds", "--with-enrich"],
        &["check", "items"],
    ] {
        let (code, said) = project.clyote(args);
        assert_eq!(code, Some(2), "{args:?}: {said}");
        assert!(said.contains(&format!("env:{KEY}")), "{args:?}: {said}");
        assert!(said.contains("enrich.kinds.model.api_key_secret"), "{said}");
    }
    assert_eq!(project.source.seen().len(), 0);
    assert_eq!(project.model.seen().len(), 0);
}

/// A key that no header can carry is said for what it is, and nothing is sent to the model.
#[test]
fn a_model_key_that_no_header_can_carry_is_named_and_not_sent() {
    let project = Project::new("unsendable");
    project.write(".env", &format!("{KEY}=made-up-chavé\n"));
    let (code, said) = project.clyote(&["check", "items"]);
    assert_ne!(code, Some(0), "{said}");
    assert!(
        said.contains("holds a character that a header cannot carry"),
        "{said}"
    );
    assert!(!said.contains("made-up-chav"), "{said}");
    assert_eq!(project.model.seen().len(), 0);
}
