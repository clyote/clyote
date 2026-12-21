//! `clyote run` over one Pipeline that extracts, transforms and enriches: a source served on the
//! loopback address, a local directory and the fake model.

#[path = "../../enrich/tests/support/fake_vertex.rs"]
mod fake_vertex;
#[path = "../../enrich/tests/support/responder.rs"]
mod responder;

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

use fake_vertex::{FakeVertex, Reply};
use responder::{Script, generate_calls};
use serde_json::{Value, json};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

/// A bundle in a directory of the test, with the source it extracts and the model it calls.
struct Bundle {
    dir: PathBuf,
    source: FakeVertex,
    model: FakeVertex,
}

/// The enrich stage's table schema, when the stage declares one.
const DECLARED: &str = "
        schema:
          type: object
          required: [id, kind_taxonomy_version, _clyote_enrich_status]
          properties:
            id: {type: integer}
            kind: {type: integer}
            kind_taxonomy_version: {type: [string, \"null\"]}
            _clyote_enrich_status: {type: string}";

impl Bundle {
    /// The source answers its two rows once, then nothing: a later run finds nothing new.
    fn new(name: &str, sql: &str, name_type: &str, enrich_schema: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("stages-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let asked = AtomicUsize::new(0);
        let source = FakeVertex::start_with(Box::new(move |_, _| {
            Reply::json(if asked.fetch_add(1, Ordering::SeqCst) == 0 {
                json!([
                    {"id": 1, "name": "bulbasaur", "updated_at": "2026-06-01T00:00:00Z"},
                    {"id": 2, "name": "ivysaur", "updated_at": "2026-06-02T00:00:00Z"},
                ])
            } else {
                json!([])
            })
        }));
        let (model, _) = responder::start(Script::default());
        let write = |relative: &str, text: String| {
            let path = dir.join(relative);
            std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
            std::fs::write(path, text).expect("write");
        };
        write(
            "manifests/items-api/manifest.yaml",
            format!(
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
        updated_at: {{type: string}}
",
                source.endpoint
            ),
        );
        write("pipelines/items/sql/species.sql", sql.to_owned());
        write(
            "pipelines/items/pipeline.yaml",
            format!(
                "api_version: clyote/v1
kind: pipeline
id: items
source: {{manifest: items-api}}
destination:
  manifest: local
  config:
    path: {}
    format: parquet
output:
  write_mode: append
streams:
  - name: items
    sync_mode: incremental
transform:
  species-stage:
    inputs: [{{stream: items}}]
    outputs:
      species:
        sql: sql/species.sql
        primary_key: [id]
        schema:
          type: object
          required: [id, name]
          properties:
            id: {{type: integer}}
            name: {{type: {name_type}}}
enrich:
  species-notes:
    input: {{pipeline: species-stage--species, stream: species}}
    model:
      provider: vertex
      project: example-project
      location: us-central1
      name: gemini-2.5-flash
      thinking_budget: 0
      endpoint: {}
      pricing: {{input_text: 0.30, input_audio: 1.00, output: 2.50}}
    budget:
      max_tokens: 5000000
      period: month
    outputs:
      species_notes:
        primary_key: [id]
        operations:
          kind:
            kind: classification
            from: input.name
            taxonomy: {{name: species-notes, version: 1}}
            labels: [{{id: animal, description: An animal.}}, {{id: plant, description: A plant.}}]
            on_version_change: new_items_only{enrich_schema}
",
                dir.join("data").display(),
                model.endpoint
            ),
        );
        Self { dir, source, model }
    }

    /// Runs `clyote` with `args` over the Pipeline and returns the exit code, standard output and
    /// standard error.
    fn clyote(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let mut all = args.to_vec();
        all.extend(["--pipeline", "pipelines/items/pipeline.yaml"]);
        self.typed(&all)
    }

    /// Runs `clyote` with `args` as they are, in the bundle.
    fn typed(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&self.dir)
            .stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        let output = command.output().expect("the binary starts");
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    /// `clyote run --json` with the key `key` and `more`, and its one result object.
    fn run(&self, key: &str, more: &[&str]) -> (Option<i32>, Value, String) {
        let mut args = vec!["run", "--json", "--idempotency-key", key];
        args.extend(more);
        let (code, stdout, stderr) = self.clyote(&args);
        let result = stdout
            .lines()
            .rev()
            .find_map(|line| serde_json::from_str::<Value>(line).ok())
            .unwrap_or(Value::Null);
        (code, result, stderr)
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Each stage of a result, by id and status.
fn statuses(result: &Value) -> Vec<(&str, &str)> {
    result["stages"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|stage| {
            (
                stage["stage"].as_str().unwrap_or_default(),
                stage["status"].as_str().unwrap_or_default(),
            )
        })
        .collect()
}

#[test]
fn run_extracts_and_transforms_and_enriches_only_when_told() {
    let bundle = Bundle::new("all", "SELECT id, name FROM items", "string", "");
    let (code, first, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert_eq!(
        statuses(&first),
        [("species-stage", "succeeded"), ("species-notes", "pending")],
        "{first} {stderr}"
    );
    assert_eq!(generate_calls(&bundle.model), 0);

    // The same key extracts nothing again and reuses the transform; the model is called once a row.
    let (code, enriched, stderr) = bundle.run("key-1", &["--with-enrich"]);
    assert_eq!(code, Some(0), "{enriched} {stderr}");
    assert_eq!(enriched["reused"], true, "{enriched}");
    assert_eq!(enriched["stages"][0]["reused"], true, "{enriched}");
    assert_eq!(
        statuses(&enriched)[1],
        ("species-notes", "succeeded"),
        "{enriched} {stderr}"
    );
    assert_eq!(generate_calls(&bundle.model), 2, "{enriched}");

    let (code, again, stderr) = bundle.run("key-1", &["--with-enrich"]);
    assert_eq!(code, Some(0), "{again} {stderr}");
    assert_eq!(again["stages"][1]["reused"], true, "{again}");
    assert_eq!(generate_calls(&bundle.model), 2, "{again}");

    // A run that extracts nothing new: each stage has read the last commit.
    let (code, idle, stderr) = bundle.run("key-2", &["--with-enrich"]);
    assert_eq!(code, Some(0), "{idle} {stderr}");
    assert_eq!(idle["stages"][0]["idle"], true, "{idle}");
    assert_eq!(idle["stages"][1]["idle"], true, "{idle}");
    assert_eq!(generate_calls(&bundle.model), 2, "{idle}");

    let (code, stdout, stderr) = bundle.clyote(&["status"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(
        stdout.contains("Stage species-stage (transform): last run "),
        "{stdout}"
    );
    assert!(
        stdout.contains("Stage species-notes (enrich): last run "),
        "{stdout}"
    );
}

#[test]
fn a_run_without_the_flag_names_the_enrich_stage_it_left() {
    let bundle = Bundle::new("pending", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.clyote(&["run"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(
        stdout.contains("Not run: enrich stage species-notes"),
        "{stdout}"
    );
    assert!(stdout.contains("--plan --stage species-notes"), "{stdout}");

    let (code, alone, stderr) = bundle.run("key-2", &["--no-stages"]);
    assert_eq!(code, Some(0), "{alone} {stderr}");
    assert!(alone.get("stages").is_none(), "{alone}");
}

#[test]
fn a_failed_stage_leaves_the_extraction_committed_and_says_how_to_run_it_again() {
    // It plans, and fails on the rows: a name is no integer.
    let bundle = Bundle::new(
        "failed",
        "SELECT id, CAST(name AS BIGINT) AS name FROM items",
        "integer",
        "",
    );
    let (code, result, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert_eq!(result["code"], "CLY-RUN-STAGE-FAILED", "{result}");
    assert_eq!(result["status"], "succeeded", "{result}");
    assert_eq!(
        statuses(&result)[0],
        ("species-stage", "failed"),
        "{result}"
    );
    assert!(
        stderr.contains("The extraction committed and is not undone.")
            && stderr.contains("clyote run ")
            && stderr.contains("--stage species-stage"),
        "{stderr}"
    );
    let (code, stdout, stderr) = bundle.clyote(&["status"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(stdout.contains("succeeded"), "{stdout}");
}

#[test]
fn a_wrong_type_in_an_enrich_stage_is_refused_before_any_request() {
    let bundle = Bundle::new("wrong", "SELECT id, name FROM items", "string", DECLARED);
    let (code, _, stderr) = bundle.clyote(&["validate"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("ENR-STREAM-SCHEMA-TYPE-MISMATCH")
            && stderr.contains("column `kind`: declared integer, written as string"),
        "{stderr}"
    );
    let (code, result, stderr) = bundle.run("key-1", &["--with-enrich"]);
    assert_eq!(code, Some(2), "{result} {stderr}");
    assert!(bundle.source.seen().is_empty(), "{stderr}");
    assert!(bundle.model.seen().is_empty(), "{stderr}");
}

#[test]
fn a_plan_of_a_run_sends_nothing_and_writes_nothing() {
    let bundle = Bundle::new("plan", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.clyote(&["run", "--plan", "--json"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let plan: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(plan["plan"], true, "{plan}");
    assert_eq!(plan["stages"][0]["stage"], "species-stage", "{plan}");
    assert_eq!(plan["stages"][1]["stage"], "species-notes", "{plan}");
    assert_eq!(
        plan["stages"][1]["ceiling"]["max_tokens"], 5_000_000,
        "{plan}"
    );
    assert!(bundle.source.seen().is_empty(), "{stderr}");
    assert!(bundle.model.seen().is_empty(), "{stderr}");
    assert!(!bundle.dir.join("data").exists(), "{stderr}");
}

#[test]
fn one_stage_is_run_shown_sampled_and_asked_for_its_status() {
    let bundle = Bundle::new("one", "SELECT id, name FROM items", "string", "");
    let (code, first, stderr) = bundle.run("key-1", &["--no-stages"]);
    assert_eq!(code, Some(0), "{first} {stderr}");
    let requests = bundle.source.seen().len();

    let (code, stdout, stderr) = bundle.clyote(&["sample", "--stage", "species-stage"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(stdout.contains("bulbasaur"), "{stdout}");
    assert!(stdout.contains("Nothing was written."), "{stdout}");

    let (code, alone, stderr) = bundle.run("key-2", &["--stage", "species-stage"]);
    assert_eq!(code, Some(0), "{alone} {stderr}");
    assert_eq!(
        statuses(&alone),
        [("species-stage", "succeeded")],
        "{alone}"
    );
    assert_eq!(bundle.source.seen().len(), requests, "{stderr}");

    let (code, status, stderr) = bundle.clyote(&["status", "--stage", "species-stage", "--json"]);
    assert_eq!(code, Some(0), "{status} {stderr}");
    let status: Value = serde_json::from_str(status.trim()).expect("one object");
    assert_eq!(status["stages"][0]["stage"], "species-stage", "{status}");
    assert!(status["stages"][0]["last_run"].is_object(), "{status}");

    let (code, shown, stderr) = bundle.typed(&[
        "show",
        "pipeline",
        "pipelines/items/pipeline.yaml",
        "--stage",
        "species-stage",
    ]);
    assert_eq!(code, Some(0), "{shown} {stderr}");
    assert!(shown.contains("species"), "{shown}");

    let (code, _, stderr) = bundle.clyote(&["run", "--stage", "species-notes"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("add --with-enrich, or --plan"), "{stderr}");
    let (code, _, stderr) = bundle.clyote(&["sample", "--stage", "species-notes"]);
    assert_eq!(code, Some(2), "{stderr}");
    let (code, _, stderr) = bundle.clyote(&["run", "--stage", "nothing"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("has no stage nothing"), "{stderr}");
    assert!(bundle.model.seen().is_empty(), "{stderr}");
}

/// A value the answer schema of a chat-completions request accepts.
fn filled(schema: &Value) -> Value {
    if let Some(first) = schema["anyOf"].get(0).or_else(|| schema["enum"].get(0)) {
        return if first.is_object() {
            filled(first)
        } else {
            first.clone()
        };
    }
    match schema["type"].as_str() {
        Some("object") => schema["properties"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, property)| (name.clone(), filled(property)))
            .collect::<serde_json::Map<_, _>>()
            .into(),
        Some("array") => json!([]),
        Some("number" | "integer") => json!(1),
        Some("boolean") => json!(false),
        _ => json!("text"),
    }
}

#[test]
fn an_enrich_stage_runs_against_a_chat_completions_endpoint() {
    let bundle = Bundle::new("chat", "SELECT id, name FROM items", "string", "");
    let chat = FakeVertex::start_with(Box::new(|seen, _| {
        let answer = filled(&seen.body["response_format"]["json_schema"]["schema"]);
        Reply::json(json!({
            "model": "local-model-001",
            "choices": [{"finish_reason": "stop", "message": {"content": answer.to_string()}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 10},
        }))
    }));
    let path = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&path).expect("the pipeline");
    let start = text.find("    model:\n").expect("the model block");
    let end = text.find("    budget:\n").expect("the budget block");
    let model = format!(
        "    model:
      provider: chat_completions
      endpoint: {}/v1
      name: local-model
      pricing: {{input_text: 0.30, input_audio: 0, output: 2.50}}
",
        chat.endpoint
    );
    std::fs::write(&path, format!("{}{model}{}", &text[..start], &text[end..])).expect("write");

    let (code, result, stderr) = bundle.run("key-1", &["--with-enrich"]);

    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        statuses(&result)[1],
        ("species-notes", "succeeded"),
        "{result} {stderr}"
    );
    assert_eq!(chat.seen().len(), 2);
    assert!(
        chat.seen()
            .iter()
            .all(|seen| seen.path == "/v1/chat/completions")
    );
    assert!(bundle.model.seen().is_empty());
}

#[test]
fn the_old_words_of_a_stage_answer_with_the_new_command() {
    let bundle = Bundle::new("old", "SELECT id, name FROM items", "string", "");
    for (old, new) in [
        (["transform", "run"], "`transform run` is now `run --stage`"),
        (["enrich", "plan"], "`enrich plan` is now `run --plan`"),
    ] {
        let (code, _, stderr) = bundle.clyote(&old);
        assert_eq!(code, Some(64), "{stderr}");
        assert!(stderr.contains(new), "{stderr}");
    }
    assert!(bundle.source.seen().is_empty());
}

#[test]
fn the_extract_and_transform_example_validates() {
    let example =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docs/examples/pokeapi-transform");
    let output = Command::new(BINARY)
        .args(["validate", "--pipeline", "pipelines/pokeapi/pipeline.yaml"])
        .current_dir(example)
        .stdin(Stdio::null())
        .output()
        .expect("the binary starts");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{stdout} {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout.contains("Stage species (transform): valid."),
        "{stdout}"
    );
}
