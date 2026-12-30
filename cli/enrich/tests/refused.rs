//! Answers of a model that no repeat of a row can pass, through the binary: a chat-completions
//! endpoint on loopback over a table that already holds good answers.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;

use std::path::{Path, PathBuf};

use fake_vertex::{FakeVertex, Reply, Seen};
use fixture::{Memo, ORIGIN_PIPELINE, World, view_rows};
use serde_json::{Value, json};

const PIPELINE: &str = "surveys-refused";
const TABLE: &str = "memo_notes";

/// A value the answer schema of a request accepts.
fn filled(schema: &Value) -> Value {
    if let Some(first) = schema["anyOf"].get(0) {
        return filled(first);
    }
    match schema["type"].as_str() {
        Some("object") => schema["properties"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, property)| (name.clone(), filled(property)))
            .collect::<serde_json::Map<_, _>>()
            .into(),
        _ => json!("text"),
    }
}

fn refusal(status: u16, error: Value) -> Reply {
    Reply {
        status,
        body: json!({ "error": error }).to_string(),
        headers: Vec::new(),
    }
}

/// `missing` is a model the server does not have, `brief` one whose context no text fits, and a
/// text that names `r-long` is too long for any model.
fn answer(seen: &Seen) -> Reply {
    let model = seen.body["model"].as_str().unwrap_or_default();
    let text = seen.body["messages"][1]["content"]
        .as_str()
        .unwrap_or_default();
    if model == "missing" {
        return refusal(404, json!({"message": "model \"missing\" not found"}));
    }
    if model == "brief" || text.contains("r-long") {
        return refusal(
            400,
            json!({"code": "context_length_exceeded", "param": "messages"}),
        );
    }
    let content = filled(&seen.body["response_format"]["json_schema"]["schema"]);
    Reply::json(json!({
        "model": model,
        "choices": [{"finish_reason": "stop", "message": {"content": content.to_string()}}],
        "usage": {"prompt_tokens": 100, "completion_tokens": 10},
    }))
}

/// A stage that reads the rows of the origin it has not committed yet and asks `model` for a
/// summary of each.
fn pipeline(world: &World, endpoint: &str, model: &str) -> PathBuf {
    world.write_manifest(
        "origin-view",
        &format!(
            "api_version: clyote/v1\nkind: clyote-view\norigin:\n  pipeline_id: {ORIGIN_PIPELINE}\n  path: {}\n  format: parquet\nstreams:\n  - name: survey_memos\n",
            world.origin().display()
        ),
    );
    let text = format!(
        r#"api_version: clyote/v1
kind: pipeline
id: {PIPELINE}
source:
  manifest: origin-view
destination:
  manifest: local
  config:
    path: {destination}
    format: parquet
streams:
  - name: survey_memos
    sync_mode: full_refresh
enrich:
  {PIPELINE}:
    input:
      stream: survey_memos
    model:
      provider: chat_completions
      endpoint: {endpoint}/v1
      name: {model}
      pricing:
        input_text: 1.0
        input_audio: 0.0
        output: 2.0
    budget:
      max_tokens: 1000000
    rate:
      max_concurrency: 1
    outputs:
      {TABLE}:
        primary_key: [memo_id]
        operations:
          summary:
            kind: summary
            from: input.memo_id
        schema:
          type: object
          required: [memo_id, _clyote_enrich_status]
          properties:
            memo_id:
              type: string
            summary:
              type: [string, "null"]
            _clyote_enrich_status:
              type: string
"#,
        destination = world.destination().display(),
    );
    let file = world.pipeline_file(PIPELINE);
    std::fs::write(&file, text).expect("write the pipeline");
    file
}

/// The committed state of the output table, as its bytes.
fn committed(destination: &Path) -> Vec<u8> {
    let pointer = clyote_core::commit::pointer_path(&format!("{PIPELINE}--{TABLE}"));
    std::fs::read(
        destination
            .join("_clyote/objects")
            .join(clyote_core::digest::sha256_hex(&pointer)),
    )
    .expect("the pointer of the table")
}

#[test]
fn an_answer_no_row_can_pass_leaves_the_table_and_says_what_to_do() {
    let world = World::new("refused");
    let memos = |ids: &[&str]| ids.iter().map(|id| Memo::stored(id)).collect::<Vec<_>>();
    world.publish_origin("origin-1", &memos(&["r00", "r01", "r02"]));
    let server = FakeVertex::start_with(Box::new(|seen, _| answer(seen)));
    let run = |model: &str, key: &str| {
        let file = pipeline(&world, &server.endpoint, model);
        world.run(&file, key)
    };
    let (code, first, stderr) = run("local-model", "key-1");
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert_eq!(first["provider_calls"], 3, "{first}");
    assert!(first.get("rows_failed").is_none(), "{first}");
    let good = committed(&world.destination());

    // A model the server does not have, over new rows: one call, and the table is as it was.
    world.publish_origin("origin-2", &memos(&["r03", "r04"]));
    let before = server.seen().len();
    let (code, refused, stderr) = run("missing", "key-2");
    assert_eq!(code, Some(3), "{refused} {stderr}");
    assert_eq!(refused["status"], "failed", "{refused}");
    assert_eq!(refused["code"], "ENR-MODEL-NOT-FOUND", "{refused}");
    assert_eq!(refused["retryable"], false, "{refused}");
    assert!(stderr.contains("`ollama pull missing`"), "{stderr}");
    assert_eq!(server.seen().len() - before, 1);
    assert_eq!(committed(&world.destination()), good);

    // Every row fails for a reason of its own: no success either.
    let (code, refused, stderr) = run("brief", "key-3");
    assert_eq!(code, Some(3), "{refused} {stderr}");
    assert_eq!(refused["code"], "ENR-ROWS-ALL-FAILED", "{refused}");
    assert_eq!(committed(&world.destination()), good);

    // Nothing was committed, so the rows are still to do: a model that answers gets both.
    let (code, taken, stderr) = run("local-model", "key-4");
    assert_eq!(code, Some(0), "{taken} {stderr}");
    assert_eq!(taken["provider_calls"], 2, "{taken}");

    // The answers paid for before the refusals are still there: the first rows, read again.
    world.publish_origin("origin-3", &memos(&["r00", "r01", "r02"]));
    let (code, again, stderr) = run("local-model", "key-5");
    assert_eq!(code, Some(0), "{again} {stderr}");
    assert_eq!(again["provider_calls"], 0, "{again}");

    // One bad row among good ones is committed as failed, and the run says how many.
    world.publish_origin("origin-4", &memos(&["r05", "r-long"]));
    let (code, some, stderr) = run("local-model", "key-6");
    assert_eq!(code, Some(0), "{some} {stderr}");
    assert_eq!(some["status"], "succeeded", "{some}");
    assert_eq!(some["rows_failed"], 1, "{some}");
    let rows = view_rows(&world.destination(), &format!("{PIPELINE}--{TABLE}"), TABLE);
    assert!(
        rows.iter()
            .any(|row| row["memo_id"] == "r-long" && row["_clyote_enrich_status"] == "failed"),
        "{rows:?}"
    );

    // Nothing listens at the address: the run says so, and the table stays as it was.
    let kept = committed(&world.destination());
    world.publish_origin("origin-5", &memos(&["r06"]));
    // Port 1, because a port that was free a moment ago can be the server of a test beside this one.
    let file = pipeline(&world, "http://127.0.0.1:1/v1", "other-model");
    let (code, refused, stderr) = world.run(&file, "key-7");
    assert_ne!(code, Some(0), "{refused} {stderr}");
    assert_eq!(refused["code"], "ENR-MODEL-UNREACHABLE", "{refused}");
    assert_eq!(refused["retryable"], true, "{refused}");
    assert!(stderr.contains("`ollama serve`"), "{stderr}");
    assert_eq!(committed(&world.destination()), kept);
}

/// The stage's time limit ends while a request is at the model, which answers after the lease of
/// the run has lapsed too: the run names the limit, not another run, and keeps both answers.
#[test]
fn a_run_that_reaches_its_time_limit_says_so_and_keeps_the_answers() {
    let world = World::new("out-of-time");
    let memos: Vec<_> = ["r00", "r01"].iter().map(|id| Memo::stored(id)).collect();
    world.publish_origin("origin-1", &memos);
    let server = FakeVertex::start_with(Box::new(|seen, asked| {
        // The second request is held past the time limit of 31 seconds, the least a stage with one
        // table commits within: 30 are held back.
        if asked == 1 {
            std::thread::sleep(std::time::Duration::from_secs(36));
        }
        answer(seen)
    }));
    let file = pipeline(&world, &server.endpoint, "slow-model");
    let unbounded = std::fs::read_to_string(&file).expect("read the pipeline");
    let bounded = unbounded.replace(
        "    rate:\n",
        "    limits:\n      deadline_seconds: 31\n    rate:\n",
    );
    assert_ne!(bounded, unbounded);
    std::fs::write(&file, bounded).expect("write the pipeline");
    let (code, late, stderr) = world.run(&file, "key-1");
    assert_eq!(code, Some(3), "{late} {stderr}");
    assert_eq!(late["code"], "CLY-EXECUTION-DEADLINE", "{late} {stderr}");
    let said = late["message"].as_str().unwrap_or_default();
    assert!(
        said.contains(&format!("enrich.{PIPELINE}.limits.deadline_seconds")),
        "{late} {stderr}"
    );
    assert!(said.contains("kept in the result cache"), "{late}");
    assert!(stderr.contains("deadline_exceeded"), "{stderr}");
    assert!(!stderr.contains("lease_lost"), "{stderr}");

    std::fs::write(&file, unbounded).expect("write the pipeline");
    let (code, next, stderr) = world.run(&file, "key-2");
    assert_eq!(code, Some(0), "{next} {stderr}");
    assert_eq!(next["provider_calls"], 0, "{next}");
    assert_eq!(server.seen().len(), 2);
}
