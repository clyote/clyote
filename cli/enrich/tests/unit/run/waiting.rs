//! Rows that wait for a taxonomy are classified by the first run after the approval, over a local
//! destination and a fake model, in this process.
#![allow(clippy::duplicate_mod)]

use std::path::Path;
use std::sync::atomic::Ordering;

use clyote_core::commit::CommitControlPort;
use clyote_core::execution::NeverCancelled;
use clyote_local::LocalObjectStore;
use clyote_runtime::result::Console;
use serde_json::{Value, json};

use super::*;
use crate::run::{RunArgs, execute};
use crate::store::ResultStore;

#[path = "../../support/fake_vertex.rs"]
mod fake_vertex;
#[path = "../../support/fixture.rs"]
mod fixture;
#[path = "../../support/responder.rs"]
mod responder;

use fixture::{Memo, Ops, Settings, World, view_rows};
use responder::Script;

const TAXONOMY: &str = "api_version: enrich/v1
kind: taxonomy
name: growth-topic
version: 1
status: approved
approved:
  by: owner
  at: 2026-11-01T00:00:00Z
labels:
  - id: permit_card
    description: Permit card questions.
  - id: cabinet_issue
    description: Cabinet or drawer breakdown.
";

#[derive(Default)]
struct Printed {
    out: Vec<String>,
    err: Vec<String>,
}

impl Console for Printed {
    fn out(&mut self, line: &str) {
        self.out.push(line.to_owned());
    }
    fn err(&mut self, line: &str) {
        self.err.push(line.to_owned());
    }
    fn err_raw(&mut self, text: &str) {
        self.err.push(text.to_owned());
    }
}

fn run(pipeline: &Path, key: &str, json: bool) -> (u8, Printed) {
    let args = RunArgs {
        pipeline: Some(pipeline.to_owned()),
        idempotency_key: Some(key.to_owned()),
        json,
        max_runs: 1,
        ..RunArgs::default()
    };
    let mut printed = Printed::default();
    let code = execute(&args, &NeverCancelled, &mut printed);
    (code, printed)
}

/// The JSON result of a run that succeeds.
fn result(pipeline: &Path, key: &str) -> Value {
    let (code, printed) = run(pipeline, key, true);
    assert_eq!(code, 0, "{:?} {:?}", printed.out, printed.err);
    serde_json::from_str(printed.out.last().expect("a result")).expect("a JSON result")
}

fn world(name: &str) -> World {
    crate::documents::register();
    let world = World::new(name);
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    world
}

fn approve(world: &World) {
    let dir = world.dir.join("taxonomies");
    std::fs::create_dir_all(&dir).expect("create the taxonomy directory");
    std::fs::write(dir.join("growth-topic.yaml"), TAXONOMY).expect("write the taxonomy");
}

fn labels(world: &World, stage: &str) -> Vec<bool> {
    view_rows(
        &world.destination(),
        &format!("{stage}--memo_enrichment"),
        "memo_enrichment",
    )
    .iter()
    .map(|row| row["growth_topic"].is_string())
    .collect()
}

/// The records of the stage's destination, as a run reads them.
fn results(world: &World) -> ResultStore<LocalObjectStore> {
    let store = LocalObjectStore::new(world.destination()).expect("the destination");
    ResultStore::new(store, "")
}

fn record_text(world: &World, stage: &str) -> (String, u64) {
    results(world)
        .read_versioned(&path(stage))
        .expect("read the record")
        .expect("a record")
}

fn record(world: &World, stage: &str) -> Value {
    serde_json::from_str(&record_text(world, stage).0).expect("a JSON record")
}

/// Whether the destination holds a commit pointer of `pipeline`.
fn committed(world: &World, pipeline: &str) -> bool {
    let pointer = clyote_core::commit::pointer_path(pipeline);
    let store = LocalObjectStore::open_existing(world.destination());
    store.is_ok_and(|mut store| {
        store
            .read(&pointer, std::time::Duration::from_secs(5))
            .expect("read the pointer")
            .is_some()
    })
}

/// The classification waits beside operations that run: their rows are written, and the first run
/// after the approval fills the classification of all of them, paying for that call alone.
#[test]
fn rows_that_waited_are_classified_by_the_first_run_after_the_approval() {
    let stage = "surveys-late";
    let world = world("late");
    let (fake, generated) = responder::start(Script::default());
    let mut settings = Settings::new(stage, &fake.endpoint);
    settings.ops = Ops::SmartWaiting;
    let pipeline = world.write_pipeline(&settings);

    let first = result(&pipeline, "key-1");
    assert_eq!(first["status"], "waiting_for_taxonomy", "{first}");
    assert_eq!(first["rows_waiting"], 2, "{first}");
    world.publish_origin("origin-2", &[Memo::stored("r3")]);
    let second = result(&pipeline, "key-2");
    assert_eq!(second["rows_waiting"], 3, "{second}");
    assert_eq!(second["items"], 1, "{second}");
    assert_eq!(labels(&world, stage), [false, false, false]);
    assert_eq!(
        record(&world, stage)["operations"],
        json!(["memo_enrichment.growth_topic"])
    );

    approve(&world);
    let before = generated.load(Ordering::SeqCst);
    let third = result(&pipeline, "key-3");
    assert_eq!(third["status"], "succeeded", "{third}");
    assert_eq!(third["items"], 3, "{third}");
    assert_eq!(generated.load(Ordering::SeqCst) - before, 3, "{third}");
    assert_eq!(labels(&world, stage), [true, true, true]);
    assert_eq!(record(&world, stage)["operations"], json!([]));

    let fourth = result(&pipeline, "key-4");
    assert_eq!(fourth["items"], 0, "{fourth}");
}

/// A run that stops before its commit has its record already; a crash after the commit of the
/// catching-up run, before the record is cleared, reads once more and pays nothing.
#[test]
fn a_crash_on_either_side_of_the_commit_leaves_no_row_empty() {
    let stage = "surveys-crash";
    let world = world("crash");
    let script = Script::default();
    let fail = script.fail_status.clone();
    let (fake, generated) = responder::start(script);
    let mut settings = Settings::new(stage, &fake.endpoint);
    settings.ops = Ops::SmartWaiting;
    let pipeline = world.write_pipeline(&settings);

    fail.store(503, Ordering::SeqCst);
    let (code, printed) = run(&pipeline, "key-1", true);
    assert_eq!(code, 3, "{:?} {:?}", printed.out, printed.err);
    assert_eq!(
        record(&world, stage)["operations"],
        json!(["memo_enrichment.growth_topic"]),
        "written before the commit"
    );
    fail.store(0, Ordering::SeqCst);
    result(&pipeline, "key-2");
    let (uncleared, _) = record_text(&world, stage);

    approve(&world);
    result(&pipeline, "key-3");
    assert_eq!(labels(&world, stage), [true, true]);
    // As if the process had died before it cleared the record.
    let (_, generation) = record_text(&world, stage);
    results(&world)
        .swap_object(&path(stage), Some(generation), &uncleared)
        .expect("restore the record")
        .expect("nothing else writes");
    let before = generated.load(Ordering::SeqCst);
    let again = result(&pipeline, "key-4");
    assert_eq!(again["items"], 2, "{again}");
    assert_eq!(generated.load(Ordering::SeqCst), before, "{again}");
    assert_eq!(labels(&world, stage), [true, true]);
    assert_eq!(record(&world, stage)["operations"], json!([]));
}

/// A stage whose only operation waits reads nothing, writes nothing and keeps its position, and
/// says before the approval that the run after it is over the item limit.
#[test]
fn a_stage_with_nothing_to_run_does_not_read_and_names_the_limit_beforehand() {
    let stage = "surveys-blocked";
    let world = world("blocked");
    let (fake, generated) = responder::start(Script::default());
    let mut settings = Settings::new(stage, &fake.endpoint);
    settings.ops = Ops::SmartWaiting;
    settings.max_items_per_run = Some(1);
    let pipeline = world.write_pipeline(&settings);
    classification_alone(&pipeline);

    let first = result(&pipeline, "key-1");
    assert_eq!(first["status"], "waiting_for_taxonomy", "{first}");
    assert_eq!(first["rows_waiting"], 2, "{first}");
    assert_eq!(first["outputs"], json!([]), "{first}");
    assert!(
        !committed(&world, stage),
        "the input's position is not written"
    );
    assert!(!committed(&world, &format!("{stage}--memo_enrichment")));
    let (code, printed) = run(&pipeline, "key-2", false);
    assert_eq!(code, 0, "{:?}", printed.err);
    let said = printed.out.join("\n");
    assert!(said.contains("2 row(s) wait"), "{said}");
    assert!(
        said.contains("max_items_per_run (1): set it to at least 2"),
        "{said}"
    );
    assert!(said.contains("enrich taxonomy approve"), "{said}");
    assert_eq!(generated.load(Ordering::SeqCst), 0);

    approve(&world);
    let (code, printed) = run(&pipeline, "key-3", true);
    assert_eq!(code, 3, "{:?} {:?}", printed.out, printed.err);
    settings.max_items_per_run = Some(2);
    let pipeline = world.write_pipeline(&settings);
    classification_alone(&pipeline);
    let after = result(&pipeline, "key-4");
    assert_eq!(after["items"], 2, "{after}");
    assert_eq!(labels(&world, stage), [true, true]);
}

/// Leaves the classification as the one operation, over a column of the input.
fn classification_alone(pipeline: &Path) {
    let text = std::fs::read_to_string(pipeline).expect("read the pipeline");
    let (head, rest) = text.split_once("operations:\n").expect("the operations");
    let (_, schema) = rest.split_once("schema:\n").expect("the schema");
    let schema: String = schema
        .split_inclusive('\n')
        .filter(|line| {
            let property = line.trim_start();
            !["transcript:", "summary:", "sentiment:", "sentiment_score:"]
                .iter()
                .any(|name| property.starts_with(name))
        })
        .collect();
    let operations = "          growth_topic:
            kind: classification
            from: input.memo_id
            taxonomy: {file: taxonomies/growth-topic.yaml}
";
    std::fs::write(
        pipeline,
        format!("{head}operations:\n{operations}        schema:\n{schema}"),
    )
    .expect("write the pipeline");
}

/// The record keeps where the waiting began, and loses an operation only when nothing wrote it
/// since the run that caught up read it.
#[test]
fn the_record_keeps_its_start_and_is_cleared_only_as_read() {
    let store = ResultStore::new(crate::plan::Overlay::fresh(), "");
    let names = |names: &[&str]| -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    };
    let start: BTreeMap<String, Value> = [("memos".to_owned(), json!({"token": "1"}))].into();
    let later: BTreeMap<String, Value> = [("memos".to_owned(), json!({"token": "2"}))].into();
    let (first, _) = mark(&store, "stage", &names(&["t.a"]), &start).expect("mark");
    let (second, generation) = mark(&store, "stage", &names(&["t.b"]), &later).expect("mark");
    assert_eq!(first.from, start);
    assert_eq!(second.from, start);
    assert_eq!(second.operations, names(&["t.a", "t.b"]));

    mark(&store, "stage", &names(&["t.b"]), &later).expect("another run");
    settle(&store, "stage", generation, &second, &names(&["t.b"])).expect("settle");
    let (kept, generation) = read(&store, "stage").expect("read");
    assert_eq!(kept.operations, names(&["t.a", "t.b"]));
    settle(
        &store,
        "stage",
        generation.expect("a record"),
        &kept,
        &names(&["t.b"]),
    )
    .expect("settle");
    let (left, _) = read(&store, "stage").expect("read");
    assert_eq!(left.operations, names(&["t.b"]));
    assert_eq!(left.from, start);
}

/// The run loads the documents a second time: a table that declares no schema gets the derived one
/// there too, not only in the check before it.
#[test]
fn a_stage_that_declares_no_schema_runs() {
    let world = world("no-schema");
    let (fake, generated) = responder::start(Script::default());
    let input = world.dir.join("notes");
    std::fs::create_dir_all(&input).expect("the input directory");
    std::fs::write(
        input.join("notes.jsonl"),
        "{\"id\":\"r1\",\"note\":\"a cat\"}\n{\"id\":\"r2\",\"note\":\"a fern\"}\n",
    )
    .expect("write the input");
    world.write_manifest(
        "note-files",
        &format!(
            "api_version: clyote/v1
kind: files
format: jsonl
streams:
  - name: notes
    path: file://{}/
    primary_key: [id]
    columns:
      - {{name: id, type: string, nullable: false}}
      - {{name: note, type: string}}
",
            input.display()
        ),
    );
    let pipeline = world.pipeline_file("species-notes");
    std::fs::write(
        &pipeline,
        format!(
            "api_version: clyote/v1
kind: pipeline
id: species-notes
source:
  manifest: note-files
destination:
  manifest: local
  config:
    path: {}
    format: parquet
streams:
  - name: notes
    sync_mode: incremental
enrich:
  species-notes:
    input: {{stream: notes}}
    model:
      provider: vertex
      project: example-project
      location: us-central1
      name: example-model
      thinking_budget: 0
      endpoint: {}
      pricing: {{input_text: 0.30, input_audio: 1.00, output: 2.50}}
    budget:
      max_tokens: 5000000
      period: month
    outputs:
      note_kinds:
        primary_key: [id]
        operations:
          kind:
            kind: classification
            from: input.note
            taxonomy: {{name: species-notes, version: 1}}
            labels: [{{id: animal, description: An animal.}}, {{id: plant, description: A plant.}}]
            on_version_change: new_items_only
",
            world.destination().display(),
            fake.endpoint
        ),
    )
    .expect("write the pipeline");

    let ran = result(&pipeline, "key-1");

    assert_eq!(ran["status"], "succeeded", "{ran}");
    assert_eq!(ran["items"], 2, "{ran}");
    assert_eq!(generated.load(Ordering::SeqCst), 2, "{ran}");
}

/// A backfill that stops at a token limit publishes nothing; its answers are cached. The next one
/// writes those rows too, so no row is left without the field.
#[test]
fn a_backfill_after_one_that_stopped_leaves_no_field_empty() {
    let stage = "surveys-tone";
    let world = world("tone");
    let (fake, generated) = responder::start(Script::default());
    let mut settings = Settings::new(stage, &fake.endpoint);
    settings.ops = Ops::Summaries;
    let pipeline = world.write_pipeline(&settings);
    let write = |max_tokens: u64, tone: bool| {
        let (fields, property) = if tone {
            (
                "            fields:\n              tone: {type: string, enum: [calm, upset]}\n",
                "            analysis_tone: {type: [string, \"null\"]}\n",
            )
        } else {
            ("", "")
        };
        let text = format!(
            "api_version: clyote/v1
kind: pipeline
id: {stage}
source:
  manifest: origin-view
destination:
  manifest: local
  config:
    path: {}
    format: parquet
streams:
  - name: survey_memos
    sync_mode: incremental
enrich:
  {stage}:
    input: {{stream: survey_memos}}
    model:
      provider: vertex
      project: example-project
      location: us-central1
      name: gemini-2.5-flash
      thinking_budget: 0
      endpoint: {}
      pricing: {{input_text: 0.30, input_audio: 1.00, output: 2.50}}
    rate:
      max_concurrency: 1
    budget:
      max_tokens: {max_tokens}
      period: day
    outputs:
      memo_enrichment:
        primary_key: [survey_id, memo_id]
        order_by: _clyote_enrich_enriched_at
        operations:
          analysis:
            kind: analysis
            from: audio
            automatic: [summary]
{fields}        schema:
          type: object
          required: [survey_id, memo_id, _clyote_enrich_status]
          properties:
            survey_id: {{type: string}}
            memo_id: {{type: string}}
            analysis_summary: {{type: [string, \"null\"]}}
{property}            _clyote_enrich_status: {{type: string}}
            _clyote_enrich_enriched_at: {{type: string, format: date-time}}
",
            world.destination().display(),
            fake.endpoint
        );
        std::fs::write(&pipeline, text).expect("write the pipeline");
    };
    let backfill = |key: &str| {
        let args = RunArgs {
            pipeline: Some(pipeline.clone()),
            idempotency_key: Some(key.to_owned()),
            json: true,
            max_runs: 1,
            backfill: vec!["tone".to_owned()],
            ..RunArgs::default()
        };
        let mut printed = Printed::default();
        let code = execute(&args, &NeverCancelled, &mut printed);
        assert_eq!(code, 0, "{:?} {:?}", printed.out, printed.err);
        serde_json::from_str::<Value>(printed.out.last().expect("a result")).expect("JSON")
    };

    write(1_000_000_000, false);
    assert_eq!(result(&pipeline, "key-1")["status"], "succeeded");

    // The day's 2,200 billed tokens, and room to reserve one call of about 8,300 but not two.
    write(11_450, true);
    let stopped = backfill("backfill-1");
    assert_eq!(stopped["status"], "limit_reached", "{stopped}");
    assert_eq!(generated.load(Ordering::SeqCst), 3, "{stopped}");

    write(1_000_000_000, true);
    let filled = backfill("backfill-2");
    assert_eq!(filled["status"], "succeeded", "{filled}");
    assert_eq!(filled["items"], 2, "{filled}");
    assert_eq!(generated.load(Ordering::SeqCst), 4, "{filled}");
    let rows = view_rows(
        &world.destination(),
        &format!("{stage}--memo_enrichment"),
        "memo_enrichment",
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(
        rows.iter().all(|row| row["analysis_tone"].is_string()),
        "{rows:?}"
    );
}

/// The command `propose` ends with names the file it wrote.
#[test]
fn the_approve_command_names_the_draft_file() {
    let said = approve_command(
        Some(std::path::Path::new("p.yaml")),
        Some("tag"),
        "topic",
        std::path::Path::new("taxonomies/topic.v1.draft.yaml"),
    );

    assert!(
        said.ends_with(
            " enrich taxonomy approve --pipeline p.yaml --stage tag --operation topic --draft taxonomies/topic.v1.draft.yaml --by NAME"
        ),
        "{said}"
    );
}
