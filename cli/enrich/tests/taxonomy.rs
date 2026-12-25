//! `clyote enrich taxonomy propose` and `clyote enrich taxonomy approve` through the binary, offline. A first run
//! with the standard fake Vertex fills the result cache (transcripts and summaries); the smart
//! pipeline that reads those summaries has no taxonomy yet;
//! a second fake answers the proposal calls, counts tokens by the characters of the text it is
//! sent, and records what it saw.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use clyote_core::destinations::DestinationStore;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use fake_vertex::{FakeVertex, Reply, Seen};
use fixture::{Memo, ORIGIN_PIPELINE, Ops, Settings, World, parsed, view_rows};
use responder::{MODEL_VERSION, Script};
use serde_json::{Value, json};

const MEMOS: usize = 40;
const CHUNK_TOKENS: &str = "500";

/// What the proposal fake saw: the kind of each call and the tokens of its text.
#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<(&'static str, u64)>>>);

impl Calls {
    fn of(&self, kind: &str) -> Vec<u64> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, _)| *k == kind)
            .map(|(_, tokens)| *tokens)
            .collect()
    }
}

fn labels(ids: &[&str]) -> Value {
    json!({"labels": ids.iter().map(|id| json!({
        "id": id,
        "description": format!("Calls about {id}."),
        "examples": [format!("an example of {id}")],
    })).collect::<Vec<_>>()})
}

fn text_tokens(body: &Value) -> u64 {
    let text = body["contents"][0]["parts"][0]["text"]
        .as_str()
        .unwrap_or("");
    text.chars().count() as u64 / 4 + 1
}

/// A fake that answers the proposal's map, reduce and countTokens calls.
fn proposal_fake() -> (FakeVertex, Calls) {
    let calls = Calls::default();
    let record = calls.clone();
    let fake = FakeVertex::start_with(Box::new(move |seen: &Seen, _| {
        let tokens = text_tokens(&seen.body);
        if seen.path.ends_with(":countTokens") {
            return Reply::json(json!({
                "totalTokens": tokens,
                "promptTokensDetails": [{"modality": "TEXT", "tokenCount": tokens}],
            }));
        }
        let instruction = seen.body.to_string();
        let (kind, output) = if instruction.contains("merge candidate label lists") {
            (
                "reduce",
                labels(&["permit_card", "opening_hours", "catalogue_entry"]),
            )
        } else if instruction.contains("design the label set") {
            ("map", labels(&["permit_card", "opening_hours"]))
        } else {
            ("other", json!({}))
        };
        record.0.lock().unwrap().push((kind, tokens));
        Reply::json(json!({
            "candidates": [{"content": {"parts": [{"text": output.to_string()}]}, "finishReason": "STOP"}],
            "modelVersion": MODEL_VERSION,
            "usageMetadata": {
                "promptTokenCount": tokens,
                "candidatesTokenCount": 50,
                "promptTokensDetails": [{"modality": "TEXT", "tokenCount": tokens}],
            },
        }))
    }));
    (fake, calls)
}

fn generate_calls(fake: &FakeVertex) -> usize {
    fake.seen()
        .iter()
        .filter(|seen| seen.path.ends_with(":generateContent"))
        .count()
}

/// A world whose first run cached the transcripts and summaries of `MEMOS` memos.
struct Cached {
    world: World,
    settings: Settings,
    _runner: FakeVertex,
}

fn cached(name: &str, on_version_change: &'static str) -> Cached {
    let world = World::new(name);
    let memos: Vec<Memo> = (0..MEMOS)
        .map(|i| Memo::stored(&format!("r{i:02}")))
        .collect();
    world.publish_origin("origin-1", &memos);
    let (runner, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-topic", &runner.endpoint);
    settings.ops = Ops::Summaries;
    let pipeline = world.write_pipeline(&settings);
    let (code, result, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], MEMOS, "{result}");
    // From here on the pipeline is the smart one: its transcripts and summaries are cached.
    settings.ops = Ops::Smart;
    settings.on_version_change = on_version_change;
    Cached {
        world,
        settings,
        _runner: runner,
    }
}

impl Cached {
    /// The pipeline file, pointed at `endpoint`.
    fn pipeline(&self, endpoint: &str) -> PathBuf {
        let mut settings = self.settings.clone();
        settings.endpoint = endpoint.to_owned();
        self.world.write_pipeline(&settings)
    }

    fn taxonomy(&self, pipeline: &Path, args: &[&str]) -> (Option<i32>, Value, String) {
        let mut all = vec!["taxonomy"];
        all.extend_from_slice(args);
        all.push("--json");
        parsed(
            self.world
                .enrich(&all, pipeline)
                .output()
                .expect("run clyote enrich"),
        )
    }

    fn dir(&self, name: &str) -> PathBuf {
        self.world.dir.join(name)
    }
}

fn read_yaml(path: &Path) -> Value {
    let text = std::fs::read_to_string(path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    serde_saphyr::from_str(&text).expect("YAML")
}

fn taxonomy_schema() -> jsonschema::Validator {
    let path =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/enrich-taxonomy.schema.json");
    let schema: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    jsonschema::validator_for(&schema).unwrap()
}

fn proposed(world: &Cached, fake: &FakeVertex, extra: &[&str]) -> (Option<i32>, Value, String) {
    let pipeline = world.pipeline(&fake.endpoint);
    let mut args = vec![
        "propose",
        "--sample-size",
        "40",
        "--chunk-tokens",
        CHUNK_TOKENS,
    ];
    args.extend_from_slice(extra);
    world.taxonomy(&pipeline, &args)
}

#[test]
fn propose_samples_chunks_merges_and_writes_a_valid_create_only_draft() {
    let world = cached("tax-propose", "new_items_only");
    let (fake, calls) = proposal_fake();
    let out = world.dir("drafts");
    let out_arg = out.display().to_string();

    let (code, result, stderr) = proposed(&world, &fake, &["--out", &out_arg]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "proposed", "{result}");
    assert_eq!(result["version"], 1);
    assert_eq!(result["sample"]["size"], MEMOS, "{result}");
    assert_eq!(result["sample"]["texts_found"], MEMOS);

    // Chunks fit the limit, and one reduce call merges them.
    let chunks = result["chunks"].as_u64().unwrap() as usize;
    assert!(chunks >= 2, "{result}");
    let maps = calls.of("map");
    assert_eq!(maps.len(), chunks);
    assert!(maps.iter().all(|tokens| *tokens <= 500), "{maps:?}");
    assert_eq!(calls.of("reduce").len(), 1);
    assert_eq!(generate_calls(&fake), chunks + 1);
    assert_eq!(result["calls"].as_u64().unwrap() as usize, chunks + 1);

    // The draft is valid against the schema and carries its provenance.
    let draft = read_yaml(&out.join("v1.draft.yaml"));
    let errors: Vec<String> = taxonomy_schema()
        .iter_errors(&draft)
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
    assert_eq!(draft["status"], "draft");
    assert_eq!(draft["name"], "growth-topic");
    assert_eq!(draft["labels"].as_array().unwrap().len(), 3);
    assert_eq!(draft["proposed"]["reason"], "initial");
    assert_eq!(draft["proposed"]["model"], MODEL_VERSION);
    assert_eq!(
        draft["proposed"]["sample_digest"],
        result["sample"]["digest"]
    );
    let cost = draft["proposed"]["cost_usd"].as_f64().unwrap();
    assert!(cost > 0.0 && (cost - result["cost_usd"].as_f64().unwrap()).abs() < 1e-12);

    // Create-only: the same version again changes nothing and calls nobody.
    let before = std::fs::read_to_string(out.join("v1.draft.yaml")).unwrap();
    let (code, again, stderr) = proposed(&world, &fake, &["--out", &out_arg]);
    assert_eq!(code, Some(0), "{again} {stderr}");
    assert_eq!(again["status"], "exists", "{again}");
    assert_eq!(generate_calls(&fake), chunks + 1, "no new call");
    assert_eq!(
        std::fs::read_to_string(out.join("v1.draft.yaml")).unwrap(),
        before
    );
}

#[test]
fn a_plan_says_what_a_proposal_would_send_and_calls_nobody() {
    let world = cached("tax-plan", "new_items_only");
    let (fake, _) = proposal_fake();
    let out = world.dir("drafts");
    let out_arg = out.display().to_string();

    let (code, plan, stderr) = proposed(&world, &fake, &["--plan", "--out", &out_arg]);
    assert_eq!(code, Some(0), "{plan} {stderr}");
    assert_eq!(plan["status"], "plan", "{plan}");
    assert_eq!(plan["items"], MEMOS, "{plan}");
    assert_eq!(plan["sample"]["texts_found"], MEMOS, "{plan}");
    assert!(!plan["model"].as_str().unwrap().is_empty(), "{plan}");
    assert!(!plan["host"].as_str().unwrap().is_empty(), "{plan}");
    let chunks = plan["chunks"].as_u64().unwrap();
    assert!(chunks >= 2, "{plan}");
    assert_eq!(plan["calls"].as_u64().unwrap(), chunks + 1, "{plan}");
    // A cost when the stage has a price list, else that it is unknown; never a zero.
    assert_ne!(
        plan["estimated_usd"].as_f64().is_some_and(|usd| usd > 0.0),
        plan["cost_unknown"] == true,
        "{plan}"
    );
    // The estimate is marked as one; the stage's token limit is the ceiling, said apart.
    assert_eq!(plan["approximate"], true, "{plan}");
    assert!(plan["ceiling"]["max_tokens"].as_u64().is_some(), "{plan}");
    assert!(plan["ceiling"]["approximate"].is_boolean(), "{plan}");
    assert_eq!(generate_calls(&fake), 0, "nothing was called");
    assert!(!out.exists(), "nothing was written");

    // The proposal itself has written nothing before, so it is still to be made.
    let (code, result, stderr) = proposed(&world, &fake, &["--out", &out_arg]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "proposed", "{result}");
}

#[test]
fn the_sample_is_the_same_for_the_same_seed_and_cache_and_differs_for_another_seed() {
    let world = cached("tax-seed", "new_items_only");
    let (fake, _) = proposal_fake();
    let digest = |version: &str, seed: &str, size: &str| {
        let pipeline = world.pipeline(&fake.endpoint);
        let (code, result, stderr) = world.taxonomy(
            &pipeline,
            &[
                "propose",
                "--version",
                version,
                "--seed",
                seed,
                "--sample-size",
                size,
            ],
        );
        assert_eq!(code, Some(0), "{result} {stderr}");
        result["sample"]["digest"].as_str().unwrap().to_owned()
    };
    let first = digest("1", "7", "10");
    assert_eq!(first, digest("2", "7", "10"), "same seed, same cache");
    assert_ne!(first, digest("3", "8", "10"), "another seed");
}

#[test]
fn nothing_cached_and_no_input_text_is_refused_before_any_call() {
    // The origin is read, but no run has cached a summary: there is nothing to sample.
    let world = World::new("tax-empty");
    world.publish_origin("origin-1", &[Memo::stored("r1")]);
    let (fake, _) = proposal_fake();
    let mut settings = Settings::new("surveys-topic", &fake.endpoint);
    settings.ops = Ops::Smart;
    let pipeline = world.write_pipeline(&settings);
    let (code, _, stderr) = parsed(
        world
            .enrich(&["taxonomy", "propose", "--json"], &pipeline)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("ENR-TAXONOMY-SAMPLE-EMPTY"), "{stderr}");
    assert_eq!(generate_calls(&fake), 0);
}

fn draft_of(world: &Cached, fake: &FakeVertex) -> PathBuf {
    let out = world.dir("drafts");
    let (code, result, stderr) = proposed(world, fake, &["--out", &out.display().to_string()]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    out.join("v1.draft.yaml")
}

#[test]
fn approve_refuses_invalid_edits_and_changes_nothing() {
    let world = cached("tax-refuse", "new_items_only");
    let (fake, _) = proposal_fake();
    let draft = draft_of(&world, &fake);
    let pipeline = world.pipeline(&fake.endpoint);
    let target = world.world.dir.join("taxonomies/growth-topic.yaml");
    let approve = |file: &Path| {
        world.taxonomy(
            &pipeline,
            &[
                "approve",
                "--draft",
                &file.display().to_string(),
                "--by",
                "owner",
            ],
        )
    };

    // An edit that breaks the label rules.
    let edited = world.dir("edited.draft.yaml");
    let text = std::fs::read_to_string(&draft).unwrap();
    std::fs::write(&edited, text.replace("id: permit_card", "id: other")).unwrap();
    let (code, _, stderr) = approve(&edited);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("ENR-LABEL-INVALID"), "{stderr}");

    // An edit that is not YAML, and a draft that does not exist.
    std::fs::write(&edited, "labels: [").unwrap();
    assert_eq!(approve(&edited).0, Some(2));
    assert_eq!(approve(&world.dir("missing.yaml")).0, Some(2));

    // A blank approver.
    let (code, _, stderr) = world.taxonomy(
        &pipeline,
        &[
            "approve",
            "--draft",
            &draft.display().to_string(),
            "--by",
            " ",
        ],
    );
    assert_eq!(code, Some(2), "{stderr}");
    assert!(!target.exists(), "a refusal writes nothing");
}

#[test]
fn approve_stamps_and_writes_the_file_once_and_validate_then_accepts_it() {
    let world = cached("tax-approve", "new_items_only");
    let (fake, _) = proposal_fake();
    let draft = draft_of(&world, &fake);
    let pipeline = world.pipeline(&fake.endpoint);
    let target = world.world.dir.join("taxonomies/growth-topic.yaml");
    let args = [
        "approve",
        "--draft",
        &draft.display().to_string(),
        "--by",
        "owner",
    ];

    let (code, result, stderr) = world.taxonomy(&pipeline, &args);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "approved");
    assert!(
        result["backfill"].is_null(),
        "new_items_only writes no stub: {result}"
    );
    let approved = read_yaml(&target);
    assert_eq!(approved["status"], "approved");
    assert_eq!(approved["approved"]["by"], "owner");
    assert!(approved["approved"]["at"].as_str().unwrap().ends_with('Z'));
    assert_eq!(approved["proposed"], read_yaml(&draft)["proposed"]);
    assert_eq!(approved["labels"], read_yaml(&draft)["labels"]);
    assert!(taxonomy_schema().is_valid(&approved));

    // The pipeline validates with the approved file, and `clyote enrich` takes the labels from it.
    let (code, report, stderr) = parsed(
        world
            .world
            .enrich(&["validate", "--json"], &pipeline)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(0), "{report} {stderr}");
    assert!(
        !report.to_string().contains("ENR-TAXONOMY-NOT-APPROVED-YET"),
        "{report}"
    );

    // The same version is approved once; an approved file is not a draft.
    let before = std::fs::read_to_string(&target).unwrap();
    let (code, _, stderr) = world.taxonomy(&pipeline, &args);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("ENR-TAXONOMY-VERSION-NOT-NEWER"),
        "{stderr}"
    );
    let again = [
        "approve",
        "--draft",
        &target.display().to_string(),
        "--by",
        "owner",
    ];
    let (code, _, stderr) = world.taxonomy(&pipeline, &again);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("ENR-TAXONOMY-ALREADY-APPROVED"), "{stderr}");
    assert_eq!(std::fs::read_to_string(&target).unwrap(), before);

    // The next proposal is version 2, derived from the approved file.
    let (code, next, stderr) = proposed(&world, &fake, &[]);
    assert_eq!(code, Some(0), "{next} {stderr}");
    assert_eq!(next["version"], 2, "{next}");
    assert_eq!(next["parent_version"], 1);
}

const ONE_LABEL_DRAFT: &str = "api_version: enrich/v1\nkind: taxonomy\nname: growth-topic\nversion: 1\nstatus: draft\nlabels:\n  - id: a\n    description: A.\n";

/// Writes the draft of one label and approves it for `pipeline`: the id of the backfill written.
fn approve_one_label(world: &World, pipeline: &Path) -> String {
    let draft = world.dir.join("one.draft.yaml");
    std::fs::write(&draft, ONE_LABEL_DRAFT).unwrap();
    let draft = draft.display().to_string();
    let args = [
        "taxonomy", "approve", "--draft", &draft, "--by", "owner", "--json",
    ];
    let (code, result, stderr) = parsed(
        world
            .enrich(&args, pipeline)
            .output()
            .expect("run clyote enrich"),
    );
    assert_eq!(code, Some(0), "{result} {stderr}");
    result["backfill"]["pipeline_id"]
        .as_str()
        .unwrap_or_else(|| panic!("no backfill: {result}"))
        .to_owned()
}

/// Runs the backfill `id` as it was written: every one of its `rows` rows is classified, into its
/// own table. The requests the run sent to the model.
fn run_backfill(world: &World, fake: &FakeVertex, id: &str, rows: usize) -> Vec<Value> {
    let before = generate_calls(fake);
    let stub = world.pipeline_file(id);
    let (code, result, stderr) = world.run(&stub, "reclassify-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], rows, "{result}");
    let table = "growth_topic_v1";
    let written = view_rows(&world.destination(), &format!("{id}--{table}"), table);
    assert_eq!(written.len(), rows, "{written:?}");
    for row in &written {
        assert_eq!(row["_clyote_enrich_status"], "succeeded", "{row}");
        assert_eq!(row["growth_topic_taxonomy_version"], "growth-topic@1");
        assert!(row["growth_topic"].is_string(), "{row}");
        // The texts it was read from are not stored a second time.
        assert!(row.get("transcript").is_none(), "{row}");
        assert!(row.get("summary").is_none(), "{row}");
    }
    fake.seen()
        .iter()
        .filter(|seen| seen.path.ends_with(":generateContent"))
        .skip(before)
        .map(|seen| seen.body.clone())
        .collect()
}

#[test]
fn approve_writes_a_backfill_that_runs_when_the_classification_reclassifies() {
    let world = cached("tax-backfill", "reclassify");
    let (proposer, _) = proposal_fake();
    let draft = draft_of(&world, &proposer);
    let (fake, _) = responder::start(Script::default());
    let pipeline = world.pipeline(&fake.endpoint);
    let approve = |draft: &Path| {
        let draft = draft.display().to_string();
        world.taxonomy(&pipeline, &["approve", "--draft", &draft, "--by", "owner"])
    };
    let (code, result, stderr) = approve(&draft);
    assert_eq!(code, Some(0), "{result} {stderr}");
    let id = "surveys-topic-reclassify-growth_topic-v1";
    assert_eq!(result["backfill"]["pipeline_id"], id, "{result}");

    // The stage reads a view source as it is, so the stub does too, with no manifest of its own.
    let stub = world.world.pipeline_file(id);
    assert!(!world.world.dir.join("../manifests").join(id).exists());
    let written = read_yaml(&stub);
    assert_eq!(written["extract"]["source"]["manifest"], "origin-view");
    let operations = &written["enrich"][id]["outputs"]["growth_topic_v1"]["operations"];
    assert_eq!(operations["growth_topic"]["from"], "summary", "{written}");
    assert_eq!(operations["summary"]["from"], "transcript", "{written}");
    assert!(operations["growth_topic"].get("propose").is_none());
    let stub_text = std::fs::read_to_string(&stub).unwrap();
    assert!(
        stub_text.contains("\n\nextract:\n  source:\n    manifest: ")
            && stub_text.contains("\n  destination:\n")
            && stub_text.contains("\n\nenrich:\n"),
        "{stub_text}"
    );

    // It runs as written. The transcripts and summaries are cached: one call a row, to classify.
    let calls = run_backfill(&world.world, &fake, id, MEMOS);
    assert_eq!(calls.len(), MEMOS);

    // A second approve cannot overwrite the stub: it is create-only.
    std::fs::write(&stub, "edited by a person\n").unwrap();
    let again = world.dir("again.draft.yaml");
    let text = std::fs::read_to_string(&draft)
        .unwrap()
        .replace("version: 1", "version: 2");
    std::fs::write(&again, text).unwrap();
    let (code, result, stderr) = approve(&again);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        result["backfill"]["pipeline_id"],
        "surveys-topic-reclassify-growth_topic-v2"
    );
    assert_eq!(
        std::fs::read_to_string(&stub).unwrap(),
        "edited by a person\n"
    );
}

#[test]
fn a_backfill_from_an_input_column_keeps_what_the_stage_sends_and_spends() {
    let mut world = cached("tax-backfill-input", "reclassify");
    world.settings.mode = "  mode: online\n  allow_input: [memo_id]\n";
    world.settings.max_calls_per_run = Some(500);
    std::fs::create_dir_all(world.dir("prompts")).unwrap();
    std::fs::write(
        world.dir("prompts/topic.j2"),
        "Pick the topic of the memo.\n",
    )
    .unwrap();
    let (fake, _) = responder::start(Script::default());
    let pipeline = world.pipeline(&fake.endpoint);
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "from: summary\n",
        "from: input.memo_id\n            prompt: prompts/topic.j2\n            metadata: \"memo {{ memo_id }}\"\n            model: example-model-2\n",
    );
    std::fs::write(&pipeline, text).unwrap();
    let id = approve_one_label(&world.world, &pipeline);

    let written = read_yaml(&world.world.pipeline_file(&id));
    let stage = &written["enrich"][id.as_str()];
    assert_eq!(stage["allow_input"], json!(["memo_id"]), "{written}");
    assert_eq!(stage["mode"], "online", "{written}");
    assert_eq!(stage["limits"]["max_calls_per_run"], 500, "{written}");
    assert_eq!(stage["budget"]["max_tokens"], 1_000_000_000_u64);
    assert_eq!(stage["model"]["name"], "example-model", "{written}");
    let operations = &stage["outputs"]["growth_topic_v1"]["operations"];
    assert_eq!(operations.as_object().unwrap().len(), 1, "{written}");
    let classification = &operations["growth_topic"];
    assert_eq!(classification["from"], "input.memo_id");
    assert_eq!(classification["prompt"], "prompts/topic.j2");
    assert_eq!(classification["metadata"], "memo {{ memo_id }}");
    assert_eq!(classification["model"], "example-model-2");

    let calls = run_backfill(&world.world, &fake, &id, MEMOS);
    assert_eq!(calls.len(), MEMOS);
    for body in &calls {
        let sent = body.to_string();
        assert!(sent.contains("Pick the topic of the memo."), "{sent}");
        assert!(sent.contains("memo r"), "{sent}");
        // `allow_input` lets the memo id through and nothing else of the row.
        assert!(!sent.contains("conv-r"), "{sent}");
    }
}

#[test]
fn a_backfill_from_the_audio_runs() {
    let world = cached("tax-backfill-audio", "reclassify");
    let (fake, _) = responder::start(Script::default());
    let pipeline = world.pipeline(&fake.endpoint);
    let text = std::fs::read_to_string(&pipeline)
        .unwrap()
        .replace("from: summary\n", "from: audio\n");
    std::fs::write(&pipeline, text).unwrap();
    let id = approve_one_label(&world.world, &pipeline);
    let calls = run_backfill(&world.world, &fake, &id, MEMOS);
    assert_eq!(calls.len(), MEMOS);
}

#[test]
fn a_stage_over_committed_rows_is_reclassified_by_its_own_backfill_run() {
    let world = World::new("tax-backfill-view");
    let memos: Vec<Memo> = (0..3).map(|i| Memo::stored(&format!("r{i}"))).collect();
    world.publish_origin("origin-1", &memos);
    let (fake, _) = responder::start(Script::default());
    // The extraction that wrote those rows, with a stage that writes elsewhere.
    let extraction = world.dir.join("origin-documents/pipeline.json");
    let mut document: Value =
        serde_json::from_str(&std::fs::read_to_string(extraction).unwrap()).unwrap();
    let text = |name: &str| json!({"type": "string", "description": name});
    document["enrich"] = json!({"topics": {
        "input": {"stream": "survey_memos"},
        "destination": {"manifest": "local", "config": {
            "path": world.destination().display().to_string(), "format": "parquet"}},
        "model": {
            "provider": "vertex", "project": "example-project", "location": "us-central1",
            "name": "example-model", "thinking_budget": 0, "endpoint": fake.endpoint,
            "pricing": {"input_text": 0.30, "input_audio": 1.00, "output": 2.50},
        },
        "budget": {"max_tokens": 1_000_000_000_u64, "period": "day"},
        "outputs": {"memo_topics": {
            "primary_key": ["survey_id", "memo_id"],
            "operations": {"growth_topic": {
                "kind": "classification", "from": "audio",
                "taxonomy": {"file": "taxonomies/growth-topic.yaml"},
                "on_version_change": "reclassify",
            }},
            "schema": {
                "type": "object",
                "required": ["survey_id", "memo_id", "_clyote_enrich_status",
                    "growth_topic_taxonomy_version"],
                "properties": {
                    "survey_id": text("survey"), "memo_id": text("memo"),
                    "_clyote_enrich_status": text("status"),
                    "growth_topic": {"type": "string", "nullable": true},
                    "growth_topic_taxonomy_version": {"type": "string", "nullable": true},
                },
            },
        }},
    }});
    let pipeline = world.pipeline_file(ORIGIN_PIPELINE);
    std::fs::write(&pipeline, document.to_string()).unwrap();
    let approve = |version: u32, description: &str| {
        let draft = world.dir.join(format!("v{version}.draft.yaml"));
        let text = ONE_LABEL_DRAFT
            .replace("version: 1", &format!("version: {version}"))
            .replace("description: A.", &format!("description: {description}"));
        std::fs::write(&draft, text).unwrap();
        let draft = draft.display().to_string();
        let args = [
            "taxonomy", "approve", "--draft", &draft, "--by", "owner", "--json",
        ];
        let (code, result, stderr) = parsed(
            world
                .enrich(&args, &pipeline)
                .output()
                .expect("run clyote enrich"),
        );
        assert_eq!(code, Some(0), "{result} {stderr}");
        // No second Pipeline is written for rows this one committed: the run is named instead.
        assert!(result["backfill"].is_null(), "{result}");
        let command = result["reclassify_command"].as_str().unwrap_or("");
        assert!(
            command.ends_with(".topics --with-enrich --backfill growth_topic"),
            "{result}"
        );
    };
    approve(1, "A.");
    let stub = world.pipeline_file("topics-reclassify-growth_topic-v1");
    assert!(!stub.exists(), "{}", stub.display());
    let (code, first, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert_eq!(generate_calls(&fake), 3);

    approve(2, "A, again.");
    let args = [
        "run",
        "--json",
        "--backfill",
        "growth_topic",
        "--idempotency-key",
        "backfill-1",
    ];
    let (code, again, stderr) = parsed(
        world
            .enrich(&args, &pipeline)
            .output()
            .expect("run clyote enrich"),
    );
    assert_eq!(code, Some(0), "{again} {stderr}");
    assert_eq!(again["status"], "succeeded", "{again}");
    assert_eq!(generate_calls(&fake), 6);
    let rows = view_rows(&world.destination(), "topics--memo_topics", "memo_topics");
    let reclassified: std::collections::BTreeSet<&str> = rows
        .iter()
        .filter(|row| row["growth_topic_taxonomy_version"] == "growth-topic@2")
        .filter_map(|row| row["memo_id"].as_str())
        .collect();
    assert_eq!(reclassified.len(), 3, "{rows:?}");
}

/// What the proposal paid: every map and reduce call bills its input and 50 output tokens.
fn paid_by(calls: &Calls) -> u64 {
    ["map", "reduce"]
        .iter()
        .flat_map(|kind| calls.of(kind))
        .map(|tokens| tokens + 50)
        .sum()
}

fn spent(world: &Cached) -> u64 {
    let store = clyote_local::LocalObjectStore::open_existing(world.world.destination()).unwrap();
    let results = clyote_enrich_cli::store::ResultStore::for_process(
        DestinationStore::new(store).in_directory(world.world.destination()),
        "",
    );
    clyote_enrich_cli::spend::spent_in(
        &results,
        "surveys-topic",
        None,
        chrono::Utc::now().date_naive(),
    )
    .unwrap()
    .1
}

#[test]
fn a_proposal_counts_against_the_stage_total_and_is_refused_before_a_call_that_would_pass_it() {
    let mut world = cached("tax-limit-stage", "new_items_only");
    let before = spent(&world);

    // A total that the first call would pass: nothing is called, nothing is written.
    let (fake, calls) = proposal_fake();
    world.settings.max_tokens = Some(before + 100);
    let (code, result, stderr) = proposed(&world, &fake, &[]);
    assert_ne!(code, Some(0), "{result} {stderr}");
    let text = format!("{result} {stderr}");
    assert!(text.contains("ENR-TOKEN-LIMIT-REACHED"), "{text}");
    assert!(
        text.contains("enrich.surveys-topic.budget.max_tokens"),
        "{text}"
    );
    assert_eq!(generate_calls(&fake), 0, "no call was made");
    assert_eq!(spent(&world), before);

    // A total that holds the proposal: it is paid, and its tokens join the stage's total.
    world.settings.max_tokens = Some(before + 100_000_000);
    let (code, result, stderr) = proposed(&world, &fake, &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "proposed", "{result}");
    assert!(paid_by(&calls) > 0);
    assert_eq!(spent(&world) - before, paid_by(&calls));

    // The next proposal sees them: a total that held only the first one refuses the second.
    world.settings.max_tokens = Some(before + paid_by(&calls) + 100);
    let (code, result, stderr) = proposed(&world, &fake, &["--name", "second-topic"]);
    let text = format!("{result} {stderr}");
    assert_ne!(code, Some(0), "{text}");
    assert!(text.contains("ENR-TOKEN-LIMIT-REACHED"), "{text}");
}

#[test]
fn a_proposal_counts_against_the_installation_total_in_the_ledger() {
    let world = cached("tax-limit-global", "new_items_only");
    let ledger = world.world.dir.join("ledger");
    let ledger_text = ledger.display().to_string();
    let with = |limit: &str, fake: &FakeVertex| {
        let pipeline = world.pipeline(&fake.endpoint);
        let mut command = world.world.enrich(
            &[
                "taxonomy",
                "propose",
                "--sample-size",
                "40",
                "--chunk-tokens",
                CHUNK_TOKENS,
                "--json",
            ],
            &pipeline,
        );
        command
            .env("CLYOTE_TOKEN_LIMIT", limit)
            .env("CLYOTE_TOKEN_LEDGER", &ledger_text);
        parsed(command.output().expect("run clyote enrich"))
    };

    let (fake, calls) = proposal_fake();
    let (code, result, stderr) = with("1000", &fake);
    let text = format!("{result} {stderr}");
    assert_ne!(code, Some(0), "{text}");
    assert!(text.contains("ENR-TOKEN-LIMIT-REACHED"), "{text}");
    assert!(text.contains("global"), "{text}");
    assert_eq!(generate_calls(&fake), 0, "no call was made");

    let (code, result, stderr) = with("1000000000", &fake);
    assert_eq!(code, Some(0), "{result} {stderr}");
    let config = clyote_enrich_cli::ledger::GlobalConfig::from_env(|name| match name {
        "CLYOTE_TOKEN_LIMIT" => Some("1000000000".to_owned()),
        "CLYOTE_TOKEN_LEDGER" => Some(ledger_text.clone()),
        _ => None,
    })
    .unwrap()
    .unwrap();
    let usage = clyote_enrich_cli::ledger::usage(&config, chrono::Utc::now()).unwrap();
    assert_eq!(usage.used, paid_by(&calls), "the proposal is in the ledger");
}
