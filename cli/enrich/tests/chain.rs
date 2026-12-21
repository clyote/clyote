//! The chain, offline: an origin pipeline lands survey_memos in a local directory, `clyote enrich run`
//! enriches them with a fake Vertex into `<pipeline>--memo_enrichment`, and `clyote transform run` reads that
//! view and writes its own table. `clyote enrich` and `clyote transform` meet only in committed data: the test runs `clyote transform`
//! as a child process, as `clyote transform` does, and `clyote-enrich-cli` links no transform code.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use fixture::{Memo, Settings, World, sibling_binary, view_rows};
use responder::Script;

const SQL: &str = "SELECT survey_id, memo_id, sentiment, visit_reason, visit_reason_taxonomy_version, _clyote_enrich_enriched_at
FROM memo_enrichment
WHERE _clyote_enrich_status <> 'failed'
";

fn write_transform_project(world: &World, enriched_pipeline: &str) -> std::path::PathBuf {
    let derived = world.dir.join("enriched");
    world.write_manifest(
        "enriched-view",
        &format!(
            "api_version: clyote/v1\nkind: clyote-view\norigin:\n  pipeline_id: {enriched_pipeline}--memo_enrichment\n  path: {}\n  format: parquet\nstreams:\n  - name: memo_enrichment\n",
            world.destination().display()
        ),
    );
    std::fs::write(world.dir.join("survey_facts.sql"), SQL).unwrap();
    let pipeline = world.dir.join("survey-facts.yaml");
    std::fs::write(
        &pipeline,
        format!(
            "api_version: clyote/v1
kind: pipeline
id: survey-facts
source:
  manifest: enriched-view
destination:
  manifest: local
  config:
    path: {}
    format: parquet
streams:
  - name: memo_enrichment
    sync_mode: incremental
transform:
  survey-facts:
    inputs: [{{stream: memo_enrichment}}]
    outputs:
      survey_facts:
        sql: survey_facts.sql
        primary_key: [survey_id, memo_id]
        order_by: _clyote_enrich_enriched_at
        schema:
          type: object
          required: [survey_id, memo_id]
          properties:
            survey_id: {{type: string}}
            memo_id: {{type: string}}
            sentiment: {{type: string}}
            visit_reason: {{type: string}}
            visit_reason_taxonomy_version: {{type: string}}
            _clyote_enrich_enriched_at: {{type: string, format: date-time}}
",
            derived.display()
        ),
    )
    .unwrap();
    pipeline
}

#[test]
fn enrich_enriches_what_is_landed_and_transform_reads_the_enriched_view() {
    let world = World::new("chain");
    world.publish_origin(
        "origin-1",
        &[Memo::stored("r1"), Memo::stored("r2"), Memo::failed("r3")],
    );
    let (fake, _) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-chain", &fake.endpoint));

    let (code, result, stderr) = world.run(&pipeline, "chain-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 2, "{result}");
    assert_eq!(result["skipped"], 1, "{result}");

    // The enriched view: one row per landed memo, with the columns the pipeline declares.
    let rows = view_rows(
        &world.destination(),
        "surveys-chain--memo_enrichment",
        "memo_enrichment",
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
    for row in &rows {
        assert_eq!(row["_clyote_enrich_status"], "succeeded", "{row}");
        assert_eq!(row["sentiment"], "positive", "{row}");
        assert_eq!(row["visit_reason"], "catalogue_question", "{row}");
        assert_eq!(
            row["visit_reason_taxonomy_version"], "survey-reason@1",
            "{row}"
        );
        assert!(
            row["_clyote_file_path"]
                .as_str()
                .unwrap()
                .starts_with("file://"),
            "the input column is copied: {row}"
        );
        assert!(
            row["transcript"]
                .as_str()
                .unwrap()
                .starts_with("transcript of"),
            "{row}"
        );
        assert!(row["_clyote_enrich_cost_usd"].as_f64().unwrap() > 0.0);
    }

    // `clyote transform` reads that view with the `clyote-view` source and writes its own table.
    let transform = sibling_binary("clyote-transform-cli", "clyote-transform");
    let facts = write_transform_project(&world, "surveys-chain");
    let output = std::process::Command::new(transform)
        .args([
            "run",
            "--json",
            "--idempotency-key",
            "facts-1",
            "--pipeline",
        ])
        .arg(&facts)
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .env_remove("CLYOTE_ENRICH_LOG_LEVEL")
        .current_dir(&world.dir)
        .output()
        .expect("run clyote transform");
    let (code, result, stderr) = fixture::parsed(output);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    let facts = view_rows(
        &world.dir.join("enriched"),
        "survey-facts--survey_facts",
        "survey_facts",
    );
    assert_eq!(facts.len(), 2, "{facts:?}");
    let mut survey_memos: Vec<&str> = facts
        .iter()
        .map(|row| row["memo_id"].as_str().unwrap())
        .collect();
    survey_memos.sort_unstable();
    assert_eq!(survey_memos, ["r1", "r2"]);
    assert!(
        facts
            .iter()
            .all(|row| row["visit_reason"] == "catalogue_question")
    );
}
