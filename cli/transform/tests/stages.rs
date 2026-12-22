//! A `transform` stage written in a Pipeline that extracts: the stage `pokemon-transform` of the
//! Pipeline `pokemon` loads under its own id. Every key a companion derives its state from (the commit
//! pointer, the output ids, the run keys, the ownership markers, the family digest) is computed from
//! the loaded configuration, so the stage id alone names the state, wherever the stage is written.

use std::path::{Path, PathBuf};

use clyote_core::commit::SourceSyncMode;
use clyote_core::execution::{Replacement, WriteMode};
use clyote_core::transform::Tool;
use clyote_core::{ValidatedConfiguration, load_stage};
use clyote_runtime::derived::{Block, output};
use clyote_transform_cli::transform::run::plan_of;
use serde_json::{Value, json};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixtures() -> PathBuf {
    repo().join("cli/extract/tests/fixtures")
}

/// The directory of the Pipeline `pokemon-transform`, which holds the same stage over a `view` source.
fn fixture() -> PathBuf {
    repo().join("cli/transform/tests/fixtures/pokemon-transform/pipelines/pokemon-transform")
}

/// A bundle with the Pipeline `pokemon` and its stage.
fn stage_bundle(name: &str, extra: &str) -> (Scratch, PathBuf) {
    let dir = std::env::temp_dir().join(format!("transform-stage-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let pipeline_dir = dir.join("pipelines/pokemon");
    std::fs::create_dir_all(pipeline_dir.join("sql")).unwrap();
    std::fs::create_dir_all(dir.join("manifests/pokeapi")).unwrap();
    std::fs::copy(
        fixtures().join("pipeline-create-pokeapi/manifests/pokeapi/manifest.yaml"),
        dir.join("manifests/pokeapi/manifest.yaml"),
    )
    .unwrap();
    std::fs::copy(
        fixture().join("sql/pokemon.sql"),
        pipeline_dir.join("sql/pokemon.sql"),
    )
    .unwrap();
    let pipeline = pipeline_dir.join("pipeline.yaml");
    std::fs::write(
        &pipeline,
        format!(
            r#"api_version: clyote/v1
kind: pipeline
id: pokemon
source:
  manifest: pokeapi
  config: {{page_size: 200}}
destination:
  manifest: gcs
  config: {{bucket: example-bucket, format: parquet}}
streams:
  - name: pokemon
    sync_mode: full_refresh
output:
  write_mode: append
transform:
  pokemon-transform:
    inputs: [{{stream: pokemon}}]
    outputs:
      pokemon:
        sql: sql/pokemon.sql
        primary_key: [name, url]
        schema:
          type: object
          required: [name, url]
          properties:
            name: {{type: string}}
            url: {{type: string, format: uri}}
{extra}"#
        ),
    )
    .unwrap();
    (Scratch(dir), pipeline)
}

fn load(path: &Path, stage: Option<&str>) -> ValidatedConfiguration {
    clyote_transform_cli::command::register();
    load_stage(path, Tool::Transform, stage)
        .unwrap_or_else(|failure| panic!("{} does not load: {failure}", path.display()))
}

/// Everything a companion's state keys come from. The family document's bytes are not compared:
/// every digest below is computed from the parsed value, so the text does not reach a state key.
fn identity(loaded: &ValidatedConfiguration) -> Value {
    let plan = plan_of(loaded).unwrap().expect("the block is there");
    let configurations =
        output::output_configurations(Block::TRANSFORM, loaded, &plan.outputs, false).unwrap();
    json!({
        "pipeline_id": loaded.pipeline_id,
        "pointer": clyote_core::commit::pointer_path(&loaded.pipeline_id),
        "marker": output::owner_marker_path(&loaded.pipeline_id),
        "source_type": loaded.source_type,
        "destination_type": loaded.destination_type,
        "destination": output::destination_value(loaded),
        "streams": output::stream_names(loaded),
        "source_semantic": loaded.report.source_semantic_sha256,
        "destination_semantic": loaded.report.destination_semantic_sha256,
        "cursor_definition": loaded.report.cursor_definition_sha256,
        "outputs": plan.outputs.iter().map(|spec| json!({
            "table": spec.table,
            "definition": spec.definition_digest(),
        })).collect::<Vec<_>>(),
        "output_ids": configurations.iter().map(|c| json!({
            "id": c.pipeline_id,
            "marker": output::owner_marker_path(&c.pipeline_id),
            "source_semantic": c.loaded.report.source_semantic_sha256,
            "pipeline_semantic": c.loaded.report.pipeline_semantic_sha256,
            "destination_semantic": c.loaded.report.destination_semantic_sha256,
            "cursor_definition": c.loaded.report.cursor_definition_sha256,
        })).collect::<Vec<_>>(),
        "run_key": output::output_run_id(&loaded.pipeline_id, "w", &plan.outputs[0].definition_digest(), 0),
    })
}

#[test]
fn a_stage_names_its_state_by_its_own_id() {
    let (_scratch, pipeline) = stage_bundle("state", "");
    let held = identity(&load(&pipeline, None));
    assert_eq!(held["pipeline_id"], "pokemon-transform");
    assert_eq!(
        held["pointer"],
        json!(clyote_core::commit::pointer_path("pokemon-transform"))
    );
    assert_eq!(
        held["marker"],
        json!(output::owner_marker_path("pokemon-transform"))
    );
    assert_eq!(held["output_ids"][0]["id"], "pokemon-transform--pokemon");
    assert_eq!(
        held["output_ids"][0]["marker"],
        json!(output::owner_marker_path("pokemon-transform--pokemon"))
    );
    // The same stage id, written in a Pipeline over a `view` source, names the same state.
    let over_view = identity(&load(&fixture().join("pipeline.yaml"), None));
    for key in ["pipeline_id", "pointer", "marker"] {
        assert_eq!(held[key], over_view[key], "{key} differs");
    }
    for field in ["id", "marker"] {
        assert_eq!(
            held["output_ids"][0][field], over_view["output_ids"][0][field],
            "{field} of the output differs"
        );
    }
}

#[test]
fn the_stage_is_named_by_its_key_and_an_unknown_stage_is_refused() {
    let (_scratch, pipeline) = stage_bundle("named", "");
    assert_eq!(
        load(&pipeline, Some("pokemon-transform")).pipeline_id,
        "pokemon-transform"
    );
    clyote_transform_cli::command::register();
    let error = load_stage(&pipeline, Tool::Transform, Some("other"))
        .err()
        .expect("refused");
    assert_eq!(error.0[0].code, "CLY-STAGE-NOT-FOUND");
}

/// `text`, a Pipeline with one `transform` key in the older form, with the extraction's keys
/// under `extract`.
fn nested_under_extract(text: &str) -> String {
    let (head, rest) = text.split_once("source:\n").unwrap();
    let (extraction, stages) = rest.split_once("transform:\n").unwrap();
    let nested: String = format!("source:\n{extraction}")
        .lines()
        .map(|line| format!("  {line}\n"))
        .collect();
    format!("{head}extract:\n{nested}transform:\n{stages}")
}

#[test]
fn a_stage_of_a_pipeline_with_an_extract_block_names_the_same_state() {
    let (_a, older) = stage_bundle("extract-older", "");
    let (_b, nested) = stage_bundle("extract-nested", "");
    let text = std::fs::read_to_string(&nested).unwrap();
    std::fs::write(&nested, nested_under_extract(&text)).unwrap();
    let (first, second) = (load(&older, None), load(&nested, None));
    assert_eq!(identity(&first), identity(&second));
    assert!(first.pipeline_bytes == second.pipeline_bytes);
    assert!(first.destination_bytes == second.destination_bytes);
}

#[test]
fn editing_a_stage_does_not_change_what_identifies_the_extraction() {
    // The extraction is the Pipeline without its stages: the loaded identity of `clyote run`.
    let (_a, one) = stage_bundle("extraction-a", "");
    let (_b, two) = stage_bundle("extraction-b", "");
    let text = std::fs::read_to_string(&two).unwrap();
    std::fs::write(
        &two,
        text.replace("primary_key: [name, url]", "primary_key: [name]"),
    )
    .unwrap();
    clyote_transform_cli::command::register();
    let first = clyote_core::load_pipeline(&one, clyote_core::LoadScope::All, None).unwrap();
    let second = clyote_core::load_pipeline(&two, clyote_core::LoadScope::All, None).unwrap();
    assert_eq!(
        first.report.pipeline_semantic_sha256,
        second.report.pipeline_semantic_sha256
    );
    assert_eq!(
        first.report.source_semantic_sha256,
        second.report.source_semantic_sha256
    );
    assert_eq!(
        first.report.cursor_definition_sha256,
        second.report.cursor_definition_sha256
    );
    assert!(first.pipeline_bytes == second.pipeline_bytes);
    // The stage itself did change.
    let changed = identity(&load(&two, None));
    let unchanged = identity(&load(&one, None));
    assert_ne!(changed["outputs"], unchanged["outputs"]);
}

/// Adds the Pipeline `battles` to the bundle of `pipeline`: the same source, written to
/// `bucket`. Then the stage of `pokemon` reads its stream `pokemon` as the relation `rivals`.
fn join_battles(pipeline: &Path, bucket: &str) {
    let text = std::fs::read_to_string(pipeline).unwrap();
    let raw = text.split("transform:").next().unwrap();
    let battles = pipeline.parent().unwrap().parent().unwrap().join("battles");
    std::fs::create_dir_all(&battles).unwrap();
    std::fs::write(
        battles.join("pipeline.yaml"),
        raw.replace("id: pokemon", "id: battles")
            .replace("bucket: example-bucket", &format!("bucket: {bucket}")),
    )
    .unwrap();
    std::fs::write(
        pipeline,
        text.replace(
            "inputs: [{stream: pokemon}]",
            "inputs: [{stream: pokemon}, {pipeline: battles, stream: pokemon, as: rivals}]",
        ),
    )
    .unwrap();
}

#[test]
fn a_stage_reads_a_stream_of_another_pipeline_of_the_same_store_in_one_input_run() {
    let (_scratch, pipeline) = stage_bundle("join", "");
    join_battles(&pipeline, "example-bucket");
    let loaded = load(&pipeline, None);
    // One input run, one view document, two origins of one store: each stream keeps its own cursor.
    let plan = loaded.plan.source_adapter_plan().expect("a view plan");
    assert_eq!(plan["origin"]["pipeline_id"], "pokemon");
    assert_eq!(plan["origin"]["bucket"], "example-bucket");
    assert_eq!(plan["streams"], serde_json::json!(["pokemon", "rivals"]));
    assert_eq!(
        plan["stream_origins"],
        serde_json::json!({"rivals": {"pipeline_id": "battles", "stream": "pokemon"}})
    );
    let names: Vec<String> = output::stream_names(&loaded)
        .expect("the streams are named")
        .into_values()
        .collect();
    assert_eq!(names, ["pokemon", "rivals"]);
}

#[test]
fn a_stream_of_a_pipeline_in_another_store_is_refused_at_the_input() {
    let (_scratch, pipeline) = stage_bundle("elsewhere", "");
    join_battles(&pipeline, "another-bucket");
    clyote_transform_cli::command::register();
    let error = load_stage(&pipeline, Tool::Transform, None)
        .err()
        .expect("refused");
    assert_eq!(error.0[0].code, "CLY-STAGE-INPUT-ELSEWHERE");
    assert_eq!(
        error.0[0].path,
        "/transform/pokemon-transform/inputs/1/pipeline"
    );
}

/// The stage's `output` may carry the drift policy of the stage's tables; the Pipeline's own
/// `output` policy does not reach them.
#[test]
fn a_stage_output_carries_the_drift_policy_of_its_tables() {
    use clyote_core::schema_drift::{AdditivePolicy, DriftPolicy};
    let (_scratch, pipeline) = stage_bundle("drift-policy", "");
    let text = std::fs::read_to_string(&pipeline).unwrap();
    let marker = "    inputs: [{stream: pokemon}]\n";
    assert!(text.contains(marker));
    let plain = load(&pipeline, Some("pokemon-transform"));
    assert_eq!(plain.plan.schema_drift_of(0), DriftPolicy::default());
    std::fs::write(
        &pipeline,
        text.replacen(
            marker,
            &format!("{marker}    output:\n      schema_drift: {{additive: refuse}}\n"),
            1,
        ),
    )
    .unwrap();
    let loaded = load(&pipeline, Some("pokemon-transform"));
    assert_eq!(
        loaded.plan.schema_drift_of(0).additive,
        AdditivePolicy::Refuse
    );
    // A value that is not one is refused where the stage writes it.
    std::fs::write(
        &pipeline,
        text.replacen(
            marker,
            &format!("{marker}    output:\n      schema_drift: {{additive: sometimes}}\n"),
            1,
        ),
    )
    .unwrap();
    clyote_transform_cli::command::register();
    let refused = load_stage(&pipeline, Tool::Transform, Some("pokemon-transform"))
        .err()
        .expect("a policy value that is not one");
    assert!(
        format!("{refused}").contains("CLY-SCHEMA-DRIFT-POLICY"),
        "{refused}"
    );
}

/// A second stage that reads the table of the first, with `from` as the lines of its input.
fn reading_the_first(from: &str) -> String {
    format!(
        r#"  second:
    inputs:
      - {from}
        as: first
    outputs:
      again:
        sql: sql/pokemon.sql
        primary_key: [name, url]
        schema:
          type: object
          required: [name, url]
          properties:
            name: {{type: string}}
            url: {{type: string, format: uri}}
"#
    )
}

/// `stage` and `table` load as the output id `<stage>--<table>`, which 0.2.0 wrote, loads.
#[test]
fn an_input_of_a_stage_is_written_either_way() {
    let (_a, older) = stage_bundle(
        "input-older",
        &reading_the_first("pipeline: pokemon-transform--pokemon\n        stream: pokemon"),
    );
    let (_b, by_stage) = stage_bundle(
        "input-stage",
        &reading_the_first("stage: pokemon-transform\n        table: pokemon"),
    );
    let older = load(&older, Some("second"));
    let by_stage = load(&by_stage, Some("second"));
    assert!(older.pipeline_bytes == by_stage.pipeline_bytes);
    assert!(older.source_bytes == by_stage.source_bytes);
    assert!(older.destination_bytes == by_stage.destination_bytes);
    assert_eq!(
        older.report.cursor_definition_sha256,
        by_stage.report.cursor_definition_sha256
    );
    assert_eq!(
        older.report.source_semantic_sha256,
        by_stage.report.source_semantic_sha256
    );
}

/// Gives the stage `pokemon-transform` the destination `block` of its own.
fn give_destination(pipeline: &Path, block: &str) {
    let text = std::fs::read_to_string(pipeline).unwrap();
    let marker = "    inputs: [{stream: pokemon}]\n";
    assert!(text.contains(marker));
    std::fs::write(
        pipeline,
        text.replacen(marker, &format!("{marker}    destination: {block}\n"), 1),
    )
    .unwrap();
}

/// Writes the extraction of `pipeline` under `extraction`, and the stage `pokemon-transform` under
/// `stage`.
fn under_prefixes(pipeline: &Path, extraction: &str, stage: &str) {
    let text = std::fs::read_to_string(pipeline).unwrap();
    let marker = "    inputs: [{stream: pokemon}]\n";
    let output = "  write_mode: append\n";
    assert!(text.contains(marker) && text.contains(output));
    let text = text
        .replacen(output, &format!("{output}  prefix: {extraction}\n"), 1)
        .replacen(
            marker,
            &format!("{marker}    output: {{prefix: {stage}}}\n"),
            1,
        );
    std::fs::write(pipeline, text).unwrap();
}

/// The `origin` of the view a loaded stage reads.
fn origin(loaded: &ValidatedConfiguration) -> Value {
    loaded.plan.source_adapter_plan().expect("a view plan")["origin"].clone()
}

#[test]
fn a_stage_reads_a_bucket_under_the_prefix_its_rows_were_written_with() {
    let (_scratch, pipeline) = stage_bundle(
        "bucket-prefix",
        &reading_the_first("stage: pokemon-transform\n        table: pokemon"),
    );
    under_prefixes(&pipeline, "herbarium", "herbarium");
    let first = load(&pipeline, Some("pokemon-transform"));
    assert_eq!(origin(&first)["prefix"], "herbarium");
    assert_eq!(output::destination_value(&first)["prefix"], "herbarium");
    // The second stage reads the table under the first one's prefix, and writes under its own,
    // which is none.
    let second = load(&pipeline, Some("second"));
    assert_eq!(origin(&second)["prefix"], "herbarium");
    let written = output::destination_value(&second);
    assert_eq!(
        written.get("prefix").and_then(Value::as_str).unwrap_or(""),
        ""
    );
}

#[test]
fn a_stage_with_a_destination_writes_under_its_own_prefix_and_is_read_there() {
    let (_scratch, pipeline) = stage_bundle(
        "own-prefix",
        &reading_the_first("stage: pokemon-transform\n        table: pokemon"),
    );
    under_prefixes(&pipeline, "herbarium", "derived");
    give_destination(
        &pipeline,
        "{manifest: gcs, config: {bucket: derived-bucket, format: parquet}}",
    );
    let first = load(&pipeline, Some("pokemon-transform"));
    assert_eq!(origin(&first)["bucket"], "example-bucket");
    assert_eq!(origin(&first)["prefix"], "herbarium");
    assert_eq!(output::destination_value(&first)["prefix"], "derived");
    let second = load(&pipeline, Some("second"));
    assert_eq!(origin(&second)["bucket"], "derived-bucket");
    assert_eq!(origin(&second)["prefix"], "derived");
}

const DERIVED: &str = "{manifest: local, config: {path: derived, format: parquet}}";

#[test]
fn a_stage_with_a_destination_reads_the_extraction_and_writes_its_own() {
    let (_scratch, pipeline) = stage_bundle("own-destination", "");
    let shared = load(&pipeline, None);
    give_destination(&pipeline, DERIVED);
    let loaded = load(&pipeline, None);
    assert_eq!(loaded.pipeline_id, "pokemon-transform");
    assert_eq!(loaded.destination_type, "local");
    // It reads the view of the extraction, as without the key.
    assert!(loaded.source_bytes == shared.source_bytes);
    let destination = output::destination_value(&loaded);
    let directory = Path::new(destination["path"].as_str().expect("a directory"));
    assert!(directory.is_absolute() && directory.ends_with("derived"));
}

#[test]
fn a_stage_reads_another_stage_from_the_destination_that_stage_writes() {
    let (_scratch, pipeline) = stage_bundle(
        "chain-destination",
        &reading_the_first("stage: pokemon-transform\n        table: pokemon"),
    );
    give_destination(&pipeline, DERIVED);
    let second = load(&pipeline, Some("second"));
    let plan = second.plan.source_adapter_plan().expect("a view plan");
    let origin = Path::new(plan["origin"]["path"].as_str().expect("a directory"));
    assert!(origin.ends_with("derived"), "{}", origin.display());
    // The second stage names none, so it writes where the extraction does.
    assert_eq!(second.destination_type, "gcs");
}

#[test]
fn a_destination_of_a_stage_is_refused_where_the_stage_writes_it() {
    let at = "/transform/pokemon-transform/destination";
    for (block, code, field) in [
        (
            "{manifest: postgres}",
            "CLY-STAGE-DESTINATION-UNSUPPORTED",
            "/manifest",
        ),
        (
            "{manifest: local, config: {path: derived, format: parquet, write_mode: append}}",
            "CLY-DOCUMENT-FIELD-MISPLACED",
            "/config/write_mode",
        ),
        (
            "{manifest: local, config: {path: ../escape, format: parquet}}",
            "CLY-DESTINATION-PATH-INVALID",
            "/config/path",
        ),
    ] {
        let (_scratch, pipeline) = stage_bundle("refused-destination", "");
        give_destination(&pipeline, block);
        clyote_transform_cli::command::register();
        let error = load_stage(&pipeline, Tool::Transform, None)
            .err()
            .expect("refused");
        assert_eq!(
            (error.0[0].code, error.0[0].path.as_str()),
            (code, format!("{at}{field}").as_str()),
            "{block}"
        );
    }
}

#[test]
fn a_stage_that_replaces_its_tables_reads_every_input_whole_and_rewrites_them() {
    let (_scratch, pipeline) = stage_bundle("replace", "");
    let merging = load(&pipeline, Some("pokemon-transform"));
    assert_eq!(merging.plan.replacement(), None);

    let text = std::fs::read_to_string(&pipeline).unwrap();
    let marker = "    inputs: [{stream: pokemon}]\n";
    let stage_only = text.replacen(
        marker,
        &format!("{marker}    output: {{write_mode: overwrite}}\n"),
        1,
    );
    // The extraction appends, so a replacement would keep only what its last run added.
    std::fs::write(&pipeline, &stage_only).unwrap();
    clyote_transform_cli::command::register();
    let refused = load_stage(&pipeline, Tool::Transform, Some("pokemon-transform"))
        .err()
        .expect("an appended input is refused");
    assert_eq!(refused.0[0].code, "CLY-STAGE-OUTPUT-INVALID");

    let both = stage_only.replacen("  write_mode: append\n", "  write_mode: overwrite\n", 1);
    std::fs::write(&pipeline, both).unwrap();
    let loaded = load(&pipeline, Some("pokemon-transform"));
    assert_eq!(
        loaded.plan.replacement(),
        Some(Replacement { refuse_empty: true })
    );
    let plan = plan_of(&loaded).unwrap().expect("the block is there");
    let outputs =
        output::output_configurations(Block::TRANSFORM, &loaded, &plan.outputs, false).unwrap();
    let written = &outputs[0].loaded.plan;
    assert_eq!(
        written.destination().map(|config| config.write_mode),
        Some(WriteMode::OverwriteDeduped)
    );
    assert_eq!(
        written.selected_stream_descriptors()[0].source_mode,
        SourceSyncMode::FullRefresh
    );
}
