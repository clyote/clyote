//! The Pipeline document's `transform` and `enrich` stages through the `clyote` binary, offline. The
//! core always checks every stage, and `validate` and `run` have each stage's tool check it too: a
//! tool that is not there refuses the command before any request, instead of skipping the stage.
//! The runs themselves are in `cli/clyote/tests/stages.rs`.
#![cfg(all(feature = "gcs", feature = "http"))]

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Writes a PokeAPI bundle, with `transform` (when given: the stages, indented under the key) in the
/// Pipeline document, and returns the Pipeline document's path. The bundle holds a copy of the
/// repository's PokeAPI manifest.
fn configuration(name: &str, stages: Option<&str>) -> PathBuf {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-{name}"));
    let dir = bundle.join("pipelines");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    std::fs::create_dir_all(bundle.join("manifests/pokeapi")).expect("create the manifest folder");
    std::fs::copy(
        repo_root().join("core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"),
        bundle.join("manifests/pokeapi/manifest.yaml"),
    )
    .expect("copy the manifest");
    let block = stages
        .map(|stages| format!("transform:\n{stages}"))
        .unwrap_or_default();
    let pipeline = dir.join("pipeline.yaml");
    std::fs::write(
        &pipeline,
        format!(
            "api_version: clyote/v1\nkind: pipeline\nid: pokeapi-transform\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n  manifest: gcs\n  config:\n    bucket: replace-with-your-bucket\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  schema:\n    type: object\n    properties:\n      id: {{type: integer}}\n      name: {{type: string}}\n    required: [id, name]\n{block}"
        ),
    )
    .expect("write the pipeline document");
    pipeline
}

/// A companion that answers its identity and accepts every `validate`, written beside `pipeline`.
/// The extractor's own tests hold no transform or enrich code.
#[cfg(unix)]
fn accepting(pipeline: &Path, product: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let companion = pipeline.with_file_name(format!("accepts-{product}.sh"));
    std::fs::write(
        &companion,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n  --version) printf '{{\"product\":\"{product}\",\"version\":\"{}\"}}\\n' ;;\n  validate) exit 0 ;;\n  *) exit 64 ;;\nesac\n",
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("write the companion");
    std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o755))
        .expect("make the companion executable");
    companion
}

#[cfg(unix)]
fn validate(pipeline: &Path) -> (Option<i32>, Vec<Value>) {
    let companion = accepting(pipeline, clyote_core::product::command::TRANSFORM);
    let output: Output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "--json", "--pipeline"])
        .arg(pipeline)
        .env(clyote_core::product::env::TRANSFORM_BIN, companion)
        .output()
        .expect("run the Clyote CLI");
    // A refused configuration prints its diagnostics as a JSON array on standard error.
    let diagnostics = match serde_json::from_slice::<Value>(&output.stderr) {
        Ok(Value::Array(found)) => found,
        _ => Vec::new(),
    };
    (output.status.code(), diagnostics)
}

#[cfg(unix)]
fn codes(diagnostics: &[Value]) -> Vec<&str> {
    diagnostics
        .iter()
        .map(|d| d["code"].as_str().expect("code"))
        .collect()
}

/// One stage over the `pokemon` stream, with the output tables given as `(name, primary key line)`
/// lines already indented by the caller. A stage id that is not the Pipeline's own: a Pipeline that
/// extracts keeps its id for the extraction.
fn stage(outputs: &str) -> String {
    format!("  pokemon-derived:\n    inputs: [{{stream: pokemon}}]\n    outputs:\n{outputs}")
}

/// One output table of a stage, with its SQL file and its schema; `key` is the `primary_key` line.
fn output(table: &str, key: Option<&str>) -> String {
    let key = key.map_or_else(String::new, |key| format!("        primary_key: {key}\n"));
    format!(
        "      {table}:\n        sql: transform/{table}.sql\n{key}        schema: {{type: object, properties: {{pokemon_id: {{type: integer}}, ability_name: {{type: string}}}}}}\n"
    )
}

#[cfg(unix)]
#[test]
fn a_valid_stage_on_a_manifest_source_validates_in_every_build() {
    // The fixture's source is an API manifest: the Pipeline extracts, and the stage reads what it
    // committed. `clyote validate` checks the shape of the stage and leaves its SQL to the companion.
    let pipeline = configuration(
        "valid-stage",
        Some(&stage(&output(
            "pokemon_abilities",
            Some("[pokemon_id, ability_name]"),
        ))),
    );
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(0), "{diagnostics:?}");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
}

#[cfg(unix)]
#[test]
fn two_outputs_that_each_name_a_key_pass_the_stage_rules() {
    let outputs = format!(
        "{}{}",
        output("pokemon_abilities", Some("[pokemon_id]")),
        output("pokemon_primary_type", Some("[pokemon_id]"))
    );
    let pipeline = configuration("two-outputs", Some(&stage(&outputs)));
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(0), "{diagnostics:?}");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
}

#[cfg(unix)]
#[test]
fn an_output_without_a_primary_key_is_refused_with_its_pointer() {
    let pipeline = configuration("no-key", Some(&stage(&output("pokemon_abilities", None))));
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["CLY-TRANSFORM-PRIMARY-KEY-REQUIRED"]);
    assert_eq!(
        diagnostics[0]["path"],
        "/transform/pokemon-derived/outputs/pokemon_abilities/primary_key"
    );
}

#[cfg(unix)]
#[test]
fn an_invalid_output_name_names_its_pointer() {
    let pipeline = configuration(
        "bad-output-name",
        Some(&stage(&output("Pokemon-Abilities", Some("[pokemon_id]")))),
    );
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["CLY-TRANSFORM-OUTPUT-NAME-INVALID"]);
    assert_eq!(
        diagnostics[0]["path"],
        "/transform/pokemon-derived/outputs/Pokemon-Abilities"
    );
}

#[cfg(unix)]
#[test]
fn a_stage_that_takes_the_pipeline_id_on_a_manifest_source_is_refused() {
    // The id of a stage names its state, so it is not the id of the Pipeline whose extraction has its own.
    let pipeline = configuration(
        "stage-takes-pipeline-id",
        Some(&format!(
            "  pokeapi-transform:\n    inputs: [{{stream: pokemon}}]\n    outputs:\n{}",
            output("pokemon_abilities", Some("[pokemon_id]"))
        )),
    );
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["CLY-STAGE-ID-TAKEN"]);
    assert_eq!(diagnostics[0]["path"], "/transform/pokeapi-transform");
}

#[cfg(unix)]
#[test]
fn a_pipeline_without_stages_validates_in_every_build() {
    let pipeline = configuration("no-stage", None);
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(0), "{diagnostics:?}");
    assert!(diagnostics.is_empty());
}

/// Without its tool a stage cannot be checked, so `validate` and `run` refuse the Pipeline that
/// holds it, `run` before it reads the source.
#[cfg(unix)]
#[test]
fn a_stage_without_its_tool_is_refused_before_any_request() {
    let pipeline = configuration(
        "no-tool",
        Some(&stage(&output(
            "pokemon_abilities",
            Some("[pokemon_id, ability_name]"),
        ))),
    );
    for command in [&["validate", "--pipeline"][..], &["run", "--pipeline"][..]] {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(command)
            .arg(&pipeline)
            .env(
                clyote_core::product::env::TRANSFORM_BIN,
                "/nonexistent/clyote-transform",
            )
            .output()
            .expect("run the Clyote CLI");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{command:?}: {stderr}");
        assert!(
            stderr.contains("CLY-COMPANION-NOT-FOUND"),
            "{command:?}: {stderr}"
        );
        assert!(stderr.contains("pokemon-derived"), "{command:?}: {stderr}");
    }
}

/// A `clyote-view` source is read by the stages alone: there is nothing to extract.
#[cfg(all(unix, feature = "view"))]
#[test]
fn a_view_source_has_no_extraction_to_run_alone() {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join("stages-only-view");
    let dir = bundle.join("pipelines");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    std::fs::create_dir_all(bundle.join("manifests/origin")).expect("create the manifest folder");
    for (file, bytes) in [
        (
            "../manifests/origin/manifest.yaml",
            "api_version: clyote/v1\nkind: clyote-view\norigin:\n  pipeline_id: herbarium-memos\n  bucket: raw-bucket\n  format: parquet\nstreams:\n  - name: surveys\n",
        ),
        (
            "pipeline.yaml",
            "api_version: clyote/v1\nkind: pipeline\nid: derived-surveys\nsource:\n  manifest: origin\ndestination:\n  manifest: gcs\n  config:\n    bucket: derived-bucket\n    format: parquet\nstreams:\n  - name: surveys\n    sync_mode: incremental\ntransform:\n  derived-surveys:\n    inputs: [{stream: surveys}]\n    outputs:\n      survey_readings:\n        sql: transform/survey_readings.sql\n        primary_key: [leg_id]\n        schema:\n          type: object\n          properties:\n            leg_id: {type: string}\n          required: [leg_id]\n",
        ),
    ] {
        std::fs::write(dir.join(file), bytes).expect("write the fixture");
    }
    let pipeline = dir.join("pipeline.yaml");
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(0), "{diagnostics:?}");
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["run", "--json", "-s"])
        .arg(format!("{}.extract", pipeline.display()))
        .output()
        .expect("run the Clyote CLI");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("CLY-RUN-NO-EXTRACTION"), "{stderr}");
}

/// With `--json`, standard output is the one JSON document of the report: the line for a stage that
/// its companion accepted goes to standard error.
#[cfg(unix)]
#[test]
fn a_stage_that_its_companion_accepts_leaves_standard_output_one_json_document() {
    let pipeline = configuration(
        "stage-json",
        Some(&stage(&output(
            "pokemon_abilities",
            Some("[pokemon_id, ability_name]"),
        ))),
    );
    let output: Output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "--json", "--pipeline"])
        .arg(&pipeline)
        .env(
            clyote_core::product::env::TRANSFORM_BIN,
            accepting(&pipeline, clyote_core::product::command::TRANSFORM),
        )
        .output()
        .expect("run the Clyote CLI");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "standard output is not one JSON document ({error}): {}",
            String::from_utf8_lossy(&output.stdout)
        )
    });
    assert!(report["selected_streams"].is_u64(), "{report}");
    assert!(
        stderr.contains("Stage pokemon-derived (transform): valid."),
        "{stderr}"
    );
}

/// A Pipeline whose stage is refused is never called valid, and a stage it does not hold is
/// refused before anything is said of the Pipeline.
#[cfg(unix)]
#[test]
fn a_pipeline_with_a_refused_stage_does_not_read_as_valid() {
    let pipeline = configuration(
        "stage-refused",
        Some(&stage(&output(
            "pokemon_abilities",
            Some("[pokemon_id, ability_name]"),
        ))),
    );
    let companion = accepting(&pipeline, clyote_core::product::command::TRANSFORM);
    let script = std::fs::read_to_string(&companion).expect("the companion");
    std::fs::write(
        &companion,
        script.replace("validate) exit 0", "validate) exit 2"),
    )
    .expect("make the companion refuse");
    let checked = |more: &[&str]| -> Output {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["validate", "pipeline"])
            .arg(&pipeline)
            .args(more)
            .env(clyote_core::product::env::TRANSFORM_BIN, &companion)
            .output()
            .expect("run the Clyote CLI")
    };

    let text = checked(&[]);
    let stdout = String::from_utf8_lossy(&text.stdout);
    let stderr = String::from_utf8_lossy(&text.stderr);
    assert_eq!(text.status.code(), Some(2), "{stdout}{stderr}");
    assert!(stdout.starts_with("Pipeline "), "{stdout}");
    assert!(stdout.contains(" is not valid."), "{stdout}");
    assert!(!stdout.contains(" is valid."), "{stdout}");
    assert!(
        stderr.contains("Stage pokemon-derived (transform) is not valid"),
        "{stderr}"
    );

    let json = checked(&["--json"]);
    assert_eq!(json.status.code(), Some(2));
    let report: Value = serde_json::from_slice(&json.stdout).expect("one document");
    assert_eq!(report["failed_stage"], "pokemon-derived", "{report}");

    for more in [
        &["--stage", "nothing"][..],
        &["--stage", "nothing", "--json"],
    ] {
        let unknown = checked(more);
        let stderr = String::from_utf8_lossy(&unknown.stderr);
        assert_eq!(unknown.status.code(), Some(2), "{stderr}");
        assert!(unknown.stdout.is_empty(), "{more:?}");
        assert!(stderr.contains("has no stage nothing"), "{stderr}");
        if more.contains(&"--json") {
            let found: Value = serde_json::from_slice(&unknown.stderr).expect("diagnostics");
            assert_eq!(found[0]["code"], "CLY-STAGE-NOT-FOUND", "{found}");
        }
    }
}

/// A stage over a `files` source is loaded under the stage's id: the line of a valid Pipeline
/// still calls it by its own.
#[cfg(all(unix, feature = "files"))]
#[test]
fn a_pipeline_over_files_with_a_stage_keeps_its_own_name() {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join("transform-in-place-name");
    let dir = bundle.join("pipelines/surveys");
    std::fs::create_dir_all(dir.join("sql")).expect("create the test directory");
    std::fs::create_dir_all(bundle.join("manifests/origin")).expect("create the manifest folder");
    std::fs::write(
        bundle.join("manifests/origin/manifest.yaml"),
        "api_version: clyote/v1\nkind: files\nformat: parquet\nstreams:\n  - name: surveys\n    path: gs://raw-bucket/surveys/\n    primary_key: [leg_id]\n    columns:\n      - {name: leg_id, type: string, nullable: false}\n",
    )
    .expect("write the manifest");
    std::fs::write(dir.join("sql/readings.sql"), "SELECT leg_id FROM surveys\n")
        .expect("write the SQL");
    let pipeline = dir.join("pipeline.yaml");
    std::fs::write(
        &pipeline,
        "api_version: clyote/v1\nkind: pipeline\nid: surveys\nsource:\n  manifest: origin\ndestination:\n  manifest: gcs\n  config:\n    bucket: derived-bucket\n    format: parquet\nstreams:\n  - name: surveys\n    sync_mode: incremental\ntransform:\n  c:\n    inputs:\n      - stream: surveys\n    outputs:\n      readings:\n        sql: sql/readings.sql\n        primary_key: [leg_id]\n        schema:\n          type: object\n          properties:\n            leg_id: {type: string}\n          required: [leg_id]\n",
    )
    .expect("write the pipeline document");
    let output: Output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "pipeline"])
        .arg(&pipeline)
        .env(
            clyote_core::product::env::TRANSFORM_BIN,
            accepting(&pipeline, clyote_core::product::command::TRANSFORM),
        )
        .output()
        .expect("run the Clyote CLI");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(stdout.starts_with("Pipeline surveys is valid."), "{stdout}");
}
