//! The Pipeline document with its `source` and `destination` blocks: where each value belongs,
//! what the report digests, and how the retired three-document form is refused.
mod common;

use clyote_core::{Diagnostic, ValidatedConfiguration, ValidationFailure};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

fn sha256_of(path: &Path) -> String {
    hex::encode(Sha256::digest(std::fs::read(path).unwrap()))
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/pokeapi/pipelines")
        .join(name)
        .join("pipeline.yaml")
}

#[test]
fn one_destination_serves_two_pipelines() {
    common::register_objects();
    let first = clyote_core::load_pipeline(
        &fixture("pokeapi-example"),
        clyote_core::LoadScope::All,
        None,
    )
    .unwrap();
    let second = clyote_core::load_pipeline(
        &fixture("pokeapi-second"),
        clyote_core::LoadScope::All,
        None,
    )
    .unwrap();

    assert_eq!(first.pipeline_id, "pokeapi-example");
    assert_eq!(second.pipeline_id, "pokeapi-second");
    assert_eq!(
        first.report.destination_semantic_sha256,
        second.report.destination_semantic_sha256
    );
    assert_eq!(first.output_identity, second.output_identity);
    assert_eq!(
        first.report.source_semantic_sha256,
        second.report.source_semantic_sha256
    );
    assert_ne!(first.report.pipeline_sha256, second.report.pipeline_sha256);
}

/// The report names the Pipeline document by its bytes as written, and the destination by the
/// values the loader merges from the `destination` block and the `output` block.
#[test]
fn the_report_digests_the_pipeline_as_written() {
    common::register_objects();
    let loaded = clyote_core::load_pipeline(
        &fixture("pokeapi-example"),
        clyote_core::LoadScope::All,
        None,
    )
    .unwrap();
    assert_eq!(
        loaded.report.pipeline_sha256,
        sha256_of(&fixture("pokeapi-example"))
    );
    let merged = serde_json::json!({
        "type": "gcs", "bucket": "replace-with-your-bucket", "format": "parquet",
        "prefix": "pokeapi/", "write_mode": "overwrite"
    });
    assert_eq!(
        loaded.report.destination_sha256,
        hex::encode(Sha256::digest(serde_json::to_vec(&merged).unwrap()))
    );
}

/// The manifest of the fixture bundle is the shipped one, byte for byte.
#[test]
fn the_fixture_bundle_holds_the_shipped_manifest() {
    let bundled = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml");
    assert_eq!(
        sha256_of(&bundled),
        sha256_of(&repo_root().join("sources/pokeapi/0.1.0/manifest.yaml"))
    );
}

/// A temporary bundle holding the shipped manifest under `manifests/pokeapi/`, removed on drop.
struct Staged(PathBuf);

impl Staged {
    fn new(tag: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-pipeline-blocks-{}-{tag}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(path.join("manifests/pokeapi")).unwrap();
        std::fs::create_dir_all(path.join("pipelines")).unwrap();
        std::fs::copy(
            repo_root().join("sources/pokeapi/0.1.0/manifest.yaml"),
            path.join("manifests/pokeapi/manifest.yaml"),
        )
        .unwrap();
        Self(path)
    }

    /// Writes `text` as `pipelines/<name>`.
    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join("pipelines").join(name);
        std::fs::write(&path, text).unwrap();
        path
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const SOURCE: &str = "source:\n  manifest: pokeapi\n  config:\n    page_size: 200\n";
const DESTINATION: &str =
    "destination:\n  manifest: gcs\n  config:\n    bucket: example\n    format: parquet\n";
const HEAD: &str = "api_version: clyote/v1\nkind: pipeline\nid: pokeapi-example\n";
const TAIL: &str = "streams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  schema:\n    type: object\n    properties:\n      name: {type: string}\n    required: [name]\n";

/// The Pipeline document with `source` and `destination` as its two blocks.
fn pipeline(source: &str, destination: &str) -> String {
    format!("{HEAD}{source}{destination}{TAIL}")
}

/// Stage a bundle with `pipeline` as its Pipeline document.
fn stage(tag: &str, pipeline: &str) -> (Staged, PathBuf) {
    let staged = Staged::new(tag);
    let pipeline = staged.write("pipeline.yaml", pipeline);
    (staged, pipeline)
}

fn load(pipeline: &Path) -> Result<ValidatedConfiguration, ValidationFailure> {
    clyote_core::load_pipeline(pipeline, clyote_core::LoadScope::All, None)
}

/// The diagnostics a load failed with; panics when it loads.
fn failure_of(result: Result<ValidatedConfiguration, ValidationFailure>) -> Vec<Diagnostic> {
    match result {
        Ok(_) => panic!("the document set should not load"),
        Err(failure) => failure.0,
    }
}

fn assert_reports(
    result: Result<ValidatedConfiguration, ValidationFailure>,
    code: &str,
    document: &str,
    path: &str,
) {
    let diagnostics = failure_of(result);
    assert!(
        diagnostics
            .iter()
            .any(|d| d.code == code && d.document == document && d.path == path),
        "expected {code} at {document} {path}, got {diagnostics:?}"
    );
}

#[test]
fn pipeline_owned_field_in_the_destination_is_misplaced() {
    common::register_objects();
    let destination = format!("{DESTINATION}    write_mode: append\n");
    let (_staged, path) = stage("misplaced-destination", &pipeline(SOURCE, &destination));
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-FIELD-MISPLACED",
        "pipeline",
        "/destination/config/write_mode",
    );
}

#[test]
fn source_config_outside_the_source_block_is_refused() {
    common::register_objects();
    let text = format!("{}config:\n  page_size: 1\n", pipeline(SOURCE, DESTINATION));
    let (_staged, path) = stage("misplaced-config", &text);
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-UNKNOWN-FIELD",
        "pipeline",
        "/config",
    );
}

#[test]
fn source_secret_references_outside_the_source_block_are_refused() {
    common::register_objects();
    let text = format!(
        "{}secrets:\n  token: projects/x/secrets/y/versions/1\n",
        pipeline(SOURCE, DESTINATION)
    );
    let (_staged, path) = stage("misplaced-secrets", &text);
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-UNKNOWN-FIELD",
        "pipeline",
        "/secrets",
    );
}

#[test]
fn a_destination_field_inside_output_is_misplaced() {
    common::register_objects();
    let text = format!("{}  bucket: example\n", pipeline(SOURCE, DESTINATION));
    let (_staged, path) = stage("misplaced-output", &text);
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-FIELD-MISPLACED",
        "pipeline",
        "/output/bucket",
    );
}

/// The schema of an output table of a stage is in the stage. `output.stream_schemas` is the key of
/// the Pipeline a companion reads, rebuilt from the stage; no document writes it, with a stage or
/// without one.
#[test]
fn output_stream_schemas_in_a_document_is_misplaced_even_next_to_a_stage() {
    common::register_objects();
    let stages = "transform:\n  pokemon-derived:\n    inputs: [{stream: pokemon}]\n    outputs:\n      pokemon_derived:\n        sql: pokemon.sql\n        primary_key: [name]\n        schema: {type: object, properties: {name: {type: string}}}\n";
    for (tag, text) in [
        (
            "stream-schemas-alone",
            format!(
                "{}  stream_schemas:\n    pokemon_derived: {{type: object}}\n",
                pipeline(SOURCE, DESTINATION)
            ),
        ),
        (
            "stream-schemas-with-stage",
            format!(
                "{}  stream_schemas:\n    pokemon_derived: {{type: object}}\n{stages}",
                pipeline(SOURCE, DESTINATION)
            ),
        ),
    ] {
        let (_staged, path) = stage(tag, &text);
        assert_reports(
            load(&path),
            "CLY-DOCUMENT-FIELD-MISPLACED",
            "pipeline",
            "/output/stream_schemas",
        );
    }
}

#[test]
fn streams_in_the_source_block_are_refused() {
    common::register_objects();
    let source = format!("{SOURCE}  streams: []\n");
    let (_staged, path) = stage("misplaced-source", &pipeline(&source, DESTINATION));
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-UNKNOWN-FIELD",
        "pipeline",
        "/source/streams",
    );
}

#[test]
fn a_prefix_in_the_destination_is_misplaced() {
    common::register_objects();
    for field in ["prefix", "table_prefix", "raw_path"] {
        let destination = format!("{DESTINATION}    {field}: pokeapi\n");
        let (_staged, path) = stage("misplaced-prefix", &pipeline(SOURCE, &destination));
        assert_reports(
            load(&path),
            "CLY-DOCUMENT-FIELD-MISPLACED",
            "pipeline",
            &format!("/destination/config/{field}"),
        );
    }
}

#[test]
fn a_wrong_api_version_is_reported() {
    common::register_objects();
    let text = pipeline(SOURCE, DESTINATION).replace("clyote/v1", "clyote/v2");
    let (_staged, path) = stage("version", &text);
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-VERSION-INVALID",
        "pipeline",
        "/api_version",
    );
}

#[test]
fn a_missing_or_wrong_kind_is_reported() {
    common::register_objects();
    let text = pipeline(SOURCE, DESTINATION);
    let (_staged, path) = stage("kind-missing", &text.replace("kind: pipeline\n", ""));
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-KIND-INVALID",
        "pipeline",
        "/kind",
    );

    // A Source or Destination document given as the Pipeline is a retired document, not an
    // unknown kind (design 2026-12-05): the diagnostic says what to do instead.
    for kind in ["source", "destination"] {
        let retired = text.replace("kind: pipeline", &format!("kind: {kind}"));
        let (_staged, path) = stage("kind-retired", &retired);
        assert_reports(
            load(&path),
            "CLY-DOCUMENT-KIND-RETIRED",
            "pipeline",
            "/kind",
        );
    }

    let (_staged, path) = stage(
        "kind-unknown",
        &text.replace("kind: pipeline", "kind: widget"),
    );
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-KIND-INVALID",
        "pipeline",
        "/kind",
    );
}

#[test]
fn an_invalid_manifest_id_is_reported_in_its_block() {
    common::register_objects();
    for (block, text) in [
        (
            "source",
            pipeline(
                &SOURCE.replace("manifest: pokeapi", "manifest: Poke Api"),
                DESTINATION,
            ),
        ),
        (
            "destination",
            pipeline(
                SOURCE,
                &DESTINATION.replace("manifest: gcs", "manifest: GCS Pokeapi"),
            ),
        ),
    ] {
        let (_staged, path) = stage("id", &text);
        assert_reports(
            load(&path),
            "CLY-DOCUMENT-ID-INVALID",
            "pipeline",
            &format!("/{block}/manifest"),
        );
    }
}

#[test]
fn a_missing_source_block_is_reported_in_the_pipeline() {
    common::register_objects();
    let (_staged, path) = stage("source-missing", &pipeline("", DESTINATION));
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-FIELD-MISPLACED",
        "pipeline",
        "/source",
    );
}

/// The retired three-document form: a Pipeline that links a Source or a Destination document by
/// file name. Whatever the link is (relative, absolute, with a backslash, to a file that exists or
/// not), it is refused where it is written, and the message says what to do.
#[test]
fn a_linked_source_or_destination_document_is_refused_as_retired() {
    common::register_objects();
    let staged = Staged::new("links");
    staged.write(
        "source.yaml",
        "api_version: clyote/v1\nkind: source\nid: pokeapi\nconfig:\n  page_size: 200\n",
    );
    staged.write(
        "destination.yaml",
        "api_version: clyote/v1\nkind: destination\nid: gcs-pokeapi\ntype: gcs\nbucket: example\nformat: parquet\n",
    );
    std::fs::create_dir_all(staged.0.join("pipelines/a-directory")).unwrap();
    let absolute = staged.0.join("pipelines/source.yaml");
    for link in [
        "source.yaml",
        absolute.to_str().unwrap(),
        "'sub\\source.yaml'",
        "absent.yaml",
        "a-directory",
    ] {
        let linked = pipeline(&format!("source: {link}\n"), DESTINATION);
        let path = staged.write("linked-source.yaml", &linked);
        let diagnostics = failure_of(load(&path));
        let found = diagnostics
            .iter()
            .find(|d| d.code == "CLY-DOCUMENT-KIND-RETIRED" && d.path == "/source")
            .unwrap_or_else(|| panic!("{link}: {diagnostics:?}"));
        assert!(
            found.message.contains("clyote create pipeline"),
            "{found:?}"
        );
    }
    let linked = pipeline(SOURCE, "destination: destination.yaml\n");
    let path = staged.write("linked-destination.yaml", &linked);
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-KIND-RETIRED",
        "pipeline",
        "/destination",
    );
    // Both links, the whole retired form, are reported together.
    let both = pipeline("source: source.yaml\n", "destination: destination.yaml\n");
    let path = staged.write("linked-both.yaml", &both);
    let refused: Vec<(&str, String)> = failure_of(load(&path))
        .iter()
        .map(|d| (d.code, d.path.clone()))
        .collect();
    assert_eq!(
        refused,
        [
            ("CLY-DOCUMENT-KIND-RETIRED", "/source".to_owned()),
            ("CLY-DOCUMENT-KIND-RETIRED", "/destination".to_owned()),
        ]
    );
}

#[test]
fn a_missing_manifest_is_reported_in_the_source_block() {
    common::register_objects();
    let source = SOURCE.replace("manifest: pokeapi", "manifest: not-there");
    let (_staged, path) = stage("manifest", &pipeline(&source, DESTINATION));
    assert_reports(
        load(&path),
        "CLY-MANIFEST-NOT-FOUND",
        "pipeline",
        "/source/manifest",
    );
}

#[test]
fn retired_pipeline_field_mappings_are_unknown() {
    common::register_objects();
    let text = format!("{}field_mappings: []\n", pipeline(SOURCE, DESTINATION));
    let (_staged, path) = stage("field-mappings", &text);
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-UNKNOWN-FIELD",
        "pipeline",
        "/field_mappings",
    );
}

#[test]
fn an_embedded_source_or_destination_is_refused_as_a_retired_kind() {
    common::register_objects();
    let staged = Staged::new("embedded");
    let mut document: serde_json::Value =
        serde_saphyr::from_str(&pipeline(SOURCE, DESTINATION)).unwrap();
    document["source"] = serde_json::json!({
        "api_version": "clyote/v1", "kind": "source", "id": "pokeapi", "config": {"page_size": 200}
    });
    document["destination"] = serde_json::json!({
        "api_version": "clyote/v1", "kind": "destination", "id": "gcs-pokeapi", "type": "gcs",
        "bucket": "example", "format": "parquet"
    });
    let inline_path = staged.write("embedded.json", &document.to_string());
    let errors = failure_of(load(&inline_path));
    let refused: Vec<(&str, &str)> = errors
        .iter()
        .map(|error| (error.code, error.path.as_str()))
        .collect();
    assert_eq!(
        refused,
        [
            ("CLY-DOCUMENT-KIND-RETIRED", "/source/kind"),
            ("CLY-DOCUMENT-KIND-RETIRED", "/destination/kind"),
        ]
    );
}

/// The quickstart shape: a pipeline that declares no schema.
const PLAIN_PIPELINE: &str = "api_version: clyote/v1\nkind: pipeline\nid: pokeapi-example\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n  manifest: gcs\n  config:\n    bucket: example\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n";

#[test]
fn a_stream_without_a_declared_schema_is_written_with_the_manifest_schema() {
    common::register_objects();
    let (_staged, pipeline) = stage("manifest-schema", PLAIN_PIPELINE);
    let loaded = load(&pipeline).unwrap();
    let destination =
        clyote_core::destinations::destination_document(&loaded.destination_bytes).unwrap();
    assert_eq!(
        destination["schema"],
        serde_json::json!({
            "type": "object",
            "properties": {"name": {"type": "string"}, "url": {"type": "string", "format": "uri"}},
            "required": ["name", "url"]
        })
    );
    // The same schema written out gives the same output: the default is not another identity.
    let explicit = format!(
        "{PLAIN_PIPELINE}  schema:\n    type: object\n    properties:\n      name: {{type: string}}\n      url: {{type: string, format: uri}}\n    required: [name, url]\n"
    );
    let (_staged, pipeline) = stage("manifest-schema-explicit", &explicit);
    let written = load(&pipeline).unwrap();
    assert_eq!(written.output_identity, loaded.output_identity);
    assert_eq!(
        written.report.destination_semantic_sha256,
        loaded.report.destination_semantic_sha256
    );
}

#[test]
fn a_declared_schema_that_contradicts_the_manifest_is_refused_by_validate() {
    common::register_objects();
    // `name` is a string in the manifest: no record can hold an integer there.
    let whole = format!(
        "{PLAIN_PIPELINE}  schema:\n    type: object\n    properties:\n      name: {{type: integer}}\n"
    );
    let (_staged, pipeline) = stage("schema-contradiction", &whole);
    assert_reports(
        load(&pipeline),
        "CLY-DESTINATION-SCHEMA-INCOMPATIBLE",
        "pipeline",
        "/output/schema/properties/name",
    );
    let own = PLAIN_PIPELINE.replace(
        "    sync_mode: full_refresh\n",
        "    sync_mode: full_refresh\n    schema:\n      type: object\n      properties:\n        name: {type: integer}\n",
    );
    let (_staged, pipeline) = stage("stream-schema-contradiction", &own);
    assert_reports(
        load(&pipeline),
        "CLY-DESTINATION-SCHEMA-INCOMPATIBLE",
        "pipeline",
        "/streams/0/schema/properties/name",
    );
    // A narrower or wider schema of compatible types is the pipeline's choice.
    let narrower = format!(
        "{PLAIN_PIPELINE}  schema:\n    type: object\n    properties:\n      name: {{type: [string, \"null\"]}}\n"
    );
    let (_staged, pipeline) = stage("schema-narrower", &narrower);
    load(&pipeline).unwrap();
}

/// `blocks`, the extraction's keys as the older form writes them, under `extract`.
fn under_extract(blocks: &str) -> String {
    let nested: String = blocks.lines().map(|line| format!("  {line}\n")).collect();
    format!("extract:\n{nested}")
}

/// [`pipeline`] with the extraction's keys under `extract`.
fn extract_pipeline(source: &str, destination: &str) -> String {
    format!(
        "{HEAD}{}",
        under_extract(&format!("{source}{destination}{TAIL}"))
    )
}

const CLEAN_STAGE: &str = "transform:\n  clean:\n    inputs:\n      - stream: pokemon\n    outputs:\n      pokemon_clean:\n        sql: clean.sql\n        primary_key: [name]\n        schema:\n          type: object\n          properties:\n            name: {type: string}\n          required: [name]\n";

/// Everything that identifies a load, which the digest of the file as written is not part of.
fn assert_same_load(older: &ValidatedConfiguration, nested: &ValidatedConfiguration) {
    assert_eq!(older.pipeline_id, nested.pipeline_id);
    assert_eq!(older.source_bytes, nested.source_bytes);
    assert_eq!(older.pipeline_bytes, nested.pipeline_bytes);
    assert_eq!(older.destination_bytes, nested.destination_bytes);
    assert_eq!(older.output_identity, nested.output_identity);
    assert_eq!(
        older.report.pipeline_semantic_sha256,
        nested.report.pipeline_semantic_sha256
    );
    assert_eq!(
        older.report.destination_semantic_sha256,
        nested.report.destination_semantic_sha256
    );
    assert_eq!(
        older.report.cursor_definition_sha256,
        nested.report.cursor_definition_sha256
    );
    assert_eq!(
        older.plan.selected_stream_keys(),
        nested.plan.selected_stream_keys()
    );
}

/// The `extract` block changes where the keys are written and nothing a run is identified by.
#[test]
fn a_pipeline_with_an_extract_block_loads_as_the_older_form_does() {
    common::register_objects();
    let staged = Staged::new("extract-same");
    let older = staged.write(
        "older.yaml",
        &format!("{}{CLEAN_STAGE}", pipeline(SOURCE, DESTINATION)),
    );
    let nested = staged.write(
        "nested.yaml",
        &format!("{}{CLEAN_STAGE}", extract_pipeline(SOURCE, DESTINATION)),
    );

    let (first, second) = (load(&older).unwrap(), load(&nested).unwrap());
    assert_same_load(&first, &second);
    assert_eq!(second.report.pipeline_sha256, sha256_of(&nested));

    // What a reader of the file is given holds no `extract`.
    let value = clyote_core::read_document_value(&nested, "pipeline").unwrap();
    assert!(value.get("extract").is_none());
    assert_eq!(value["source"]["manifest"], "pokeapi");
}

#[test]
fn an_extract_block_that_is_written_wrong_is_refused() {
    common::register_objects();
    for (tag, text, code, at) in [
        (
            "extract-twice",
            format!("{}{TAIL}", extract_pipeline(SOURCE, DESTINATION)),
            "CLY-DOCUMENT-EXTRACT-REPEATED",
            "/streams",
        ),
        (
            "extract-unknown",
            format!("{}  id: other\n", extract_pipeline(SOURCE, DESTINATION)),
            "CLY-DOCUMENT-UNKNOWN-FIELD",
            "/extract/id",
        ),
        (
            "extract-list",
            format!("{HEAD}extract: [source]\n"),
            "CLY-DOCUMENT-EXTRACT-INVALID",
            "/extract",
        ),
    ] {
        let (_staged, path) = stage(tag, &text);
        assert_reports(load(&path), code, "pipeline", at);
    }
}

#[test]
fn a_diagnostic_about_a_key_of_extract_names_the_path_as_written() {
    common::register_objects();
    let destination = format!("{DESTINATION}    write_mode: append\n");
    let (_staged, path) = stage("extract-misplaced", &extract_pipeline(SOURCE, &destination));
    assert_reports(
        load(&path),
        "CLY-DOCUMENT-FIELD-MISPLACED",
        "pipeline",
        "/extract/destination/config/write_mode",
    );

    let (_staged, path) = stage("extract-no-destination", &extract_pipeline(SOURCE, ""));
    assert_reports(
        load(&path),
        "CLY-PIPELINE-DESTINATION-REQUIRED",
        "pipeline",
        "/extract/destination",
    );
}

/// `parallel` says how fast a run goes: the same Pipeline with and without it loads to the same
/// extraction, so no id, state, cursor definition or digest of what it commits changes.
#[test]
fn parallel_under_extract_changes_nothing_a_run_is_identified_by() {
    common::register_objects();
    let staged = Staged::new("parallel-same");
    let plain = staged.write("plain.yaml", &extract_pipeline(SOURCE, DESTINATION));
    let parallel = staged.write(
        "parallel.yaml",
        &format!("{}  parallel: 4\n", extract_pipeline(SOURCE, DESTINATION)),
    );

    let plain = load(&plain).unwrap();
    let parallel = load(&parallel).unwrap();

    assert_same_load(&plain, &parallel);
    assert_eq!(plain.report.source_sha256, parallel.report.source_sha256);
    assert_eq!(parallel.write_parallelism, 1, "only a run raises it");
}

#[test]
fn a_parallel_value_out_of_range_is_refused_at_its_path() {
    common::register_objects();
    for (tag, value) in [
        ("parallel-none", "0"),
        ("parallel-many", "33"),
        ("parallel-map", "{extract: 2}"),
    ] {
        let (_staged, pipeline) = stage(
            tag,
            &format!(
                "{}  parallel: {value}\n",
                extract_pipeline(SOURCE, DESTINATION)
            ),
        );

        assert_reports(
            load(&pipeline),
            "CLY-PARALLEL-INVALID",
            "pipeline",
            "/extract/parallel",
        );
    }
}

const NOTIFY: &str =
    "notify:\n  - url: env:ALERT_WEBHOOK_URL\n    on:\n      - failure\n      - recovery\n";

/// `notify` says whom a run tells: with and without it the Pipeline loads to the same extraction,
/// so no state is lost when a team adds it.
#[test]
fn notify_changes_nothing_a_run_is_identified_by() {
    common::register_objects();
    let staged = Staged::new("notify-same");
    let without = format!("{}{CLEAN_STAGE}", pipeline(SOURCE, DESTINATION));
    let plain = staged.write("plain.yaml", &without);
    let notified = staged.write("notified.yaml", &format!("{without}{NOTIFY}"));

    let first = load(&plain).unwrap();
    let second = load(&notified).unwrap();

    assert_same_load(&first, &second);
}

#[test]
fn a_literal_notify_address_is_refused_at_its_path() {
    common::register_objects();
    let (_staged, path) = stage(
        "notify-literal",
        &format!(
            "{}notify:\n  - url: https://hooks.example.invalid/canary-token\n",
            pipeline(SOURCE, DESTINATION)
        ),
    );
    assert_reports(
        load(&path),
        "CLY-INLINE-SECRET",
        "pipeline",
        "/notify/0/url",
    );
    let shown = format!("{:?}", failure_of(load(&path)));
    assert!(!shown.contains("canary-token"), "{shown}");
}
