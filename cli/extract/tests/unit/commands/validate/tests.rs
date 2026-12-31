#[cfg(feature = "http")]
use super::checked_line;
use super::schedule_runs;

/// The first line `validate` prints for a Pipeline with the pokeapi source and `blocks`, loaded
/// from disk as the command loads it.
#[cfg(feature = "http")]
fn first_line(blocks: &str) -> String {
    let root = std::env::temp_dir().join(format!("clyote-validate-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(root.join("pipelines/pokeapi-raw")).unwrap();
    std::fs::create_dir_all(root.join("manifests/pokeapi")).unwrap();
    std::fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"
        ),
        root.join("manifests/pokeapi/manifest.yaml"),
    )
    .unwrap();
    let path = root.join("pipelines/pokeapi-raw/pipeline.yaml");
    std::fs::write(
        &path,
        format!(
            "api_version: clyote/v1
kind: pipeline
id: pokeapi-raw
source: {{manifest: pokeapi}}
{blocks}
streams: [{{name: pokemon, sync_mode: full_refresh}}]
"
        ),
    )
    .unwrap();
    let loaded = crate::commands::load_pipeline_for_source(Some(&path))
        .unwrap_or_else(|failure| panic!("{}", failure.stderr_text()));
    let line = checked_line(Some(&path), &loaded);
    std::fs::remove_dir_all(&root).unwrap();
    line
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn the_first_line_names_the_source_and_the_destination_the_load_checked() {
    assert_eq!(
        first_line(
            "destination: {manifest: local, config: {format: parquet, path: data}}
output: {write_mode: append}"
        ),
        "Pipeline pokeapi-raw is valid. Source pokeapi and destination local are valid too."
    );
}

#[cfg(feature = "http")]
#[test]
fn the_first_line_of_a_pipeline_without_a_destination_claims_none() {
    assert_eq!(
        first_line(""),
        "Pipeline pokeapi-raw is valid. Source pokeapi is valid too. It has no destination block, \
         which `clyote run` needs."
    );
}

/// A project with the manifest `pokeapi` and the `settings.yaml` that `more` ends.
#[cfg(feature = "http")]
fn manifests_only(more: &str) -> std::path::PathBuf {
    let root = std::env::temp_dir().join(format!("clyote-validate-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(root.join("manifests/pokeapi")).unwrap();
    std::fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"
        ),
        root.join("manifests/pokeapi/manifest.yaml"),
    )
    .unwrap();
    std::fs::write(
        root.join("settings.yaml"),
        format!("api_version: clyote/v1\nkind: settings\n{more}"),
    )
    .unwrap();
    root
}

#[cfg(feature = "http")]
#[test]
fn a_manifest_is_refused_with_the_settings_of_its_project() {
    let good = manifests_only("");
    let path = good.join("manifests/pokeapi/manifest.yaml");
    assert!(super::checked_manifest(&path).is_ok());
    std::fs::remove_dir_all(good).unwrap();

    let wrong = manifests_only("unknown: 1\n");
    let path = wrong.join("manifests/pokeapi/manifest.yaml");
    let failure = super::checked_manifest(&path).unwrap_err();
    assert_eq!(failure.0[0].path, "/unknown");
    assert_eq!(
        super::validate_manifest(&path, true),
        super::EXIT_NOT_STARTED
    );
    std::fs::remove_dir_all(wrong).unwrap();
}

#[cfg(feature = "http")]
#[test]
fn a_serve_project_beside_manifests_alone_is_refused_with_their_settings() {
    let wrong = manifests_only("unknown: 1\n");
    let file = wrong.join("serve.yaml");
    let failure = super::check_settings_beside(&file).unwrap_err();
    assert_eq!(failure.0[0].path, "/unknown");
    assert_eq!(
        super::validate_serve_project(&file, true),
        super::EXIT_NOT_STARTED
    );
    // With Pipelines, the load of each one says it.
    std::fs::create_dir(wrong.join("pipelines")).unwrap();
    assert!(super::check_settings_beside(&file).is_ok());
    std::fs::remove_dir_all(wrong).unwrap();
}

/// Friday 2026-12-25 at 12:00 UTC.
fn now() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(1_798_200_000, 0).unwrap()
}

#[test]
fn the_next_runs_of_a_schedule_are_said_in_its_time_zone() {
    let document = serde_json::json!({
        "schedule": "0 9 * * 1-5",
        "schedule_time_zone": "America/Sao_Paulo",
    });
    let runs = schedule_runs(&document, now()).unwrap();
    assert_eq!(
        runs.line().unwrap(),
        "Next runs: 2026-12-28 09:00 (America/Sao_Paulo), 2026-12-29 09:00 (America/Sao_Paulo), \
         2026-12-30 09:00 (America/Sao_Paulo)\n\
         These start only while `clyote serve project serve.yaml` runs."
    );
    assert_eq!(runs.warning(), None);
    assert_eq!(
        runs.json(),
        serde_json::json!({
            "expression": "0 9 * * 1-5",
            "time_zone": "America/Sao_Paulo",
            "next_runs": [
                "2026-12-28T12:00:00Z",
                "2026-12-29T12:00:00Z",
                "2026-12-30T12:00:00Z"
            ],
        })
    );
}

#[test]
fn a_schedule_that_never_fires_is_warned_of_and_no_schedule_says_nothing() {
    let runs = schedule_runs(&serde_json::json!({"schedule": "0 0 31 2 *"}), now()).unwrap();
    assert_eq!(runs.line(), None);
    assert_eq!(
        runs.warning().unwrap(),
        "schedule `0 0 31 2 *` never fires: no day of the next eight years matches it."
    );
    assert!(schedule_runs(&serde_json::json!({}), now()).is_none());
}

#[test]
fn a_stage_time_limit_within_what_a_run_holds_back_is_warned_of() {
    let root = std::env::temp_dir().join(format!("clyote-validate-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("pipeline.yaml");
    std::fs::write(
        &path,
        "id: memos
enrich:
  short:
    limits: {deadline_seconds: 50}
    outputs: {a: {}, b: {}}
  long:
    limits: {deadline_seconds: 51}
    outputs: {c: {}, d: {}}
",
    )
    .unwrap();
    let document = clyote_core::read_document_value(&path, "pipeline").unwrap();
    let warned = super::time_limit_warnings(Some(&path), &document, |_| true);
    assert_eq!(
        warned,
        [
            "enrich.short.limits.deadline_seconds is 50 s, and a run with both output tables to write holds 50 s back to end (10 s, and 20 s for each table), so it cannot commit: with rows to ask about, it is refused before its first call. Set it to at least 51; reading the rows and the calls need their time on top of that."
        ]
    );
    assert!(super::time_limit_warnings(Some(&path), &document, |id| id == "long").is_empty());
    std::fs::remove_dir_all(root).unwrap();
}
