#[cfg(feature = "http")]
use super::checked_line;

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
            "/../../sources/pokeapi/0.1.0/manifest.yaml"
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
            "/../../sources/pokeapi/0.1.0/manifest.yaml"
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
