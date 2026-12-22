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
