use super::overview_lines;

/// What `show pipeline` says of a Pipeline file on disk, with `write` as its output block and
/// `stream` as its stream.
fn shown(stream: &str, write: &str) -> Vec<String> {
    let root = std::env::temp_dir().join(format!("clyote-show-{}", uuid::Uuid::new_v4()));
    let folder = root.join("pipelines/pokeapi-local");
    std::fs::create_dir_all(folder.join("sql")).unwrap();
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
        folder.join("sql/species.sql"),
        "select 1 as id, name from pokemon\n",
    )
    .unwrap();
    let path = folder.join("pipeline.yaml");
    std::fs::write(
        &path,
        format!(
            "api_version: clyote/v1
kind: pipeline
id: pokeapi-local
source: {{manifest: pokeapi}}
destination: {{manifest: local, config: {{format: parquet, path: data}}}}
streams: [{stream}]
{write}
transform:
  species:
    inputs: [{{stream: pokemon}}]
    outputs:
      species:
        sql: sql/species.sql
        primary_key: [id]
        schema: {{type: object, properties: {{id: {{type: integer}}, name: {{type: string}}}}}}
"
        ),
    )
    .unwrap();
    let loaded = crate::commands::load_pipeline(Some(&path))
        .unwrap_or_else(|failure| panic!("{}", failure.stderr_text()));
    let lines = overview_lines(&path, &loaded).unwrap();
    std::fs::remove_dir_all(&root).unwrap();
    lines
}

#[test]
fn a_pipeline_is_shown_with_its_ends_its_streams_and_its_stages() {
    assert_eq!(
        shown(
            "{name: pokemon, sync_mode: full_refresh}",
            "output: {write_mode: overwrite}"
        ),
        [
            "pipeline: pokeapi-local",
            "source: pokeapi",
            "destination: local",
            "write mode: overwrite",
            "streams:",
            "  pokemon  full_refresh",
            "stages:",
            "  species  transform",
        ]
    );
}

#[test]
fn a_stream_with_its_own_write_mode_is_told_as_a_run_applies_it() {
    let lines = shown(
        "{name: pokemon, sync_mode: full_refresh, write_mode: append}",
        "output: {write_mode: overwrite}",
    );
    assert!(
        lines.contains(&"write mode: append".to_owned()),
        "{lines:?}"
    );
}
