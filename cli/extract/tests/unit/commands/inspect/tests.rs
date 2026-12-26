use serde_json::{Value, json};

use super::{block, secret_names, summary, terminal_lines};

/// A Pipeline on disk beside its manifest and the SQL of its stage, in a folder of its own.
struct Bundle {
    root: std::path::PathBuf,
}

impl Bundle {
    /// `manifest` is the text of `manifests/pokeapi/manifest.yaml`, `rest` everything of the
    /// Pipeline after its id.
    fn new(manifest: &str, rest: &str) -> Self {
        let root = std::env::temp_dir().join(format!("clyote-show-{}", uuid::Uuid::new_v4()));
        let folder = root.join("pipelines/pokeapi-local");
        std::fs::create_dir_all(folder.join("sql")).unwrap();
        std::fs::create_dir_all(root.join("manifests/pokeapi")).unwrap();
        std::fs::write(root.join("manifests/pokeapi/manifest.yaml"), manifest).unwrap();
        std::fs::write(
            folder.join("sql/species.sql"),
            "select 1 as id, name from pokemon\n",
        )
        .unwrap();
        std::fs::write(
            folder.join("pipeline.yaml"),
            format!("api_version: clyote/v1\nkind: pipeline\nid: pokeapi-local\n{rest}"),
        )
        .unwrap();
        Self { root }
    }

    /// The Pipeline as written, its secret names and what the load made of it.
    fn read(&self) -> (Value, Vec<String>, clyote_core::ValidatedConfiguration) {
        let path = self.root.join("pipelines/pokeapi-local/pipeline.yaml");
        let loaded = crate::commands::load_pipeline(Some(&path))
            .unwrap_or_else(|failure| panic!("{}", failure.stderr_text()));
        let document = clyote_core::read_document_value(&path, "pipeline").unwrap();
        let secrets = secret_names(&document);
        (document, secrets, loaded)
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn pokeapi() -> String {
    std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"
    ))
    .unwrap()
}

/// What `show pipeline` says at a terminal, with `write` as the output block and `stream` as the
/// stream.
fn shown(stream: &str, write: &str) -> Vec<String> {
    let bundle = Bundle::new(
        &pokeapi(),
        &format!(
            "source: {{manifest: pokeapi}}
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
    );
    let (document, secrets, loaded) = bundle.read();
    terminal_lines(&document, &loaded, &secrets).unwrap()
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
            "source settings:",
            "  page_size:  200",
        ]
    );
}

#[test]
fn the_json_summary_names_the_source_the_streams_the_stages_and_the_destinations() {
    let bundle = Bundle::new(
        &pokeapi(),
        "source: {manifest: pokeapi}
destination: {manifest: local, config: {format: parquet, path: data}}
streams: [{name: pokemon, sync_mode: full_refresh}]
output: {write_mode: overwrite}
transform:
  species:
    inputs: [{stream: pokemon}]
    outputs:
      species:
        sql: sql/species.sql
        primary_key: [id]
        schema: {type: object, properties: {id: {type: integer}, name: {type: string}}}
",
    );
    let (document, secrets, loaded) = bundle.read();
    let summary = summary(&loaded, &document, &secrets);
    assert_eq!(summary["pipeline"], "pokeapi-local");
    assert_eq!(summary["source"], "pokeapi");
    assert_eq!(summary["destination"], "local");
    assert_eq!(summary["streams"], json!(["pokemon"]));
    assert_eq!(
        summary["stages"],
        json!([{"id": "species", "kind": "transform"}])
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

#[test]
fn a_secret_of_the_source_is_named() {
    let manifest = pokeapi()
        .replace(
            "\n    page_size:\n",
            "\n    api_key: {type: string, secret: true}\n    page_size:\n",
        )
        .replace(
            "auth:\n  type: none",
            "auth:\n  type: api_key\n  header: x-api-key\n  token: \"{{ config.api_key }}\"",
        );
    let bundle = Bundle::new(
        &manifest,
        "source: {manifest: pokeapi, secrets: {api_key: 'env:FEED_KEY'}}
destination: {manifest: local, config: {format: parquet, path: data}}
streams: [{name: pokemon, sync_mode: full_refresh}]
output: {write_mode: overwrite}
",
    );
    let (document, secrets, loaded) = bundle.read();
    assert_eq!(secrets, ["api_key"]);
    let summary = summary(&loaded, &document, &secrets);
    assert_eq!(summary["secrets"], json!(["api_key"]));
    let lines = terminal_lines(&document, &loaded, &secrets).unwrap();
    assert!(lines.contains(&"secrets: api_key".to_owned()), "{lines:?}");
    let all = format!("{summary}\n{}", lines.join("\n"));
    assert!(!all.contains("FEED_KEY"), "{all}");
}

#[cfg(feature = "postgres-destination")]
#[test]
fn a_secret_of_the_destination_is_named() {
    let bundle = Bundle::new(
        &pokeapi(),
        "source: {manifest: pokeapi}
destination:
  manifest: postgres
  config: {database: feeds, host: localhost, ssl_mode: disable, username: loader}
  secrets: {password_secret: 'env:PGPASS'}
streams: [{name: pokemon, sync_mode: full_refresh}]
output: {write_mode: append}
",
    );
    let (document, secrets, loaded) = bundle.read();
    assert_eq!(secrets, ["password_secret"]);
    let summary = summary(&loaded, &document, &secrets);
    assert_eq!(summary["secrets"], json!(["password_secret"]));
    let lines = terminal_lines(&document, &loaded, &secrets).unwrap();
    assert!(
        lines.contains(&"secrets: password_secret".to_owned()),
        "{lines:?}"
    );
    let all = format!("{summary}\n{}", lines.join("\n"));
    assert!(!all.contains("PGPASS"), "{all}");
}

#[test]
fn settings_are_named_lines_without_the_secret_ones() {
    let settings = json!({
        "base_url": "https://example.test",
        "api_token": "abc",
        "signing_secret": "abc",
        "redacted": "[redacted]",
        "empty": [],
        "none": null,
        "prefix": "",
        "regions": ["eu", "us"],
        "window": {"days": 7, "password": "abc"},
        "filters": [{"field": "a\u{1b}[2J"}],
    });
    let secret = |name: &str| clyote_core::authoring::credential_name(name);
    assert_eq!(
        block("source settings", &settings, &secret),
        [
            "source settings:",
            "  base_url:         https://example.test",
            "  filters.0.field:  a [2J",
            "  prefix:           \"\"",
            "  regions:          eu, us",
            "  window.days:      7",
        ]
    );
    assert!(block("source settings", &json!({}), &secret).is_empty());
    assert!(block("source settings", &Value::Null, &secret).is_empty());
}
