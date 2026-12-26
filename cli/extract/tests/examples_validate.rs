//! Representative pipelines and a serve project validate without network access.
#![cfg(all(feature = "gcs", feature = "http"))]

use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const POKEAPI_PIPELINE: &str = include_str!(
    "../../../core/core/tests/fixtures/pokeapi/pipelines/pokeapi-example/pipeline.yaml"
);

/// A bundle in a temporary directory: `manifests/<id>/manifest.yaml` beside `pipelines/`.
struct FixtureDir(PathBuf);

impl FixtureDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("clyote-validate-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(path.join("pipelines")).unwrap();
        Self(path)
    }

    /// Writes a file under `pipelines/`, where a Pipeline finds the manifests of the bundle.
    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join("pipelines").join(name);
        fs::write(&path, contents).unwrap();
        path
    }

    fn manifest(&self, id: &str, contents: &str) {
        let dir = self.0.join("manifests").join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("manifest.yaml"), contents).unwrap();
    }

    fn pokeapi() -> Self {
        let dir = Self::new();
        dir.manifest(
            "pokeapi",
            include_str!(
                "../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"
            ),
        );
        dir
    }
}

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn validate(flag: &str, path: &Path, json: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    command.args(["validate", flag]).arg(path);
    if json {
        command.arg("--json");
    }
    command.output().expect("run the Clyote CLI")
}

fn assert_valid(output: &Output) {
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The first diagnostic code of the JSON array a refused validation prints on stderr.
fn first_code(output: &Output) -> String {
    let diagnostics: Value = serde_json::from_slice(&output.stderr).unwrap_or_else(|error| {
        panic!(
            "stderr is not JSON ({error}): {}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    diagnostics[0]["code"]
        .as_str()
        .expect("the first diagnostic has a code")
        .to_owned()
}

fn assert_valid_or_not_compiled(flag: &str, path: &Path, compiled: bool) {
    let output = validate(flag, path, true);
    if compiled {
        assert_valid(&output);
        return;
    }
    assert_eq!(
        output.status.code(),
        Some(2),
        "stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let code = first_code(&output);
    assert!(
        code == "CLY-TYPE-NOT-COMPILED" || code == "CLY-SOURCE-TYPE-UNSUPPORTED",
        "unexpected diagnostic {code} for {}",
        path.display()
    );
}

#[test]
fn the_pokeapi_example_pipeline_validates() {
    let dir = FixtureDir::pokeapi();
    let pipeline = dir.write("pipeline.yaml", POKEAPI_PIPELINE);
    assert_valid(&validate("--pipeline", &pipeline, false));
}

type ServeEntry<'a> = (&'a str, &'a str, Option<u64>, Option<u64>, Option<&'a str>);

/// The serve project example hosts PokeAPI in one process.
#[test]
fn the_serve_project_example_validates() {
    let dir = FixtureDir::pokeapi();
    dir.write(
        "pipeline.yaml",
        &format!("{POKEAPI_PIPELINE}schedule: \"*/15 * * * *\"\n"),
    );
    let serve = dir.write(
        "serve.yaml",
        r#"api_version: clyote/v1
kind: serve
limits:
  max_concurrent_runs: 3
  shutdown_seconds: 9
classes:
  backfill:
    max_concurrent_runs: 1
pipelines:
  - pipeline: pipeline.yaml
"#,
    );
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "project", "--json"])
        .arg(&serve)
        .output()
        .expect("run the Clyote CLI");
    assert_valid(&output);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let entries: Vec<ServeEntry<'_>> = report["pipelines"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["pipeline_id"].as_str().unwrap(),
                entry["runner"].as_str().unwrap(),
                entry["cadence_seconds"].as_u64(),
                entry["phase_seconds"].as_u64(),
                entry["after"].as_str(),
            )
        })
        .collect();
    assert_eq!(
        entries,
        [("pokeapi-example", "clyote", Some(900), Some(0), None)]
    );
}

/// The project of the Compose example, as the `clyote` service mounts it.
#[cfg(all(feature = "files", feature = "postgres-destination"))]
#[test]
fn the_compose_project_validates() {
    let serve =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../deploy/compose/project/serve.yaml");
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "project", "--json"])
        .arg(&serve)
        .output()
        .expect("run the Clyote CLI");
    assert_valid(&output);
}

#[test]
fn the_postgres_example_pipeline_validates_or_names_the_missing_feature() {
    let dir = FixtureDir::new();
    dir.manifest(
        "postgres",
        include_str!("../../../sources/postgres/manifest.yaml"),
    );
    let pipeline = dir.write(
        "pipeline.yaml",
        r#"api_version: clyote/v1
kind: pipeline
id: orders-prod
source:
  manifest: postgres
  config:
    host: db.example.internal
    port: 5432
    database: commerce
    username: clyote_reader
    ssl_mode: verify-full
  secrets:
    password: projects/example/secrets/postgres-reader/versions/latest
destination:
  manifest: gcs
  config:
    bucket: replace-with-your-bucket
    format: parquet
streams:
  - name: orders
    sync_mode: incremental
    cursor_field: updated_id
output:
  prefix: postgres/orders/
  write_mode: append
  schema:
    type: object
    properties:
      id: { type: integer }
      updated_id: { type: integer }
      total: { type: number }
    required: [id, updated_id]
"#,
    );
    assert_valid_or_not_compiled("--pipeline", &pipeline, cfg!(feature = "postgres"));
}

#[test]
fn the_bigquery_example_pipeline_validates_or_names_the_missing_feature() {
    let dir = FixtureDir::pokeapi();
    let pipeline = dir.write(
        "pipeline.yaml",
        &POKEAPI_PIPELINE
            .replace(
                "  manifest: gcs\n  config:\n    bucket: replace-with-your-bucket\n    format: parquet\n",
                "  manifest: bigquery\n  config:\n    project: replace-with-your-gcp-project\n    dataset: clyote\n    location: US\n",
            )
            .replace("  prefix: pokeapi/", "  table_prefix: clyote"),
    );
    assert_valid_or_not_compiled("--pipeline", &pipeline, cfg!(feature = "bigquery"));
}

/// One `sources/<type>/manifest.yaml` of the repository, and what a Pipeline over it writes.
struct Shipped {
    source: &'static str,
    compiled: bool,
    /// The keys of the `source` block after `manifest`.
    block: &'static str,
    stream: &'static str,
    sync_mode: &'static str,
    write_mode: &'static str,
}

/// What the `output` block declares for a source whose document names no columns.
const OUTPUT_SCHEMA: &str =
    "  schema:\n    type: object\n    properties:\n      id:\n        type: integer\n";

/// Each shipped source document loads in a build that holds its source. A document the loader
/// refuses is otherwise unseen: the tests of a source build their documents themselves.
#[test]
fn every_shipped_source_document_validates_or_names_the_missing_feature() {
    const PASSWORD: &str = "  secrets:\n    password: env:SOURCE_PASSWORD\n";
    fn database(compiled: bool, source: &'static str, block: &'static str) -> Shipped {
        Shipped {
            source,
            compiled,
            block,
            stream: "orders",
            sync_mode: "full_refresh",
            write_mode: "append",
        }
    }
    let cases = [
        database(
            cfg!(feature = "bigquery"),
            "bigquery",
            "  config:\n    project: example-project\n    dataset: sales\n",
        ),
        database(
            cfg!(feature = "duckdb"),
            "duckdb",
            "  config:\n    path: warehouse.duckdb\n",
        ),
        database(cfg!(feature = "files"), "files", ""),
        database(
            cfg!(feature = "mssql"),
            "mssql",
            "  config:\n    host: db.example.internal\n    database: commerce\n    username: reader\n",
        ),
        database(
            cfg!(feature = "mysql"),
            "mysql",
            "  config:\n    host: db.example.internal\n    database: commerce\n    username: reader\n",
        ),
        database(
            cfg!(feature = "postgres"),
            "postgres",
            "  config:\n    host: db.example.internal\n    database: commerce\n    username: reader\n",
        ),
        Shipped {
            source: "sheets",
            compiled: cfg!(feature = "sheets"),
            block: "  config:\n    spreadsheet: 1AbCdEfGhIjKlMnOpQrStUvWxYz0123456789\n",
            stream: "Orders",
            sync_mode: "full_refresh",
            write_mode: "append",
        },
        // A view repeats rows after its origin is rewritten, so it takes a deduplicating mode.
        Shipped {
            source: "view",
            compiled: cfg!(feature = "view"),
            block: "",
            stream: "orders",
            sync_mode: "incremental",
            write_mode: "append_deduped",
        },
    ];

    let sources = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources");
    let mut shipped: Vec<String> = fs::read_dir(&sources)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.join("manifest.yaml").is_file())
        .map(|path| path.file_name().unwrap().to_string_lossy().into_owned())
        // Not a manifest a Pipeline names: a transform or enrich stage builds that source itself.
        .filter(|name| name != "derived")
        .collect();
    shipped.sort();
    let listed: Vec<&str> = cases.iter().map(|case| case.source).collect();
    let mut sorted = listed.clone();
    sorted.sort_unstable();
    assert_eq!(
        shipped, sorted,
        "a shipped source document has no case here"
    );

    for case in cases {
        let source = case.source;
        let dir = FixtureDir::new();
        dir.manifest(
            source,
            &fs::read_to_string(sources.join(source).join("manifest.yaml")).unwrap(),
        );
        let secrets = if matches!(source, "mssql" | "mysql" | "postgres") {
            PASSWORD
        } else {
            ""
        };
        let schema = if source == "sheets" {
            ""
        } else {
            OUTPUT_SCHEMA
        };
        let pipeline = dir.write(
            "pipeline.yaml",
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: shipped-{source}\nsource:\n  manifest: {source}\n{}{secrets}destination:\n  manifest: gcs\n  config:\n    bucket: replace-with-your-bucket\n    format: parquet\nstreams:\n  - name: {}\n    sync_mode: {}\noutput:\n  write_mode: {}\n{schema}",
                case.block, case.stream, case.sync_mode, case.write_mode
            ),
        );
        let output = validate("--pipeline", &pipeline, true);
        if case.compiled || output.status.success() {
            assert_eq!(
                output.status.code(),
                Some(0),
                "{source}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        } else {
            let code = first_code(&output);
            assert!(
                code == "CLY-TYPE-NOT-COMPILED" || code == "CLY-SOURCE-TYPE-UNSUPPORTED",
                "{source}: unexpected diagnostic {code}"
            );
        }
    }
}

#[cfg(feature = "localfs")]
#[test]
fn the_local_openapi_example_bootstraps_and_validates() {
    let dir = FixtureDir::new();
    let out_dir = dir.0.join("repo");
    let data_dir = dir.0.join("data");
    let spec_path = dir.write(
        "openapi.yaml",
        r##"openapi: 3.0.3
info:
  title: Local Orders Example API
  version: 1.0.0
servers:
  - url: https://api.example.invalid/v1
components:
  securitySchemes:
    bearerAuth:
      type: http
      scheme: bearer
  schemas:
    Order:
      type: object
      required:
        - id
        - updated_at
      properties:
        id:
          type: string
        updated_at:
          type: string
          format: date-time
        total_cents:
          type: integer
          nullable: true
paths:
  /orders:
    get:
      operationId: listOrders
      parameters:
        - name: page
          in: query
          required: false
          schema:
            type: integer
      responses:
        "200":
          description: Paged orders list
          content:
            application/json:
              schema:
                type: object
                properties:
                  items:
                    type: array
                    items:
                      $ref: "#/components/schemas/Order"
                  next_page:
                    type: integer
                    nullable: true
"##,
    );
    let import_output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["create", "manifest", "--offline", "--from-openapi"])
        .arg(&spec_path)
        .arg("-o")
        .arg(out_dir.join("manifests/openapi/manifest.yaml"))
        .output()
        .unwrap();
    assert!(
        import_output.status.success(),
        "clyote create manifest --from-openapi failed: {}",
        String::from_utf8_lossy(&import_output.stderr)
    );
    let init_output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args([
            "create",
            "pipeline",
            "openapi",
            "--source",
            "openapi",
            "--destination",
            "local",
            "--destination-value",
        ])
        .arg(format!("path={}", data_dir.display()))
        // The command invents no reference: the secret the draft declares is named by the caller.
        .args(["--source-secret", "api_token=env:API_TOKEN"])
        .args(["--destination-value", "format=parquet", "--dir"])
        .arg(&out_dir)
        .arg("--yes")
        .output()
        .unwrap();
    assert!(
        init_output.status.success(),
        "clyote create pipeline failed: {}",
        String::from_utf8_lossy(&init_output.stderr)
    );
    let pipeline = out_dir.join("pipelines/openapi/pipeline.yaml");
    let validate_output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "--pipeline", pipeline.to_str().unwrap()])
        .output()
        .unwrap();
    assert_valid(&validate_output);
}
