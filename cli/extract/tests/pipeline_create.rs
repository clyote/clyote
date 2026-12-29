//! `clyote create pipeline` writes one
//! Pipeline from flags and from what each manifest's `config_schema` says must be filled. A
//! published manifest the project lacks is downloaded, here from a server of this machine.
#![cfg(all(feature = "http", feature = "localfs", feature = "gcs"))]
#[path = "support/registry.rs"]
mod registry;
use serde_json::Value;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-create-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn repo(&self) -> PathBuf {
        self.0.join("repo")
    }

    /// `create pipeline` in this workspace's `repo` bundle; a closed port is the only proxy.
    fn create(&self, extra: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["create", "pipeline", "--dir"])
            .arg(self.repo())
            .args(extra)
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .env("ALL_PROXY", "http://127.0.0.1:1")
            .env("API_TOKEN", "planted-secret-do-not-write")
            .env(registry::VARIABLE, registry::url())
            .env_remove("CLYOTE_CONFIG_DIR")
            .output()
            .unwrap()
    }

    /// The flags of the pokeapi-into-local Pipeline `pokemon`.
    fn local(&self) -> Vec<String> {
        vec![
            "--source".into(),
            "pokeapi".into(),
            "pokemon".into(),
            "--destination".into(),
            "local".into(),
            "--destination-value".into(),
            format!("path={}", self.0.join("data").display()),
            "--destination-value".into(),
            "format=parquet".into(),
        ]
    }

    fn run_local(&self, extra: &[&str]) -> Output {
        let mut flags = self.local();
        flags.extend(extra.iter().map(|flag| (*flag).to_owned()));
        let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
        self.create(&flags)
    }

    /// Put a manifest into the bundle, as a person who wrote one would.
    fn manifest(&self, id: &str, text: &str) {
        let folder = self.repo().join("manifests").join(id);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(folder.join("manifest.yaml"), text).unwrap();
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn success(output: &Output) {
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn refused(output: &Output) -> String {
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.stdout.is_empty(),
        "a refusal prints nothing on stdout"
    );
    String::from_utf8(output.stderr.clone()).unwrap()
}

fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn visit(root: &Path, dir: &Path, result: &mut BTreeMap<PathBuf, Vec<u8>>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                visit(root, &path, result);
            } else {
                result.insert(
                    path.strip_prefix(root).unwrap().to_owned(),
                    std::fs::read(path).unwrap(),
                );
            }
        }
    }
    let mut result = BTreeMap::new();
    if root.is_dir() {
        visit(root, root, &mut result);
    }
    result
}

fn validate(pipeline: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "--pipeline"])
        .arg(pipeline)
        .output()
        .unwrap()
}

/// A manifest with a secret, a date, a bounded integer with a default and a closed schema.
const TICKETS: &str = "\
api_version: clyote/v1
kind: manifest
id: tickets
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_key, start_date]
  properties:
    api_key: {type: string, secret: true, description: API key sent in the X-Api-Key header.}
    start_date: {type: string, format: date, description: First day to read.}
    page_size: {type: integer, minimum: 1, maximum: 500, default: 100}
    verbose: {type: boolean}
base_url: https://api.example.com/v1/
auth:
  type: api_key
  header: X-Api-Key
  token: \"{{ config.api_key }}\"
streams:
  - name: tickets
    path: tickets
    records_path: [data]
    primary_key: [id]
    pagination: {type: offset, page_size: \"{{ config.page_size }}\", offset_param: offset}
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%d\"
      start: \"{{ config.start_date }}\"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: {type: integer}
        updated_at: {type: string, format: date-time}
";

/// The flags that fill `TICKETS` into the `local` destination of `workspace`.
fn tickets(workspace: &Workspace, extra: &[&str]) -> Output {
    let path = format!("path={}", workspace.0.join("data").display());
    let mut flags = vec![
        "support",
        "--source",
        "tickets",
        "--destination",
        "local",
        "--destination-value",
        path.as_str(),
        "--destination-value",
        "format=parquet",
    ];
    flags.extend_from_slice(extra);
    workspace.create(&flags)
}

const TICKET_VALUES: &[&str] = &[
    "--source-secret",
    "api_key=env:TICKETS_API_KEY",
    "--source-value",
    "start_date=2026-01-01",
];

#[test]
fn creates_a_pipeline_and_a_second_run_is_refused_until_forced() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let repo = workspace.repo();
    let before = files(&repo);
    assert_eq!(
        before[Path::new("manifests/official/pokeapi/0.1.0/manifest.yaml")],
        include_bytes!("../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml")
    );
    let again = workspace.run_local(&[]);
    assert!(refused(&again).contains("CLY-PIPELINE-WRITE-REFUSED"));
    assert_eq!(before, files(&repo));
    success(&workspace.run_local(&["--force"]));
    assert_eq!(before, files(&repo));
    for bytes in before.values() {
        assert!(!String::from_utf8_lossy(bytes).contains("planted-secret-do-not-write"));
    }
    success(&validate(&repo.join("pipelines/pokemon/pipeline.yaml")));
}

#[test]
fn a_default_is_written_only_when_the_command_line_gave_it() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--yes"]);
    success(&tickets(&workspace, &flags));
    let text =
        std::fs::read_to_string(workspace.repo().join("pipelines/support/pipeline.yaml")).unwrap();
    assert!(!text.contains("page_size"), "{text}");
    assert!(text.contains("env:TICKETS_API_KEY"), "{text}");
    assert!(text.contains("2026-01-01"), "{text}");
    success(&validate(
        &workspace.repo().join("pipelines/support/pipeline.yaml"),
    ));
    let other = Workspace::new();
    other.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--source-value", "page_size=250", "--yes"]);
    success(&tickets(&other, &flags));
    let text =
        std::fs::read_to_string(other.repo().join("pipelines/support/pipeline.yaml")).unwrap();
    assert!(text.contains("\n      page_size: 250\n"), "{text}");
}

#[test]
fn a_manifest_over_plain_http_names_the_list_that_would_accept_it() {
    let workspace = Workspace::new();
    workspace.manifest(
        "local-api",
        "api_version: clyote/v1\nkind: manifest\nid: local-api\nversion: 0.1.0\n\
         base_url: http://api.example.internal/\nstreams:\n- name: items\n  path: items\n\
         \x20 records_path:\n  - items\n  schema:\n    type: object\n",
    );
    let before = files(&workspace.repo());
    let output = workspace.create(&[
        "--source",
        "local-api",
        "items",
        "--destination",
        "local",
        "--yes",
    ]);
    let text = refused(&output);
    assert!(
        text.contains("CLY-EGRESS-INSECURE-HTTP-HOST-NOT-LISTED"),
        "{text}"
    );
    assert!(text.contains("network.insecure_http_hosts"), "{text}");
    assert!(text.contains("by hand"), "{text}");
    assert_eq!(before, files(&workspace.repo()));
}

#[test]
fn a_secret_given_as_a_value_is_refused_without_echo_and_nothing_is_written() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let before = files(&workspace.repo());
    let output = tickets(
        &workspace,
        &[
            "--source-value",
            "api_key=sk-live-1234567890",
            "--source-value",
            "start_date=2026-01-01",
            "--yes",
        ],
    );
    let text = refused(&output);
    assert!(text.contains("CLY-INLINE-SECRET"), "{text}");
    assert!(text.contains("--source-secret api_key=REFERENCE"), "{text}");
    assert!(!text.contains("sk-live-1234567890"), "{text}");
    assert_eq!(before, files(&workspace.repo()));
}

#[test]
fn a_secret_that_is_not_a_reference_is_refused_without_echo() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let output = tickets(
        &workspace,
        &[
            "--source-secret",
            "api_key=sk-live-1234567890",
            "--source-value",
            "start_date=2026-01-01",
            "--yes",
        ],
    );
    let text = refused(&output);
    assert!(text.contains("CLY-SECRET-REFERENCE-INVALID"), "{text}");
    assert!(!text.contains("sk-live-1234567890"), "{text}");
    assert!(!workspace.repo().join("pipelines").exists());
}

#[test]
fn a_reference_for_a_value_that_is_not_a_secret_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let flags = [
        "--source-secret",
        "api_key=env:TICKETS_API_KEY",
        "--source-secret",
        "start_date=env:START",
        "--yes",
    ];
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("CLY-VALUE-NOT-SECRET"), "{text}");
}

#[test]
fn a_value_the_schema_does_not_declare_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--source-value", "colour=blue", "--yes"]);
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("CLY-VALUE-UNKNOWN"), "{text}");
    assert!(text.contains("/extract/source/config/colour"), "{text}");
}

#[test]
fn a_value_outside_the_bounds_the_schema_gives_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--source-value", "page_size=900", "--yes"]);
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("CLY-VALUE-INVALID"), "{text}");
    assert!(text.contains("at most 500"), "{text}");
}

#[test]
fn a_value_of_the_wrong_type_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend(["--source-value", "page_size=many", "--yes"]);
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("CLY-VALUE-INVALID"), "{text}");
    assert!(text.contains("an integer"), "{text}");
}

#[test]
fn a_value_that_breaks_a_format_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let flags = [
        "--source-secret",
        "api_key=env:TICKETS_API_KEY",
        "--source-value",
        "start_date=yesterday",
        "--yes",
    ];
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("CLY-VALUE-INVALID"), "{text}");
    assert!(text.contains("date"), "{text}");
}

#[test]
fn a_value_given_twice_is_refused() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend([
        "--source-value",
        "page_size=10",
        "--source-value",
        "page_size=20",
        "--yes",
    ]);
    let text = refused(&tickets(&workspace, &flags));
    assert!(text.contains("page_size was given twice"), "{text}");
}

#[test]
fn every_missing_required_value_is_named_with_its_flag() {
    let workspace = Workspace::new();
    workspace.manifest("tickets", TICKETS);
    let output = workspace.create(&[
        "support",
        "--source",
        "tickets",
        "--destination",
        "gcs",
        "--yes",
    ]);
    let text = refused(&output);
    // The required secret is not refused: it would be written as a reference to fill.
    assert!(!text.contains("--source-secret"), "{text}");
    for expected in [
        "--source-value start_date=VALUE",
        "--destination-value bucket=VALUE",
    ] {
        assert!(text.contains(expected), "{expected} missing from: {text}");
    }
    // The format is the one the destination suggests.
    assert!(!text.contains("format=VALUE"), "{text}");
    assert_eq!(text.matches("CLY-VALUE-REQUIRED").count(), 2, "{text}");
    assert!(!workspace.repo().join("pipelines").exists());
    // With --json the list has the shape of `show manifest --json` values.
    let output = workspace.create(&[
        "support",
        "--source",
        "tickets",
        "--destination",
        "gcs",
        "--json",
        "--yes",
    ]);
    let text = refused(&output);
    let diagnostics: Vec<Value> = serde_json::from_str(&text).unwrap();
    assert_eq!(diagnostics.len(), 2, "{text}");
    let first = &diagnostics[0];
    assert_eq!(first["code"], "CLY-VALUE-REQUIRED");
    assert_eq!(first["value"]["name"], "start_date");
    assert_eq!(first["value"]["secret"], false);
    assert_eq!(first["value"]["flag"], "--source-value start_date=VALUE");
}

#[test]
fn an_unknown_source_and_an_unknown_destination_are_refused_with_their_codes() {
    let workspace = Workspace::new();
    let text = refused(&workspace.create(&[
        "x",
        "--source",
        "nothing",
        "--destination",
        "local",
        "--yes",
    ]));
    assert!(text.contains("CLY-MANIFEST-NOT-FOUND"), "{text}");
    assert!(text.contains("`clyote list sources`"), "{text}");
    let text = refused(&workspace.create(&[
        "x",
        "--source",
        "pokeapi",
        "--destination",
        "nothing",
        "--yes",
    ]));
    assert!(text.contains("CLY-MANIFEST-NOT-FOUND"), "{text}");
    assert!(!workspace.repo().exists());
}

#[test]
fn a_stream_the_manifest_declares_only_as_a_parent_is_not_selected() {
    let workspace = Workspace::new();
    workspace.manifest(
        "orders-api",
        r#"api_version: clyote/v1
kind: manifest
id: orders-api
version: 0.1.0
base_url: https://api.example.com/v1/
parent_streams:
  - name: orders_listing
    path: orders
    records_path: [records]
streams:
  - name: order_details
    path: "orders/{{ stream_partition.id }}"
    records_path: [records]
    schema:
      type: object
      properties:
        id: {type: integer}
    partitions:
      resolve:
        parent_stream: orders_listing
        parent_key: id
        param: id
        inject_into: path
"#,
    );
    let data = format!("path={}", workspace.0.join("data").display());
    let created = workspace.create(&[
        "orders",
        "--source",
        "orders-api",
        "--destination",
        "local",
        "--destination-value",
        &data,
        "--destination-value",
        "format=parquet",
        "--yes",
    ]);
    success(&created);
    let pipeline = workspace.repo().join("pipelines/orders/pipeline.yaml");
    let text = std::fs::read_to_string(&pipeline).unwrap();
    assert!(text.contains("name: order_details"), "{text}");
    assert!(!text.contains("orders_listing"), "{text}");
    success(&validate(&pipeline));
}

#[test]
fn a_value_only_the_selected_sign_in_reads_is_asked_for_as_a_required_one() {
    let workspace = Workspace::new();
    workspace.manifest(
        "orders-api",
        r#"api_version: clyote/v1
kind: manifest
id: orders-api
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  required: [account]
  properties:
    account: {type: string}
    auth_mode: {type: string, enum: [client_credentials, access_token], default: client_credentials}
    client_id: {type: string}
    client_secret: {type: string, secret: true}
    access_token: {type: string, secret: true}
base_url: "https://{{ config.account }}.example.com/v1/"
auth:
  type: selective
  selection_path: [auth_mode]
  authenticators:
    client_credentials:
      type: session_token
      login:
        base_url: "https://{{ config.account }}.example.com/oauth/"
        path: access_token
        method: POST
        body:
          form:
            grant_type: client_credentials
            client_id: "{{ config.client_id }}"
            client_secret: "{{ config.client_secret }}"
      session_token_path: [access_token]
      expiration_duration: PT1H
      inject:
        header: X-Access-Token
    access_token:
      type: api_key
      token: "{{ config.access_token }}"
      header: X-Access-Token
streams:
  - name: orders
    path: orders
    records_path: [records]
    schema:
      type: object
      properties:
        id: {type: integer}
"#,
    );
    let lacking = |extra: &[&str]| -> Vec<(String, String)> {
        let mut args = vec!["orders", "--source", "orders-api", "--json", "--yes"];
        args.extend(["--source-value", "account=example"]);
        args.extend(extra);
        let text = refused(&workspace.create(&args));
        let diagnostics: Vec<Value> = serde_json::from_str(&text).unwrap();
        diagnostics
            .iter()
            .map(|found| {
                (
                    found["code"].as_str().unwrap().to_owned(),
                    found["value"]["flag"].as_str().unwrap_or(&text).to_owned(),
                )
            })
            .collect()
    };
    let required = |flag: &str| ("CLY-VALUE-REQUIRED".to_owned(), flag.to_owned());
    assert_eq!(
        lacking(&[]),
        [
            required("--source-value client_id=VALUE"),
            required("--source-secret client_secret=REFERENCE"),
        ]
    );
    // The other sign-in reads another value, and none of the first one's.
    assert_eq!(
        lacking(&["--source-value", "auth_mode=access_token"]),
        [required("--source-secret access_token=REFERENCE")]
    );
    let created = workspace.create(&[
        "orders",
        "--source",
        "orders-api",
        "--source-value",
        "account=example",
        "--source-value",
        "client_id=abc",
        "--source-secret",
        "client_secret=env:CLIENT_SECRET",
        "--yes",
    ]);
    success(&created);
}

#[test]
fn a_manifest_of_the_project_is_used_and_nothing_is_downloaded() {
    let published =
        include_str!("../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml");
    // Another version than the newest published one.
    let own = published.replacen("version: 0.1.0", "version: 0.1.1", 1);
    assert_ne!(own, published);
    let workspace = Workspace::new();
    workspace.manifest("pokeapi", &own);
    let created = workspace.run_local(&["--yes"]);
    success(&created);
    assert!(!String::from_utf8_lossy(&created.stdout).contains("Notice:"));
    assert_eq!(
        std::fs::read_to_string(workspace.repo().join("manifests/pokeapi/manifest.yaml")).unwrap(),
        own
    );
    assert!(
        !workspace
            .repo()
            .join("manifests/pokeapi/registry.json")
            .exists()
    );
    success(&validate(
        &workspace.repo().join("pipelines/pokemon/pipeline.yaml"),
    ));
}

#[cfg(feature = "files")]
#[test]
fn a_local_manifest_of_another_kind_under_the_id_of_a_source_type_is_ambiguous() {
    let workspace = Workspace::new();
    workspace.manifest("files", TICKETS);
    let text = refused(&workspace.create(&["orders", "--source", "files", "--yes"]));
    assert!(text.contains("CLY-MANIFEST-ID-AMBIGUOUS"), "{text}");
}

#[test]
fn an_experimental_source_is_named_by_create_and_validate() {
    let notice = "source github is experimental: it was run against the live service without a token only, never signed in.";
    let flags = [
        "--source",
        "github",
        "--source-value",
        "owner=example",
        "--source-value",
        r#"repositories=["example"]"#,
        "--yes",
    ];
    let workspace = Workspace::new();
    let mut arguments = vec!["issues"];
    arguments.extend(flags);
    let created = workspace.create(&arguments);
    success(&created);
    let said = String::from_utf8_lossy(&created.stdout);
    assert!(said.contains(&format!("Notice: {notice}")), "{said}");
    let pipeline = workspace.repo().join("pipelines/issues/pipeline.yaml");
    let checked = validate(&pipeline);
    success(&checked);
    let said = String::from_utf8_lossy(&checked.stdout);
    assert!(said.contains(&format!("Notice: {notice}")), "{said}");
    let checked = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["validate", "--json", "--pipeline"])
        .arg(&pipeline)
        .output()
        .unwrap();
    success(&checked);
    let report: Value = serde_json::from_slice(&checked.stdout).unwrap();
    assert_eq!(report["experimental_source"]["source_id"], "github");
    assert_eq!(report["experimental_source"]["stability"], "experimental");
    assert_eq!(report["experimental_source"]["notice"], notice);
    arguments[0] = "again";
    arguments.push("--json");
    let created = workspace.create(&arguments);
    success(&created);
    let report: Value = serde_json::from_slice(&created.stdout).unwrap();
    assert_eq!(report["experimental_source"]["notice"], notice);
}

#[test]
fn a_write_mode_the_destination_does_not_take_and_a_bad_pipeline_id_are_refused() {
    let workspace = Workspace::new();
    let flags = workspace.local();
    let mut flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    flags.extend(["--write-mode", "overwrite", "--yes"]);
    // `local` takes every write mode: the refusal is for a destination that does not.
    success(&workspace.create(&flags));
    let other = Workspace::new();
    let mut flags = other.local();
    let at = flags.iter().position(|flag| flag == "pokemon").unwrap();
    flags[at] = "../bad".into();
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    let text = refused(&other.create(&flags));
    assert!(text.contains("CLY-PIPELINE-ID-INVALID"), "{text}");
    assert!(!other.repo().exists());
}

#[test]
fn a_write_mode_the_manifest_does_not_list_is_refused_at_creation_and_nothing_is_written() {
    // `devnull` lists `append`, `overwrite` and `overwrite_deduped`: `create pipeline` reads that list
    // from the manifest of the destination, so this is the one refusal of an absent write mode that
    // every destination type shares. `clyote validate` refuses it later with the code of the type.
    let workspace = Workspace::new();
    let text = refused(&workspace.create(&[
        "--source",
        "pokeapi",
        "pokemon",
        "--destination",
        "devnull",
        "--write-mode",
        "append_deduped",
        "--yes",
    ]));
    assert!(text.contains("CLY-VALUE-INVALID"), "{text}");
    assert!(text.contains("append_deduped"), "{text}");
    assert!(!workspace.repo().exists());
}

#[test]
fn refusals_leave_no_repository() {
    for change in [
        ("pokeapi", "unknown"),
        ("pokemon", "../bad"),
        ("parquet", "invented"),
    ] {
        let workspace = Workspace::new();
        let mut flags = workspace.local();
        let at = flags
            .iter()
            .position(|flag| flag.ends_with(change.0))
            .unwrap();
        flags[at] = flags[at].replace(change.0, change.1);
        flags.push("--yes".into());
        let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
        assert_eq!(
            workspace.create(&flags).status.code(),
            Some(2),
            "{change:?}"
        );
        assert!(!workspace.repo().exists(), "{change:?}");
    }
    let workspace = Workspace::new();
    let output = workspace.run_local(&["--stream", "absent", "--yes"]);
    assert!(refused(&output).contains("CLY-PIPELINE-STREAM-INVALID"));
    assert!(!workspace.repo().exists());
}

fn schema_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas")
}

/// Schema sources keyed by file name, read from the repository `schemas/` directory.
fn schema_sources(root: &Path) -> BTreeMap<String, Vec<u8>> {
    std::fs::read_dir(root)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.to_string_lossy().ends_with(".schema.json"))
        .map(|path| {
            (
                path.file_name().unwrap().to_string_lossy().into_owned(),
                std::fs::read(&path).unwrap(),
            )
        })
        .collect()
}

/// The pin `create pipeline` writes: SHA-256 over every schema name and its bytes in name order.
fn schema_pin<'a>(schemas: impl IntoIterator<Item = (&'a String, &'a Vec<u8>)>) -> String {
    use clyote_core::digest::BodyDigest;
    let mut digest = BodyDigest::new();
    for (name, bytes) in schemas {
        digest.update(name.as_bytes());
        digest.update(b"\0");
        digest.update(bytes);
    }
    digest.finalize_hex()
}

const GCS: [&str; 9] = [
    "--source",
    "pokeapi",
    "pokemon",
    "--destination",
    "gcs",
    "--destination-value",
    "bucket=example-bucket",
    "--destination-value",
    "format=parquet",
];

#[test]
fn gcs_matches_the_golden_directory_and_the_modeline_resolves() {
    let workspace = Workspace::new();
    let mut flags = GCS.to_vec();
    flags.extend(["--all", "--yes"]);
    success(&workspace.create(&flags));
    let repo = workspace.repo();
    let generated = files(&repo);
    let golden = files(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/pipeline-create-pokeapi"),
    );
    // The schemas are checked below against the repository's own, and the lock by its pins.
    let decided = |path: &Path| !path.starts_with("schemas") && path != Path::new("product.lock");
    for (path, bytes) in &golden {
        if !decided(path) {
            continue;
        }
        assert_eq!(
            generated.get(path),
            Some(bytes),
            "{} differs from the golden",
            path.display()
        );
    }
    for path in generated.keys().filter(|path| decided(path)) {
        assert!(
            golden.contains_key(path),
            "{} is not in the golden",
            path.display()
        );
    }
    let sources = schema_sources(&schema_root());
    for (name, bytes) in &sources {
        assert_eq!(
            generated[&Path::new("schemas").join(name)],
            *bytes,
            "schemas/{name}"
        );
    }
    let lock: Value = serde_json::from_slice(&generated[Path::new("product.lock")]).unwrap();
    assert_eq!(lock["schemas_sha256"], schema_pin(&sources));
    let path = repo.join("pipelines/pokemon/pipeline.yaml");
    let text = std::fs::read_to_string(&path).unwrap();
    let schema = text
        .lines()
        .next()
        .unwrap()
        .strip_prefix("# yaml-language-server: $schema=")
        .unwrap();
    assert!(path.parent().unwrap().join(schema).is_file());
    success(&validate(&path));
    let second = Workspace::new();
    success(&second.create(&flags));
    assert_eq!(files(&repo), files(&second.repo()));
}

#[test]
fn a_new_folder_named_without_a_leading_dot_is_created() {
    let workspace = Workspace::new();
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["create", "pipeline", "--dir", "repo"])
        .args(workspace.local())
        .arg("--yes")
        .current_dir(&workspace.0)
        .env_remove("CLYOTE_CONFIG_DIR")
        .output()
        .unwrap();
    success(&output);
    assert!(
        workspace
            .repo()
            .join("pipelines/pokemon/pipeline.yaml")
            .is_file()
    );
}

/// A project whose lock names a lower version takes another Pipeline: its lock and schemas are
/// brought up to this binary.
#[test]
fn a_project_with_a_lower_version_in_its_lock_takes_another_pipeline() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let lock_path = workspace.repo().join("product.lock");
    let written = std::fs::read(&lock_path).unwrap();
    let mut lock: Value = serde_json::from_slice(&written).unwrap();
    lock["clyote_version"] = "0.0.1".into();
    lock["schemas_sha256"] = "0".repeat(64).into();
    std::fs::write(&lock_path, lock.to_string()).unwrap();
    let schema = workspace.repo().join("schemas/clyote-pipeline.schema.json");
    let shipped = std::fs::read(&schema).unwrap();
    std::fs::write(&schema, "{}").unwrap();
    let mut flags = workspace.local();
    flags[2] = "second".into();
    flags.push("--yes".into());
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    success(&workspace.create(&flags));
    assert_eq!(std::fs::read(&schema).unwrap(), shipped);
    assert_eq!(std::fs::read(&lock_path).unwrap(), written);
}

/// `--all --mode incremental` appends the streams that have a cursor. A stream without one is read
/// in full, and its rows are replaced, so no run adds them again.
#[test]
fn streams_read_in_full_beside_appended_ones_replace_their_rows() {
    let workspace = Workspace::new();
    let data = format!("path={}", workspace.0.join("data").display());
    let github = |name: &str, more: &[&str]| {
        let mut flags = vec![
            name,
            "--source",
            "github",
            "--source-value",
            "owner=example",
            "--source-value",
            r#"repositories=["example"]"#,
            "--destination",
            "local",
            "--destination-value",
            data.as_str(),
            "--all",
            "--mode",
            "incremental",
            "--yes",
        ];
        flags.extend(more);
        let output = workspace.create(&flags);
        success(&output);
        String::from_utf8(output.stdout).unwrap()
    };
    let pipeline = |name: &str| {
        let file = workspace
            .repo()
            .join(format!("pipelines/{name}/pipeline.yaml"));
        std::fs::read_to_string(file).unwrap()
    };
    let said = github("chosen", &[]);
    assert!(
        said.contains("Write mode overwrite for repositories, commits, releases: read in full"),
        "{said}"
    );
    assert!(!said.contains("Warning:"), "{said}");
    let written = pipeline("chosen");
    assert_eq!(
        written.matches("write_mode: overwrite\n").count(),
        3,
        "{written}"
    );
    // A write mode that was asked for is written as asked.
    github("asked", &["--write-mode", "append"]);
    assert!(!pipeline("asked").contains("overwrite"));
}

#[test]
fn the_json_result_names_the_pipeline_and_the_files_written() {
    let workspace = Workspace::new();
    let mut flags = GCS.to_vec();
    flags.extend(["--json", "--yes"]);
    let output = workspace.create(&flags);
    success(&output);
    assert!(output.stderr.is_empty());
    let mut result: Value = serde_json::from_slice(&output.stdout).unwrap();
    // The schema files follow the repository's `schemas/` folder, which the pins test covers.
    result["files"]
        .as_array_mut()
        .unwrap()
        .retain(|file| !file.as_str().unwrap().starts_with("schemas/"));
    let golden: Value = serde_json::from_str(include_str!(
        "fixtures/pipeline-create/pokeapi-gcs.result.json"
    ))
    .unwrap();
    assert_eq!(result, golden);
    // A second run writes nothing new on top of the same bundle with another Pipeline.
    let mut flags = GCS.to_vec();
    flags[2] = "another";
    flags.extend(["--json", "--yes"]);
    let output = workspace.create(&flags);
    success(&output);
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        result["files"],
        serde_json::json!(["pipelines/another/pipeline.yaml"])
    );
}

#[test]
fn a_manifest_that_declares_dynamic_streams_or_is_invalid_leaves_existing_files_unchanged() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let before = files(&workspace.repo());
    let shipped =
        include_str!("../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml");
    for (id, text) in [
        ("dynamic", format!("{shipped}\ndynamic_streams: []\n")),
        ("invalid", shipped.replace("method: GET", "method: INVALID")),
    ] {
        workspace.manifest(id, &text);
        let before = {
            let mut copy = before.clone();
            copy.insert(
                PathBuf::from(format!("manifests/{id}/manifest.yaml")),
                text.clone().into_bytes(),
            );
            copy
        };
        let mut flags = workspace.local();
        flags[1] = id.into();
        flags[2] = "another".into();
        let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
        assert_eq!(workspace.create(&flags).status.code(), Some(2), "{id}");
        assert_eq!(before, files(&workspace.repo()), "{id}");
        std::fs::remove_dir_all(workspace.repo().join("manifests").join(id)).unwrap();
    }
}

#[test]
fn adding_a_pipeline_preserves_existing_files_and_force_replaces_only_owned_files() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let repo = workspace.repo();
    let before = files(&repo);
    let mut flags = workspace.local();
    flags[2] = "another".into();
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    success(&workspace.create(&flags));
    for (path, bytes) in before {
        assert_eq!(std::fs::read(repo.join(path)).unwrap(), bytes);
    }
    std::fs::write(repo.join("pipelines/pokemon/pipeline.yaml"), "keep me").unwrap();
    let before = files(&repo);
    assert_eq!(workspace.run_local(&[]).status.code(), Some(2));
    assert_eq!(before, files(&repo));
    success(&workspace.run_local(&["--force"]));
}

#[test]
fn pipeline_create_never_contacts_the_manifest_endpoint_or_proxy() {
    use std::io::ErrorKind;
    use std::net::TcpListener;
    let workspace = Workspace::new();
    let listener = match TcpListener::bind("127.0.0.1:0") {
        Ok(listener) => {
            listener.set_nonblocking(true).unwrap();
            Some(listener)
        }
        Err(error) if error.kind() == ErrorKind::PermissionDenied => None,
        Err(error) => panic!("could not create loopback guard: {error}"),
    };
    let address = listener
        .as_ref()
        .map(|listener| listener.local_addr().unwrap().to_string())
        .unwrap_or_else(|| "127.0.0.1:1".to_owned());
    let source =
        include_str!("../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml")
            .replace("https://pokeapi.co/api/v2/", &format!("https://{address}/"));
    workspace.manifest("offline", &source);
    let mut flags = workspace.local();
    flags[1] = "offline".into();
    flags[2] = "offline".into();
    let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
    success(&workspace.create(&flags));
    if let Some(listener) = listener {
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }
}

#[cfg(unix)]
#[test]
fn symlink_outputs_are_refused_even_with_force() {
    use std::os::unix::fs::symlink;
    let workspace = Workspace::new();
    std::fs::create_dir(workspace.repo()).unwrap();
    let outside = workspace.0.join("untouched");
    std::fs::create_dir(&outside).unwrap();
    symlink(&outside, workspace.repo().join("pipelines")).unwrap();
    assert_eq!(workspace.run_local(&["--force"]).status.code(), Some(2));
    assert!(std::fs::read_dir(outside).unwrap().next().is_none());
    assert_eq!(std::fs::read_dir(workspace.repo()).unwrap().count(), 1);
}

#[test]
fn a_conflicting_shared_file_leaves_the_whole_tree_unchanged_and_no_scratch_directory_behind() {
    let workspace = Workspace::new();
    // A schema of the same name with other bytes: a file the command writes and would replace.
    std::fs::create_dir_all(workspace.repo().join("schemas")).unwrap();
    std::fs::write(
        workspace.repo().join("schemas/clyote-pipeline.schema.json"),
        "user content\n",
    )
    .unwrap();
    let before = files(&workspace.repo());
    assert_eq!(workspace.run_local(&["--yes"]).status.code(), Some(2));
    assert_eq!(before, files(&workspace.repo()));
    for entry in std::fs::read_dir(&workspace.0).unwrap() {
        assert!(
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".clyote-init-")
        );
    }
    for entry in std::fs::read_dir(workspace.repo()).unwrap() {
        assert!(
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".clyote-init-")
        );
    }
}

#[test]
fn manifest_and_schema_pins_match_the_exact_copied_bytes() {
    use clyote_core::digest::sha256_hex;
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let repo = workspace.repo();
    let lock: Value =
        serde_json::from_slice(&std::fs::read(repo.join("product.lock")).unwrap()).unwrap();
    assert_eq!(
        lock["manifests"]["official:pokeapi@0.1.0"],
        sha256_hex(
            std::fs::read(repo.join("manifests/official/pokeapi/0.1.0/manifest.yaml")).unwrap()
        )
    );
    let sources = schema_sources(&schema_root());
    for (name, bytes) in &sources {
        assert_eq!(
            &std::fs::read(repo.join("schemas").join(name)).unwrap(),
            bytes
        );
    }
    assert_eq!(lock["schemas_sha256"], schema_pin(&sources));
}

#[test]
fn a_second_source_adds_a_manifest_pin_and_preserves_the_first_pipeline() {
    let workspace = Workspace::new();
    success(&workspace.run_local(&["--yes"]));
    let repo = workspace.repo();
    let first = files(&repo.join("pipelines/pokemon"));
    workspace.manifest("tickets", TICKETS);
    let mut flags = TICKET_VALUES.to_vec();
    flags.extend([
        "--stream",
        "tickets",
        "--source-value",
        "page_size=50",
        "--yes",
    ]);
    success(&tickets(&workspace, &flags));
    assert_eq!(files(&repo.join("pipelines/pokemon")), first);
    let lock: Value =
        serde_json::from_slice(&std::fs::read(repo.join("product.lock")).unwrap()).unwrap();
    assert_eq!(lock["manifests"].as_object().unwrap().len(), 2);
    success(&validate(&repo.join("pipelines/support/pipeline.yaml")));
}

/// A value that satisfies one required property of a destination, chosen from what the schema says.
fn placeholder(value: &Value) -> String {
    if let Some(first) = value["rules"]["enum"].as_array().and_then(|e| e.first()) {
        return first
            .as_str()
            .map_or_else(|| first.to_string(), str::to_owned);
    }
    // A value the schema asks for as an https origin.
    if value["rules"]["pattern"]
        .as_str()
        .is_some_and(|pattern| pattern.starts_with("^https://"))
    {
        return "https://example.invalid".to_owned();
    }
    match value["name"].as_str().unwrap() {
        "path" => "/var/lib/clyote/store".to_owned(),
        // The site of the `jira` manifest, whose pattern takes an Atlassian address.
        "site" => "example.atlassian.net".to_owned(),
        // The values of the `google-analytics` manifest: a numeric id and a day.
        "property_id" => "123456789".to_owned(),
        "start_date" => "2026-01-01".to_owned(),
        // The account numbers of the `meta-ads` and `google-ads` manifests: digits, ten for Google.
        "account_id" | "customer_id" => "1234567890".to_owned(),
        // The repositories of the `github` manifest: a JSON array of names.
        "repositories" => r#"["example"]"#.to_owned(),
        "bucket" => "example-bucket".to_owned(),
        "host" => "db.example.invalid".to_owned(),
        "project" => "example-project".to_owned(),
        "dataset" => "example_dataset".to_owned(),
        "location" => "EU".to_owned(),
        // The `sheets` type takes an id of at least 20 characters, or the URL of one.
        "spreadsheet" => "example-spreadsheet-id".to_owned(),
        // The ClickHouse url: its schema describes an https URL without a pattern.
        "url" => "https://example.invalid".to_owned(),
        // The Kafka brokers: a JSON array of `host:port`.
        "bootstrap_servers" => r#"["broker.example.invalid:9092"]"#.to_owned(),
        _ => "example".to_owned(),
    }
}

/// The values a destination needs beyond its unconditional `required` list when nothing else is
/// given: the first alternative of a `oneOf` or `anyOf`, and what an `allOf` rule requires when its
/// condition holds for the defaults (a condition that requires no property).
fn conditionally_required(described: &Value) -> std::collections::BTreeSet<String> {
    let schema = &described["specification"]["connection_specification"];
    let names = |node: &Value| -> Vec<String> {
        node["required"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|name| name.as_str().map(str::to_owned))
            .collect()
    };
    let mut found = std::collections::BTreeSet::new();
    for keyword in ["oneOf", "anyOf"] {
        if let Some(first) = schema[keyword].as_array().and_then(|all| all.first()) {
            found.extend(names(first));
        }
    }
    for rule in schema["allOf"].as_array().into_iter().flatten() {
        if rule
            .get("if")
            .is_some_and(|when| when.get("required").is_none())
        {
            found.extend(names(&rule["then"]));
        }
    }
    // The alternatives that the describe output of these destinations does not show.
    found.extend(
        unpublished_alternative(described["id"].as_str().unwrap_or_default())
            .iter()
            .map(|name| (*name).to_owned()),
    );
    found
}

/// The first alternative that a destination's manifest requires and its describe output does not
/// show. Redshift needs cluster_identifier or workgroup_name and publishes no specification.
/// Snowflake needs the key pair or an OAuth token and its specification names no alternative.
fn unpublished_alternative(destination: &str) -> &'static [&'static str] {
    match destination {
        "redshift" => &["workgroup_name"],
        "snowflake" => &["username", "private_key_secret", "public_key_fingerprint"],
        _ => &[],
    }
}

/// The Azure manifest requires the secret for the two authentication methods that sign with one,
/// and `shared_key` is the method when `auth` is absent.
#[cfg(feature = "azure")]
#[test]
fn azure_blob_writes_a_reference_to_fill_unless_an_identity_method_is_chosen() {
    const VALUES: [&str; 13] = [
        "blobs",
        "--source",
        "pokeapi",
        "--destination",
        "azure_blob",
        "--destination-value",
        "account=example",
        "--destination-value",
        "container=example",
        "--destination-value",
        "format=parquet",
        "--yes",
        "--json",
    ];
    for auth in [None, Some("auth=shared_key"), Some("auth=sas")] {
        let workspace = Workspace::new();
        let mut flags = VALUES.to_vec();
        if let Some(auth) = auth {
            flags.extend(["--destination-value", auth]);
        }
        let output = workspace.create(&flags);
        success(&output);
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            report["references_to_fill"],
            serde_json::json!([
                {"role": "destination", "name": "secret", "reference": "env:AZURE_BLOB_SECRET"}
            ]),
            "{auth:?}"
        );
        let pipeline = workspace.repo().join("pipelines/blobs/pipeline.yaml");
        let written = std::fs::read_to_string(&pipeline).unwrap();
        assert!(
            written.contains("secret: env:AZURE_BLOB_SECRET"),
            "{written}"
        );
        success(&validate(&pipeline));
    }
    for auth in ["auth=managed_identity", "auth=workload_identity"] {
        let workspace = Workspace::new();
        let mut flags = VALUES.to_vec();
        flags.extend(["--destination-value", auth]);
        success(&workspace.create(&flags));
        success(&validate(
            &workspace.repo().join("pipelines/blobs/pipeline.yaml"),
        ));
    }
    let workspace = Workspace::new();
    let mut flags = VALUES.to_vec();
    flags.extend(["--destination-secret", "secret=env:EXAMPLE_SECRET"]);
    success(&workspace.create(&flags));
    success(&validate(
        &workspace.repo().join("pipelines/blobs/pipeline.yaml"),
    ));
}

/// A database needs its password although its schema cannot require it, since another way to log
/// in takes its place: the reference is written and listed, as for a required secret.
#[test]
fn a_database_password_nobody_gave_is_written_as_a_reference_to_fill() {
    for (source, built) in [
        ("postgres", cfg!(feature = "postgres")),
        ("mysql", cfg!(feature = "mysql")),
        ("mssql", cfg!(feature = "mssql")),
    ] {
        if !built {
            continue;
        }
        let workspace = Workspace::new();
        let output = workspace.create(&[
            "orders",
            "--source",
            source,
            "--source-value",
            "host=db.example.test",
            "--source-value",
            "database=app",
            "--source-value",
            "username=reader",
            "--stream",
            "orders",
            "--destination",
            "local",
            "--destination-value",
            "path=data",
            "--destination-value",
            "format=parquet",
            "--yes",
            "--json",
        ]);
        success(&output);
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        let reference = format!("env:{}_PASSWORD", source.to_uppercase());
        assert_eq!(
            report["references_to_fill"],
            serde_json::json!([{"role": "source", "name": "password", "reference": reference}]),
            "{source}"
        );
        let pipeline = workspace.repo().join("pipelines/orders/pipeline.yaml");
        let written = std::fs::read_to_string(&pipeline).unwrap();
        assert!(
            written.contains(&format!("password: {reference}")),
            "{written}"
        );
        success(&validate(&pipeline));
    }
}

/// A webhook stream is read incrementally and no other way, so `create pipeline` writes that mode
/// without being told.
#[test]
fn a_webhook_source_is_read_incrementally_without_being_told() {
    let workspace = Workspace::new();
    workspace.manifest(
        "hooks",
        "api_version: clyote/v1\nkind: manifest\nid: hooks\nversion: 0.1.0\nbase_url: https://api.example.test/\nauth: {type: none}\nconfig_schema:\n  type: object\n  additionalProperties: false\n  required: [signing_secret]\n  properties:\n    signing_secret: {type: string, secret: true}\nstreams:\n  - name: readings\n    schema: {type: object, properties: {sequence: {type: integer}}}\n    streaming:\n      form: webhook\n      records_path: [readings]\n      batch: {max_records: 500, window_seconds: 5}\n      max_event_bytes: 262144\n      max_duration_seconds: 3600\n      webhook:\n        path: /hooks/readings\n        position_field: [sequence]\n        auth: {scheme: hmac, secret: \"{{ config.signing_secret }}\", header: X-Example-Signature, algorithm: sha256, encoding: hex}\n",
    );
    success(&workspace.create(&[
        "readings",
        "--source",
        "hooks",
        "--destination",
        "local",
        "--destination-value",
        "path=data",
        "--destination-value",
        "format=parquet",
        "--yes",
    ]));
    let pipeline = workspace.repo().join("pipelines/readings/pipeline.yaml");
    let written = std::fs::read_to_string(&pipeline).unwrap();
    assert!(written.contains("sync_mode: incremental"), "{written}");
    assert!(written.contains("write_mode: append"), "{written}");
}

/// `files` is read as incremental and takes no `overwrite`: the action says which modes it takes,
/// not to change a sync mode that would change nothing.
#[cfg(feature = "files")]
#[test]
fn an_overwrite_of_a_files_source_names_the_write_modes_it_takes() {
    let workspace = Workspace::new();
    success(&workspace.create(&[
        "shop",
        "--source",
        "files",
        "--destination",
        "local",
        "--destination-value",
        "path=data",
        "--destination-value",
        "format=parquet",
        "--yes",
    ]));
    let pipeline = workspace.repo().join("pipelines/shop/pipeline.yaml");
    let written = std::fs::read_to_string(&pipeline).unwrap();
    assert!(written.contains("write_mode: append"), "{written}");
    std::fs::write(
        &pipeline,
        written.replace("write_mode: append", "write_mode: overwrite"),
    )
    .unwrap();

    let output = validate(&pipeline);

    assert!(!output.status.success());
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.contains("A files source is always incremental: use append or append_deduped."),
        "{said}"
    );
}

/// What a source is created with: the values its manifest requires, a user and a password
/// where it takes them, and for a source type one table where the manifest declares none.
fn source_flags(source: &str, api: bool) -> Vec<String> {
    let described = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["show", "manifest", source, "--json"])
        .env(registry::VARIABLE, registry::url())
        .output()
        .unwrap();
    success(&described);
    let described: Value = serde_json::from_slice(&described.stdout).unwrap();
    let mut flags = Vec::new();
    for value in described["values"].as_array().unwrap() {
        let name = value["name"].as_str().unwrap();
        if value["required"] != true && name != "username" && name != "password" {
            continue;
        }
        if value["secret"] == true {
            flags.push("--source-secret".to_owned());
            flags.push(format!("{name}=env:EXAMPLE_SECRET"));
        } else {
            flags.push("--source-value".to_owned());
            flags.push(format!("{name}={}", placeholder(value)));
        }
    }
    if !api && !matches!(source, "files" | "sheets") {
        flags.extend(["--stream".to_owned(), "orders".to_owned()]);
    }
    flags
}

#[test]
fn every_source_and_every_available_destination_create_and_validate() {
    let binary = env!("CARGO_BIN_EXE_clyote-extract");
    let run = |args: &[&str]| {
        Command::new(binary)
            .args(args)
            .env(registry::VARIABLE, registry::url())
            .output()
            .unwrap()
    };
    let listed = run(&["list", "destinations", "--json"]);
    success(&listed);
    let listed: Value = serde_json::from_slice(&listed.stdout).unwrap();
    let sources = run(&["list", "manifests", "--json"]);
    success(&sources);
    let sources: Value = serde_json::from_slice(&sources.stdout).unwrap();
    let mut pairs = 0;
    // Every pair is tried before the test fails, so one run names all that are refused.
    let mut refused = Vec::new();
    for source in sources["sources"].as_array().unwrap() {
        // The built source types, and the published manifests of the test registry.
        if source["origin"] != "shipped" && source["origin"] != "registry" {
            continue;
        }
        // The manifest of a source type declares no columns of its tables, and a `files` source
        // only reads incrementally, so some destinations refuse them: each type is created into
        // `local`, and an API manifest into every destination.
        let api = source["kind"] == "manifest";
        let source = source["id"].as_str().unwrap();
        let of_source = source_flags(source, api);
        for destination in listed["destinations"].as_array().unwrap() {
            if destination["available"] != true || (!api && destination["id"] != "local") {
                continue;
            }
            let id = destination["id"].as_str().unwrap();
            let described = run(&["show", "destination", id, "--json"]);
            success(&described);
            let described: Value = serde_json::from_slice(&described.stdout).unwrap();
            let mut flags = vec![
                "pair".to_owned(),
                "--source".to_owned(),
                source.to_owned(),
                "--destination".to_owned(),
                id.to_owned(),
                "--yes".to_owned(),
            ];
            flags.extend(of_source.iter().cloned());
            let conditional = conditionally_required(&described);
            for value in described["values"].as_array().unwrap() {
                let name = value["name"].as_str().unwrap();
                if value["required"] != true && !conditional.contains(name) {
                    continue;
                }
                if value["secret"] == true {
                    flags.push("--destination-secret".into());
                    flags.push(format!(
                        "{}=env:EXAMPLE_SECRET",
                        value["name"].as_str().unwrap()
                    ));
                } else {
                    flags.push("--destination-value".into());
                    flags.push(format!(
                        "{}={}",
                        value["name"].as_str().unwrap(),
                        placeholder(value)
                    ));
                }
            }
            let workspace = Workspace::new();
            let flags: Vec<&str> = flags.iter().map(String::as_str).collect();
            let mut done = workspace.create(&flags);
            if done.status.success() {
                done = validate(&workspace.repo().join("pipelines/pair/pipeline.yaml"));
            }
            if !done.status.success() {
                let said = String::from_utf8_lossy(&done.stderr);
                refused.push(format!("{source} into {id}: {said}"));
            }
            pairs += 1;
        }
    }
    assert!(refused.is_empty(), "{}", refused.join("\n"));
    assert!(pairs >= 2, "pokeapi into local and into gcs at least");
}

#[test]
fn a_pipeline_without_a_destination_validates_and_discovers_and_is_refused_by_write_commands() {
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(args)
            .output()
            .expect("run clyote")
    };
    let workspace = Workspace::new();
    let created = workspace.create(&[
        "sample",
        "--source",
        "pokeapi",
        "--destination",
        "none",
        "--yes",
    ]);
    success(&created);
    let path = workspace.repo().join("pipelines/sample/pipeline.yaml");
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(!text.contains("destination:"), "{text}");

    let validated = validate(&path);
    success(&validated);
    let validated_text = String::from_utf8_lossy(&validated.stdout);
    assert!(
        !validated_text.contains("Destination SHA-256"),
        "{validated_text}"
    );

    let validated_json = run(&["validate", "--pipeline", path.to_str().unwrap(), "--json"]);
    success(&validated_json);
    let report: Value = serde_json::from_slice(&validated_json.stdout).unwrap();
    assert_eq!(report["destination_sha256"], "");

    let discovered = run(&[
        "list",
        "streams",
        "--pipeline",
        path.to_str().unwrap(),
        "--json",
    ]);
    success(&discovered);

    let pipeline_arg = path.to_str().unwrap();
    for args in [
        vec!["run", "--pipeline", pipeline_arg, "--json"],
        vec![
            "show",
            "run",
            "00000000-0000-4000-8000-000000000001",
            "--pipeline",
            pipeline_arg,
            "--json",
        ],
        vec![
            "reset",
            "state",
            "--pipeline",
            pipeline_arg,
            "--stream",
            "pokemon",
            "--yes",
            "--json",
        ],
        vec!["serve", "--pipeline", pipeline_arg],
    ] {
        let output = run(&args);
        assert_eq!(
            output.status.code(),
            Some(2),
            "{args:?}: stdout={} stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let combined = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            combined.contains("CLY-PIPELINE-DESTINATION-REQUIRED"),
            "{args:?}: {combined}"
        );
    }
    // A person gets the whole command, which works on a Pipeline that exists.
    let output = run(&["run", "--pipeline", pipeline_arg]);
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(
        said.contains("create pipeline sample --source pokeapi --destination local --yes --force`"),
        "{said}"
    );
}

/// A document of a built-in source kind (here `kind: postgres`) under `manifests/` is not an HTTP
/// manifest and needs no gate for one: its `config_schema` is what `show manifest` and
/// `create pipeline` read, in the build that reads Clyote manifests only as in any other.
/// `create pipeline` then writes the Pipeline when the build has the source type, and refuses
/// without writing anything when it has not.
#[test]
fn a_built_in_source_kind_under_manifests_describes_and_creates() {
    let workspace = Workspace::new();
    let postgres = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sources/postgres/manifest.yaml"),
    )
    .unwrap();
    workspace.manifest("local-postgres", &postgres);
    let described = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["--json", "show", "manifest", "local-postgres", "--dir"])
        .arg(workspace.repo())
        .env_remove("CLYOTE_CONFIG_DIR")
        .output()
        .unwrap();
    success(&described);
    let described: Value = serde_json::from_slice(&described.stdout).unwrap();
    assert_eq!(described["kind"], "postgres");
    let names: Vec<&str> = described["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| value["name"].as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"host") && names.contains(&"password"),
        "{names:?}"
    );
    let data = workspace.0.join("data");
    let data = data.display().to_string();
    let created = workspace.create(&[
        "--source",
        "local-postgres",
        "from-postgres",
        "--destination",
        "local",
        "--destination-value",
        &format!("path={data}"),
        "--destination-value",
        "format=parquet",
        "--source-value",
        "host=db.example.test",
        "--source-value",
        "database=app",
        "--source-value",
        "username=reader",
        "--source-secret",
        "password=env:PG_PASSWORD",
        "--stream",
        "public.orders",
        "--yes",
    ]);
    let written = workspace
        .repo()
        .join("pipelines/from-postgres/pipeline.yaml");
    if cfg!(feature = "postgres") {
        success(&created);
        assert!(written.is_file());
    } else {
        // The source type is a Cargo feature this build leaves out: the refusal names it, and
        // nothing is written.
        assert_eq!(created.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&created.stderr);
        assert!(stderr.contains("CLY-TYPE-NOT-COMPILED"), "{stderr}");
        assert!(stderr.contains("Cargo feature `postgres`"), "{stderr}");
        assert!(!written.exists());
    }
}

/// A TLS server on loopback that answers every request with one page of two orders, and the file of
/// its certificate.
fn api(directory: &Path) -> (u16, PathBuf) {
    let body = r#"{"data":[{"id":1,"status":"open"},{"id":2,"status":"paid"}]}"#;
    serving(directory, "application/json", body)
}

/// [`api`] answering `body` as `content_type`.
fn serving(directory: &Path, content_type: &'static str, body: &'static str) -> (u16, PathBuf) {
    use std::io::{Read, Write};
    let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let pem = directory.join("ca.pem");
    std::fs::write(&pem, certificate.cert.pem()).unwrap();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der());
    let config = std::sync::Arc::new(
        rustls::ServerConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.cert.der().clone()], key.into())
        .unwrap(),
    );
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    // The thread ends with the test process.
    std::thread::spawn(move || {
        for socket in listener.incoming().flatten() {
            let mut tls = rustls::StreamOwned::new(
                rustls::ServerConnection::new(config.clone()).unwrap(),
                socket,
            );
            let mut request = Vec::new();
            let mut byte = [0; 1];
            while !request.ends_with(b"\r\n\r\n") && request.len() < 16_384 {
                if tls.read_exact(&mut byte).is_err() {
                    break;
                }
                request.push(byte[0]);
            }
            let _ = write!(
                tls,
                "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = tls.flush();
        }
    });
    (port, pem)
}

#[test]
fn the_address_of_a_web_page_becomes_a_pipeline_that_reads_it_whole() {
    let workspace = Workspace::new();
    let (port, certificate) = serving(
        &workspace.0,
        "text/html; charset=utf-8",
        "<!doctype html><html><body><h1>Guide</h1><p>Read me.</p></body></html>",
    );
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["create", "pipeline", "guide", "--yes"])
        .args(["--source", &format!("https://localhost:{port}/v1/guide")])
        .args(["--destination", "local", "--destination-value"])
        .arg(format!("path={}", workspace.0.join("data").display()))
        .args(["--destination-value", "format=jsonl", "--dir"])
        .arg(workspace.repo())
        .env("CLYOTE_TEST_CA_CERT", &certificate)
        .env_remove("CLYOTE_CONFIG_DIR")
        .output()
        .unwrap();
    success(&output);
    let told = String::from_utf8_lossy(&output.stderr);
    assert!(
        told.contains("is an HTML page, not JSON: it is read with `decoder: text`"),
        "{told}"
    );
    assert!(told.contains("1 record(s) from one page"), "{told}");
    assert!(told.contains("Fields: text"), "{told}");
    assert!(
        !told.contains("Read me"),
        "the page was shown unasked: {told}"
    );
    let manifest =
        std::fs::read_to_string(workspace.repo().join("manifests/guide/manifest.yaml")).unwrap();
    assert!(manifest.contains("decoder: text"), "{manifest}");
    success(&validate(
        &workspace.repo().join("pipelines/guide/pipeline.yaml"),
    ));
}

#[test]
fn the_address_of_a_list_becomes_a_source_a_pipeline_and_a_sample_in_one_command() {
    let workspace = Workspace::new();
    let (port, certificate) = api(&workspace.0);
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        // No --stream: the last part of the path names it.
        .args(["create", "pipeline", "orders", "--yes"])
        .args(["--url", &format!("https://localhost:{port}/v1/orders")])
        .args(["--destination", "local", "--destination-value"])
        .arg(format!("path={}", workspace.0.join("data").display()))
        .args(["--destination-value", "format=jsonl", "--dir"])
        .arg(workspace.repo())
        .env("CLYOTE_TEST_CA_CERT", &certificate)
        .env_remove("CLYOTE_CONFIG_DIR")
        .output()
        .unwrap();
    success(&output);
    let told = String::from_utf8_lossy(&output.stderr);
    assert!(told.contains("The stream is named `orders`"), "{told}");
    assert!(told.contains("The records are under `data`"), "{told}");
    assert!(told.contains("2 record(s) from one page"), "{told}");
    assert!(told.contains("Fields: id, status"), "{told}");
    assert!(!told.contains("paid"), "a value was shown unasked: {told}");
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(printed.contains("connects orders to local"), "{printed}");
    let manifest =
        std::fs::read_to_string(workspace.repo().join("manifests/orders/manifest.yaml")).unwrap();
    assert!(manifest.contains("records_path"), "{manifest}");
    assert!(manifest.contains("status"), "{manifest}");
    success(&validate(
        &workspace.repo().join("pipelines/orders/pipeline.yaml"),
    ));
}

#[cfg(feature = "duckdb")]
#[test]
fn a_duckdb_database_of_another_name_is_ignored_by_git() {
    let workspace = Workspace::new();
    success(&workspace.create(&[
        "--source",
        "pokeapi",
        "pokemon",
        "--destination",
        "duckdb",
        "--destination-value",
        "path=warehouse.db",
        "--stream",
        "pokemon",
        "--yes",
    ]));
    let ignored = std::fs::read_to_string(workspace.repo().join(".gitignore")).unwrap();
    for name in ["warehouse.db", "warehouse.db.wal"] {
        let line = format!("pipelines/pokemon/{name}");
        assert!(ignored.lines().any(|held| held == line), "{ignored}");
    }
}

#[cfg(feature = "duckdb")]
#[test]
fn record_as_flat_over_a_duckdb_source_is_refused_and_writes_nothing() {
    let workspace = Workspace::new();
    let database = workspace.0.join("source.duckdb");
    clyote_duckdb::open(&database)
        .unwrap()
        .execute_batch("CREATE TABLE orders (id INTEGER)")
        .unwrap();
    let source = format!("path={}", database.display());
    let destination = format!("path={}", workspace.0.join("data").display());
    let output = workspace.create(&[
        "--source",
        "duckdb",
        "shop",
        "--source-value",
        &source,
        "--stream",
        "orders",
        "--destination",
        "local",
        "--destination-value",
        &destination,
        "--record-as",
        "flat",
        "--yes",
    ]);
    let told = refused(&output);
    assert!(told.contains("CLY-RECORD-AS-UNSUPPORTED"), "{told}");
    assert!(!workspace.repo().join("pipelines").exists(), "{told}");
}

#[test]
fn a_project_keeps_its_own_files_and_its_gitignore_only_gains_lines() {
    let workspace = Workspace::new();
    let repo = workspace.repo();
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::write(repo.join("README.md"), "# my project\n").unwrap();
    std::fs::write(repo.join(".gitignore"), "target/").unwrap();
    let mut flags = GCS.to_vec();
    flags.extend(["--all", "--yes"]);
    success(&workspace.create(&flags));
    assert_eq!(
        std::fs::read_to_string(repo.join("README.md")).unwrap(),
        "# my project\n"
    );
    assert!(!repo.join(".gitattributes").exists());
    assert_eq!(
        std::fs::read_to_string(repo.join(".gitignore")).unwrap(),
        format!(
            "target/\n{}/\npipelines/*/data/\npipelines/*/*.duckdb*\n.env\n",
            clyote_core::product::PROJECT_DIRECTORY
        )
    );
}

/// `create pipeline` at a terminal of this test, stopped at the question of the key: what it says
/// from then on, the keyboard and the terminal.
#[cfg(unix)]
struct AtTheKey {
    child: std::process::Child,
    keyboard: std::fs::File,
}

#[cfg(unix)]
impl AtTheKey {
    fn new(workspace: &Workspace) -> Self {
        use nix::sys::signal::{Signal, kill};
        use std::process::Stdio;
        let terminal = nix::pty::openpty(None, None).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["create", "pipeline", "--dir"])
            .arg(workspace.repo())
            .args([
                "shop",
                "--url",
                "https://api.example.invalid/",
                "--stream",
                "items=/items",
                "--auth",
                "bearer",
                "--destination",
                "local",
                "--destination-value",
                "path=data",
                "--destination-value",
                "format=jsonl",
            ])
            // A job is asked nothing: these tests are a person at a terminal.
            .env_remove("CI")
            .stdin(Stdio::from(terminal.slave.try_clone().unwrap()))
            .stdout(Stdio::null())
            .stderr(Stdio::from(terminal.slave.try_clone().unwrap()))
            .spawn()
            .unwrap();
        // The child alone holds the terminal, so that reading ends when it does.
        drop(terminal.slave);
        // A command that asks something else would wait for an answer that never comes.
        let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id()).unwrap());
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(60));
            let _ = kill(pid, Signal::SIGKILL);
        });
        let mut at = Self {
            child,
            keyboard: std::fs::File::from(terminal.master),
        };
        // The variable that holds the key is asked first: the one offered is taken.
        at.read_until("[env:SHOP_API_TOKEN]: ");
        std::io::Write::write_all(&mut at.keyboard, b"\n").unwrap();
        at.read_until("Paste it here (it is not shown):");
        at
    }

    /// What the command says, up to `words`.
    fn read_until(&mut self, words: &str) -> String {
        use std::io::Read;
        let mut said = Vec::new();
        let mut byte = [0];
        while !String::from_utf8_lossy(&said).contains(words) {
            assert!(
                matches!(self.keyboard.read(&mut byte), Ok(1)),
                "{}",
                String::from_utf8_lossy(&said)
            );
            said.push(byte[0]);
        }
        String::from_utf8_lossy(&said).into_owned()
    }

    fn flags(&self) -> nix::sys::termios::LocalFlags {
        // The master answers with the settings of the terminal.
        nix::sys::termios::tcgetattr(&self.keyboard)
            .unwrap()
            .local_flags
    }
}

/// Ctrl-C while a key is typed ends the command and the terminal shows what is typed again.
#[cfg(unix)]
#[test]
fn ctrl_c_at_a_hidden_question_leaves_the_terminal_as_it_was() {
    use nix::sys::signal::Signal;
    use nix::sys::termios::LocalFlags;
    use std::io::Write;
    use std::os::unix::process::ExitStatusExt;
    let workspace = Workspace::new();
    let mut at = AtTheKey::new(&workspace);
    assert!(!at.flags().contains(LocalFlags::ECHO));
    at.keyboard.write_all(b"sk_half\x03").unwrap();
    assert_eq!(
        at.child.wait().unwrap().signal(),
        Some(Signal::SIGINT as i32)
    );
    assert!(
        at.flags()
            .contains(LocalFlags::ECHO | LocalFlags::ICANON | LocalFlags::ISIG)
    );
}

/// The lines of a paste after the first answer no other question, and are not shown.
#[cfg(unix)]
#[test]
fn the_lines_pasted_after_a_key_are_thrown_away_and_said() {
    use std::io::Write;
    let workspace = Workspace::new();
    let mut at = AtTheKey::new(&workspace);
    at.keyboard
        .write_all(b"sk_first\nsecond-line-of-the-paste\n")
        .unwrap();
    let said = at.read_until("the rest thrown away.");
    let asked = at.read_until("for next time? [y/N] ");
    assert!(
        !format!("{said}{asked}").contains("second-line"),
        "{said}{asked}"
    );
    // Nothing is written before the yes.
    assert!(!workspace.repo().join(".env").exists());
    at.keyboard.write_all(b"y\n").unwrap();
    let written = at.read_until("Saved in ");
    assert!(!written.contains("sk_first"), "{written}");
    at.read_until(".env.");
    at.child.kill().unwrap();
    at.child.wait().unwrap();
    let env = std::fs::read_to_string(workspace.repo().join(".env")).unwrap();
    assert!(env.ends_with("=sk_first\n"), "{env}");
}
