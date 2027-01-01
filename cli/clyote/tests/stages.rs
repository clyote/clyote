//! `clyote run` over one Pipeline that extracts, transforms and enriches: a source served on the
//! loopback address, a local directory and the fake model.

#[path = "../../enrich/tests/support/fake_vertex.rs"]
pub(crate) mod fake_vertex;
#[path = "../../enrich/tests/support/responder.rs"]
mod responder;
#[path = "../../extract/tests/support/serve_port.rs"]
mod serve_port;

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fake_vertex::{FakeVertex, Reply};
use responder::{Script, generate_calls};
use serde_json::{Value, json};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

/// The parts of the bundle's Pipeline, as `-s` names them.
const EXTRACT: &str = "pipelines/items/pipeline.yaml.extract";
const TRANSFORM: &str = "pipelines/items/pipeline.yaml.transform";
const ENRICH: &str = "pipelines/items/pipeline.yaml.enrich";

/// A bundle in a directory of the test, with the source it extracts and the model it calls.
struct Bundle {
    dir: PathBuf,
    source: FakeVertex,
    model: FakeVertex,
}

/// The enrich stage's table schema, when the stage declares one.
const DECLARED: &str = "
        schema:
          type: object
          required: [id, kind_taxonomy_version, _clyote_enrich_status]
          properties:
            id: {type: integer}
            kind: {type: integer}
            kind_taxonomy_version: {type: [string, \"null\"]}
            _clyote_enrich_status: {type: string}";

/// An enrich table that declares the input's `name`, a text, as a date and time.
const DATED: &str = "
        schema:
          type: object
          required: [id, kind_taxonomy_version, _clyote_enrich_status]
          properties:
            id: {type: integer}
            name: {type: string, format: date-time}
            kind: {type: [string, \"null\"]}
            kind_taxonomy_version: {type: [string, \"null\"]}
            _clyote_enrich_status: {type: string}";

impl Bundle {
    /// The source answers its two rows once, then nothing: a later run finds nothing new.
    fn new(name: &str, sql: &str, name_type: &str, enrich_schema: &str) -> Self {
        let rows = json!([
            {"id": 1, "name": "bulbasaur", "updated_at": "2026-06-01T00:00:00Z"},
            {"id": 2, "name": "ivysaur", "updated_at": "2026-06-02T00:00:00Z"},
        ]);
        Self::answering(name, sql, name_type, enrich_schema, vec![rows])
    }

    /// [`Bundle::new`] over a source that answers its requests with `answers` in turn, then with
    /// no row.
    fn answering(
        name: &str,
        sql: &str,
        name_type: &str,
        enrich_schema: &str,
        answers: Vec<Value>,
    ) -> Self {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("stages-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let asked = AtomicUsize::new(0);
        let source = FakeVertex::start_with(Box::new(move |_, _| {
            let turn = asked.fetch_add(1, Ordering::SeqCst);
            Reply::json(answers.get(turn).cloned().unwrap_or_else(|| json!([])))
        }));
        let (model, _) = responder::start(Script::default());
        let write = |relative: &str, text: String| {
            let path = dir.join(relative);
            std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
            std::fs::write(path, text).expect("write");
        };
        write(
            "manifests/items-api/manifest.yaml",
            format!(
                "api_version: clyote/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: {}/
check: {{stream_names: [items]}}
streams:
  - name: items
    path: items
    primary_key: [id]
    records_path: []
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%dT%H:%M:%SZ\"
      start: \"2026-01-01T00:00:00Z\"
      start_param: since
    schema:
      type: object
      required: [id, name]
      properties:
        id: {{type: integer}}
        name: {{type: string}}
        updated_at: {{type: string}}
",
                source.endpoint
            ),
        );
        write("pipelines/items/sql/species.sql", sql.to_owned());
        write(
            "pipelines/items/pipeline.yaml",
            format!(
                "api_version: clyote/v1
kind: pipeline
id: items
source:
  manifest: items-api
  network:
    insecure_http_hosts: [\"{}\"]
destination:
  manifest: local
  config:
    path: {}
    format: parquet
output:
  write_mode: append
streams:
  - name: items
    sync_mode: incremental
transform:
  species-stage:
    inputs: [{{stream: items}}]
    outputs:
      species:
        sql: sql/species.sql
        primary_key: [id]
        schema:
          type: object
          required: [id, name]
          properties:
            id: {{type: integer}}
            name: {{type: {name_type}}}
enrich:
  species-notes:
    input: {{pipeline: species-stage--species, stream: species}}
    model:
      provider: vertex
      project: example-project
      location: global
      name: gemini-3.5-flash-lite
      thinking_budget: 0
      endpoint: {}
      pricing: {{input_text: 0.30, input_audio: 0.30, output: 2.50}}
    budget:
      max_tokens: 5000000
      period: month
    outputs:
      species_notes:
        primary_key: [id]
        operations:
          kind:
            kind: classification
            from: input.name
            taxonomy: {{name: species-notes, version: 1}}
            labels: [{{id: animal, description: An animal.}}, {{id: plant, description: A plant.}}]
            on_version_change: new_items_only{enrich_schema}
",
                source.endpoint.trim_start_matches("http://"),
                dir.join("data").display(),
                model.endpoint
            ),
        );
        Self { dir, source, model }
    }

    /// Runs `clyote` with `args` over the Pipeline and returns the exit code, standard output and
    /// standard error.
    fn clyote(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let mut all = args.to_vec();
        if !args.contains(&"-s") {
            all.extend(["--pipeline", "pipelines/items/pipeline.yaml"]);
        }
        self.typed(&all)
    }

    /// `clyote` with `args` as they are, in the bundle.
    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&self.dir)
            .stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        command
    }

    /// Runs `clyote` with `args` as they are, in the bundle.
    fn typed(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let output = self.command(args).output().expect("the binary starts");
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    /// `clyote run --json` with the key `key` and `more`, and its one result object.
    fn run(&self, key: &str, more: &[&str]) -> (Option<i32>, Value, String) {
        let mut args = vec!["run", "--json", "--idempotency-key", key];
        args.extend(more);
        let (code, stdout, stderr) = self.clyote(&args);
        let result = stdout
            .lines()
            .rev()
            .find_map(|line| serde_json::from_str::<Value>(line).ok())
            .unwrap_or(Value::Null);
        (code, result, stderr)
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Each stage of a result, by id and status.
fn statuses(result: &Value) -> Vec<(&str, &str)> {
    result["stages"]
        .as_array()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .map(|stage| {
            (
                stage["stage"].as_str().unwrap_or_default(),
                stage["status"].as_str().unwrap_or_default(),
            )
        })
        .collect()
}

/// The `find_rows` command of a run, run as it is printed, reads the row it names.
#[test]
fn the_command_that_finds_the_rows_of_a_nulled_value_reads_them() {
    let row = |id: u64, note: Value| json!({"id": id, "name": "bulbasaur", "updated_at": format!("2026-06-0{id}T00:00:00Z"), "note": note});
    let bundle = Bundle::answering(
        "found",
        "SELECT id, name FROM items",
        "string",
        "",
        vec![json!([row(1, json!("many")), row(2, json!(3))])],
    );
    // A column that cannot hold the text the source sends for row 1.
    let path = bundle.dir.join("manifests/items-api/manifest.yaml");
    let manifest = std::fs::read_to_string(&path).expect("the manifest");
    let declared = "        updated_at: {type: string}\n";
    assert!(manifest.contains(declared), "{manifest}");
    let added = format!("{declared}        note: {{type: integer}}\n");
    std::fs::write(&path, manifest.replace(declared, &added)).expect("write");

    let (code, result, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    let field = &result["null_values"][r#"[null,"items"]"#]["fields"][0];
    assert_eq!(field["field"], "note", "{result}");
    let command = field["find_rows"].as_str().expect("a command");
    let (pipeline, sql) = command
        .strip_prefix("clyote query pipeline ")
        .and_then(|rest| rest.strip_suffix('"'))
        .and_then(|rest| rest.split_once(" \""))
        .unwrap_or_else(|| panic!("not a query command: {command}"));

    let (code, stdout, stderr) = bundle.typed(&["query", "pipeline", pipeline, sql]);
    assert_eq!(code, Some(0), "{command}: {stdout} {stderr}");
    let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
    let found = answer["records"].as_array().expect("records");
    assert_eq!(found.len(), 1, "{command}: {answer}");
    assert_eq!(found[0]["id"], 1, "{answer}");
    assert_eq!(found[0]["note"], Value::Null, "{answer}");
    assert_eq!(found[0]["_clyote_raw_id"], field["raw_ids"][0], "{answer}");
}

/// A stage changed to `output.write_mode: overwrite` over tables it merged before, then run again
/// with a row gone from its input: the row is gone from the stage's table.
#[test]
fn a_stage_that_replaces_its_table_drops_the_row_its_input_lost() {
    let row = |id: u64, name: &str| json!({"id": id, "name": name, "updated_at": format!("2026-06-0{id}T00:00:00Z")});
    let both = json!([row(1, "bulbasaur"), row(2, "ivysaur")]);
    let bundle = Bundle::answering(
        "replaced",
        "SELECT id, name FROM items",
        "string",
        "",
        vec![both.clone(), both, json!([row(2, "ivysaur")])],
    );
    let path = bundle.dir.join("pipelines/items/pipeline.yaml");
    let edit = |text: String, old: &str, new: &str| {
        assert!(text.contains(old), "no `{old}` in {text}");
        text.replace(old, new)
    };
    let text = std::fs::read_to_string(&path).expect("the pipeline");
    let (merging, _) = text.split_once("\nenrich:\n").expect("an enrich block");
    let merging = format!("{merging}\n");
    std::fs::write(&path, &merging).expect("write");
    let ids = || {
        let (code, stdout, stderr) = bundle.typed(&[
            "query",
            "pipelines/items/pipeline.yaml",
            "SELECT id FROM species ORDER BY id",
        ]);
        assert_eq!(code, Some(0), "{stdout} {stderr}");
        let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
        answer["records"].clone()
    };

    let (code, result, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(ids(), json!([{"id": 1}, {"id": 2}]));

    // The extraction and the stage now replace their tables; the stage has a committed cursor.
    let replacing = edit(merging, "write_mode: append", "write_mode: overwrite");
    let replacing = edit(
        replacing,
        "sync_mode: incremental",
        "sync_mode: full_refresh",
    );
    let replacing = edit(
        replacing,
        "    inputs: [{stream: items}]\n",
        "    output:\n      write_mode: overwrite\n    inputs: [{stream: items}]\n",
    );
    std::fs::write(&path, replacing).expect("write");
    let (code, result, stderr) = bundle.run("key-2", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        statuses(&result),
        [("species-stage", "succeeded")],
        "{result}"
    );
    assert_eq!(ids(), json!([{"id": 1}, {"id": 2}]));

    let (code, result, stderr) = bundle.run("key-3", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        statuses(&result),
        [("species-stage", "succeeded")],
        "{result}"
    );
    assert_eq!(ids(), json!([{"id": 2}]));

    // With nothing new to read the stage still writes its table again, and says that.
    let (code, stdout, stderr) = bundle.clyote(&[
        "run",
        "--stage",
        "species-stage",
        "--idempotency-key",
        "key-4",
    ]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(
        stdout.contains("succeeded, 1 row(s) written to ") && stdout.contains("transformed"),
        "{stdout} {stderr}"
    );
    assert!(!stdout.contains("nothing new to read"), "{stdout}");
}

#[test]
fn run_extracts_and_transforms_and_enriches_only_when_told() {
    let bundle = Bundle::new("all", "SELECT id, name FROM items", "string", "");
    let (code, first, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert_eq!(
        statuses(&first),
        [("species-stage", "succeeded"), ("species-notes", "pending")],
        "{first} {stderr}"
    );
    assert_eq!(generate_calls(&bundle.model), 0);
    assert_eq!(
        first["stages"][0]["outputs"],
        json!([{"stream": "species", "records": 2}]),
        "{first}"
    );

    // The same key extracts nothing again and reuses the transform; the model is called once a row.
    let (code, enriched, stderr) = bundle.run("key-1", &["--with-enrich"]);
    assert_eq!(code, Some(0), "{enriched} {stderr}");
    assert_eq!(enriched["reused"], true, "{enriched}");
    assert_eq!(enriched["stages"][0]["reused"], true, "{enriched}");
    assert_eq!(
        statuses(&enriched)[1],
        ("species-notes", "succeeded"),
        "{enriched} {stderr}"
    );
    assert_eq!(generate_calls(&bundle.model), 2, "{enriched}");
    assert_eq!(
        enriched["stages"][1]["outputs"],
        json!([{"stream": "species_notes", "records": 2}]),
        "{enriched}"
    );
    let (code, status, stderr) = bundle.clyote(&["status"]);
    assert_eq!(code, Some(0), "{status} {stderr}");
    // The extraction's run and each of the two stages say the rows they committed.
    assert_eq!(status.matches("  rows 2  ").count(), 3, "{status}");

    let (code, again, stderr) = bundle.run("key-1", &["--with-enrich"]);
    assert_eq!(code, Some(0), "{again} {stderr}");
    assert_eq!(again["stages"][1]["reused"], true, "{again}");
    assert_eq!(generate_calls(&bundle.model), 2, "{again}");

    // A run that extracts nothing new: each stage has read the last commit.
    let (code, idle, stderr) = bundle.run("key-2", &["--with-enrich"]);
    assert_eq!(code, Some(0), "{idle} {stderr}");
    assert_eq!(idle["stages"][0]["idle"], true, "{idle}");
    assert_eq!(idle["stages"][1]["idle"], true, "{idle}");
    assert_eq!(generate_calls(&bundle.model), 2, "{idle}");

    let (code, stdout, stderr) = bundle.clyote(&["status"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(
        stdout.contains("Stage species-stage (transform): last run "),
        "{stdout}"
    );
    assert!(
        stdout.contains("Stage species-notes (enrich): last run "),
        "{stdout}"
    );
}

/// A stage table that no longer fits a run is merged one file at a time, and `run` says so.
#[test]
fn a_stage_table_merged_by_file_is_told_with_the_run() {
    let row = |id: u64, name: &str| json!({"id": id, "name": name, "updated_at": format!("2026-06-0{id}T00:00:00Z")});
    let bundle = Bundle::answering(
        "merged",
        "SELECT id, name FROM items",
        "string",
        "",
        vec![
            json!([row(1, "bulbasaur"), row(2, "ivysaur")]),
            json!([row(3, "venusaur")]),
        ],
    );
    let file = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&file).expect("the Pipeline");
    let inputs = "    inputs: [{stream: items}]\n";
    assert!(text.contains(inputs), "{text}");
    let limited = text.replace(inputs, &format!("{inputs}    limits: {{max_records: 2}}\n"));
    std::fs::write(&file, limited).expect("write");
    let (code, first, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert!(first["stages"][0]["merged_by_file"].is_null(), "{first}");

    let (code, second, stderr) = bundle.run("key-2", &[]);

    assert_eq!(code, Some(0), "{second} {stderr}");
    let merged = &second["stages"][0]["merged_by_file"];
    assert_eq!(merged[0]["rows_read"], 2, "{second} {stderr}");
    assert!(stderr.contains("clyote_run_merged_by_file"), "{stderr}");
}

/// The bundle's Pipeline with its transform stage only, writing its `local` destination with no
/// `path`, so that its folders are those of the project, and its table named `table`.
fn readable(bundle: &Bundle, table: &str) {
    let file = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&file).expect("the Pipeline");
    let (kept, _) = text.split_once("enrich:\n").expect("the enrich block");
    let path = format!("    path: {}\n", bundle.dir.join("data").display());
    assert!(kept.contains(&path), "{kept}");
    let text = kept.replace(&path, "").replace(
        "      species:\n        sql:",
        &format!("      {table}:\n        sql:"),
    );
    std::fs::write(&file, text).expect("write");
}

/// The data files directly in the folder `relative` of the bundle, by their number alone: the
/// start and the id of the run that a name carries differ from one run of the test to the next.
fn parts(bundle: &Bundle, relative: &str) -> Vec<String> {
    let mut names = std::fs::read_dir(bundle.dir.join(relative))
        .into_iter()
        .flatten()
        .map(|entry| {
            entry
                .expect("an entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter_map(|name| {
            let (stem, extension) = name.rsplit_once('.')?;
            let (_, number) = stem.rsplit_once('-')?;
            Some(format!(
                "part-{:08}.{extension}",
                number.parse::<u64>().ok()?
            ))
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
fn the_table_of_a_stage_is_published_beside_the_tables_of_its_pipeline() {
    let bundle = Bundle::new("beside", "SELECT id, name FROM items", "string", "");
    readable(&bundle, "species");
    let (code, result, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        parts(&bundle, "data/raw/items-api/items"),
        ["part-00000000.parquet"]
    );
    assert_eq!(
        parts(&bundle, "data/transformed/items-api/species"),
        ["part-00000000.parquet"],
        "{stderr}"
    );
    assert!(
        stderr.contains("data/transformed/items-api/species/"),
        "{stderr}"
    );
    assert!(
        !bundle.dir.join("data/species-stage--species").exists(),
        "{stderr}"
    );
}

/// What the Cloud Storage emulator at `endpoint` answers to one JSON request.
fn gcs_answer(endpoint: &str, method: &str, target: &str, body: &str) -> Value {
    use std::io::{Read as _, Write as _};
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut socket = std::net::TcpStream::connect(authority).expect("connect floci-gcp");
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(30)))
        .unwrap();
    // HTTP/1.0, so that the answer is not sent in chunks.
    write!(
        socket,
        "{method} {target} HTTP/1.0\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).unwrap();
    let (head, body) = answer.split_once("\r\n\r\n").expect("an answer");
    assert!(head.contains(" 200"), "{answer}");
    serde_json::from_str(body).expect("JSON")
}

/// One bucket, three folders: the `path` of each destination is where its tables lie, as written,
/// and each stage reads what the step before it committed.
#[test]
#[ignore = "needs the floci-gcp emulator"]
fn a_bucket_holds_the_streams_and_each_stage_under_paths_of_their_own() {
    if std::env::var_os("CLYOTE_TEST_FLOCI_GCP").is_none() {
        return;
    }
    let endpoint = std::env::var("CLYOTE_FLOCI_GCP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
    let bundle = Bundle::new("paths", "SELECT id, name FROM items", "string", "");
    let bucket = format!("stage-paths-{}", std::process::id());
    let created = gcs_answer(
        &endpoint,
        "POST",
        "/storage/v1/b?project=test",
        &json!({"name": bucket}).to_string(),
    );
    assert_eq!(created["name"], bucket.as_str(), "{created}");
    let destination = |indent: &str, path: &str| {
        [
            "destination:".to_owned(),
            "  manifest: gcs".to_owned(),
            "  config:".to_owned(),
            format!("    bucket: {bucket}"),
            format!("    path: {path}"),
            "    format: parquet".to_owned(),
        ]
        .map(|line| format!("{indent}{line}\n"))
        .concat()
    };
    let file = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&file).expect("the Pipeline");
    let local = format!(
        "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
        bundle.dir.join("data").display()
    );
    assert!(text.contains(&local), "{text}");
    let text = text
        .replace(&local, &destination("", "first/shop"))
        .replace(
            "  species-stage:\n",
            &format!("  species-stage:\n{}", destination("    ", "second/shop")),
        )
        .replace(
            "  species-notes:\n    input:",
            &format!(
                "  species-notes:\n{}    input:",
                destination("    ", "third/shop")
            ),
        );
    std::fs::write(&file, text).expect("write");

    let output = bundle
        .command(&[
            "run",
            "--json",
            "--idempotency-key",
            "key-1",
            "--with-enrich",
            "--pipeline",
            "pipelines/items/pipeline.yaml",
        ])
        .env("CLYOTE_GCS_LOOPBACK_ENDPOINT", &endpoint)
        .output()
        .expect("the binary starts");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stdout} {stderr}");

    let listed = gcs_answer(
        &endpoint,
        "GET",
        &format!("/storage/v1/b/{bucket}/o?maxResults=1000"),
        "",
    );
    let keys = listed["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|object| object["name"].as_str())
        .collect::<Vec<_>>();
    for table in [
        "first/shop/items/",
        "second/shop/species/",
        "third/shop/species_notes/",
    ] {
        assert!(
            keys.iter()
                .any(|key| key.starts_with(table) && key.ends_with(".parquet")),
            "{table}: {keys:?}"
        );
        assert!(
            stderr.contains(&format!("{bucket}/{table}")),
            "{table}: {stderr}"
        );
    }
    assert!(!keys.iter().any(|key| key.starts_with("data/")), "{keys:?}");
    assert!(
        keys.iter()
            .any(|key| key.starts_with("_clyote/owners/second/shop/")),
        "{keys:?}"
    );
}

#[test]
fn a_stage_table_named_as_a_stream_is_published_in_the_folder_of_its_stage() {
    let bundle = Bundle::new("collides", "SELECT id, name FROM items", "string", "");
    readable(&bundle, "items");
    let (code, result, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        parts(&bundle, "data/raw/items-api/items"),
        ["part-00000000.parquet"],
        "{stderr}"
    );
    assert_eq!(
        parts(&bundle, "data/transformed/items-api/species-stage/items"),
        ["part-00000000.parquet"],
        "{stderr}"
    );
    // The stream's folder holds no folder of the stage.
    assert!(
        !bundle
            .dir
            .join("data/raw/items-api/items/species-stage")
            .exists()
    );
    assert!(!bundle.dir.join("data/species-stage--items").exists());
}

#[test]
fn a_run_without_the_flag_names_the_enrich_stage_it_left() {
    let bundle = Bundle::new("pending", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.clyote(&["run"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(
        stdout.contains("Not run: enrich stage species-notes"),
        "{stdout}"
    );
    assert!(stdout.contains("items.species-notes --plan"), "{stdout}");

    let (code, alone, stderr) = bundle.run("key-2", &["-s", EXTRACT]);
    assert_eq!(code, Some(0), "{alone} {stderr}");
    assert!(alone.get("stages").is_none(), "{alone}");
}

/// A transform that reads the enrich stage's table has nothing to read until that stage has run:
/// it waits, and does not report a success over nothing.
#[test]
fn a_stage_that_reads_an_enrich_stage_that_never_ran_waits_for_it() {
    let bundle = Bundle::new("after-enrich", "SELECT id, name FROM items", "string", "");
    let path = bundle.dir.join("pipelines/items/pipeline.yaml");
    let pipeline = std::fs::read_to_string(&path).expect("the pipeline");
    let added = "
  notes-stage:
    inputs: [{pipeline: species-notes--species_notes, stream: species_notes}]
    outputs:
      noted:
        sql: sql/noted.sql
        primary_key: [id]
        schema:
          type: object
          required: [id]
          properties:
            id: {type: integer}
enrich:
";
    std::fs::write(&path, pipeline.replacen("\nenrich:\n", added, 1)).expect("write");
    std::fs::write(
        bundle.dir.join("pipelines/items/sql/noted.sql"),
        "SELECT id FROM species_notes",
    )
    .expect("write");

    let (code, first, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert_eq!(
        statuses(&first),
        [
            ("species-stage", "succeeded"),
            ("species-notes", "pending"),
            ("notes-stage", "waiting")
        ],
        "{first} {stderr}"
    );
    assert_eq!(
        first["stages"][2]["after"],
        json!(["species-notes"]),
        "{first}"
    );

    let (code, enriched, stderr) = bundle.run("key-1", &["--with-enrich"]);
    assert_eq!(code, Some(0), "{enriched} {stderr}");
    assert_eq!(
        statuses(&enriched)[2],
        ("notes-stage", "succeeded"),
        "{enriched} {stderr}"
    );

    // What the enrich stage committed is there to read, whether or not it runs this time.
    let (code, later, stderr) = bundle.run("key-2", &[]);
    assert_eq!(code, Some(0), "{later} {stderr}");
    assert_eq!(
        statuses(&later)[2],
        ("notes-stage", "succeeded"),
        "{later} {stderr}"
    );
}

#[test]
fn a_failed_stage_leaves_the_extraction_committed_and_says_how_to_run_it_again() {
    // It plans, and fails on the rows: a name is no integer.
    let bundle = Bundle::new(
        "failed",
        "SELECT id, CAST(name AS BIGINT) AS name FROM items",
        "integer",
        "",
    );
    let (code, result, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert_eq!(result["code"], "CLY-RUN-STAGE-FAILED", "{result}");
    assert_eq!(result["status"], "succeeded", "{result}");
    assert_eq!(
        statuses(&result)[0],
        ("species-stage", "failed"),
        "{result}"
    );
    assert!(
        stderr.contains("The extraction committed and is not undone.")
            && stderr.contains("clyote run pipeline items.species-stage"),
        "{stderr}"
    );
    // The stage names its own refusal, and no repeat of the same rows is offered.
    let stage = &result["stages"][0];
    assert_eq!(stage["code"], "CLY-TRANSFORM-SQL-INVALID", "{result}");
    assert_eq!(stage["retryable"], false, "{result}");
    assert!(
        stderr.contains("fails the same way")
            && stderr.contains("explain CLY-TRANSFORM-SQL-INVALID")
            && !stderr.contains("Run this stage again alone"),
        "{stderr}"
    );
    let (code, stdout, stderr) = bundle.clyote(&["status"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(stdout.contains("succeeded"), "{stdout}");
}

#[test]
fn a_wrong_type_in_an_enrich_stage_is_refused_before_any_request() {
    let bundle = Bundle::new("wrong", "SELECT id, name FROM items", "string", DECLARED);
    let (code, _, stderr) = bundle.clyote(&["validate"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("ENR-STREAM-SCHEMA-TYPE-MISMATCH")
            && stderr.contains("column `kind`: declared integer, written as string"),
        "{stderr}"
    );
    let (code, result, stderr) = bundle.run("key-1", &["--with-enrich"]);
    assert_eq!(code, Some(2), "{result} {stderr}");
    assert!(bundle.source.seen().is_empty(), "{stderr}");
    assert!(bundle.model.seen().is_empty(), "{stderr}");
}

#[test]
fn a_row_the_offline_check_cannot_see_fails_the_stage_and_no_repeat_passes() {
    // A text may hold a date: only the rows say this one does not.
    let bundle = Bundle::new("unfit", "SELECT id, name FROM items", "string", DATED);
    let (code, _, stderr) = bundle.clyote(&["validate"]);
    assert_eq!(code, Some(0), "{stderr}");

    let (code, result, stderr) = bundle.run("key-1", &["--with-enrich"]);

    assert_eq!(code, Some(3), "{result} {stderr}");
    let stage = &result["stages"][1];
    assert_eq!(
        stage["error_code"], "ENR-OUTPUT-INVALID",
        "{result} {stderr}"
    );
    assert_eq!(stage["retryable"], false, "{result}");
    assert!(
        stderr.contains("ENR-OUTPUT-INVALID") && stderr.contains("date-time"),
        "{stderr}"
    );
    assert!(!stderr.contains("bulbasaur"), "{stderr}");
}

/// The object of `run --sample --json` over the bundle, with `more` options.
fn sample(bundle: &Bundle, more: &[&str]) -> (Option<i32>, Value, String) {
    let mut args = vec!["run", "--sample", "--json"];
    args.extend(more);
    args.extend(["--pipeline", "pipelines/items/pipeline.yaml"]);
    let output = bundle
        .command(&args)
        .env("HOME", bundle.dir.join("home"))
        .output()
        .expect("the binary starts");
    let result = String::from_utf8_lossy(&output.stdout)
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<Value>(line).ok())
        .unwrap_or(Value::Null);
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    (output.status.code(), result, stderr)
}

/// The files below `folder` with their bytes, but those of a sample area.
fn outside_the_samples(folder: &std::path::Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(folder).expect("a folder") {
        let path = entry.expect("an entry").path();
        if path.ends_with(".clyote/samples") || path.ends_with("home") {
            continue;
        }
        if path.is_dir() {
            found.extend(outside_the_samples(&path));
        } else {
            found.push((path.clone(), std::fs::read(path).expect("a file")));
        }
    }
    found.sort();
    found
}

/// A sample runs the transform stage into its own folder: a stage with a destination of its own
/// writes nothing there, and the enrich stage is left out without `--with-enrich`.
#[test]
fn a_sample_runs_the_transform_stages_and_writes_no_destination_of_the_pipeline() {
    let bundle = Bundle::new("sample", "SELECT id, name FROM items", "string", "");
    let pipeline = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&pipeline).expect("read");
    let own = bundle.dir.join("marts").display().to_string();
    let inputs = "    inputs: [{stream: items}]\n";
    assert!(text.contains(inputs), "{text}");
    let block = format!(
        "    destination:\n      manifest: local\n      config:\n        path: {own}\n        format: parquet\n{inputs}"
    );
    std::fs::write(&pipeline, text.replace(inputs, &block)).expect("write");

    let (code, result, stderr) = sample(&bundle, &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        statuses(&result),
        [("species-stage", "succeeded")],
        "{result} {stderr}"
    );
    let left_out = result["sample"]["left_out"].to_string();
    assert!(
        left_out.contains("species-notes") && left_out.contains("--with-enrich"),
        "{result}"
    );
    assert_eq!(result["sample"]["streams"][0]["rows"], 2, "{result}");
    assert!(!bundle.dir.join("marts").exists(), "{stderr}");
    assert!(!bundle.dir.join("data").exists(), "{stderr}");
    assert_eq!(generate_calls(&bundle.model), 0);
}

/// A stage in the position is sampled alone, over what is committed, and keeps no rows.
#[test]
fn a_stage_named_in_the_position_is_sampled_alone() {
    let bundle = Bundle::new("sample-stage", "SELECT id, name FROM items", "string", "");
    let (code, result, stderr) = bundle.run("first", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");

    for stage in ["species-stage", "transform.species-stage"] {
        let written = format!("pipelines/items/pipeline.yaml.{stage}");
        let output = bundle
            .command(&["run", "pipeline", &written, "--sample"])
            .env("HOME", bundle.dir.join("home"))
            .output()
            .expect("the binary starts");
        let printed = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(0), "{printed}{stderr}");
        assert!(printed.contains("Output species"), "{printed}{stderr}");
        assert!(printed.contains("bulbasaur"), "{printed}{stderr}");
        assert!(!bundle.dir.join(".clyote/samples").exists(), "{stderr}");
    }
}

/// `transformed` names tables, which a sample does not take for a stream: the step is said.
#[test]
fn a_sample_of_tables_says_the_step_that_writes_them() {
    let bundle = Bundle::new("sample-tables", "SELECT id, name FROM items", "string", "");
    let written = "pipelines/items/pipeline.yaml.transformed";
    let (code, stdout, stderr) = bundle.typed(&["run", "pipeline", written, "--sample"]);
    assert_ne!(code, Some(0), "{stdout}{stderr}");
    assert!(
        stderr.contains("`transformed` names tables; the step is `transform`: "),
        "{stdout}{stderr}"
    );
    assert!(bundle.source.seen().is_empty(), "nothing is read");
}

/// `create stage --transform-sql` writes the SQL as given in place of the starter. SQL that loses
/// the key it would take is refused, naming `--transform-key`, and leaves the project as it was.
#[test]
fn a_stage_takes_its_sql_and_a_refused_one_changes_nothing() {
    let bundle = Bundle::new("sql", "SELECT id, name FROM items", "string", "");
    let path = bundle.dir.join("pipelines/items/pipeline.yaml");
    let before = std::fs::read_to_string(&path).expect("read");
    let sql = "SELECT substr(name, 1, 1) AS \"initial\", count(*) AS n\nFROM items\nWHERE name <> 'a=b'\nGROUP BY 1";
    let given = format!("letters={sql}");
    let create = |more: &[&str]| {
        let mut args = vec![
            "create",
            "stage",
            "letters",
            "--kind",
            "transform",
            "--pipeline",
            "pipelines/items/pipeline.yaml",
            "--transform-sql",
            given.as_str(),
        ];
        args.extend(more);
        bundle.typed(&args)
    };

    let (code, stdout, stderr) = create(&[]);
    assert_ne!(code, Some(0), "{stdout}{stderr}");
    assert!(
        stderr.contains("--transform-key letters=COLUMN"),
        "{stdout}{stderr}"
    );
    assert_eq!(std::fs::read_to_string(&path).expect("read"), before);
    assert!(!bundle.dir.join("pipelines/items/sql/letters.sql").exists());

    let (code, stdout, stderr) = create(&["--transform-key", "letters=initial"]);
    assert_eq!(code, Some(0), "{stdout}{stderr}");
    assert!(!stdout.contains("Next: edit "), "{stdout}");
    let written = std::fs::read_to_string(bundle.dir.join("pipelines/items/sql/letters.sql"))
        .expect("the SQL file");
    assert_eq!(written, format!("{sql}\n"));

    let (code, result, stderr) = bundle.run("first", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    let (code, stdout, stderr) = bundle.typed(&[
        "query",
        "pipeline",
        "pipelines/items/pipeline.yaml",
        "SELECT initial FROM letters ORDER BY initial",
    ]);
    assert_eq!(code, Some(0), "{stdout}{stderr}");
    let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(
        answer["records"].as_array().map(Vec::len),
        Some(2),
        "{answer}"
    );
    assert_eq!(answer["records"][0]["initial"], "b", "{answer}");
}

/// With `--with-enrich` the enrich stage calls the model on the sampled rows, and no store of the
/// Pipeline is made.
#[test]
fn a_sample_with_enrich_calls_the_model_on_the_sampled_rows() {
    let bundle = Bundle::new("sample-enrich", "SELECT id, name FROM items", "string", "");
    let (code, result, stderr) = sample(&bundle, &["--with-enrich"]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        statuses(&result),
        [
            ("species-stage", "succeeded"),
            ("species-notes", "succeeded")
        ],
        "{result} {stderr}"
    );
    assert_eq!(generate_calls(&bundle.model), 2, "{result}");
    assert!(stderr.contains("paid for again by the run"), "{stderr}");
    assert!(!bundle.dir.join("data").exists(), "{stderr}");
}

/// The same, as a person types it: the rows are shown and the same stages run.
#[test]
fn a_sample_a_person_types_runs_the_enrich_stage_too() {
    let bundle = Bundle::new(
        "sample-enrich-typed",
        "SELECT id, name FROM items",
        "string",
        "",
    );
    let (code, stdout, stderr) = bundle.typed(&[
        "run",
        "pipeline",
        "pipelines/items/pipeline.yaml",
        "--sample",
        "--with-enrich",
    ]);
    assert_eq!(code, Some(0), "{stdout}{stderr}");
    assert!(stdout.contains("bulbasaur"), "{stdout}{stderr}");
    assert_eq!(generate_calls(&bundle.model), 2, "{stdout}{stderr}");
}

/// A person who samples reads the rows first, and no line names the sample's own files.
#[test]
fn a_sample_a_person_reads_begins_with_the_rows() {
    let bundle = Bundle::new("sample-first", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.typed(&[
        "run",
        "pipeline",
        "pipelines/items/pipeline.yaml",
        "--sample",
        "--log-format",
        "human",
    ]);
    assert_eq!(code, Some(0), "{stdout}{stderr}");
    let said = format!("{stdout}{stderr}");
    assert!(
        !said.contains("files added") && !said.contains("Destination:"),
        "{said}"
    );
    let rows = stdout.find("bulbasaur").expect("the rows");
    let ending = stdout.find("Finished in ").expect("the end of the run");
    assert!(rows < ending, "{stdout}");
}

/// The pin names the Pipeline file as the person wrote it. A sample reads a Pipeline derived from
/// it, and its rows are asked for under the same pin.
#[test]
fn a_sample_is_asked_under_the_pin_of_the_file() {
    let bundle = Bundle::new("sample-pin", "SELECT id, name FROM items", "string", "");
    let pipeline = "pipelines/items/pipeline.yaml";
    let written = std::fs::read(bundle.dir.join(pipeline)).expect("the Pipeline");
    let right = clyote_core::digest::sha256_hex(&written);
    let pinned = |digest: &str, args: &[&str]| {
        let output = bundle
            .command(args)
            .env("CLYOTE_PIPELINE_CONFIG_SHA256", digest)
            .output()
            .expect("the binary starts");
        let said = [output.stdout, output.stderr].concat();
        (
            output.status.code(),
            String::from_utf8_lossy(&said).into_owned(),
        )
    };
    let (code, said) = pinned(
        &right,
        &[
            "run",
            "pipeline",
            pipeline,
            "--sample",
            "--log-format",
            "human",
        ],
    );
    assert_eq!(code, Some(0), "{said}");
    assert!(said.contains("bulbasaur"), "{said}");
    assert!(!said.contains("The rows are not shown"), "{said}");
    for args in [
        &[
            "query",
            "pipeline",
            pipeline,
            "--sample",
            "SELECT name FROM raw.items",
        ][..],
        &[
            "export",
            "pipeline",
            pipeline,
            "--sample",
            "--jsonl",
            "--max-records",
            "1",
        ][..],
    ] {
        let (code, said) = pinned(&right, args);
        assert_eq!(code, Some(0), "{args:?}\n{said}");
        assert!(said.contains("bulbasaur"), "{args:?}\n{said}");
        let (code, said) = pinned(&"0".repeat(64), args);
        assert_eq!(code, Some(2), "{args:?}\n{said}");
        assert!(
            said.contains("CLY-RUN-PIPELINE-CONFIG-MISMATCH"),
            "{args:?}\n{said}"
        );
        assert!(!said.contains("bulbasaur"), "{args:?}\n{said}");
    }
}

/// `--limit` gives a program the rows of the sample that is kept, as `sample --json` gave those it
/// only showed: the source's own columns, of all streams together.
#[test]
fn a_sample_gives_a_program_the_rows_that_limit_asks_for() {
    let bundle = Bundle::new("sample-limit", "SELECT id, name FROM items", "string", "");
    let (code, result, stderr) = sample(&bundle, &["--limit", "1"]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["sample"]["streams"][0]["rows"], 2, "{result}");
    let shown = result["shown_records"].as_array().expect("the rows");
    assert_eq!(shown.len(), 1, "{result}");
    assert_eq!(shown[0]["stream"], "[null,\"items\"]", "{result}");
    assert_eq!(shown[0]["record"]["name"], "bulbasaur", "{result}");
    assert!(
        !shown[0]["record"].to_string().contains("_clyote_"),
        "{result}"
    );
}

#[test]
fn a_sample_of_a_pipeline_that_ran_changes_nothing_of_it() {
    let rows = json!([
        {"id": 1, "name": "bulbasaur", "updated_at": "2026-06-01T00:00:00Z"},
        {"id": 2, "name": "ivysaur", "updated_at": "2026-06-02T00:00:00Z"},
    ]);
    let bundle = Bundle::answering(
        "sample-after",
        "SELECT id, name FROM items",
        "string",
        "",
        vec![rows.clone(), rows],
    );
    let (code, result, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    let before = outside_the_samples(&bundle.dir);

    let (code, result, stderr) = sample(&bundle, &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["sample"]["streams"][0]["rows"], 2, "{result}");
    assert!(
        outside_the_samples(&bundle.dir) == before,
        "a file of the project changed"
    );
}

/// A failed stage is a failed sample, which offers no stage to run alone.
#[test]
fn a_sample_with_a_failed_stage_is_not_kept() {
    // It plans, and fails on the rows: a name is no integer.
    let bundle = Bundle::new(
        "sample-failed",
        "SELECT id, CAST(name AS BIGINT) AS name FROM items",
        "integer",
        "",
    );
    let (code, result, stderr) = sample(&bundle, &[]);
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert_eq!(result["code"], "CLY-RUN-STAGE-FAILED", "{result}");
    assert!(result.get("sample").is_none(), "{result}");
    assert!(
        stderr.contains("Run the sample again: clyote run pipeline items --sample"),
        "{stderr}"
    );
    assert!(
        !stderr.contains("The extraction committed")
            && !stderr.contains("clyote run pipeline items.species-stage"),
        "{stderr}"
    );
}

/// The same, as a person types it: what was read is shown, and no sample is kept.
#[test]
fn a_sample_a_person_types_with_a_failed_stage_is_not_kept() {
    let bundle = Bundle::new(
        "sample-failed-typed",
        "SELECT id, CAST(name AS BIGINT) AS name FROM items",
        "integer",
        "",
    );
    let pipeline = "pipelines/items/pipeline.yaml";
    let (code, stdout, stderr) = bundle.typed(&["run", "pipeline", pipeline, "--sample"]);
    assert_eq!(code, Some(3), "{stdout}{stderr}");
    assert!(stdout.contains("bulbasaur"), "{stdout}{stderr}");
    assert!(
        stderr.contains("The sample was not kept. A sample made before stays as it was."),
        "{stderr}"
    );
    assert!(
        !stdout.contains("are kept on this machine"),
        "{stdout}{stderr}"
    );
    let (code, _, stderr) = bundle.typed(&["query", pipeline, "SELECT 1", "--sample"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("CLY-SAMPLE-NOT-FOUND"), "{stderr}");
}

/// `query --sample` and `export --sample` answer over the rows of the sample; without one, no
/// question reads the source, and with one a plain `query` of a Pipeline that never ran names it.
#[test]
fn a_sample_is_asked_like_loaded_rows() {
    let bundle = Bundle::new("sample-asked", "SELECT id, name FROM items", "string", "");
    let pipeline = "pipelines/items/pipeline.yaml";
    let ids = "SELECT id FROM species ORDER BY id";

    let (code, stdout, stderr) = bundle.typed(&["query", pipeline, ids, "--sample"]);
    assert_eq!(code, Some(2), "{stdout} {stderr}");
    assert!(
        stderr.contains("CLY-SAMPLE-NOT-FOUND")
            && stderr.contains("clyote run pipeline items --sample`."),
        "{stderr}"
    );
    assert!(
        bundle.source.seen().is_empty(),
        "a question reads no source"
    );

    let (code, result, stderr) = sample(&bundle, &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");

    let (code, stdout, stderr) = bundle.typed(&["query", pipeline, ids, "--sample"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(answer["records"], json!([{"id": 1}, {"id": 2}]), "{answer}");
    assert_eq!(answer["sample"]["streams"][0]["rows"], 2, "{answer}");

    let (code, stdout, stderr) = bundle.typed(&["export", pipeline, "--sample", "--jsonl"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert_eq!(stdout.lines().count(), 2, "{stdout}");
    assert!(stderr.contains("Sample, not all the data"), "{stderr}");

    let (code, stdout, stderr) = bundle.typed(&["query", pipeline, ids]);
    assert_eq!(code, Some(2), "{stdout} {stderr}");
    assert!(
        stderr.contains("There is a sample: add `--sample`."),
        "{stderr}"
    );
    assert_eq!(bundle.source.seen().len(), 1, "a question reads no source");
}

/// A sample of a Pipeline whose destination is a bucket keeps its rows in the sample area, so
/// `query --sample` and `export --sample` answer over them with no store to reach.
#[test]
fn a_sample_of_a_bucket_pipeline_is_asked_like_loaded_rows() {
    for (name, destination) in [
        (
            "sample-gcs",
            "manifest: gcs\n  config:\n    bucket: clyote-sample-test\n    format: parquet\n",
        ),
        (
            "sample-s3",
            "manifest: s3\n  config:\n    bucket: clyote-sample-test\n    region: us-east-1\n    format: parquet\n",
        ),
    ] {
        let bundle = Bundle::new(name, "SELECT id, name FROM items", "string", "");
        let file = bundle.dir.join("pipelines/items/pipeline.yaml");
        let text = std::fs::read_to_string(&file).expect("the Pipeline");
        let local = format!(
            "manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            bundle.dir.join("data").display()
        );
        assert!(text.contains(&local), "{text}");
        std::fs::write(&file, text.replace(&local, destination)).expect("write");

        let (code, result, stderr) = sample(&bundle, &[]);
        assert_eq!(code, Some(0), "{name}: {result} {stderr}");

        let pipeline = "pipelines/items/pipeline.yaml";
        let ids = "SELECT id FROM species ORDER BY id";
        let (code, stdout, stderr) = bundle.typed(&["query", pipeline, ids, "--sample"]);
        assert_eq!(code, Some(0), "{name}: {stdout} {stderr}");
        let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
        assert_eq!(answer["records"], json!([{"id": 1}, {"id": 2}]), "{answer}");

        let (code, stdout, stderr) = bundle.typed(&["export", pipeline, "--sample", "--jsonl"]);
        assert_eq!(code, Some(0), "{name}: {stdout} {stderr}");
        assert_eq!(stdout.lines().count(), 2, "{name}: {stdout}");
    }
}

/// A source with no Pipeline is asked over its sample, from the folder it was sampled in.
#[test]
fn a_source_alone_is_asked_over_its_sample() {
    static MADE: AtomicUsize = AtomicUsize::new(0);
    let folder = std::env::temp_dir().join(format!(
        "clyote-source-asked-{}-{}",
        std::process::id(),
        MADE.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&folder);
    for (relative, contents) in [
        ("in/orders.jsonl", "{\"id\":1}\n{\"id\":2}\n".to_owned()),
        (
            "manifests/inbox/manifest.yaml",
            format!(
                "api_version: clyote/v1\nkind: files\nformat: jsonl\nstreams:\n  - name: orders\n    path: file://{}/in/\n",
                folder.display()
            ),
        ),
    ] {
        let path = folder.join(relative);
        std::fs::create_dir_all(path.parent().expect("a folder")).expect("folders");
        std::fs::write(path, contents).expect("written");
    }
    let typed = |args: &[&str]| {
        let mut command = Command::new(BINARY);
        command.args(args).current_dir(&folder).stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        let output = command
            .env("CLYOTE_OWN_FOLDER", folder.join("own"))
            .output()
            .expect("the binary starts");
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    };

    let (code, stdout, stderr) = typed(&["run", "--source", "inbox", "--sample", "--json"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");

    let count = "SELECT count(*) AS n FROM orders";
    let (code, stdout, stderr) = typed(&["query", "--source", "inbox", "--sample", count]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(answer["records"], json!([{"n": 2}]), "{answer}");

    let (code, stdout, stderr) = typed(&["export", "--source", "inbox", "--sample", "--jsonl"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert_eq!(stdout.lines().count(), 2, "{stdout}");

    // No Pipeline and no rows were written beside the source.
    assert!(!folder.join("pipelines").exists());
    assert!(!folder.join("data").exists());
    let _ = std::fs::remove_dir_all(&folder);
}

/// A destination that is a database is not opened by a sample, which is asked all the same.
#[test]
fn a_sample_of_a_database_destination_makes_no_database() {
    let bundle = Bundle::new(
        "sample-database",
        "SELECT id, name FROM items",
        "string",
        "",
    );
    let pipeline = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&pipeline).expect("read");
    let local = format!(
        "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
        bundle.dir.join("data").display()
    );
    assert!(text.contains(&local), "{text}");
    let database = bundle.dir.join("marts.duckdb");
    let duckdb = format!(
        "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
        database.display()
    );
    std::fs::write(&pipeline, text.replace(&local, &duckdb)).expect("write");

    let (code, result, stderr) = sample(&bundle, &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert!(!database.exists(), "{stderr}");

    let (code, stdout, stderr) = bundle.typed(&[
        "query",
        "pipelines/items/pipeline.yaml",
        "SELECT count(*) AS n FROM items",
        "--sample",
    ]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(answer["records"], json!([{"n": 2}]), "{answer}");
    assert!(!database.exists(), "{stderr}");
}

#[test]
fn a_plan_of_a_run_sends_nothing_and_writes_nothing() {
    let bundle = Bundle::new("plan", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.clyote(&["run", "--plan", "--json"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let plan: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(plan["plan"], true, "{plan}");
    assert_eq!(plan["stages"][0]["stage"], "species-stage", "{plan}");
    assert_eq!(plan["stages"][1]["stage"], "species-notes", "{plan}");
    assert_eq!(
        plan["stages"][1]["ceiling"]["max_tokens"], 5_000_000,
        "{plan}"
    );
    let host = plan["stages"][1]["host"]
        .as_str()
        .expect("the model's host");
    assert!(host.starts_with("127.0.0.1:"), "{plan}");
    assert!(bundle.source.seen().is_empty(), "{stderr}");
    assert!(bundle.model.seen().is_empty(), "{stderr}");
    assert!(!bundle.dir.join("data").exists(), "{stderr}");
}

#[test]
fn a_plan_says_where_a_stage_with_a_destination_of_its_own_writes() {
    let bundle = Bundle::new("own", "SELECT id, name FROM items", "string", "");
    let pipeline = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&pipeline).expect("read");
    let own = bundle.dir.join("derived").display().to_string();
    let block = format!(
        "    destination:\n      manifest: local\n      config:\n        path: {own}\n        format: parquet\n    inputs: [{{stream: items}}]\n"
    );
    let inputs = "    inputs: [{stream: items}]\n";
    assert!(text.contains(inputs), "{text}");
    std::fs::write(&pipeline, text.replace(inputs, &block)).expect("write");

    let (code, stdout, stderr) = bundle.clyote(&["run", "--plan", "--json"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let plan: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(
        plan["stages"][0]["destination"],
        json!({"type": "local", "path": own}),
        "{plan}"
    );
    assert!(plan["stages"][1].get("destination").is_none(), "{plan}");

    let (code, stdout, stderr) = bundle.clyote(&["run", "--plan"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert_eq!(stdout.matches("It writes to ").count(), 1, "{stdout}");
    assert!(
        stdout.contains(&format!("It writes to local, path {own}.")),
        "{stdout}"
    );
    assert!(bundle.source.seen().is_empty(), "{stderr}");
}

#[test]
fn a_sample_of_the_extraction_runs_no_stage() {
    let bundle = Bundle::new("extract-alone", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.typed(&["run", "pipeline", "items.extract", "--sample"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(
        stderr.contains("The extraction alone is read, so these rows are not kept."),
        "{stderr}"
    );
    let (code, stdout, stderr) =
        bundle.typed(&["query", "pipeline", "items", "SELECT 1", "--sample"]);
    assert_eq!(code, Some(2), "{stdout} {stderr}");
    assert!(
        stderr.contains("clyote run pipeline items --sample"),
        "{stderr}"
    );
}

#[test]
fn a_sample_of_one_stage_connects_to_no_collector() {
    let bundle = Bundle::new("one-quiet", "SELECT id, name FROM items", "string", "");
    let (code, first, stderr) = bundle.run("key-1", &["-s", EXTRACT]);
    assert_eq!(code, Some(0), "{first} {stderr}");
    let collector = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    collector.set_nonblocking(true).expect("a port");
    let endpoint = format!("http://{}", collector.local_addr().expect("a port"));
    let mut command = bundle.command(&["run", "pipeline", "items.species-stage", "--sample"]);
    command
        .env("HOME", bundle.dir.join("home"))
        .env("NO_PROXY", "127.0.0.1")
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint);
    let output = command.output().expect("the binary starts");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let connected = collector.accept().map(|(_, from)| from);
    assert!(connected.is_err(), "{connected:?} {stderr}");
}

#[test]
fn one_stage_is_run_shown_sampled_and_asked_for_its_status() {
    let bundle = Bundle::new("one", "SELECT id, name FROM items", "string", "");
    let (code, first, stderr) = bundle.run("key-1", &["-s", EXTRACT]);
    assert_eq!(code, Some(0), "{first} {stderr}");
    let requests = bundle.source.seen().len();

    let (code, stdout, stderr) = bundle.clyote(&["sample", "--stage", "species-stage"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(stdout.contains("bulbasaur"), "{stdout}");
    assert!(stdout.contains("Nothing was written."), "{stdout}");

    let (code, alone, stderr) = bundle.run("key-2", &["--stage", "species-stage"]);
    assert_eq!(code, Some(0), "{alone} {stderr}");
    assert_eq!(
        statuses(&alone),
        [("species-stage", "succeeded")],
        "{alone}"
    );
    assert_eq!(bundle.source.seen().len(), requests, "{stderr}");

    let (code, status, stderr) = bundle.clyote(&["status", "--stage", "species-stage", "--json"]);
    assert_eq!(code, Some(0), "{status} {stderr}");
    let status: Value = serde_json::from_str(status.trim()).expect("one object");
    assert_eq!(status["stages"][0]["stage"], "species-stage", "{status}");
    assert!(status["stages"][0]["last_run"].is_object(), "{status}");

    let (code, shown, stderr) = bundle.typed(&[
        "show",
        "pipeline",
        "pipelines/items/pipeline.yaml",
        "--stage",
        "species-stage",
    ]);
    assert_eq!(code, Some(0), "{shown} {stderr}");
    assert!(shown.contains("species"), "{shown}");

    let (code, _, stderr) = bundle.clyote(&["run", "--stage", "species-notes"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("Add --with-enrich to run the stage"),
        "{stderr}"
    );
    assert!(!stderr.contains("add --with-enrich, or --plan"), "{stderr}");
    assert!(stderr.contains("CLY-RUN-ENRICH-NOT-ALLOWED"), "{stderr}");
    assert!(!stderr.contains("failed validation"), "{stderr}");
    let (code, _, stderr) = bundle.clyote(&["sample", "--stage", "species-notes"]);
    assert_eq!(code, Some(2), "{stderr}");
    let (code, _, stderr) = bundle.clyote(&["run", "--stage", "nothing"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("has no stage nothing"), "{stderr}");
    assert!(bundle.model.seen().is_empty(), "{stderr}");
}

#[test]
fn the_three_steps_with_one_key_commit_what_one_run_with_that_key_commits() {
    let bundle = Bundle::new("steps", "SELECT id, name FROM items", "string", "");
    let (code, extracted, stderr) = bundle.run("key-1", &["-s", EXTRACT, "--parallel", "4"]);
    assert_eq!(code, Some(0), "{extracted} {stderr}");
    assert!(extracted.get("stages").is_none(), "{extracted}");
    let requests = bundle.source.seen().len();

    let (code, transformed, stderr) = bundle.run("key-1", &["-s", TRANSFORM]);
    assert_eq!(code, Some(0), "{transformed} {stderr}");
    assert_eq!(
        statuses(&transformed),
        [("species-stage", "succeeded")],
        "{transformed} {stderr}"
    );
    assert_eq!(generate_calls(&bundle.model), 0);

    let (code, enriched, stderr) = bundle.run("key-1", &["-s", ENRICH, "--with-enrich"]);
    assert_eq!(code, Some(0), "{enriched} {stderr}");
    assert_eq!(
        statuses(&enriched),
        [("species-notes", "succeeded")],
        "{enriched} {stderr}"
    );
    assert_eq!(generate_calls(&bundle.model), 2, "{enriched}");
    assert_eq!(bundle.source.seen().len(), requests, "{stderr}");

    // The whole run of the same key finds every part of it done.
    let (code, whole, stderr) = bundle.run("key-1", &["--with-enrich"]);
    assert_eq!(code, Some(0), "{whole} {stderr}");
    assert_eq!(whole["reused"], true, "{whole}");
    assert_eq!(whole["stages"][0]["reused"], true, "{whole}");
    assert_eq!(whole["stages"][1]["reused"], true, "{whole}");
    assert_eq!(generate_calls(&bundle.model), 2, "{whole}");
    assert_eq!(bundle.source.seen().len(), requests, "{stderr}");

    // And a step started again repeats nothing.
    let (code, again, stderr) = bundle.run("key-1", &["-s", ENRICH, "--with-enrich"]);
    assert_eq!(code, Some(0), "{again} {stderr}");
    assert_eq!(again["stages"][0]["reused"], true, "{again}");
    assert_eq!(generate_calls(&bundle.model), 2, "{again}");
}

#[test]
fn a_step_that_cannot_run_as_asked_is_refused_before_anything_is_sent() {
    let bundle = Bundle::new("refused", "SELECT id, name FROM items", "string", "");
    let (code, _, stderr) = bundle.clyote(&["run", "-s", ENRICH]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("CLY-RUN-ENRICH-NOT-ALLOWED"), "{stderr}");
    for options in [
        &["-s", EXTRACT, "--with-enrich"][..],
        &["-s", TRANSFORM, "--with-enrich"][..],
        &["-s", TRANSFORM, "--stage", "species-stage"][..],
        &["-s", TRANSFORM, "--parallel", "4"][..],
        &["--stage", "species-stage", "--parallel", "4"][..],
        &["--parallel", "0"][..],
        &["--parallel", "33"][..],
    ] {
        let mut args = vec!["run"];
        args.extend(options);
        let (code, _, stderr) = bundle.clyote(&args);
        assert_eq!(code, Some(64), "{options:?}: {stderr}");
    }

    // The same Pipeline without its enrich stage has no such step.
    let pipeline = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&pipeline).expect("read");
    let (without, _) = text.split_once("\nenrich:\n").expect("an enrich block");
    std::fs::write(&pipeline, format!("{without}\n")).expect("write");
    let (code, _, stderr) = bundle.clyote(&["run", "-s", ENRICH, "--with-enrich"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(
        stderr.contains("This Pipeline has no enrich step. It has: extract, transform.")
            && stderr.contains("CLY-RUN-STEP-ABSENT"),
        "{stderr}"
    );
    assert!(bundle.source.seen().is_empty(), "{stderr}");
    assert!(bundle.model.seen().is_empty(), "{stderr}");
    assert!(!bundle.dir.join("data").exists(), "{stderr}");
}

#[test]
fn a_plan_says_that_a_deduplicated_write_goes_one_part_at_a_time() {
    let bundle = Bundle::new("in-turn", "SELECT id, name FROM items", "string", "");
    let pipeline = bundle.dir.join("pipelines/items/pipeline.yaml");
    let clause = "a deduplicated write is written one part at a time";
    let notice = || {
        let (code, stdout, stderr) = bundle.clyote(&["run", "--plan", "--json", "--parallel", "4"]);
        assert_eq!(code, Some(0), "{stdout} {stderr}");
        let plan: Value = serde_json::from_str(stdout.trim()).expect("one object");
        plan["parallel_notice"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    assert!(!notice().contains(clause), "{}", notice());
    // A deduplicated write ranks rows by the cursor, so its column is a typed one.
    let manifest = bundle.dir.join("manifests/items-api/manifest.yaml");
    let replace = |path: &std::path::Path, old: &str, new: &str| {
        let text = std::fs::read_to_string(path).expect("read");
        assert!(text.contains(old), "no `{old}` in {text}");
        std::fs::write(path, text.replace(old, new)).expect("write");
    };
    replace(
        &manifest,
        "updated_at: {type: string}",
        "updated_at: {type: string, format: date-time}",
    );
    replace(
        &pipeline,
        "write_mode: append",
        "write_mode: append_deduped",
    );
    assert!(notice().contains(clause), "{}", notice());
    assert!(bundle.source.seen().is_empty());
}

/// A value the answer schema of a chat-completions request accepts.
fn filled(schema: &Value) -> Value {
    if let Some(first) = schema["anyOf"].get(0).or_else(|| schema["enum"].get(0)) {
        return if first.is_object() {
            filled(first)
        } else {
            first.clone()
        };
    }
    match schema["type"].as_str() {
        Some("object") => schema["properties"]
            .as_object()
            .into_iter()
            .flatten()
            .map(|(name, property)| (name.clone(), filled(property)))
            .collect::<serde_json::Map<_, _>>()
            .into(),
        Some("array") => json!([]),
        Some("number" | "integer") => json!(1),
        Some("boolean") => json!(false),
        _ => json!("text"),
    }
}

#[test]
fn an_enrich_stage_runs_against_a_chat_completions_endpoint() {
    let bundle = Bundle::new("chat", "SELECT id, name FROM items", "string", "");
    let chat = FakeVertex::start_with(Box::new(|seen, _| {
        if seen.path == "/v1/models" {
            return Reply::json(json!({"data": [{"id": "local-model"}]}));
        }
        let answer = filled(&seen.body["response_format"]["json_schema"]["schema"]);
        Reply::json(json!({
            "model": "local-model-001",
            "choices": [{"finish_reason": "stop", "message": {"content": answer.to_string()}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 10},
        }))
    }));
    let path = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&path).expect("the pipeline");
    let start = text.find("    model:\n").expect("the model block");
    let end = text.find("    budget:\n").expect("the budget block");
    let model = format!(
        "    model:
      provider: chat_completions
      endpoint: {}/v1
      name: local-model
      pricing: {{input_text: 0.30, input_audio: 0, output: 2.50}}
",
        chat.endpoint
    );
    std::fs::write(&path, format!("{}{model}{}", &text[..start], &text[end..])).expect("write");

    let (code, result, stderr) = bundle.run("key-1", &["--with-enrich"]);

    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        statuses(&result)[1],
        ("species-notes", "succeeded"),
        "{result} {stderr}"
    );
    assert_eq!(chat.seen().len(), 2);
    assert!(
        chat.seen()
            .iter()
            .all(|seen| seen.path == "/v1/chat/completions")
    );
    assert!(bundle.model.seen().is_empty());

    // `check` asks the server for its models, and generates nothing.
    let (code, stdout, stderr) = bundle.clyote(&["check"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(
        stdout.contains("Model (") && stdout.contains("`local-model` is on the server"),
        "{stdout} {stderr}"
    );
    assert_eq!(chat.seen().len(), 3);
    assert_eq!(chat.seen()[2].path, "/v1/models");
}

#[test]
fn the_chat_completions_stage_that_create_writes_passes_its_own_check() {
    let bundle = Bundle::new("chat-added", "SELECT id, name FROM items", "string", "");

    let (code, stdout, stderr) = bundle.clyote(&[
        "create",
        "stage",
        "more-notes",
        "--kind",
        "enrich",
        "--enrich-input",
        "text:name",
        "--enrich-provider",
        "chat_completions",
        "--enrich-endpoint",
        "http://127.0.0.1:8000/v1",
        "--enrich-model",
        "local-model",
        "--enrich-max-tokens",
        "1000",
    ]);

    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(!stderr.contains("warning"), "{stderr}");
    let (code, stdout, stderr) = bundle.clyote(&["validate"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    assert!(bundle.source.seen().is_empty());
}

/// The key of a table of a `transform` stage that declares no schema has the type its SQL gives,
/// so an `enrich` stage over it asks for no `schema`.
#[test]
fn an_enrich_stage_reads_a_table_whose_columns_only_its_sql_says() {
    let bundle = Bundle::new("planned-key", "SELECT id, name FROM items", "string", "");
    let (code, stdout, stderr) = bundle.clyote(&[
        "create",
        "stage",
        "letters",
        "--kind",
        "transform",
        "--transform-sql",
        "letters=SELECT id, name FROM items",
    ]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");

    let (code, stdout, stderr) = bundle.clyote(&[
        "create",
        "stage",
        "letter-notes",
        "--kind",
        "enrich",
        "--stream",
        "letters:letters",
        "--enrich-input",
        "text:name",
        "--enrich-provider",
        "chat_completions",
        "--enrich-endpoint",
        "http://127.0.0.1:8000/v1",
        "--enrich-model",
        "local-model",
        "--enrich-max-tokens",
        "1000",
    ]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let (code, stdout, stderr) = bundle.clyote(&["validate"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let (code, shown, stderr) = bundle.typed(&[
        "show",
        "pipeline",
        "pipelines/items/pipeline.yaml",
        "--stage",
        "letter-notes",
        "--json",
    ]);
    assert_eq!(code, Some(0), "{shown} {stderr}");
    let shown: Value = serde_json::from_str(shown.trim()).expect("one object");
    let key = &shown["stages"][0]["outputs"][0]["schema"]["properties"]["id"];
    assert_eq!(key["type"], "integer", "{shown}");
    assert!(bundle.source.seen().is_empty());
}

/// A stage that declares its table is judged by that, also where the table it reads declares no
/// schema and its SQL gives another type: a Pipeline that ran goes on running.
#[test]
fn a_declared_enrich_table_is_not_judged_by_the_sql_of_what_it_reads() {
    let schema = "
        schema:
          type: object
          required: [id, kind_taxonomy_version, _clyote_enrich_status]
          properties:
            id: {type: integer}
            kind: {type: [string, \"null\"]}
            kind_taxonomy_version: {type: [string, \"null\"]}
            _clyote_enrich_status: {type: string}";
    let sql = "SELECT CAST(id AS VARCHAR) AS id, name FROM items";
    let bundle = Bundle::new("declared-over-sql", sql, "string", schema);
    let path = bundle.dir.join("pipelines/items/pipeline.yaml");
    let pipeline = std::fs::read_to_string(&path).expect("the pipeline");
    // The table of the `transform` stage is left to its SQL.
    let declared = "        schema:
          type: object
          required: [id, name]
          properties:
            id: {type: integer}
            name: {type: string}
";
    assert!(pipeline.contains(declared), "{pipeline}");
    std::fs::write(&path, pipeline.replace(declared, "")).expect("write");
    let (code, stdout, stderr) = bundle.clyote(&["validate"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
}

#[test]
fn the_words_only_a_child_runs_are_unknown_when_typed() {
    let bundle = Bundle::new("child-only", "SELECT id, name FROM items", "string", "");
    for (typed, word) in [
        (["transform", "run"], "transform"),
        (["enrich", "plan"], "plan"),
    ] {
        let (code, _, stderr) = bundle.clyote(&typed);
        assert_eq!(code, Some(64), "{stderr}");
        let refused = format!("unrecognized subcommand '{word}'");
        assert!(stderr.contains(&refused), "{stderr}");
    }
    assert!(bundle.source.seen().is_empty());
}

#[test]
fn the_extract_and_transform_example_validates() {
    let example =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docs/examples/shop-transform");
    let output = Command::new(BINARY)
        .args(["validate", "--pipeline", "pipelines/orders/pipeline.yaml"])
        .current_dir(example)
        .stdin(Stdio::null())
        .output()
        .expect("the binary starts");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{stdout} {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout.contains("Stage orders-transform (transform): valid."),
        "{stdout}"
    );
}

/// `clyote serve` over the bundle's Pipeline, on a port the system chooses.
fn serve(bundle: &Bundle) -> Command {
    bundle.command(&[
        "serve",
        "--port",
        "0",
        "--pipeline",
        "pipelines/items/pipeline.yaml",
    ])
}

#[test]
fn a_service_refuses_a_broken_stage_at_its_start() {
    let bundle = Bundle::new(
        "serve-broken",
        "SELECT id, nothing FROM items",
        "string",
        "",
    );
    let mut child = serve(&bundle)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the binary starts");
    let started = Instant::now();
    while child.try_wait().expect("the child").is_none() {
        if started.elapsed() > Duration::from_secs(60) {
            let _ = child.kill();
            panic!("the service started over a broken stage");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let output = child.wait_with_output().expect("the output");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("Stage species-stage (transform) is not valid"),
        "{stderr}"
    );
    assert!(bundle.source.seen().is_empty(), "{stderr}");
}

#[test]
fn a_service_names_once_the_enrich_stage_it_will_not_run() {
    let bundle = Bundle::new("serve-left", "SELECT id, name FROM items", "string", "");
    let service = serve_port::Serve::start(serve(&bundle));
    let log = service.stderr_text();
    // One line: its `message` repeats the event's name, so the count is of the field.
    assert_eq!(
        log.matches("\"event\":\"clyote_serve_stage_not_run\"")
            .count(),
        1,
        "{log}"
    );
    assert!(log.contains("species-notes"), "{log}");
}

#[test]
fn a_stage_started_twice_at_once_commits_once_and_the_other_start_is_busy() {
    let bundle = Bundle::new("busy", "SELECT id, name FROM items", "string", "");
    // A model that answers late, so that the first run holds the stage while the others start.
    let (slow, _) = responder::start(Script {
        delay: Duration::from_secs(10),
        ..Script::default()
    });
    let path = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&path).expect("the pipeline");
    let text = text.replace(&bundle.model.endpoint, &slow.endpoint);
    std::fs::write(&path, text).expect("write");

    std::thread::scope(|scope| {
        let first = scope.spawn(|| bundle.run("key-1", &["--with-enrich"]));
        let started = Instant::now();
        while generate_calls(&slow) == 0 {
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "the first run never called the model"
            );
            std::thread::sleep(Duration::from_millis(50));
        }

        // A second start of the stage says that it is busy.
        let (code, alone, stderr) =
            bundle.run("key-2", &["--with-enrich", "--stage", "species-notes"]);
        assert_eq!(code, Some(75), "{alone} {stderr}");
        assert_eq!(alone["code"], "pipeline_active", "{alone}");
        assert_eq!(statuses(&alone), [("species-notes", "busy")], "{alone}");

        // A run of the service did its own work: a held stage is no failure of it.
        let (code, served, stderr) = bundle.run("key-3", &["--with-enrich", "--serve-stages"]);
        assert_eq!(code, Some(0), "{served} {stderr}");
        assert_eq!(statuses(&served)[1], ("species-notes", "busy"), "{served}");
        assert!(served.get("code").is_none(), "{served}");

        let (code, first, stderr) = first.join().expect("the first run");
        assert_eq!(code, Some(0), "{first} {stderr}");
        assert_eq!(
            statuses(&first)[1],
            ("species-notes", "succeeded"),
            "{first}"
        );
    });
    assert_eq!(generate_calls(&slow), 2);
}

#[cfg(unix)]
#[test]
fn a_planned_stage_is_checked_by_its_tool_in_a_folder_that_cannot_be_written() {
    use std::os::unix::fs::PermissionsExt;
    let bundle = Bundle::new("planned", "SELECT id, name FROM items", "string", "");
    let pipeline = bundle.dir.join("pipelines/items");
    let folders = [pipeline.clone(), pipeline.join("sql")];
    let set_mode = |mode| {
        for folder in &folders {
            std::fs::set_permissions(folder, std::fs::Permissions::from_mode(mode)).expect("mode");
        }
    };
    let before = std::fs::read(pipeline.join("pipeline.yaml")).expect("the Pipeline");
    set_mode(0o555);

    let (code, stdout, stderr) = bundle.clyote(&[
        "--json",
        "create",
        "stage",
        "second",
        "--kind",
        "transform",
        "--plan",
    ]);
    set_mode(0o755);

    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let report: Value = serde_json::from_str(&stdout).expect("a report");
    // No warning: the tool itself checked the stage, from what it was handed.
    assert_eq!(report["warning"], Value::Null, "{report}");
    assert_eq!(
        std::fs::read(pipeline.join("pipeline.yaml")).expect("the Pipeline"),
        before
    );
    assert_eq!(std::fs::read_dir(&pipeline).expect("the folder").count(), 2);
}

#[path = "stages/files.rs"]
mod files;

#[path = "stages/model_key.rs"]
mod model_key;
#[cfg(feature = "ops")]
#[path = "stages/newer_data.rs"]
mod newer_data;
#[path = "stages/query.rs"]
mod query;
#[path = "stages/suggested.rs"]
mod suggested;

#[cfg(feature = "otel-otlp")]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;
#[cfg(feature = "otel-otlp")]
#[path = "stages/trace.rs"]
mod trace;

/// The bundle's Pipeline with its transform stage only, its `species` output without `schema`
/// when `schema` is false.
fn transform_only(bundle: &Bundle, schema: bool) {
    let file = bundle.dir.join("pipelines/items/pipeline.yaml");
    let text = std::fs::read_to_string(&file).expect("the Pipeline");
    let (kept, _) = text.split_once("enrich:\n").expect("the enrich block");
    let mut kept = kept.to_owned();
    if !schema {
        let (before, _) = kept.split_once("        schema:\n").expect("a schema");
        kept = before.to_owned();
    }
    std::fs::write(&file, kept).expect("write");
}

#[test]
fn an_output_without_a_schema_has_the_columns_of_its_sql() {
    let bundle = Bundle::new(
        "derived",
        "SELECT id, upper(name) AS loud FROM items",
        "string",
        "",
    );
    transform_only(&bundle, false);
    let (code, stdout, stderr) = bundle.clyote(&["validate"]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");

    let (code, result, stderr) = bundle.run("key-1", &[]);
    assert_eq!(code, Some(0), "{result} {stderr}");
    let (code, stdout, stderr) = bundle.typed(&[
        "query",
        "pipelines/items/pipeline.yaml",
        "SELECT id, loud FROM species ORDER BY id",
    ]);
    assert_eq!(code, Some(0), "{stdout} {stderr}");
    let answer: Value = serde_json::from_str(stdout.trim()).expect("one object");
    assert_eq!(
        answer["records"],
        json!([{"id": 1, "loud": "BULBASAUR"}, {"id": 2, "loud": "IVYSAUR"}])
    );
}

#[test]
fn validate_names_the_columns_that_the_sql_and_the_schema_do_not_share() {
    let bundle = Bundle::new(
        "differ",
        "SELECT id, upper(name) AS loud FROM items",
        "string",
        "",
    );
    transform_only(&bundle, true);
    let (code, stdout, stderr) = bundle.clyote(&["validate"]);
    let said = format!("{stdout}{stderr}");
    assert_eq!(code, Some(2), "{said}");
    assert!(
        said.contains("CLY-TRANSFORM-SCHEMA-MISMATCH")
            && said.contains("output `species`: `loud` is not in the schema; `name` is missing"),
        "{said}"
    );
    assert!(bundle.source.seen().is_empty(), "{said}");
}

/// A sample sends no telemetry: no process of it connects to a collector, whether the
/// environment names one or `settings.yaml` does, and no header of one is looked for.
#[test]
fn a_sample_and_its_stages_connect_to_no_collector() {
    let bundle = Bundle::new("sample-quiet", "SELECT id, name FROM items", "string", "");
    let collector = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    collector.set_nonblocking(true).expect("a port");
    let endpoint = format!("http://{}", collector.local_addr().expect("a port"));
    let settings = format!(
        "api_version: clyote/v1\nkind: settings\ntelemetry:\n  endpoint: {endpoint}\n  headers_secret: env:NOT_SET_HERE\n"
    );
    std::fs::write(bundle.dir.join("settings.yaml"), settings).expect("write");

    for named in [Some(&endpoint), None] {
        let mut command = bundle.command(&[
            "run",
            "--sample",
            "--pipeline",
            "pipelines/items/pipeline.yaml",
        ]);
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("OTEL_") {
                command.env_remove(name);
            }
        }
        command
            .env("HOME", bundle.dir.join("home"))
            .env("NO_PROXY", "127.0.0.1");
        if let Some(endpoint) = named {
            command.env("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint);
        }
        let output = command.output().expect("the binary starts");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(0), "{stderr}");
        assert!(!stderr.contains("clyote_telemetry_"), "{stderr}");
        let connected = collector.accept().map(|(_, from)| from);
        assert!(connected.is_err(), "{connected:?} {stderr}");
    }
}
