//! `protect` through the binary and its loader: a Pipeline document with `output.protect_key`
//! writes to a local directory, and no value it protects is in any byte of the store or of what
//! the command printed, while the committed rows hold the HMAC-SHA-256 of the value.
#![cfg(all(feature = "localfs", any(feature = "http", feature = "files")))]

use std::{
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use clyote_core::commit::{
    CommitControlPort, ObjectRef, ViewCursor, read_view_increment, run_manifest_path,
};
use clyote_core::execution::DestinationFormat;
use clyote_local::LocalObjectStore;
use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(30);

const KEY_VARIABLE: &str = "PROTECT_E2E_KEY";
const KEY: &str = "protect-e2e-key-0123456789abcdef";
const EMAILS: [&str; 2] = ["ada@example.com", "grace@example.com"];
const HASHES: [&str; 2] = [
    "fafa51afcd7d07ca5a9137350230a55681857c03baa5d209cbf318b485c11167",
    "74d80a9223272b89094308b9d8e0c53889d66d7c058c273c432193008818cba0",
];
const SSNS: [&str; 2] = ["078-05-1120", "219-09-9999"];

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-protect-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("pipelines")).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, relative: &str, contents: &str) -> PathBuf {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        path
    }

    fn store(&self) -> PathBuf {
        self.0.join("store")
    }

    /// The Pipeline `people`: `source` and `stream` are the lines that differ between families.
    fn pipeline(&self, source: &str, stream: &str) -> PathBuf {
        self.write(
            "pipelines/people.yaml",
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: people

extract:
  source:
{source}
  destination:
    manifest: local
    config:
      path: {}
      format: jsonl
  streams:
    - name: people
      sync_mode: {stream}
      protect:
        email: hash
        ssn: drop
  output:
    write_mode: append
    protect_key: env:{KEY_VARIABLE}
",
                self.store().display()
            ),
        )
    }

    /// `clyote run` of the Pipeline, with `key` in the environment when there is one.
    fn run(&self, pipeline: &Path, attempt: &str, key: Option<&str>) -> Output {
        self.clyote(
            &["run", "--json", "--idempotency-key", attempt],
            pipeline,
            key,
        )
    }

    /// `clyote` with `args` over the Pipeline.
    fn clyote(&self, args: &[&str], pipeline: &Path, key: Option<&str>) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
        command
            .args(args)
            .arg("--pipeline")
            .arg(pipeline)
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_TEST_EGRESS_STRICT")
            .env_remove(KEY_VARIABLE)
            .current_dir(&self.0);
        if let Some(key) = key {
            command.env(KEY_VARIABLE, key);
        }
        command.output().expect("run clyote")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The bytes of every file under `directory`, one after another.
fn bytes_under(directory: &Path) -> Vec<u8> {
    let mut bytes = Vec::new();
    let Ok(entries) = std::fs::read_dir(directory) else {
        return bytes;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            bytes.extend(bytes_under(&path));
        } else {
            bytes.extend(std::fs::read(&path).unwrap());
        }
    }
    bytes
}

fn holds(bytes: &[u8], text: &str) -> bool {
    bytes
        .windows(text.len())
        .any(|window| window == text.as_bytes())
}

/// Neither a protected value nor the key is in `bytes`.
fn assert_clean(bytes: &[u8], place: &str) {
    for secret in EMAILS.iter().chain(&SSNS).chain([&KEY]) {
        assert!(!holds(bytes, secret), "{secret} is in {place}");
    }
}

/// The committed rows of the stream and the schema they were written with.
fn committed(root: &Path) -> (Vec<Value>, Value) {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(None::<&str>, "people")).unwrap();
    let (mut rows, mut written) = (Vec::new(), Value::Null);
    let _: Option<_> = read_view_increment(
        &mut store,
        "people",
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = clyote_core::commit::read_schema_document(
                store,
                "people",
                &identity.schema,
                TIMEOUT,
            )
            .map_err(|e| format!("{e:?}"))?
            .ok_or("no schema document")?;
            for object in batch {
                let bytes = store
                    .read_output(object, 64 << 20, TIMEOUT)
                    .map_err(|e| format!("{e:?}"))?;
                rows.extend(
                    clyote_formats::decode_committed_records(
                        DestinationFormat::Jsonl,
                        &bytes,
                        &schema,
                        identity,
                        64 << 20,
                        1_000_000,
                        512 << 20,
                    )
                    .map_err(|e| format!("{e:?}"))?,
                );
            }
            written = schema;
            Ok::<(), String>(())
        },
        |e| format!("{e:?}"),
    )
    .unwrap();
    (rows, written)
}

/// The first object under a `properties` key that declares `email`.
fn declared(schema: &Value) -> Option<&serde_json::Map<String, Value>> {
    match schema {
        Value::Object(object) => object
            .get("properties")
            .and_then(Value::as_object)
            .filter(|properties| properties.contains_key("email"))
            .or_else(|| object.values().find_map(declared)),
        Value::Array(items) => items.iter().find_map(declared),
        _ => None,
    }
}

/// A run that succeeded left only hashes: in the rows, in the schema, in the state, in the run
/// record and in every other byte of the store.
fn assert_protected(workspace: &Workspace, output: &Output) {
    assert_eq!(output.status.code(), Some(0), "{}", rendered(output));
    assert_clean(rendered(output).as_bytes(), "the output of run");
    let store = bytes_under(&workspace.store());
    assert_clean(&store, "the store");
    // The search reads what was written: the hashes are there to be found.
    assert!(holds(&store, HASHES[0]) && holds(&store, HASHES[1]));

    let (rows, schema) = committed(&workspace.store());
    let mut emails: Vec<&str> = rows
        .iter()
        .filter_map(|row| row["email"].as_str())
        .collect();
    emails.sort_unstable();
    assert_eq!(emails, [HASHES[1], HASHES[0]], "{rows:?}");
    assert!(rows.iter().all(|row| row.get("ssn").is_none()), "{rows:?}");

    let properties = declared(&schema).unwrap_or_else(|| panic!("no schema of email: {schema}"));
    assert!(!properties.contains_key("ssn"), "{schema}");
    assert!(
        properties["email"].to_string().contains("string"),
        "{schema}"
    );

    let result: Value = String::from_utf8_lossy(&output.stdout)
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line).ok())
        .expect("a JSON result");
    // The URI names the object. The store keeps it under a hashed file name.
    let run = result["run_id"].as_str().expect("the run");
    let name = run_manifest_path("people", run);
    assert!(
        result["run_record"]
            .as_str()
            .is_some_and(|uri| uri.ends_with(&name)),
        "{result}"
    );
    let record = LocalObjectStore::open_existing(workspace.store())
        .unwrap()
        .read(&name, TIMEOUT)
        .unwrap()
        .expect("the run record")
        .bytes;
    assert_clean(&record, "the run record");
}

#[cfg(feature = "http")]
mod api {
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        thread,
        time::Duration,
    };

    use super::{
        EMAILS, HASHES, KEY, KEY_VARIABLE, SSNS, Workspace, assert_clean, assert_protected,
        bytes_under, holds, rendered,
    };

    /// A loopback API that answers every request with the same two people.
    struct Api {
        port: u16,
        stop: Arc<AtomicBool>,
        handle: Option<thread::JoinHandle<()>>,
    }

    impl Api {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let port = listener.local_addr().unwrap().port();
            let body = serde_json::to_vec(&serde_json::json!([
                {"id": 1, "email": EMAILS[0], "ssn": SSNS[0], "updated_at": "2026-01-01T00:00:00Z"},
                {"id": 2, "email": EMAILS[1], "ssn": SSNS[1], "updated_at": "2026-01-02T00:00:00Z"},
            ]))
            .unwrap();
            let stop = Arc::new(AtomicBool::new(false));
            let handle = {
                let stop = stop.clone();
                thread::spawn(move || {
                    while !stop.load(Ordering::SeqCst) {
                        let Ok((mut socket, _)) = listener.accept() else {
                            thread::sleep(Duration::from_millis(5));
                            continue;
                        };
                        socket.set_nonblocking(false).unwrap();
                        socket
                            .set_read_timeout(Some(Duration::from_secs(5)))
                            .unwrap();
                        let mut head = Vec::new();
                        let mut byte = [0];
                        while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
                            if socket.read_exact(&mut byte).is_err() {
                                break;
                            }
                            head.push(byte[0]);
                        }
                        let _ = socket.write_all(
                            format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            )
                            .as_bytes(),
                        );
                        let _ = socket.write_all(&body);
                        let _ = socket.flush();
                    }
                })
            };
            Self {
                port,
                stop,
                handle: Some(handle),
            }
        }
    }

    impl Drop for Api {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            if let Some(handle) = self.handle.take() {
                let _ = handle.join();
            }
        }
    }

    fn manifest(port: u16) -> String {
        format!(
            "api_version: clyote/v1
kind: manifest
id: people-api
version: 0.1.0
base_url: http://127.0.0.1:{port}/
check: {{stream_names: [people]}}
streams:
  - name: people
    path: people
    primary_key: [id]
    records_path: []
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%dT%H:%M:%SZ\"
      start: \"2026-01-01T00:00:00Z\"
      start_param: since
    schema: {{type: object, properties: {{id: {{type: integer}}, email: {{type: string}}, ssn: {{type: string}}, updated_at: {{type: string}}}}}}
"
        )
    }

    fn workspace(name: &str) -> (Workspace, Api, std::path::PathBuf) {
        let workspace = Workspace::new(name);
        let api = Api::start();
        workspace.write("manifests/people-api/manifest.yaml", &manifest(api.port));
        let pipeline = workspace.pipeline(
            &format!(
                "    manifest: people-api\n    network:\n      insecure_http_hosts: [\"127.0.0.1:{}\"]",
                api.port
            ),
            "incremental",
        );
        (workspace, api, pipeline)
    }

    #[test]
    fn an_api_run_writes_hashes_and_keeps_no_protected_value_anywhere() {
        let (workspace, _api, pipeline) = workspace("api");
        let output = workspace.run(&pipeline, "api-1", Some(KEY));
        assert_protected(&workspace, &output);
    }

    #[test]
    fn validate_and_sample_say_what_is_protected_and_a_recording_is_refused() {
        const LINE: &str = "Protected: people: email (hash), ssn (drop); key env:PROTECT_E2E_KEY";
        let (workspace, _api, pipeline) = workspace("api-surfaces");

        // validate reads no secret.
        let validated = workspace.clyote(&["validate"], &pipeline, None);
        assert!(validated.status.success(), "{}", rendered(&validated));
        assert!(
            rendered(&validated).contains(LINE),
            "{}",
            rendered(&validated)
        );
        let validated = workspace.clyote(&["validate", "--json"], &pipeline, None);
        let report: serde_json::Value = serde_json::from_slice(&validated.stdout)
            .unwrap_or_else(|_| panic!("{}", rendered(&validated)));
        assert_eq!(
            report["protected"][0]["fields"],
            serde_json::json!({"email": "hash", "ssn": "drop"})
        );

        let sampled = workspace.clyote(&["sample", "--show", "2"], &pipeline, Some(KEY));
        let text = rendered(&sampled);
        assert!(sampled.status.success(), "{text}");
        assert!(text.contains(LINE) && text.contains(HASHES[0]), "{text}");
        assert_clean(text.as_bytes(), "the output of sample");

        let folder = workspace.0.join("recorded");
        let refused = workspace.clyote(
            &["sample", "--record", folder.to_str().unwrap()],
            &pipeline,
            Some(KEY),
        );
        let text = rendered(&refused);
        assert!(!refused.status.success(), "{text}");
        assert!(text.contains("CLY-PROTECT-RECORDING"), "{text}");
        assert!(!folder.exists(), "a recording was written");
        assert_clean(text.as_bytes(), "the output of sample --record");
    }

    #[test]
    fn a_record_that_does_not_fit_a_path_names_protect_and_ends_the_run() {
        let (workspace, _api, pipeline) = workspace("api-mismatch");
        // `email` is a text, so the path inside it meets a value where an object is named.
        let text = std::fs::read_to_string(&pipeline)
            .unwrap()
            .replace("email: hash", "email.address: hash");
        std::fs::write(&pipeline, text).unwrap();
        // The second run finds the Pipeline free: the first one ended.
        for attempt in ["first", "second"] {
            let output = workspace.run(&pipeline, attempt, Some(KEY));
            let said = rendered(&output);
            assert_eq!(output.status.code(), Some(3), "{said}");
            assert!(said.contains("CLY-PROTECT-FIELD-MISMATCH"), "{said}");
            assert!(
                said.contains("stream people, field email.address"),
                "{said}"
            );
            assert!(!said.contains("commit_failed"), "{said}");
            assert_clean(said.as_bytes(), "the output of run");
        }
    }

    #[test]
    fn a_run_without_a_usable_key_writes_no_row() {
        let (workspace, _api, pipeline) = workspace("api-no-key");
        for (attempt, key) in [("none", None), ("short", Some("short"))] {
            let output = workspace.run(&pipeline, attempt, key);
            assert!(!output.status.success(), "{}", rendered(&output));
            assert_clean(rendered(&output).as_bytes(), "the output of run");
            let store = bytes_under(&workspace.store());
            assert_clean(&store, "the store");
            assert!(!holds(&store, "updated_at\":\"2026"), "a row was written");
            let said = if key.is_some() {
                "CLY-PROTECT-KEY-INVALID".to_owned()
            } else {
                format!("`output.protect_key` reads env:{KEY_VARIABLE}")
            };
            assert!(rendered(&output).contains(&said), "{}", rendered(&output));
        }
    }
}

/// A source family: its rows reach the sink through the source protection, and the core reads
/// the key and records its version.
#[cfg(feature = "files")]
mod files {
    use super::{EMAILS, KEY, SSNS, Workspace, assert_protected};

    #[test]
    fn a_files_run_writes_hashes_and_keeps_no_protected_value_anywhere() {
        let workspace = Workspace::new("files");
        workspace.write(
            "inbox/people.csv",
            &format!(
                "id,email,ssn\n1,{},{}\n2,{},{}\n",
                EMAILS[0], SSNS[0], EMAILS[1], SSNS[1]
            ),
        );
        workspace.write(
            "manifests/people-files/manifest.yaml",
            &format!(
                "api_version: clyote/v1
kind: files
format: csv
streams:
  - name: people
    path: file://{}/
    columns:
      - name: id
        type: integer
      - name: email
        type: string
      - name: ssn
        type: string
",
                workspace.0.join("inbox").display()
            ),
        );
        let pipeline = workspace.pipeline("    manifest: people-files", "incremental");
        let output = workspace.run(&pipeline, "files-1", Some(KEY));
        assert_protected(&workspace, &output);
    }
}

/// A source that gives an object as text: a path inside the object cannot be protected, and the
/// commands that describe the Pipeline say so before a run.
#[cfg(feature = "duckdb")]
mod text_objects {
    use super::{KEY, Workspace, rendered};

    const MANIFEST: &str = "api_version: clyote/v1
kind: duckdb
streams:
  - name: orders
    primary_key: [id]
    json_schema:
      type: object
      properties:
        id: {type: integer}
        customer:
          type: [object, \"null\"]
          properties:
            email: {type: string}
        customer.note: {type: string}
";

    #[test]
    fn a_path_inside_an_object_given_as_text_is_warned_about() {
        let workspace = Workspace::new("text-objects");
        workspace.write("manifests/orders-db/manifest.yaml", MANIFEST);
        let pipeline = workspace.write(
            "pipelines/orders.yaml",
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: orders

extract:
  source:
    manifest: orders-db
    config:
      path: source.duckdb
  destination:
    manifest: local
    config:
      path: {}
      format: jsonl
  streams:
    - name: orders
      sync_mode: full_refresh
      protect:
        customer.email: hash
        customer.note: drop
  output:
    write_mode: overwrite
    protect_key: env:PROTECT_E2E_KEY
",
                workspace.store().display()
            ),
        );

        // `customer.note` is the whole name of a column, so only `customer.email` is named.
        const WARNING: &str = "CLY-PROTECT-FIELD-IN-TEXT: stream main.orders: this source gives an object as text, so protect cannot reach customer.email and";
        for command in [&["validate"][..], &["run", "--plan"]] {
            let output = workspace.clyote(command, &pipeline, Some(KEY));
            let said = rendered(&output);
            assert!(output.status.success(), "{said}");
            assert!(said.contains(WARNING), "{said}");
            assert!(!said.contains("CLY-PROTECT-FIELD-UNDECLARED"), "{said}");
        }
        let output = workspace.clyote(&["validate", "--json"], &pipeline, None);
        let report: serde_json::Value = serde_json::from_slice(&output.stdout)
            .unwrap_or_else(|_| panic!("{}", rendered(&output)));
        assert_eq!(
            report["protected"][0]["in_text"],
            serde_json::json!(["customer.email"])
        );
    }
}
