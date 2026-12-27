#![allow(dead_code, unused_imports)]
#![cfg(all(feature = "http", feature = "localfs"))]
//! The `local` destination through the binaries, with no cloud account. `clyote validate` refuses
//! an invalid or missing path and an origin that names no usable location, offline. A declarative
//! manifest source reads a scripted fake HTTP API and `clyote run` writes raw to a directory;
//! a rerun with the same idempotency key is reused, a second run reads only what changed, and
//! `clyote-transform run` reads that raw through `clyote-view` and writes a deduplicated output to
//! another directory. An idle rerun leaves the output's pointer as it was but for its epoch.

#[path = "support/companion_binary.rs"]
mod companion_binary;
#[path = "support/document_args.rs"]
mod document_args;
use std::{
    io::{Read, Write},
    net::TcpListener,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use clyote_core::commit::{CommitControlPort, ObjectRef, ViewCursor, read_view_increment};
use clyote_core::execution::DestinationFormat;
use clyote_local::LocalObjectStore;
use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);
const TIMEOUT: Duration = Duration::from_secs(30);

/// A directory for one test: documents, the raw store and the derived store.
struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-local-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `pipelines` folder of a bundle, beside its `manifests`.
        let dir = dir.join("pipelines");
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        path
    }

    fn raw(&self) -> PathBuf {
        self.0.join("raw")
    }

    fn derived(&self) -> PathBuf {
        self.0.join("derived")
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

// ---------------------------------------------------------------------------------------------
// Offline validation of the documents
// ---------------------------------------------------------------------------------------------

const SOURCE_FOR_VALIDATION: &str = "api_version: clyote/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: https://example.invalid/
check: {stream_names: [items]}
streams:
  - name: items
    path: items
    records_path: []
    schema: {type: object}
";
const PIPELINE_FOR_VALIDATION: &str =
    "id: local-test\nstreams:\n  - name: items\n    sync_mode: full_refresh\n";

fn destination_document(extra: &str) -> String {
    format!(
        "type: local\n{extra}format: avro\nwrite_mode: append\nschema: {{type: object, additionalProperties: true}}\n"
    )
}

/// `clyote validate --json` on the three documents: the exit code and the diagnostics.
fn validate(workspace: &Workspace, destination: &str) -> (Option<i32>, Value) {
    validate_in(workspace, destination, |_| {})
}

/// [`validate`] with the environment `adjust` leaves the command in.
fn validate_in(
    workspace: &Workspace,
    destination: &str,
    adjust: impl FnOnce(&mut Command),
) -> (Option<i32>, Value) {
    let source = workspace.write("source.yaml", SOURCE_FOR_VALIDATION);
    let pipeline = workspace.write("pipeline.yaml", PIPELINE_FOR_VALIDATION);
    let destination = workspace.write("destination.yaml", destination);
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    command.args(document_args::expand(&[
        "validate".to_owned(),
        "--json".to_owned(),
        "--source".to_owned(),
        source.to_string_lossy().into_owned(),
        "--pipeline".to_owned(),
        pipeline.to_string_lossy().into_owned(),
        "--destination".to_owned(),
        destination.to_string_lossy().into_owned(),
    ]));
    adjust(&mut command);
    let output = command.output().expect("run clyote");
    // A report is the whole of stdout; a refusal is one JSON line.
    let stdout = String::from_utf8_lossy(&output.stdout);
    let json = serde_json::from_str::<Value>(&stdout)
        .ok()
        .or_else(|| {
            String::from_utf8_lossy(&output.stderr)
                .lines()
                .find_map(|line| serde_json::from_str::<Value>(line).ok())
        })
        .unwrap_or_else(|| panic!("no JSON in the output: {}", rendered(&output)));
    // A refusal is the list of diagnostics; a report holds its warnings in `warnings`.
    let json = if json.is_array() {
        json!({"diagnostics": json})
    } else {
        json
    };
    (output.status.code(), json)
}

fn codes(report: &Value) -> Vec<(String, String)> {
    report["diagnostics"]
        .as_array()
        .map(|list| {
            list.iter()
                .map(|d| {
                    (
                        d["code"].as_str().unwrap().to_owned(),
                        d["path"].as_str().unwrap().to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn validate_accepts_an_absolute_path_and_touches_no_file() {
    let workspace = Workspace::new("validate-ok");
    let store = workspace.0.join("not-created-by-validate");
    let (code, report) = validate(
        &workspace,
        &destination_document(&format!("path: {}\n", store.display())),
    );
    assert_eq!(code, Some(0), "{report}");
    assert!(!store.exists(), "validation is offline and creates nothing");
}

#[test]
fn validate_refuses_a_missing_path_when_no_root_can_be_derived() {
    let workspace = Workspace::new("validate-missing");
    // A relative `CLYOTE_CONFIG_DIR` names no root, and it wins over the project.
    let (code, report) = validate_in(&workspace, &destination_document(""), |command| {
        command.env("CLYOTE_CONFIG_DIR", "relative");
    });
    assert_eq!(code, Some(2), "{report}");
    assert_eq!(
        codes(&report),
        [(
            "CLY-DESTINATION-PATH-REQUIRED".to_owned(),
            "/destination/config/path".to_owned()
        )]
    );
    let message = report["diagnostics"][0]["message"].as_str().unwrap();
    assert!(message.contains("path"), "{message}");
}

/// The command with `home` for the home folder, so that the test never touches the real one.
fn at_home(command: &mut Command, home: &Path) {
    command
        .env("HOME", home)
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("CLYOTE_CONFIG_DIR")
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .env_remove("CLYOTE_TEST_EGRESS_STRICT");
}

/// `clyote run` of the Pipeline `local-test`, whose local destination names no `path`, in the
/// environment `adjust` leaves the command in.
#[cfg(unix)]
fn run_without_path(
    workspace: &Workspace,
    api_port: u16,
    adjust: impl FnOnce(&mut Command),
) -> Output {
    run_documents(&documents_without_path(workspace, api_port), adjust)
}

/// The arguments of the run of [`run_without_path`], with its documents written in a folder that
/// no other call writes in.
#[cfg(unix)]
fn documents_without_path(workspace: &Workspace, api_port: u16) -> Vec<String> {
    let source = workspace.write("source.yaml", &api_source(api_port));
    let pipeline = workspace.write(
        "pipeline.yaml",
        &format!(
            "id: local-test\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{api_port}\"]\nstreams:\n  - name: items\n    sync_mode: full_refresh\n"
        ),
    );
    let destination = workspace.write(
        "destination.yaml",
        &format!("type: local\nformat: parquet\nwrite_mode: overwrite\nschema: {ITEM_SCHEMA}\n"),
    );
    document_args::expand(&[
        "run".to_owned(),
        "--json".to_owned(),
        "--source".to_owned(),
        source.to_string_lossy().into_owned(),
        "--pipeline".to_owned(),
        pipeline.to_string_lossy().into_owned(),
        "--destination".to_owned(),
        destination.to_string_lossy().into_owned(),
    ])
}

#[cfg(unix)]
fn run_documents(args: &[String], adjust: impl FnOnce(&mut Command)) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    command.args(args);
    adjust(&mut command);
    command.output().expect("run clyote")
}

/// The files of one readable folder, by name, without the one that names its owner.
/// A published file's name in the `part-<number>` form, which these tests compare numbers and
/// folders by; the start and the run a name carries are asserted on their own.
fn by_number(path: &str) -> String {
    let (folder, file) = path.rsplit_once('/').map_or(("", path), |(a, b)| (a, b));
    let split = file
        .rsplit_once('.')
        .and_then(|(stem, extension)| Some((stem.rsplit_once('-')?, extension)));
    match split {
        Some(((start, number), extension))
            if start.as_bytes().get(8) == Some(&b'T')
                && start.as_bytes().get(15) == Some(&b'Z') =>
        {
            let number: u64 = number.parse().unwrap();
            let slash = if folder.is_empty() { "" } else { "/" };
            format!("{folder}{slash}part-{number:08}.{extension}")
        }
        _ => path.to_owned(),
    }
}

fn table_files(folder: &Path) -> Vec<String> {
    let mut names = std::fs::read_dir(folder)
        .unwrap_or_else(|error| panic!("{}: {error}", folder.display()))
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != ".owner.json")
        .map(|name| by_number(&name))
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[cfg(unix)]
#[test]
fn a_destination_without_a_path_writes_control_and_data_in_the_project() {
    let workspace = Workspace::new("project");
    let api = Api::start(vec![row(1, "a", "2026-01-02T00:00:00Z")]);
    let output = run_without_path(&workspace, api.port, |_| {});
    succeeded(&output);
    let (_, pipeline) = document_args::last_documents().expect("the composed Pipeline");
    let project = pipeline
        .parent()
        .and_then(Path::parent)
        .expect("the Pipeline is in pipelines/")
        .canonicalize()
        .unwrap();
    assert!(project.join("_clyote/control/local-test/objects").is_dir());
    assert_eq!(
        table_files(&project.join("data/raw/source/items")),
        ["part-00000000.parquet"],
        "{}",
        rendered(&output)
    );
}

/// `check` and a run name the folder of a table that cannot be written.
#[cfg(unix)]
#[test]
fn a_table_folder_that_cannot_be_written_is_named_by_check_and_by_the_run() {
    use std::os::unix::fs::PermissionsExt;
    let workspace = Workspace::new("locked");
    let root = workspace.0.join("root");
    let table = root.join("data/raw/source/items");
    let api = Api::start(vec![row(1, "a", "2026-01-02T00:00:00Z")]);
    let configured = |command: &mut Command| {
        command.env("CLYOTE_CONFIG_DIR", &root);
    };
    let documents = documents_without_path(&workspace, api.port);
    let mut check: Vec<String> = documents
        .iter()
        .filter(|argument| *argument != "--json")
        .map(|argument| match argument.as_str() {
            "run" => "check".to_owned(),
            _ => argument.clone(),
        })
        .collect();
    check.push("--only=destination".to_owned());
    succeeded(&run_documents(&documents, configured));
    let output = run_documents(&check, configured);
    assert!(output.status.success(), "{}", rendered(&output));

    let mode = |mode| {
        std::fs::set_permissions(&table, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    mode(0o555);
    // A user who may write anywhere is refused nothing.
    let locked = std::fs::write(table.join("probe"), "").is_err();
    let checked = run_documents(&check, configured);
    let ran = run_documents(&documents, configured);
    mode(0o755);
    if locked {
        let named = "data/raw/source/items: no permission.";
        for output in [&checked, &ran] {
            assert!(!output.status.success(), "{}", rendered(output));
            assert!(rendered(output).contains(named), "{}", rendered(output));
        }
    }
}

/// A run killed between its commit and the publication of its table leaves the table as it was;
/// the next run publishes it, and a later view replaces its file under a new number.
#[cfg(unix)]
#[test]
fn a_table_follows_the_commit_and_the_next_run_repairs_it() {
    let workspace = Workspace::new("crash");
    let root = workspace.0.join("root");
    let table = root.join("data/raw/source/items");
    let api = Api::start(vec![row(1, "a", "2026-01-02T00:00:00Z")]);
    let configured = |command: &mut Command| {
        command.env("CLYOTE_CONFIG_DIR", &root);
    };
    let documents = documents_without_path(&workspace, api.port);
    let output = run_documents(&documents, |command| {
        configured(command);
        command.env("CLYOTE_TEST_ABORT_AT", "before_flat_parts");
    });
    assert!(!output.status.success(), "{}", rendered(&output));
    assert!(root.join("_clyote/control/local-test/objects").is_dir());
    assert!(table_files(&table).is_empty(), "{}", rendered(&output));

    succeeded(&run_documents(&documents, configured));
    assert_eq!(table_files(&table), ["part-00000000.parquet"]);

    // A person's file stays through the replacement of the view.
    std::fs::write(table.join("notes.txt"), "mine").unwrap();
    *api.rows.lock().unwrap() = vec![row(2, "b", "2026-01-03T00:00:00Z")];
    succeeded(&run_documents(&documents, configured));
    assert_eq!(table_files(&table), ["notes.txt", "part-00000001.parquet"]);

    // The same id in another folder is another Pipeline to a root that any folder shares.
    let requests = api.request_count();
    let output = run_without_path(&workspace, api.port, configured);
    assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
    assert!(
        rendered(&output).contains("CLY-DESTINATION-STORE-SHARED"),
        "{}",
        rendered(&output)
    );
    assert_eq!(api.request_count(), requests, "nothing was read");
    assert_eq!(table_files(&table), ["notes.txt", "part-00000001.parquet"]);
}

#[cfg(unix)]
#[test]
fn the_folders_of_the_configuration_root_are_for_their_owner_alone() {
    use std::os::unix::fs::PermissionsExt as _;

    let workspace = Workspace::new("home");
    let home = workspace.0.join("home");
    std::fs::create_dir(&home).unwrap();
    let configured = |command: &mut Command| {
        at_home(command, &home);
        command.env("CLYOTE_CONFIG_DIR", home.join(".clyote"));
    };

    let (code, report) = validate_in(&workspace, &destination_document(""), configured);
    assert_eq!(code, Some(0), "{report}");
    assert_eq!(
        std::fs::read_dir(&home).unwrap().count(),
        0,
        "validate creates nothing"
    );

    let api = Api::start(vec![row(1, "a", "2026-01-02T00:00:00Z")]);
    let output = run_without_path(&workspace, api.port, configured);
    succeeded(&output);
    for folder in [
        ".clyote",
        ".clyote/_clyote/control/local-test",
        ".clyote/data",
        ".clyote/data/raw/source/items",
    ] {
        let mode = std::fs::metadata(home.join(folder))
            .unwrap_or_else(|error| panic!("{folder}: {error}: {}", rendered(&output)))
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700, "{folder}");
    }
}

#[cfg(unix)]
#[test]
fn a_link_that_leaves_the_configuration_root_is_not_written_through() {
    let workspace = Workspace::new("link");
    let root = workspace.0.join("root");
    let outside = workspace.0.join("outside");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir(&outside).unwrap();
    std::os::unix::fs::symlink(&outside, root.join("data")).unwrap();

    let api = Api::start(vec![row(1, "a", "2026-01-02T00:00:00Z")]);
    let output = run_without_path(&workspace, api.port, |command| {
        command.env("CLYOTE_CONFIG_DIR", &root);
    });
    assert_ne!(output.status.code(), Some(0), "{}", rendered(&output));
    assert!(
        rendered(&output).contains("a symbolic link takes"),
        "{}",
        rendered(&output)
    );
    assert_eq!(std::fs::read_dir(&outside).unwrap().count(), 0);
}

#[test]
fn validate_resolves_a_relative_path_against_the_destination_yaml() {
    let workspace = Workspace::new("validate-relative");
    for path in ["data/raw", "./raw"] {
        let (code, report) = validate(
            &workspace,
            &destination_document(&format!("path: {path}\n")),
        );
        assert_eq!(code, Some(0), "{path}: {report}");
        assert!(!workspace.0.join("data").exists());
    }
    let (code, report) = validate(&workspace, &destination_document("path: ../raw\n"));
    assert_eq!(code, Some(2), "{report}");
}

#[test]
fn validate_refuses_a_path_written_two_ways_a_bucket_and_the_cloud_fields() {
    let workspace = Workspace::new("validate-invalid");
    let (code, report) = validate(&workspace, &destination_document("path: /data/../raw\n"));
    assert_eq!(code, Some(2), "{report}");
    assert_eq!(
        codes(&report),
        [(
            "CLY-DESTINATION-PATH-INVALID".to_owned(),
            "/destination/config/path".to_owned()
        )]
    );
    for extra in [
        "path: /data/raw\nbucket: example-bucket\n",
        "path: /data/raw\ntable: iceberg\n",
    ] {
        let (code, report) = validate(&workspace, &destination_document(extra));
        assert_eq!(code, Some(2), "{extra}: {report}");
        let found = codes(&report);
        assert!(
            found
                .first()
                .is_some_and(|(code, _)| code == "CLY-VALUE-UNKNOWN"),
            "{extra}: {report}"
        );
    }
    // Events belongs to the Pipeline's output, so a Destination that holds it is misplaced.
    let (code, report) = validate(
        &workspace,
        &destination_document("path: /data/raw\nevents: {topic: x}\n"),
    );
    assert_eq!(code, Some(2), "{report}");
    assert_eq!(
        codes(&report),
        [(
            "CLY-DOCUMENT-FIELD-MISPLACED".to_owned(),
            "/destination/config/events".to_owned()
        )]
    );
}

/// `clyote validate` on a `clyote-view` origin needs the `view` feature; it is covered by the
/// origin unit tests of `clyote-view` in every build, and by `clyote-transform run` below.
#[test]
fn the_destination_description_is_the_local_one() {
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["show", "destination", "local", "--json"])
        .output()
        .expect("run clyote");
    assert!(output.status.success(), "{}", rendered(&output));
    let described: Value = serde_json::from_slice(&output.stdout).unwrap();
    let values = described["values"].as_array().unwrap();
    let named = |name: &str| values.iter().find(|value| value["name"] == name);
    assert!(named("bucket").is_none());
    // A run has a default for `path`, so a Pipeline need not name one.
    assert_eq!(
        named("path").expect("local takes a path")["required"],
        false
    );
}

#[test]
fn destination_check_creates_the_directory_and_refuses_one_it_cannot_use() {
    let workspace = Workspace::new("check");
    let store = workspace.0.join("a/b/store");
    let run = |path: &Path| {
        let source = workspace.write("source.yaml", SOURCE_FOR_VALIDATION);
        let pipeline = workspace.write("pipeline.yaml", PIPELINE_FOR_VALIDATION);
        let destination = workspace.write(
            "destination.yaml",
            &destination_document(&format!("path: {}\n", path.display())),
        );
        // The command takes the Pipeline alone; the destination it names is the one checked.
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(document_args::expand(&[
                "check".to_owned(),
                "--only=destination".to_owned(),
                "--source".to_owned(),
                source.to_string_lossy().into_owned(),
                "--pipeline".to_owned(),
                pipeline.to_string_lossy().into_owned(),
                "--destination".to_owned(),
                destination.to_string_lossy().into_owned(),
            ]))
            .output()
            .expect("run clyote")
    };
    let output = run(&store);
    assert!(output.status.success(), "{}", rendered(&output));
    assert!(store.join("_clyote/objects").is_dir());
    // A path below a file cannot be a directory.
    let file = workspace.write("file", "x");
    let output = run(&file.join("store"));
    assert!(!output.status.success(), "{}", rendered(&output));
    assert!(rendered(&output).contains("CLY-DESTINATION-CHECK-FAILED"));
}

// ---------------------------------------------------------------------------------------------
// The scripted fake API
// ---------------------------------------------------------------------------------------------

/// A plain HTTP server over rows it can be told to change. `GET /items?since=T` answers the rows
/// whose `updated_at` is at or after T, and records each request target.
struct Api {
    port: u16,
    rows: Arc<Mutex<Vec<Value>>>,
    requests: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Api {
    fn start(rows: Vec<Value>) -> Self {
        Self::listen("127.0.0.1:0", rows)
    }

    fn listen(address: &str, rows: Vec<Value>) -> Self {
        let listener = TcpListener::bind(address).unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let rows = Arc::new(Mutex::new(rows));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (rows, requests, stop) = (rows.clone(), requests.clone(), stop.clone());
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
                    let head = String::from_utf8_lossy(&head).into_owned();
                    let target = head
                        .lines()
                        .next()
                        .and_then(|line| line.split(' ').nth(1))
                        .unwrap_or("")
                        .to_owned();
                    requests.lock().unwrap().push(target.clone());
                    let since = target
                        .split_once("since=")
                        .map(|(_, rest)| rest.split('&').next().unwrap_or(""))
                        .map(|value| value.replace("%3A", ":").replace("%3a", ":"))
                        .unwrap_or_default();
                    let body: Vec<Value> = rows
                        .lock()
                        .unwrap()
                        .iter()
                        .filter(|row| row["updated_at"].as_str().unwrap_or("") >= since.as_str())
                        .cloned()
                        .collect();
                    let body = serde_json::to_vec(&body).unwrap();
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
            rows,
            requests,
            stop,
            handle: Some(handle),
        }
    }

    fn request_count(&self) -> usize {
        self.requests.lock().unwrap().len()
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

fn row(id: i64, name: &str, updated_at: &str) -> Value {
    json!({"id": id, "name": name, "updated_at": updated_at})
}

const ITEM_SCHEMA: &str = "{type: object, properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}}}";

fn api_source(port: u16) -> String {
    format!(
        "api_version: clyote/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: http://127.0.0.1:{port}/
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
    schema: {ITEM_SCHEMA}
"
    )
}

// ---------------------------------------------------------------------------------------------
// The binaries
// ---------------------------------------------------------------------------------------------

fn clyote_run(workspace: &Workspace, key: &str) -> Output {
    let args = document_args::expand_in(
        &[
            "run".to_owned(),
            "--json".to_owned(),
            "--idempotency-key".to_owned(),
            key.to_owned(),
            "--source".to_owned(),
            "raw-source.yaml".to_owned(),
            "--pipeline".to_owned(),
            "raw-pipeline.yaml".to_owned(),
            "--destination".to_owned(),
            "raw-destination.yaml".to_owned(),
        ],
        &workspace.0,
    );
    Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(args)
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .env_remove("CLYOTE_TEST_EGRESS_STRICT")
        .current_dir(&workspace.0)
        .output()
        .expect("run clyote")
}

/// The `clyote-transform` binary of the same build profile, built with its default features into a
/// directory of its own (`support/companion_binary.rs` says why). `clyote-transform-cli` cannot
/// be a dependency of this package, so the test builds the binary the way a user would.
fn transform_binary() -> PathBuf {
    companion_binary::companion_binary("clyote-transform-cli", "clyote-transform")
}

fn transform_run(workspace: &Workspace, binary: &Path, key: &str) -> Output {
    Command::new(binary)
        .args(["run", "--json", "--idempotency-key", key])
        .args(["--pipeline", "derived-pipeline.yaml"])
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .current_dir(&workspace.0)
        .output()
        .expect("run clyote transform")
}

/// The JSON result printed on stdout, after asserting the run succeeded.
/// A store that 0.1.2 wrote: `tests/golden/store-012`, captured from the published release at this
/// folder and this address, which its records name.
#[cfg(unix)]
#[test]
fn a_pipeline_of_0_1_2_goes_on_from_its_cursor_in_the_store_it_has() {
    fn copy(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                copy(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }
    let project = Path::new("/tmp/clyote-golden-012/project");
    let _ = std::fs::remove_dir_all(project);
    copy(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/golden/store-012"),
        project,
    );
    let api = Api::listen(
        "127.0.0.1:18412",
        vec![
            row(1, "a", "2026-01-02T00:00:00Z"),
            row(2, "b", "2026-01-03T00:00:00Z"),
            row(3, "c", "2026-01-04T00:00:00Z"),
        ],
    );
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["run", "--json", "--pipeline"])
        .arg(project.join("pipelines/golden.yaml"))
        .output()
        .unwrap();
    succeeded(&output);
    // It asked for what follows the cursor 0.1.2 saved: it did not start over.
    let requests = api.requests.lock().unwrap().clone();
    assert!(requests[0].contains("since=2026-01-03"), "{requests:?}");
    // The store is where it was, and the whole table is now plain files inside it.
    let table = project.join("pipelines/store/data/raw/items-api/items");
    let files = table_files(&table);
    assert!(!files.is_empty(), "{files:?}");
    let _ = std::fs::remove_dir_all("/tmp/clyote-golden-012");
}

fn succeeded(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(0), "{}", rendered(output));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let result: Value = stdout
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str(line).ok())
        .unwrap_or_else(|| panic!("no JSON result: {}", rendered(output)));
    assert_eq!(result["status"], "succeeded", "{result}");
    result
}

fn record_count(result: &Value) -> u64 {
    result["outputs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|output| output["records"].as_u64().unwrap())
        .sum()
}

/// Every row of a stream's committed view in a local store, decoded as `clyote-view` decodes it.
fn view_rows(
    root: &Path,
    pipeline_id: &str,
    stream: &str,
    format: DestinationFormat,
) -> Vec<Value> {
    view_rows_of(root, pipeline_id, None, stream, format)
}

/// [`view_rows`] of a stream that has a namespace, as a table of a database has its schema.
fn view_rows_of(
    root: &Path,
    pipeline_id: &str,
    namespace: Option<&str>,
    stream: &str,
    format: DestinationFormat,
) -> Vec<Value> {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let key = serde_json::to_string(&(namespace, stream)).unwrap();
    let mut rows = Vec::new();
    let _: Option<_> = read_view_increment(
        &mut store,
        pipeline_id,
        &key,
        TIMEOUT,
        None::<&ViewCursor>,
        |store, identity, batch: &[ObjectRef]| {
            let schema = clyote_core::commit::read_schema_document(
                store,
                pipeline_id,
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
                        format,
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
            Ok::<(), String>(())
        },
        |e| format!("{e:?}"),
    )
    .unwrap();
    rows
}

fn pointer(root: &Path, pipeline_id: &str) -> Value {
    let mut store = LocalObjectStore::open_existing(root.to_owned()).unwrap();
    let object = store
        .read(&clyote_core::commit::pointer_path(pipeline_id), TIMEOUT)
        .unwrap()
        .expect("the pointer exists");
    serde_json::from_slice(&object.bytes).unwrap()
}

#[test]
fn raw_then_derived_on_a_laptop_with_no_cloud_account() {
    let workspace = Workspace::new("flow");
    let api = Api::start(vec![
        row(1, "alpha", "2026-01-01T00:00:00Z"),
        row(2, "beta", "2026-01-02T00:00:00Z"),
    ]);
    workspace.write("raw-source.yaml", &api_source(api.port));
    workspace.write(
        "raw-pipeline.yaml",
        &format!(
            "id: raw-items\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: items\n    sync_mode: incremental\n",
            api.port
        ),
    );
    workspace.write(
        "raw-destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: parquet\nwrite_mode: append\nschema: {ITEM_SCHEMA}\n",
            workspace.raw().display()
        ),
    );

    // 1. The first run writes raw to the directory.
    let first = succeeded(&clyote_run(&workspace, "raw-1"));
    assert_eq!(first["reused"], false);
    assert_eq!(record_count(&first), 2, "{first}");
    let manifest = first["run_record"].as_str().unwrap();
    assert!(
        manifest.starts_with(&format!("file://{}/", workspace.raw().display())),
        "{manifest}"
    );
    for output in first["outputs"].as_array().unwrap() {
        assert!(
            output["uri"].as_str().unwrap().starts_with("file://"),
            "{output}"
        );
    }
    assert!(workspace.raw().join("_clyote/objects").is_dir());
    let requests = api.request_count();
    assert_eq!(requests, 1);

    // 2. The same idempotency key returns the stored outcome: no request, no new run.
    let again = succeeded(&clyote_run(&workspace, "raw-1"));
    assert_eq!(again["reused"], true, "{again}");
    assert_eq!(again["run_id"], first["run_id"]);
    assert_eq!(api.request_count(), requests, "a reused run reads nothing");

    // 3. The API changes: row 1 is updated, row 3 is new. The next run reads from the cursor.
    {
        let mut rows = api.rows.lock().unwrap();
        rows[0] = row(1, "alpha-renamed", "2026-01-03T00:00:00Z");
        rows.push(row(3, "gamma", "2026-01-04T00:00:00Z"));
    }
    let second = succeeded(&clyote_run(&workspace, "raw-2"));
    assert_eq!(second["reused"], false);
    assert_ne!(second["run_id"], first["run_id"]);
    let last_request = api.requests.lock().unwrap().last().unwrap().clone();
    assert!(
        last_request.contains("since=2026-01-02"),
        "the second run starts at the first run's cursor: {last_request}"
    );
    // The row at the cursor value (row 2) comes back and is not written again.
    assert_eq!(record_count(&second), 2, "{second}");
    let raw = view_rows(
        &workspace.raw(),
        "raw-items",
        "items",
        DestinationFormat::Parquet,
    );
    assert_eq!(raw.len(), 4, "append keeps every row of both runs: {raw:?}");

    // 4. `clyote-transform` reads that raw through clyote-view and writes a deduplicated output.
    workspace.write(
        "../manifests/derived-origin/manifest.yaml",
        &format!(
            "api_version: clyote/v1\nkind: clyote-view\norigin:\n  pipeline_id: raw-items\n  path: {}\n  format: parquet\nstreams:\n  - name: items\n",
            workspace.raw().display()
        ),
    );
    workspace.write(
        "derived-pipeline.yaml",
        &format!("api_version: clyote/v1\nkind: pipeline\nid: derived-items\nsource:\n  manifest: derived-origin\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: items\n    sync_mode: incremental\ntransform:\n  derived-items:\n    inputs: [{{stream: items}}]\n    outputs:\n      items_clean:\n        sql: items_clean.sql\n        primary_key: [id]\n        schema:\n          type: object\n          properties:\n            id: {{type: integer}}\n            name: {{type: string}}\n            updated_at: {{type: string}}\n", workspace.derived().display()),
    );
    workspace.write("items_clean.sql", "SELECT id, name, updated_at FROM items");
    let transform = transform_binary();
    let derived = succeeded(&transform_run(&workspace, &transform, "derived-1"));
    assert_eq!(derived["reused"], false);
    let manifest = derived["run_record"].as_str().unwrap();
    assert!(
        manifest.starts_with(&format!("file://{}/", workspace.derived().display())),
        "{manifest}"
    );
    let output_pipeline = "derived-items--items_clean";
    let mut rows = view_rows(
        &workspace.derived(),
        output_pipeline,
        "items_clean",
        DestinationFormat::Parquet,
    );
    rows.sort_by_key(|row| row["id"].as_i64());
    let names: Vec<(i64, &str)> = rows
        .iter()
        .map(|row| (row["id"].as_i64().unwrap(), row["name"].as_str().unwrap()))
        .collect();
    assert_eq!(
        names,
        [(1, "alpha-renamed"), (2, "beta"), (3, "gamma")],
        "one row per key, the newest version of each: {rows:?}"
    );

    // 5. Nothing new in raw: an idle rerun leaves the output's pointer as it was, but for its epoch.
    let before = pointer(&workspace.derived(), output_pipeline);
    let input_before = pointer(&workspace.derived(), "derived-items");
    let idle = succeeded(&transform_run(&workspace, &transform, "derived-2"));
    assert_eq!(idle["idle"], true, "{idle}");
    assert_eq!(record_count(&idle), 0);
    let after = pointer(&workspace.derived(), output_pipeline);
    assert_eq!(
        without_epoch(&before),
        without_epoch(&after),
        "the output view is unchanged"
    );
    assert_eq!(
        input_before["streams"],
        pointer(&workspace.derived(), "derived-items")["streams"],
        "the input cursor is unchanged"
    );
    let rows_after = view_rows(
        &workspace.derived(),
        output_pipeline,
        "items_clean",
        DestinationFormat::Parquet,
    );
    assert_eq!(rows_after.len(), 3);
}

/// The binary writes a csv raw destination twice. The second run reads from the first run's cursor
/// and appends its rows, and the committed view reads back as csv.
#[test]
fn a_csv_destination_runs_twice_through_the_binary() {
    let workspace = Workspace::new("csv-flow");
    let api = Api::start(vec![
        row(1, "alpha", "2026-01-01T00:00:00Z"),
        row(2, "beta", "2026-01-02T00:00:00Z"),
    ]);
    workspace.write("raw-source.yaml", &api_source(api.port));
    workspace.write(
        "raw-pipeline.yaml",
        &format!(
            "id: raw-items\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: items\n    sync_mode: incremental\n",
            api.port
        ),
    );
    workspace.write(
        "raw-destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: csv\nwrite_mode: append\nschema: {ITEM_SCHEMA}\n",
            workspace.raw().display()
        ),
    );

    // 1. The first run writes both rows as csv.
    let first = succeeded(&clyote_run(&workspace, "csv-1"));
    assert_eq!(record_count(&first), 2, "{first}");

    // 2. The API changes: row 1 is renamed and row 3 is new. The next run reads from the cursor.
    {
        let mut rows = api.rows.lock().unwrap();
        rows[0] = row(1, "alpha-renamed", "2026-01-03T00:00:00Z");
        rows.push(row(3, "gamma", "2026-01-04T00:00:00Z"));
    }
    let second = succeeded(&clyote_run(&workspace, "csv-2"));
    assert_eq!(second["reused"], false);
    assert_eq!(record_count(&second), 2, "{second}");

    // 3. Append keeps the rows of both runs, and the committed view reads them back as csv.
    let mut names: Vec<String> = view_rows(
        &workspace.raw(),
        "raw-items",
        "items",
        DestinationFormat::Csv,
    )
    .iter()
    .map(|row| row["name"].as_str().unwrap().to_owned())
    .collect();
    names.sort();
    assert_eq!(names, ["alpha", "alpha-renamed", "beta", "gamma"]);

    let (_, pipeline) = document_args::last_documents().expect("the Pipeline used for the run");
    let status = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args([
            "show",
            "run",
            second["run_id"].as_str().unwrap(),
            "--pipeline",
        ])
        .arg(&pipeline)
        .arg("--json")
        .output()
        .unwrap();
    assert!(status.status.success(), "{}", rendered(&status));
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(status["state"], "succeeded");
    assert_eq!(status["run_id"], second["run_id"]);

    let reset_state = |tail: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["reset", "state", "--pipeline"])
            .arg(&pipeline)
            .args(tail)
            .output()
            .unwrap()
    };
    // A stream the Pipeline does not have is refused before any write, by the plan too.
    let before = pointer(&workspace.raw(), "raw-items");
    for tail in [
        ["--stream", "itms", "--yes"],
        ["--stream", "itms", "--plan"],
    ] {
        let refused = reset_state(&tail);
        assert_eq!(refused.status.code(), Some(2), "{}", rendered(&refused));
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(
            stderr.contains("CLY-STATE-RESET-STREAM-UNKNOWN")
                && stderr.contains("Known streams: items."),
            "{stderr}"
        );
    }
    let planned = reset_state(&["--stream", "items", "--plan"]);
    assert!(planned.status.success(), "{}", rendered(&planned));
    assert_eq!(before, pointer(&workspace.raw(), "raw-items"));
    // With `--json` the plan is one object on stdout, and a refusal one on stderr.
    let planned = reset_state(&["--stream", "items", "--plan", "--json"]);
    let planned: Value = serde_json::from_slice(&planned.stdout).unwrap();
    assert_eq!(planned["stream"], "items", "{planned}");
    assert_eq!(planned["reset"], false, "{planned}");
    let refused = reset_state(&["--stream", "itms", "--yes", "--json"]);
    assert_eq!(refused.status.code(), Some(2), "{}", rendered(&refused));
    assert!(refused.stdout.is_empty(), "{}", rendered(&refused));
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|line| line["code"] == "CLY-STATE-RESET-STREAM-UNKNOWN"),
        "{stderr}"
    );
    assert_eq!(before, pointer(&workspace.raw(), "raw-items"));

    let reset = reset_state(&["--stream", "items", "--yes"]);
    assert!(reset.status.success(), "{}", rendered(&reset));
    assert!(String::from_utf8_lossy(&reset.stdout).contains("Cleared cursor checkpoint: yes."));
}

/// The binary writes an orc raw destination twice. The second run reads from the first run's cursor
/// and appends its rows, and the committed view reads back as orc.
#[test]
fn an_orc_destination_runs_twice_through_the_binary() {
    let workspace = Workspace::new("orc-flow");
    let api = Api::start(vec![
        row(1, "alpha", "2026-01-01T00:00:00Z"),
        row(2, "beta", "2026-01-02T00:00:00Z"),
    ]);
    workspace.write("raw-source.yaml", &api_source(api.port));
    workspace.write(
        "raw-pipeline.yaml",
        &format!(
            "id: raw-items\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: items\n    sync_mode: incremental\n",
            api.port
        ),
    );
    workspace.write(
        "raw-destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: orc\nwrite_mode: append\nschema: {ITEM_SCHEMA}\n",
            workspace.raw().display()
        ),
    );

    // 1. The first run writes both rows as orc.
    let first = succeeded(&clyote_run(&workspace, "orc-1"));
    assert_eq!(record_count(&first), 2, "{first}");

    // 2. The API changes: row 1 is renamed and row 3 is new. The next run reads from the cursor.
    {
        let mut rows = api.rows.lock().unwrap();
        rows[0] = row(1, "alpha-renamed", "2026-01-03T00:00:00Z");
        rows.push(row(3, "gamma", "2026-01-04T00:00:00Z"));
    }
    let second = succeeded(&clyote_run(&workspace, "orc-2"));
    assert_eq!(second["reused"], false);
    assert_eq!(record_count(&second), 2, "{second}");

    // 3. Append keeps the rows of both runs, and the committed view reads them back as orc.
    let mut names: Vec<String> = view_rows(
        &workspace.raw(),
        "raw-items",
        "items",
        DestinationFormat::Orc,
    )
    .iter()
    .map(|row| row["name"].as_str().unwrap().to_owned())
    .collect();
    names.sort();
    assert_eq!(names, ["alpha", "alpha-renamed", "beta", "gamma"]);
}

/// The binary writes a JSON Lines raw destination twice. The second run reads from the first run's cursor
/// and appends its rows, and the committed view reads back as JSON Lines.
#[test]
fn a_jsonl_destination_runs_twice_through_the_binary() {
    let workspace = Workspace::new("jsonl-flow");
    let api = Api::start(vec![
        row(1, "alpha", "2026-01-01T00:00:00Z"),
        row(2, "beta", "2026-01-02T00:00:00Z"),
    ]);
    workspace.write("raw-source.yaml", &api_source(api.port));
    workspace.write(
        "raw-pipeline.yaml",
        &format!(
            "id: raw-items\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: items\n    sync_mode: incremental\n",
            api.port
        ),
    );
    workspace.write(
        "raw-destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: jsonl\nwrite_mode: append\nschema: {ITEM_SCHEMA}\n",
            workspace.raw().display()
        ),
    );

    // 1. The first run writes both rows as JSON Lines.
    let first = succeeded(&clyote_run(&workspace, "jsonl-1"));
    assert_eq!(record_count(&first), 2, "{first}");

    // 2. The API changes: row 1 is renamed and row 3 is new. The next run reads from the cursor.
    {
        let mut rows = api.rows.lock().unwrap();
        rows[0] = row(1, "alpha-renamed", "2026-01-03T00:00:00Z");
        rows.push(row(3, "gamma", "2026-01-04T00:00:00Z"));
    }
    let second = succeeded(&clyote_run(&workspace, "jsonl-2"));
    assert_eq!(second["reused"], false);
    assert_eq!(record_count(&second), 2, "{second}");

    // 3. Append keeps the rows of both runs, and the committed view reads them back as JSON Lines.
    let mut names: Vec<String> = view_rows(
        &workspace.raw(),
        "raw-items",
        "items",
        DestinationFormat::Jsonl,
    )
    .iter()
    .map(|row| row["name"].as_str().unwrap().to_owned())
    .collect();
    names.sort();
    assert_eq!(names, ["alpha", "alpha-renamed", "beta", "gamma"]);
}

/// The events of a run name each stream by its place in the manifest, also when the streams before
/// it are not selected.
#[test]
fn the_events_of_a_run_name_a_stream_that_comes_after_one_left_out() {
    let workspace = Workspace::new("later-stream");
    let api = Api::start(vec![row(1, "alpha", "2026-01-01T00:00:00Z")]);
    workspace.write(
        "raw-source.yaml",
        &api_source(api.port).replace(
            "streams:\n",
            &format!(
                "streams:\n  - name: archive\n    path: archive\n    records_path: []\n    schema: {ITEM_SCHEMA}\n"
            ),
        ),
    );
    workspace.write(
        "raw-pipeline.yaml",
        &format!(
            "id: raw-items\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: items\n    sync_mode: incremental\n",
            api.port
        ),
    );
    workspace.write(
        "raw-destination.yaml",
        &format!(
            "type: local\npath: {}\nformat: jsonl\nwrite_mode: append\nschema: {ITEM_SCHEMA}\n",
            workspace.raw().display()
        ),
    );

    let output = clyote_run(&workspace, "later-1");
    succeeded(&output);
    let events: Vec<Value> = String::from_utf8_lossy(&output.stderr)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|event| event.get("stream_index").is_some())
        .collect();
    for name in ["clyote_run_lifecycle", "clyote_run_progress"] {
        assert!(
            events
                .iter()
                .any(|event| event["event"] == name || event["message"] == name),
            "no {name}: {}",
            rendered(&output)
        );
    }
    for event in &events {
        assert_eq!(event["stream_index"], 1, "{event}");
        assert_eq!(event["stream"], "items", "{event}");
    }
}

const DATED_SCHEMA: &str = "{type: object, properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string, format: date-time}, seen_at: {type: string, format: date-time}}}";

/// A `date-time` column whose text is not a date is written as null and counted, and the run
/// succeeds. The same text in the cursor fails the run, which names the stream and the field and
/// leaves the cursor where it was.
#[test]
fn a_bad_date_is_null_and_counted_and_a_bad_cursor_date_is_refused_by_name() {
    let dated = |id: i64, updated_at: &str, seen_at: &str| json!({"id": id, "name": "n", "updated_at": updated_at, "seen_at": seen_at});
    for write_mode in ["append", "append_deduped"] {
        let workspace = Workspace::new(&format!("bad-date-{write_mode}"));
        let api = Api::start(vec![
            dated(1, "2026-01-01T00:00:00Z", "2026-01-01"),
            dated(2, "2026-01-02T00:00:00Z", "2026-01-02T00:00:00.000+0000"),
        ]);
        workspace.write(
            "raw-source.yaml",
            &api_source(api.port).replace(ITEM_SCHEMA, DATED_SCHEMA),
        );
        workspace.write(
            "raw-pipeline.yaml",
            &format!(
                "id: raw-items\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: items\n    sync_mode: incremental\n",
                api.port
            ),
        );
        workspace.write(
            "raw-destination.yaml",
            &format!(
                "type: local\npath: {}\nformat: jsonl\nwrite_mode: {write_mode}\nschema: {DATED_SCHEMA}\n",
                workspace.raw().display()
            ),
        );

        let first = succeeded(&clyote_run(&workspace, "dated-1"));
        assert_eq!(
            first["schema_validation"][r#"[null,"items"]"#]["nulled_by_field"],
            json!({"seen_at": 1}),
            "{write_mode}: {first}"
        );
        let rows = view_rows(
            &workspace.raw(),
            "raw-items",
            "items",
            DestinationFormat::Jsonl,
        );
        let seen_at = |id: i64| rows.iter().find(|row| row["id"] == id).unwrap()["seen_at"].clone();
        assert!(seen_at(1).is_null(), "{write_mode}: {rows:?}");
        assert!(
            seen_at(2)
                .as_str()
                .is_some_and(|at| at.starts_with("2026-01-02T00:00:00")),
            "{write_mode}: {rows:?}"
        );

        api.rows
            .lock()
            .unwrap()
            .push(dated(3, "yesterday", "2026-01-03T00:00:00Z"));
        let args = document_args::expand_in(
            &[
                "run",
                "--idempotency-key",
                "dated-2",
                "--source",
                "raw-source.yaml",
                "--pipeline",
                "raw-pipeline.yaml",
                "--destination",
                "raw-destination.yaml",
            ]
            .map(str::to_owned),
            &workspace.0,
        );
        let refused = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(args)
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_TEST_EGRESS_STRICT")
            .current_dir(&workspace.0)
            .output()
            .expect("run clyote");
        assert_eq!(refused.status.code(), Some(3), "{}", rendered(&refused));
        assert!(
            rendered(&refused).contains(
                r#"code=CLY-MAPPING-INCOMPATIBLE stream=[null,"items"] field=/updated_at"#
            ),
            "{write_mode}: {}",
            rendered(&refused)
        );

        // The refused run moved nothing: the next one still reads from the last good cursor.
        api.rows.lock().unwrap().pop();
        succeeded(&clyote_run(&workspace, "dated-3"));
        let last = api.requests.lock().unwrap().last().unwrap().clone();
        assert!(last.contains("since=2026-01-02"), "{write_mode}: {last}");
    }
}

#[test]
fn a_run_names_the_unknown_key_of_its_manifest() {
    let workspace = Workspace::new("unknown-key");
    workspace.write(
        "raw-source.yaml",
        &SOURCE_FOR_VALIDATION.replace("    path: items\n", "    path: items\n    colour: red\n"),
    );
    workspace.write("raw-pipeline.yaml", PIPELINE_FOR_VALIDATION);
    workspace.write(
        "raw-destination.yaml",
        &destination_document(&format!("path: {}\n", workspace.raw().display())),
    );
    let refused = clyote_run(&workspace, "unknown-key");
    let text = rendered(&refused);
    assert!(!refused.status.success(), "{text}");
    assert!(
        text.contains("CLY-MANIFEST-INVALID") && text.contains("/streams/0/colour"),
        "{text}"
    );
}

fn without_epoch(pointer: &Value) -> Value {
    let mut copy = pointer.clone();
    if let Some(object) = copy.as_object_mut() {
        object.remove("fencing_epoch");
    }
    copy
}

// ---------------------------------------------------------------------------------------------
// A table over the limits of a run: merged file by file, stopped part way, and cleaned
// ---------------------------------------------------------------------------------------------

#[cfg(unix)]
mod over_the_limits {
    use super::*;
    use clyote_core::commit::{fence_abandoned_run, pointer_path, resolve_stream_view};
    use clyote_local::{LocalStagingGarbage, LocalStagingGcOptions};
    use std::io::{BufRead, BufReader};
    use std::process::Stdio;

    const PIPELINE: &str = "local-test";
    const SCHEMA: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string, format: date-time}}}";

    fn day(day: u32) -> String {
        format!("2026-02-{day:02}T00:00:00Z")
    }

    /// An `append_deduped` table seeded with four rows by a Pipeline that takes four rows a run,
    /// so that every later run merges it file by file.
    struct Large {
        workspace: Workspace,
        api: Api,
        args: Vec<String>,
    }

    impl Large {
        fn new(name: &str) -> Self {
            let workspace = Workspace::new(name);
            let api = Api::start(
                (1..=4)
                    .map(|id| row(i64::from(id), "seed", &day(id)))
                    .collect(),
            );
            let source = workspace.write("source.yaml", &api_source(api.port));
            let pipeline = workspace.write(
                "pipeline.yaml",
                &format!(
                    "id: {PIPELINE}\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{}\"]\nlimits: {{max_records: 4}}\nstreams:\n  - name: items\n    sync_mode: incremental\n",
                    api.port
                ),
            );
            let destination = workspace.write(
                "destination.yaml",
                &format!(
                    "type: local\nformat: parquet\nwrite_mode: append_deduped\nschema: {SCHEMA}\n"
                ),
            );
            let args = document_args::expand(&[
                "run".to_owned(),
                "--json".to_owned(),
                "--source".to_owned(),
                source.to_string_lossy().into_owned(),
                "--pipeline".to_owned(),
                pipeline.to_string_lossy().into_owned(),
                "--destination".to_owned(),
                destination.to_string_lossy().into_owned(),
            ]);
            let large = Self {
                workspace,
                api,
                args,
            };
            succeeded(&large.run(|_| {}));
            large
        }

        fn root(&self) -> PathBuf {
            self.workspace.0.join("root")
        }

        fn command(&self) -> Command {
            let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
            command
                .args(&self.args)
                .env("CLYOTE_CONFIG_DIR", self.root())
                .env_remove("CLYOTE_CONTROL_BUCKET")
                .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
                .env_remove("CLYOTE_TEST_EGRESS_STRICT");
            command
        }

        fn run(&self, adjust: impl FnOnce(&mut Command)) -> Output {
            let mut command = self.command();
            adjust(&mut command);
            command.output().expect("run clyote")
        }

        /// The next run reads these rows, as `(id, name, day of February)`.
        fn next_reads(&self, rows: &[(i64, &str, u32)]) {
            *self.api.rows.lock().unwrap() = rows
                .iter()
                .map(|(id, name, at)| row(*id, name, &day(*at)))
                .collect();
        }

        /// A run that succeeds, after it read these rows.
        fn commits(&self, rows: &[(i64, &str, u32)]) -> Value {
            self.next_reads(rows);
            succeeded(&self.run(|_| {}))
        }

        fn store(&self) -> LocalObjectStore {
            LocalObjectStore::open_existing_writable(
                self.root().join("_clyote/control").join(PIPELINE),
            )
            .expect("open the store")
            .expect("a store")
        }

        /// The files of the committed view.
        fn files(&self) -> Vec<ObjectRef> {
            let key = serde_json::to_string(&(None::<&str>, "items")).unwrap();
            resolve_stream_view(&mut self.store(), PIPELINE, &key, TIMEOUT)
                .unwrap()
                .expect("a view")
                .objects
        }

        /// The rows of the committed view, by key.
        fn rows(&self) -> Vec<(i64, String)> {
            let rows = view_rows(
                &self.root().join("_clyote/control").join(PIPELINE),
                PIPELINE,
                "items",
                DestinationFormat::Parquet,
            );
            by_key(&rows)
        }

        /// The rows of the files in the folder a person reads.
        fn folder_rows(&self) -> Vec<(i64, String)> {
            let folder = self.root().join("data").join("source").join("items");
            let rows: Vec<Value> = std::fs::read_dir(&folder)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.extension()
                        .is_some_and(|extension| extension == "parquet")
                })
                .flat_map(|path| {
                    let bytes = std::fs::read(path).unwrap();
                    clyote_formats::decode_parquet_records(&bytes, 64 << 20, 1_000_000).unwrap()
                })
                .collect();
            by_key(&rows)
        }

        /// What the lease of a run that stopped dead comes to after its time.
        fn expire_the_lease(&self) {
            let mut store = self.store();
            let generation = store
                .read(&pointer_path(PIPELINE), TIMEOUT)
                .unwrap()
                .expect("the pointer exists")
                .generation;
            fence_abandoned_run(&mut store, PIPELINE, generation, TIMEOUT).unwrap();
        }

        /// `clyote ops clean` of the staged parts, a day from now.
        fn clean(&self) -> LocalStagingGarbage {
            self.store()
                .collect_staging_garbage(
                    PIPELINE,
                    chrono::Utc::now() + chrono::Duration::days(1),
                    &LocalStagingGcOptions {
                        min_age: Duration::from_secs(3600),
                        delete: true,
                        timeout: TIMEOUT,
                        max_listed_objects: 10_000,
                        cancellation: None,
                    },
                )
                .expect("collect the staged parts")
        }
    }

    fn by_key(rows: &[Value]) -> Vec<(i64, String)> {
        let mut rows: Vec<(i64, String)> = rows
            .iter()
            .map(|row| {
                (
                    row["id"].as_i64().unwrap(),
                    row["name"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        rows.sort();
        rows
    }

    fn names(rows: &[(i64, &str)]) -> Vec<(i64, String)> {
        rows.iter()
            .map(|(id, name)| (*id, (*name).to_owned()))
            .collect()
    }

    const SEEDED: [(i64, &str); 5] = [
        (1, "seed"),
        (2, "seed"),
        (3, "seed"),
        (4, "seed"),
        (5, "new"),
    ];

    #[test]
    fn a_crash_after_the_first_file_leaves_the_old_table() {
        let large = Large::new("crash-upload");
        large.commits(&[(5, "new", 5)]);
        let files = large.files();
        large.next_reads(&[(2, "again", 6)]);

        let output = large.run(|command| {
            command.env("CLYOTE_TEST_ABORT_AT", "after_upload");
        });

        assert!(!output.status.success(), "{}", rendered(&output));
        assert_eq!(large.files(), files);
        assert_eq!(large.rows(), names(&SEEDED));

        large.expire_the_lease();
        let result = succeeded(&large.run(|_| {}));
        assert!(result["merged_by_file"].is_array(), "{result}");
        let mut expected = names(&SEEDED);
        expected[1].1 = "again".to_owned();
        assert_eq!(large.rows(), expected);
    }

    #[test]
    fn a_kill_between_files_leaves_the_old_table_and_clean_removes_the_parts() {
        let large = Large::new("kill-upload");
        large.commits(&[(5, "new", 5)]);
        let files = large.files();
        large.next_reads(&[(2, "again", 6)]);

        let mut child = large
            .command()
            .env("CLYOTE_TEST_HOLD_AT", "after_upload:1")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn clyote");
        let stderr = BufReader::new(child.stderr.take().expect("piped stderr"));
        // A run that ends without reaching the point closes the pipe, which ends the search.
        let held = stderr
            .lines()
            .map_while(Result::ok)
            .any(|line| line.contains("clyote_test_hold"));
        let _ = child.kill();
        child.wait().expect("wait for the killed run");
        assert!(held, "the run never reached the hook");
        assert_eq!(large.files(), files);
        assert_eq!(large.rows(), names(&SEEDED));

        large.expire_the_lease();
        succeeded(&large.run(|_| {}));
        let table = large.rows();
        let garbage = large.clean();
        assert_eq!(garbage.deleted.len(), 1, "{garbage:?}");
        assert_eq!(large.rows(), table);
    }

    #[test]
    fn a_crash_before_the_folder_is_finished_by_the_next_run() {
        let large = Large::new("crash-folder");
        large.commits(&[(5, "new", 5)]);
        large.next_reads(&[(2, "again", 6)]);

        let output = large.run(|command| {
            command.env("CLYOTE_TEST_ABORT_AT", "before_flat_parts");
        });

        assert!(!output.status.success(), "{}", rendered(&output));
        assert_eq!(
            large.folder_rows(),
            names(&SEEDED),
            "the folder is as it was"
        );
        let mut expected = names(&SEEDED);
        expected[1].1 = "again".to_owned();
        assert_eq!(large.rows(), expected, "the run had committed");

        large.commits(&[]);
        assert_eq!(large.folder_rows(), expected);
    }

    #[test]
    fn an_idle_run_says_nothing_of_the_table_it_read() {
        let large = Large::new("idle-read");
        large.commits(&[(5, "new", 5)]);

        // A row the table already holds: every file is read, and nothing is committed.
        let result = large.commits(&[(2, "seed", 2)]);

        assert_eq!(result["idle"], true, "{result}");
        assert!(result["merged_by_file"].is_null(), "{result}");
    }

    #[test]
    fn ops_clean_keeps_every_kept_file() {
        let large = Large::new("clean-kept");
        large.commits(&[(5, "new", 5)]);
        large.commits(&[(6, "new", 6)]);
        let result = large.commits(&[(5, "again", 7)]);
        assert!(result["merged_by_file"].is_array(), "{result}");
        let files = large.files();
        let table = large.rows();

        let garbage = large.clean();

        assert!(garbage.listed > 0, "{garbage:?}");
        assert!(garbage.deleted.is_empty(), "{garbage:?}");
        assert_eq!(large.files(), files);
        assert_eq!(large.rows(), table);
    }
}

/// A table of a DuckDB source is read by its `seq` column and written one row for each `id`, the
/// key its manifest declares. The rows are ranked by `seq`, so `validate` refuses a Pipeline whose
/// schema lacks that column; with it, two loads hold the newest row of each key.
#[cfg(feature = "duckdb")]
#[test]
fn a_duckdb_table_kept_one_row_for_each_key_needs_its_cursor_column_and_loads_twice() {
    for destination in ["duckdb", "local"] {
        let workspace = Workspace::new(&format!("one-row-{destination}"));
        let source = workspace.0.join("source.duckdb");
        let change = |sql: &str| {
            clyote_duckdb::open(&source)
                .unwrap()
                .execute_batch(sql)
                .unwrap();
        };
        change(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, seq BIGINT, name VARCHAR); INSERT INTO orders VALUES (1, 1, 'a'), (2, 2, 'b')",
        );
        let written = if destination == "duckdb" {
            workspace.0.join("loaded.duckdb")
        } else {
            workspace.raw()
        };
        // The workspace is the `pipelines` folder of a bundle, beside its `manifests`.
        workspace.write(
            "../manifests/shopdb/manifest.yaml",
            "api_version: clyote/v1
kind: duckdb
streams:
  - name: orders
    primary_key: [id]
    cursor_field: seq
",
        );
        let format = if destination == "local" {
            "\n    format: jsonl"
        } else {
            ""
        };
        let pipeline = |columns: &str| {
            workspace.write(
                "shop.yaml",
                &format!(
                    "api_version: clyote/v1
kind: pipeline
id: shop
source:
  manifest: shopdb
  config:
    path: {}
destination:
  manifest: {destination}
  config:
    path: {}{format}
streams:
  - name: orders
    sync_mode: incremental
output:
  schema:
    type: object
    properties:
{columns}  write_mode: append_deduped
",
                    source.display(),
                    written.display()
                ),
            )
        };
        let clyote = |command: &str, pipeline: &Path| {
            Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
                .args([command, "--pipeline"])
                .arg(pipeline)
                .env_remove("CLYOTE_CONFIG_DIR")
                .env_remove("CLYOTE_CONTROL_BUCKET")
                .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
                .current_dir(&workspace.0)
                .output()
                .expect("run clyote")
        };
        let done = |command: &str, pipeline: &Path| {
            let output = clyote(command, pipeline);
            assert_eq!(output.status.code(), Some(0), "{}", rendered(&output));
        };

        // Refused offline, where the run used to be the first to say it.
        let key = "      id: {type: [integer, \"null\"]}\n";
        let output = clyote("validate", &pipeline(key));
        assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
        assert!(
            rendered(&output).contains("CLY-DEDUP-CURSOR-UNTYPED"),
            "{}",
            rendered(&output)
        );

        let full = pipeline(&format!("{key}      seq: {{type: [integer, \"null\"]}}\n"));
        done("validate", &full);
        done("run", &full);
        change(
            "UPDATE orders SET seq = 3, name = 'a2' WHERE id = 1; INSERT INTO orders VALUES (3, 4, 'c')",
        );
        done("run", &full);

        let mut rows: Vec<(i64, i64)> = if destination == "duckdb" {
            let loaded = clyote_duckdb::open(&written).unwrap();
            let table: String = loaded
                .query_row(
                    "SELECT table_name FROM information_schema.tables WHERE table_name IN ('clyote_orders', 'clyote_main_orders')",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let mut statement = loaded
                .prepare(&format!("SELECT id, seq FROM \"{table}\""))
                .unwrap();
            statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .map(Result::unwrap)
                .collect()
        } else {
            view_rows_of(
                &written,
                "shop",
                Some("main"),
                "orders",
                DestinationFormat::Jsonl,
            )
            .iter()
            .map(|row| (row["id"].as_i64().unwrap(), row["seq"].as_i64().unwrap()))
            .collect()
        };
        rows.sort_unstable();
        assert_eq!(rows, [(1, 3), (2, 2), (3, 4)], "{destination}");
    }
}
