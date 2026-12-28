//! A Pipeline names a published source as `official:<id>@<x.y.z>`: what `create pipeline` writes,
//! a change of the version line, a file that is missing or was changed, a manifest of one's own
//! copied from a published one, and the cursor kept from one version to the next. The registry is a
//! loopback server named by `CLYOTE_SOURCES_URL`; nothing leaves the machine.
#![cfg(all(feature = "http", feature = "localfs"))]
#[path = "support/registry.rs"]
mod registry;

use registry::{Registry, digest};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const BASE: &str = "https://api.example.invalid/";

/// The manifest of `items` at `version`, which reads the API at `base`.
fn items(version: &str, base: &str) -> String {
    format!(
        "api_version: clyote/v1
kind: manifest
id: items
version: {version}
base_url: {base}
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
    schema: {{type: object, properties: {{id: {{type: integer}}, updated_at: {{type: string}}}}}}
"
    )
}

/// The registry of `items`, at 0.1.0 and 0.1.1, both reading the API at `base`.
fn mirror(base: &str) -> Registry {
    let mirror = Registry::empty();
    let entry = |version: &str| {
        json!({
            "version": version,
            "min_clyote": "0.1.0",
            "date": "2026-12-26",
            "files": [{
                "path": format!("items/{version}/manifest.yaml"),
                "sha256": digest(items(version, base).as_bytes()),
            }],
        })
    };
    let index = json!({"schema_version": 1, "sources": {
        "items": {"versions": [entry("0.1.0"), entry("0.1.1")]},
    }});
    mirror.put("/sources/index.json", 200, &index.to_string());
    for version in ["0.1.0", "0.1.1"] {
        mirror.put(
            &format!("/sources/items/{version}/manifest.yaml"),
            200,
            &items(version, base),
        );
    }
    mirror
}

/// A scratch project, removed on drop.
struct Project(PathBuf);

impl Project {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("clyote-official-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn put(&self, relative: &str, text: &str) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn read(&self, relative: &str) -> String {
        std::fs::read_to_string(self.0.join(relative))
            .unwrap_or_else(|error| panic!("{relative}: {error}"))
    }

    fn has(&self, relative: &str) -> bool {
        self.0.join(relative).exists()
    }

    /// Replaces `from` with `to` in the Pipeline `name`.
    fn change(&self, name: &str, from: &str, to: &str) {
        let path = format!("pipelines/{name}/pipeline.yaml");
        let text = self.read(&path);
        assert!(text.contains(from), "{text}");
        self.put(&path, &text.replace(from, to));
    }

    fn lock(&self) -> Value {
        serde_json::from_str(&self.read("product.lock")).unwrap()
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn command(url: &str, project: &Project, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    command
        .args(args)
        .current_dir(&project.0)
        .env("CLYOTE_SOURCES_URL", url)
        .env_remove("CLYOTE_SOURCES_DOWNLOAD")
        .env_remove("CLYOTE_CONFIG_DIR")
        .env_remove("CLYOTE_CONFIG_LOCATION")
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .env_remove("CLYOTE_TEST_EGRESS_STRICT");
    command
}

fn clyote(url: &str, project: &Project, args: &[&str]) -> Output {
    command(url, project, args)
        .output()
        .expect("clyote binary runs")
}

fn out(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn err(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn done(output: Output) -> Output {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}{}",
        out(&output),
        err(&output)
    );
    output
}

fn refused(output: &Output, code: &str) {
    assert_eq!(
        output.status.code(),
        Some(2),
        "{}{}",
        out(output),
        err(output)
    );
    assert!(err(output).contains(code), "{code} not in {}", err(output));
}

fn create(url: &str, project: &Project, name: &str, source: &str) -> Output {
    done(clyote(
        url,
        project,
        &[
            "create", "pipeline", "--dir", ".", name, "--source", source, "--yes",
        ],
    ))
}

fn validate(url: &str, project: &Project, name: &str) -> Output {
    let pipeline = format!("pipelines/{name}/pipeline.yaml");
    clyote(url, project, &["validate", "--pipeline", &pipeline])
}

const OLD: &str = "official:items@0.1.0";
const NEW: &str = "official:items@0.1.1";
const NEW_FOLDER: &str = "manifests/official/items/0.1.1";
const BROUGHT: &str = "Downloaded official:items@0.1.1 into manifests/official/items/0.1.1/.";

#[test]
fn create_pipeline_writes_the_reference_the_versioned_file_and_the_lock() {
    let mirror = mirror(BASE);
    let project = Project::new();
    let output = done(clyote(
        &mirror.url(),
        &project,
        &[
            "--json", "create", "pipeline", "--dir", ".", "p", "--source", "items",
        ],
    ));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        report["published_manifest"],
        json!({"id": "items", "version": "0.1.1", "path": format!("{NEW_FOLDER}/manifest.yaml")})
    );
    assert_eq!(
        report["source_manifest"],
        json!({"manifest": NEW, "version": "0.1.1", "origin": "official"})
    );
    let pipeline = project.read("pipelines/p/pipeline.yaml");
    assert!(
        pipeline.contains(&format!("manifest: {NEW}\n")),
        "{pipeline}"
    );
    assert_eq!(
        project.read(&format!("{NEW_FOLDER}/manifest.yaml")),
        items("0.1.1", BASE)
    );
    assert!(project.has(&format!("{NEW_FOLDER}/registry.json")));
    assert!(!project.has("manifests/items"));
    assert_eq!(
        project.lock()["manifests"][NEW],
        digest(items("0.1.1", BASE).as_bytes())
    );
}

/// Each Pipeline keeps the version it names, and a version the project holds is not downloaded.
#[test]
fn two_pipelines_of_one_project_use_two_versions() {
    let mirror = mirror(BASE);
    let project = Project::new();
    let first = create(&mirror.url(), &project, "first", "items@0.1.0");
    assert!(
        out(&first).contains(
            "Brought the published manifest items 0.1.0 into manifests/official/items/0.1.0/"
        ),
        "{}",
        out(&first)
    );
    create(&mirror.url(), &project, "second", NEW);
    for (name, source) in [("third", "official:items"), ("fourth", "items@0.1.0")] {
        let held = create(&mirror.url(), &project, name, source);
        assert!(!out(&held).contains("published manifest"), "{}", out(&held));
    }
    for (name, reference) in [
        ("first", OLD),
        ("second", NEW),
        ("third", NEW),
        ("fourth", OLD),
    ] {
        assert!(
            project
                .read(&format!("pipelines/{name}/pipeline.yaml"))
                .contains(&format!("manifest: {reference}\n")),
            "{name}"
        );
        done(validate(&mirror.url(), &project, name));
    }
    assert_eq!(project.lock()["manifests"].as_object().unwrap().len(), 2);
}

#[test]
fn changing_the_version_line_brings_that_version_and_says_so_once() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", OLD);
    project.change("p", OLD, NEW);
    let output = done(validate(&mirror.url(), &project, "p"));
    let said = err(&output)
        .lines()
        .filter(|line| line.contains(BROUGHT))
        .count();
    assert_eq!(said, 1, "{}", err(&output));
    assert_eq!(
        project.read(&format!("{NEW_FOLDER}/manifest.yaml")),
        items("0.1.1", BASE)
    );
    assert_eq!(
        project.lock()["manifests"][NEW],
        digest(items("0.1.1", BASE).as_bytes())
    );
    let again = done(validate(&registry::unreachable(), &project, "p"));
    assert!(!err(&again).contains("Downloaded"), "{}", err(&again));
}

/// The write would be refused, so the API is not read: its address here answers nothing.
#[test]
fn detect_and_infer_refuse_a_published_manifest_before_they_read() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", OLD);
    let manifest = "manifests/official/items/0.1.0/manifest.yaml";
    for command in [["detect", "pagination"], ["infer", "schema"]] {
        let output = clyote(
            &registry::unreachable(),
            &project,
            &[command[0], command[1], manifest, "--force"],
        );
        refused(&output, "CLY-SOURCE-OFFICIAL-EDITED");
        assert!(
            err(&output).contains("create manifest my-items"),
            "{}",
            err(&output)
        );
    }
}

#[test]
fn validate_manifest_by_name_checks_the_published_bytes() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", OLD);
    let manifest = "manifests/official/items/0.1.0/manifest.yaml";
    done(clyote(
        &registry::unreachable(),
        &project,
        &["validate", "manifest", OLD],
    ));
    let changed = format!("{}# mine\n", project.read(manifest));
    project.put(manifest, &changed);
    for name in [OLD, "items", manifest] {
        let output = clyote(
            &registry::unreachable(),
            &project,
            &["validate", "manifest", name],
        );
        refused(&output, "CLY-SOURCE-OFFICIAL-EDITED");
    }
    // One the project lacks says what brings it.
    let lacking = clyote(
        &registry::unreachable(),
        &project,
        &["validate", "manifest", NEW],
    );
    let said = err(&lacking);
    assert!(
        said.contains(&format!("create pipeline <name> --source {NEW}")),
        "{said}"
    );
}

#[test]
fn a_plain_id_is_the_newest_of_the_versions_the_project_holds() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "new", NEW);
    create(&mirror.url(), &project, "old", OLD);
    let shown = done(clyote(
        &registry::unreachable(),
        &project,
        &["--json", "show", "manifest", "items"],
    ));
    let shown: Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(shown["version"], "0.1.1", "{shown}");
}

#[test]
fn the_download_event_names_the_source_and_the_version() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", OLD);
    std::fs::remove_dir_all(project.0.join("manifests/official/items/0.1.0")).unwrap();
    let output = done(clyote(
        &mirror.url(),
        &project,
        &[
            "--log-format",
            "json",
            "validate",
            "--pipeline",
            "pipelines/p/pipeline.yaml",
        ],
    ));
    let said = err(&output);
    let event = said
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["event"] == clyote_core::product::event::SOURCE_DOWNLOADED)
        .unwrap_or_else(|| panic!("{said}"));
    assert_eq!(event["severity"], "INFO", "{event}");
    assert_eq!(event["source_id"], "items", "{event}");
    assert_eq!(event["source_version"], "0.1.0", "{event}");
    let notice = event["notice"].as_str().unwrap_or_default();
    assert!(
        notice.starts_with(&format!("Downloaded {OLD} into ")),
        "{event}"
    );
}

#[test]
fn a_busy_registry_leaves_the_version_the_project_holds() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", OLD);
    for status in [429, 503] {
        let busy = Registry::empty();
        busy.put("/sources/index.json", status, "later");
        let made = create(&busy.url(), &project, &format!("q{status}"), "items");
        // The warning is a line of the summary, not of the log.
        assert!(
            out(&made).contains(&format!("took {OLD}, which this project holds.")),
            "{status}: {}{}",
            out(&made),
            err(&made)
        );
    }
}

#[test]
fn a_missing_file_with_no_network_says_which_and_what_brings_it() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", NEW);
    std::fs::remove_dir_all(project.0.join(NEW_FOLDER)).unwrap();
    let offline = validate(&registry::unreachable(), &project, "p");
    refused(&offline, "CLY-SOURCE-PULL-OFFLINE");
    let said = format!(
        "{NEW_FOLDER}/manifest.yaml of {NEW} is not in the project and the registry of manifests could not be reached. Run this once with a network to bring it"
    );
    assert!(err(&offline).contains(&said), "{}", err(&offline));
    assert!(!project.has(NEW_FOLDER));
}

/// A service and `clyote mcp` without effects set the variable: nothing is downloaded.
#[test]
fn a_command_told_not_to_download_asks_the_registry_nothing() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", NEW);
    std::fs::remove_dir_all(project.0.join(NEW_FOLDER)).unwrap();
    let before = mirror.requests().len();
    let output = command(
        &mirror.url(),
        &project,
        &["validate", "--pipeline", "pipelines/p/pipeline.yaml"],
    )
    .env("CLYOTE_SOURCES_DOWNLOAD", "off")
    .output()
    .unwrap();
    refused(&output, "CLY-SOURCE-OFFICIAL-MISSING");
    assert_eq!(mirror.requests().len(), before);
}

#[test]
fn a_changed_file_is_refused_with_the_way_to_make_it_your_own() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", NEW);
    let file = format!("{NEW_FOLDER}/manifest.yaml");
    let mine = format!("{}# mine\n", items("0.1.1", BASE));
    project.put(&file, &mine);
    let output = validate(&mirror.url(), &project, "p");
    refused(&output, "CLY-SOURCE-OFFICIAL-EDITED");
    for words in [
        format!("{file} is not the published file of {NEW}"),
        format!("create manifest my-items --from {NEW}"),
        "`manifest: my-items`".to_owned(),
    ] {
        assert!(err(&output).contains(&words), "{words}: {}", err(&output));
    }

    let copied = done(clyote(
        &registry::unreachable(),
        &project,
        &[
            "create", "manifest", "--dir", ".", "my-items", "--from", NEW,
        ],
    ));
    assert_eq!(
        out(&copied).lines().nth(1),
        Some(
            "This copy is yours: it gets no new versions. A Pipeline reads it with `manifest: my-items`; Pipelines that name `official:items@…` did not change."
        ),
        "{}",
        out(&copied)
    );
    assert_eq!(
        project.read("manifests/my-items/manifest.yaml"),
        mine.replace("id: items\n", "id: my-items\n")
    );
    project.change("p", NEW, "my-items");
    done(validate(&registry::unreachable(), &project, "p"));
}

#[test]
fn a_copy_of_a_version_the_project_lacks_is_downloaded_into_your_manifest_only() {
    let mirror = mirror(BASE);
    let project = Project::new();
    done(clyote(
        &mirror.url(),
        &project,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "mine",
            "--from",
            "official:items",
        ],
    ));
    assert_eq!(
        project.read("manifests/mine/manifest.yaml"),
        items("0.1.1", BASE).replace("id: items\n", "id: mine\n")
    );
    assert!(!project.has("manifests/official"));
    let record: Value =
        serde_json::from_str(&project.read("manifests/mine/registry.json")).unwrap();
    assert_eq!(record["sources"]["mine"]["copied_from"], NEW);
    // A file that is there is not written over, and the message says both ways out.
    let again = clyote(
        &mirror.url(),
        &project,
        &["create", "manifest", "--dir", ".", "mine", "--from", OLD],
    );
    refused(&again, "CLY-SOURCE-PULL-REPLACE-REQUIRED");
    for words in [
        "--force".to_owned(),
        format!("create manifest my-items --from {OLD}"),
    ] {
        assert!(err(&again).contains(&words), "{words}: {}", err(&again));
    }
    refused(
        &clyote(
            &mirror.url(),
            &project,
            &[
                "create", "manifest", "--dir", ".", "other", "--from", "Items!",
            ],
        ),
        "CLY-SOURCE-PULL-ARGUMENT-INVALID",
    );
    // A plain id means the manifest of the project, which needs another name to be copied.
    done(clyote(
        &mirror.url(),
        &project,
        &[
            "create", "manifest", "--dir", ".", "second", "--from", "mine",
        ],
    ));
    assert!(
        project
            .read("manifests/second/manifest.yaml")
            .contains("id: second\n")
    );
    refused(
        &clyote(
            &mirror.url(),
            &project,
            &["create", "manifest", "--dir", ".", "--from", "mine"],
        ),
        "CLY-MANIFEST-CREATE-FILE-EXISTS",
    );
    // With no such manifest in the project it is the published one.
    done(clyote(
        &mirror.url(),
        &project,
        &[
            "create", "manifest", "--dir", ".", "third", "--from", "items",
        ],
    ));
}

/// With no name the copy keeps the id, and `--from-registry` of 0.1.x means the same.
#[test]
fn a_copy_with_no_name_keeps_the_id_as_from_registry_does() {
    let mirror = mirror(BASE);
    let project = Project::new();
    let copied = done(clyote(
        &mirror.url(),
        &project,
        &[
            "--json",
            "create",
            "manifest",
            "--dir",
            ".",
            "--from",
            "official:items",
        ],
    ));
    let report: Value = serde_json::from_str(&out(&copied)).unwrap();
    assert_eq!(report["id"], "items", "{report}");
    assert_eq!(report["from"], NEW, "{report}");
    assert_eq!(
        project.read("manifests/items/manifest.yaml"),
        items("0.1.1", BASE)
    );
    let again = done(clyote(
        &mirror.url(),
        &project,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "--from-registry",
            "items",
        ],
    ));
    assert!(
        out(&again).contains("nothing was written"),
        "{}",
        out(&again)
    );
}

/// The digest of a published version never changes: `product.lock` holds the registry to it.
#[test]
fn a_download_that_differs_from_the_lock_is_refused_and_nothing_is_written() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", NEW);
    std::fs::remove_dir_all(project.0.join(NEW_FOLDER)).unwrap();
    let mut lock = project.lock();
    lock["manifests"][NEW] = json!("0".repeat(64));
    project.put("product.lock", &lock.to_string());
    let output = validate(&mirror.url(), &project, "p");
    refused(&output, "CLY-SOURCE-PULL-HASH-MISMATCH");
    assert!(err(&output).contains("product.lock"), "{}", err(&output));
    assert!(!project.has(NEW_FOLDER));
}

#[test]
fn a_published_source_with_no_version_is_refused_with_the_newest() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", NEW);
    project.change("p", NEW, "official:items");
    let output = validate(&mirror.url(), &project, "p");
    refused(&output, "CLY-SOURCE-OFFICIAL-UNVERSIONED");
    assert!(
        err(&output).contains("write `manifest: official:items@0.1.1`"),
        "{}",
        err(&output)
    );
}

#[test]
fn a_plain_id_the_project_holds_means_the_file_of_the_project() {
    let published = registry::published();
    let project = Project::new();
    project.put("manifests/pokeapi/manifest.yaml", registry::POKEAPI);
    let mine = create(&published.url(), &project, "mine", "pokeapi");
    assert!(
        out(&mine).contains(
            "manifests/pokeapi/manifest.yaml of this project is used: `--source official:pokeapi` takes the published one."
        ),
        "{}",
        out(&mine)
    );
    assert!(
        project
            .read("pipelines/mine/pipeline.yaml")
            .contains("manifest: pokeapi\n")
    );
    create(&published.url(), &project, "theirs", "official:pokeapi");
    assert!(
        project
            .read("pipelines/theirs/pipeline.yaml")
            .contains("manifest: official:pokeapi@0.1.0\n")
    );
}

/// `official` is a reserved name for a new manifest, and a project that has one keeps working.
#[test]
fn a_manifest_of_the_project_called_official_keeps_working_and_no_new_one_takes_the_name() {
    let project = Project::new();
    let offline = registry::unreachable();
    project.put(
        "manifests/official/manifest.yaml",
        &items("0.1.0", BASE).replace("id: items\n", "id: official\n"),
    );
    project.put(
        "pipelines/p/pipeline.yaml",
        "api_version: clyote/v1\nkind: pipeline\nid: p\nsource:\n  manifest: official\nstreams:\n  - name: items\n    sync_mode: incremental\n",
    );
    done(validate(&offline, &project, "p"));
    let other = Project::new();
    refused(
        &clyote(
            &offline,
            &other,
            &[
                "create",
                "manifest",
                "--dir",
                ".",
                "official",
                "--url",
                "https://api.example.invalid/items",
                "--offline",
            ],
        ),
        "CLY-MANIFEST-ID-AMBIGUOUS",
    );
    assert!(!other.has("manifests"));
}

#[test]
fn list_and_show_say_a_version_the_project_holds_is_official() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", OLD);
    let listed = done(clyote(
        &registry::unreachable(),
        &project,
        &["--json", "list", "manifests"],
    ));
    let listed: Value = serde_json::from_slice(&listed.stdout).unwrap();
    let row = listed["sources"]
        .as_array()
        .unwrap()
        .iter()
        .find(|source| source["origin"] == "official")
        .unwrap_or_else(|| panic!("{listed}"));
    assert_eq!(row["manifest"], OLD);
    assert_eq!(row["version"], "0.1.0");
    assert_eq!(row["path"], "manifests/official/items/0.1.0/manifest.yaml");
    // With the registry read, the held id is listed once: `registry` is what the project lacks.
    let listed = done(clyote(
        &mirror.url(),
        &project,
        &["--json", "list", "manifests"],
    ));
    let listed: Value = serde_json::from_slice(&listed.stdout).unwrap();
    let origins: Vec<&Value> = listed["sources"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|source| source["id"] == "items")
        .map(|source| &source["origin"])
        .collect();
    assert_eq!(origins, ["official"], "{listed}");
    let shown = done(clyote(
        &registry::unreachable(),
        &project,
        &["--json", "show", "manifest", OLD],
    ));
    let shown: Value = serde_json::from_slice(&shown.stdout).unwrap();
    assert_eq!(shown["origin"], "official");
    // The plain id is the version the project holds, with no network and with nothing written.
    let by_id = done(clyote(
        &registry::unreachable(),
        &project,
        &["--json", "show", "manifest", "items"],
    ));
    let by_id: Value = serde_json::from_slice(&by_id.stdout).unwrap();
    assert_eq!(by_id["origin"], "official");
    done(clyote(
        &registry::unreachable(),
        &project,
        &["validate", "manifest", "items"],
    ));
}

/// A local API of items that answers the rows changed at or after `since`, and keeps each
/// request.
struct Api {
    port: u16,
    seen: Arc<Mutex<Vec<String>>>,
    rows: Arc<Mutex<Vec<Value>>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Api {
    fn start() -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind a loopback port");
        let port = server.server_addr().to_ip().expect("an address").port();
        let seen: Arc<Mutex<Vec<String>>> = Arc::default();
        let rows: Arc<Mutex<Vec<Value>>> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (seen, rows, stop) = (seen.clone(), rows.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(25)) else {
                        continue;
                    };
                    seen.lock().unwrap().push(request.url().to_owned());
                    let body = serde_json::to_string(&*rows.lock().unwrap()).unwrap();
                    let _ = request.respond(tiny_http::Response::from_string(body));
                }
            })
        };
        Self {
            port,
            seen,
            rows,
            stop,
            thread: Some(thread),
        }
    }

    fn url(&self) -> String {
        format!("http://127.0.0.1:{}/", self.port)
    }

    fn add(&self, id: u64, updated_at: &str) {
        self.rows
            .lock()
            .unwrap()
            .push(json!({"id": id, "updated_at": updated_at}));
    }

    /// The last request, with the colons of its query as written.
    fn last(&self) -> String {
        let seen = self.seen.lock().unwrap();
        seen.last().expect("a request").replace("%3A", ":")
    }
}

impl Drop for Api {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// From the file of a project of 0.1.x to the published version, and from one version to the
/// next, the cursor stays: each run asks for what changed after the run before.
#[test]
fn the_cursor_stays_when_the_manifest_line_changes() {
    let api = Api::start();
    let mirror = mirror(&api.url());
    let project = Project::new();
    project.put("manifests/items/manifest.yaml", &items("0.1.0", &api.url()));
    project.put(
        "pipelines/p/pipeline.yaml",
        &format!(
            "api_version: clyote/v1
kind: pipeline
id: cursor-kept
source:
  manifest: items
  network:
    allow_hosts: [127.0.0.1]
    insecure_http_hosts: [\"127.0.0.1:{}\"]
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  write_mode: append
streams:
  - name: items
    sync_mode: incremental
",
            api.port
        ),
    );
    let run = || {
        done(clyote(
            &mirror.url(),
            &project,
            &["run", "--json", "--pipeline", "pipelines/p/pipeline.yaml"],
        ))
    };
    api.add(1, "2026-01-02T00:00:00Z");
    run();
    assert!(api.last().contains("since=2026-01-01"), "{}", api.last());

    api.add(2, "2026-01-03T00:00:00Z");
    project.change("p", "manifest: items\n", &format!("manifest: {OLD}\n"));
    let first = run();
    assert!(api.last().contains("since=2026-01-02"), "{}", api.last());
    assert!(
        err(&first).contains("Downloaded official:items@0.1.0"),
        "{}",
        err(&first)
    );

    api.add(3, "2026-01-04T00:00:00Z");
    project.change("p", OLD, NEW);
    run();
    assert!(api.last().contains("since=2026-01-03"), "{}", api.last());
}

/// A project of 0.1.x holds `manifests/<id>/` and names the id: it is read with no network, and
/// `validate` says nothing about the new form.
#[test]
fn a_project_of_an_earlier_release_is_read_as_it_was() {
    let project = Project::new();
    let offline = registry::unreachable();
    project.put("manifests/items/manifest.yaml", &items("0.1.0", BASE));
    create(&offline, &project, "p", "items");
    assert!(
        project
            .read("pipelines/p/pipeline.yaml")
            .contains("manifest: items\n")
    );
    let output = done(validate(&offline, &project, "p"));
    let said = format!("{}{}", out(&output), err(&output));
    assert!(!said.contains("official"), "{said}");
}

/// A project read from a config location asks no registry, also not for the newest version of a
/// source named with none.
#[test]
fn a_config_location_asks_no_registry_for_the_newest_version() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", NEW);
    project.change("p", NEW, "official:items");
    let before = mirror.requests().len();
    let location = format!("--config-location={}", project.0.display());
    let output = clyote(
        &mirror.url(),
        &project,
        &["validate", "pipeline", "p", &location],
    );
    refused(&output, "CLY-SOURCE-OFFICIAL-UNVERSIONED");
    assert!(
        err(&output).contains("for example official:items@0.1.0"),
        "{}",
        err(&output)
    );
    assert_eq!(mirror.requests().len(), before);
}

/// `product.lock` keeps every file of a version, is made when the project has none, and an entry
/// is not lost when two commands take two versions at once.
#[test]
fn the_lock_keeps_every_file_and_the_entry_of_each_version() {
    let mirror = mirror(BASE);
    let url = mirror.url();
    let project = Project::new();
    for (name, version) in [("first", OLD), ("second", NEW)] {
        project.put(
            &format!("pipelines/{name}/pipeline.yaml"),
            &format!(
                "api_version: clyote/v1\nkind: pipeline\nid: {name}\nsource:\n  manifest: {version}\nstreams:\n  - name: items\n    sync_mode: incremental\n"
            ),
        );
    }
    let children: Vec<_> = ["first", "second"]
        .into_iter()
        .map(|name| {
            let pipeline = format!("pipelines/{name}/pipeline.yaml");
            command(&url, &project, &["validate", "--pipeline", &pipeline])
                .spawn()
                .unwrap()
        })
        .collect();
    for mut child in children {
        assert!(child.wait().unwrap().success());
    }
    let lock = project.lock();
    for (version, number) in [(OLD, "0.1.0"), (NEW, "0.1.1")] {
        let digest = digest(items(number, BASE).as_bytes());
        assert_eq!(lock["manifests"][version], digest, "{lock}");
        assert_eq!(
            lock["files"][version],
            json!({"manifest.yaml": digest}),
            "{lock}"
        );
    }
    // The lock made this way is one `create pipeline` completes.
    create(&url, &project, "third", NEW);
    assert_eq!(project.lock()["files"].as_object().unwrap().len(), 2);
}

/// A version the project holds with no line in `product.lock`, as after a commit that left the
/// lock out, gets the line from `validate`.
#[test]
fn validate_adds_the_line_the_lock_lacks() {
    let mirror = mirror(BASE);
    let project = Project::new();
    create(&mirror.url(), &project, "p", OLD);
    let pinned = project.lock()["files"][OLD].clone();
    std::fs::remove_file(project.0.join("product.lock")).unwrap();
    let output = done(validate(&registry::unreachable(), &project, "p"));
    let said = err(&output);
    assert!(
        said.contains(&format!(
            "product.lock had no line for {OLD}: added it. Commit the file."
        )),
        "{said}"
    );
    assert_eq!(project.lock()["files"][OLD], pinned);
    let again = done(validate(&registry::unreachable(), &project, "p"));
    assert!(!err(&again).contains("no line"), "{}", err(&again));
}
