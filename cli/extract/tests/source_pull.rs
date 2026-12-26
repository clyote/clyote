//! A published manifest comes into a project: `create pipeline --source` brings it, and the
//! `create manifest --from-registry` of 0.1.x still does. The newest and a pinned version, a version
//! this binary does not support, a file that does not match the index, an unknown id or version, a
//! manifest already in the bundle (`--force`), and a server that cannot be reached. The binary reads
//! a local HTTP fixture through `CLYOTE_SOURCES_URL`; nothing leaves the machine.
#![cfg(feature = "http")]
#[path = "support/registry.rs"]
mod registry;

use registry::{Registry, digest};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const OLD: &str = "api_version: clyote/v1\nkind: manifest\nid: items\nversion: 0.1.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const NEW: &str = "api_version: clyote/v1\nkind: manifest\nid: items\nversion: 0.1.1\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const LATER: &str = "api_version: clyote/v1\nkind: manifest\nid: items\nversion: 0.1.2\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const PAIR: &str = "api_version: clyote/v1\nkind: manifest\nid: pairs\nversion: 0.1.0\nbase_url: https://api.example.invalid/\nstreams:\n  - name: items\n    path: items\n    records_path: [items]\n";
const SIDECAR: &str = "descriptor bytes of the pair";

/// The release number of the binary under test, without a pre-release suffix.
fn running() -> String {
    env!("CARGO_PKG_VERSION")
        .split(['-', '+'])
        .next()
        .unwrap()
        .to_owned()
}

fn index() -> String {
    let entry = |version: &str, text: &str, min_clyote: &str| {
        json!({
            "version": version,
            "min_clyote": min_clyote,
            "date": "2026-12-18",
            "files": [{
                "path": format!("items/{version}/manifest.yaml"),
                "sha256": digest(text.as_bytes()),
            }],
        })
    };
    json!({
        "schema_version": 1,
        "sources": {
            "items": {"versions": [
                entry("0.1.0", OLD, "0.1.0"),
                entry("0.1.1", NEW, &running()),
                entry("0.1.2", LATER, "99.0.0"),
            ]},
            "pairs": {"versions": [{
                "version": "0.1.0",
                "min_clyote": "0.1.0",
                "date": "2026-12-18",
                "files": [
                    {"path": "pairs/0.1.0/manifest.yaml", "sha256": digest(PAIR.as_bytes())},
                    {"path": "pairs/0.1.0/pairs.pb", "sha256": digest(SIDECAR.as_bytes())},
                ],
            }]},
        },
    })
    .to_string()
}

/// The registry with the made-up ids of this file: `items`, three versions of which the last needs a
/// later release, and `pairs`, a manifest with a sidecar.
fn mirror() -> Registry {
    let mirror = Registry::empty();
    mirror.put("/sources/index.json", 200, &index());
    for (version, text) in [("0.1.0", OLD), ("0.1.1", NEW), ("0.1.2", LATER)] {
        mirror.put(
            &format!("/sources/items/{version}/manifest.yaml"),
            200,
            text,
        );
    }
    mirror.put("/sources/pairs/0.1.0/manifest.yaml", 200, PAIR);
    mirror.put("/sources/pairs/0.1.0/pairs.pb", 200, SIDECAR);
    mirror
}

/// A scratch bundle, removed on drop.
struct Bundle(PathBuf);

impl Bundle {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("clyote-pull-it-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn manifest(&self) -> PathBuf {
        self.0.join("manifests/items/manifest.yaml")
    }

    fn put(&self, relative: &str, text: &str) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn pull(url: &str, bundle: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["create", "manifest", "--from-registry"])
        .args(args)
        .arg("--dir")
        .arg(bundle)
        .env("CLYOTE_SOURCES_URL", url)
        .env_remove("CLYOTE_CONFIG_DIR")
        .output()
        .expect("clyote binary runs")
}

fn out(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn err(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn refused_with(output: &Output, code: &str) {
    assert_eq!(output.status.code(), Some(2), "{}", err(output));
    assert!(err(output).contains(code), "{code} not in {}", err(output));
    assert!(out(output).is_empty(), "a refusal prints nothing on stdout");
}

#[test]
fn without_a_version_the_newest_supported_one_is_written_to_the_bundle() {
    let mirror = mirror();
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["items"]);
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert_eq!(
        out(&output).trim(),
        "pulled items 0.1.1 into manifests/items/manifest.yaml"
    );
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), NEW);
    assert_eq!(
        mirror.requests(),
        ["/sources/index.json", "/sources/items/0.1.1/manifest.yaml"],
        "the newest version this binary supports is fetched, and no other"
    );
}

#[test]
fn a_pinned_version_is_written_and_json_reports_it() {
    let mirror = mirror();
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["items@0.1.0"]);
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), OLD);
    let json_output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args([
            "--json",
            "create",
            "manifest",
            "--from-registry",
            "items@0.1.1",
            "--force",
            "--dir",
        ])
        .arg(&bundle.0)
        .env("CLYOTE_SOURCES_URL", mirror.url())
        .env_remove("CLYOTE_CONFIG_DIR")
        .output()
        .unwrap();
    assert_eq!(json_output.status.code(), Some(0), "{}", err(&json_output));
    let report: Value = serde_json::from_str(&out(&json_output)).unwrap();
    assert_eq!(
        report,
        json!({
            "schema_version": 1,
            "id": "items",
            "version": "0.1.1",
            "files": [{"path": "manifests/items/manifest.yaml", "sha256": digest(NEW.as_bytes())}],
            "replaced": true,
            "previous_version": "0.1.0",
            "unchanged": false,
        })
    );
}

#[test]
fn a_version_this_binary_does_not_support_is_refused_and_nothing_is_written() {
    let mirror = mirror();
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["items@0.1.2"]);
    refused_with(&output, "CLY-SOURCE-PULL-VERSION-UNSUPPORTED");
    assert!(err(&output).contains("99.0.0"), "{}", err(&output));
    assert!(!bundle.0.join("manifests").exists());
    assert_eq!(
        mirror.requests(),
        ["/sources/index.json"],
        "the manifest is not even downloaded"
    );
}

#[test]
fn a_file_that_does_not_match_the_index_is_never_written() {
    let mirror = mirror();
    mirror.put(
        "/sources/items/0.1.1/manifest.yaml",
        200,
        &format!("{NEW}# changed after it was published\n"),
    );
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["items"]);
    refused_with(&output, "CLY-SOURCE-PULL-HASH-MISMATCH");
    assert!(!bundle.0.join("manifests").exists());
    let entries: Vec<_> = std::fs::read_dir(&bundle.0).unwrap().collect();
    assert!(entries.is_empty(), "the bundle is untouched");
}

#[test]
fn a_manifest_that_does_not_load_in_this_binary_leaves_the_bundle_as_it_was() {
    let mirror = mirror();
    // The file matches the index, and carries a stream field this release does not know.
    let unreadable = format!("{NEW}    a_field_of_a_later_release: true\n");
    mirror.put(
        "/sources/index.json",
        200,
        &index().replace(&digest(NEW.as_bytes()), &digest(unreadable.as_bytes())),
    );
    mirror.put("/sources/items/0.1.1/manifest.yaml", 200, &unreadable);
    let bundle = Bundle::new();
    bundle.put("manifests/items/manifest.yaml", OLD);
    let output = pull(&mirror.url(), &bundle.0, &["items", "--force"]);
    refused_with(&output, "CLY-SOURCE-PULL-MANIFEST-INVALID");
    assert!(
        err(&output).contains("CLY-MANIFEST-INVALID"),
        "{}",
        err(&output)
    );
    assert!(err(&output).contains("unchanged"), "{}", err(&output));
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), OLD);
    let folder: Vec<_> = std::fs::read_dir(bundle.0.join("manifests/items"))
        .unwrap()
        .collect();
    assert_eq!(folder.len(), 1, "no temporary file stays");

    let empty = Bundle::new();
    refused_with(
        &pull(&mirror.url(), &empty.0, &["items"]),
        "CLY-SOURCE-PULL-MANIFEST-INVALID",
    );
    assert!(!empty.0.join("manifests").exists());
}

#[test]
fn an_unknown_id_and_an_unknown_version_are_refused_with_their_own_codes() {
    let mirror = mirror();
    let bundle = Bundle::new();
    refused_with(
        &pull(&mirror.url(), &bundle.0, &["nothing"]),
        "CLY-SOURCE-PULL-ID-UNKNOWN",
    );
    let unknown = pull(&mirror.url(), &bundle.0, &["items@9.9.9"]);
    refused_with(&unknown, "CLY-SOURCE-PULL-VERSION-UNKNOWN");
    assert!(
        err(&unknown).contains("0.1.0, 0.1.1, 0.1.2"),
        "{}",
        err(&unknown)
    );
    refused_with(
        &pull(&mirror.url(), &bundle.0, &["items@latest"]),
        "CLY-SOURCE-PULL-ARGUMENT-INVALID",
    );
    assert!(!bundle.0.join("manifests").exists());
}

#[test]
fn a_manifest_in_the_bundle_is_replaced_only_with_force_and_other_files_stay() {
    let mirror = mirror();
    let bundle = Bundle::new();
    bundle.put("manifests/items/manifest.yaml", OLD);
    bundle.put("pipelines/p/pipeline.yaml", "kept pipeline\n");
    bundle.put("state/p/cursor.json", "{\"cursor\": 41}\n");
    let refused = pull(&mirror.url(), &bundle.0, &["items"]);
    refused_with(&refused, "CLY-SOURCE-PULL-REPLACE-REQUIRED");
    assert!(err(&refused).contains("version 0.1.0"), "{}", err(&refused));
    assert!(err(&refused).contains("pulling 0.1.1"), "{}", err(&refused));
    assert!(err(&refused).contains("--force"), "{}", err(&refused));
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), OLD);

    let replaced = pull(&mirror.url(), &bundle.0, &["items", "--force"]);
    assert_eq!(replaced.status.code(), Some(0), "{}", err(&replaced));
    assert_eq!(
        out(&replaced).trim(),
        "replaced items 0.1.0 with 0.1.1 in manifests/items/manifest.yaml"
    );
    assert_eq!(std::fs::read_to_string(bundle.manifest()).unwrap(), NEW);
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("pipelines/p/pipeline.yaml")).unwrap(),
        "kept pipeline\n"
    );
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("state/p/cursor.json")).unwrap(),
        "{\"cursor\": 41}\n",
        "stored state is not touched"
    );

    let again = pull(&mirror.url(), &bundle.0, &["items"]);
    assert_eq!(again.status.code(), Some(0), "{}", err(&again));
    assert!(
        out(&again).contains("nothing was written"),
        "{}",
        out(&again)
    );
}

#[test]
fn a_server_that_cannot_be_reached_and_one_that_answers_an_error_have_their_own_codes() {
    let bundle = Bundle::new();
    let offline = pull(&registry::unreachable(), &bundle.0, &["items"]);
    refused_with(&offline, "CLY-SOURCE-PULL-OFFLINE");
    assert!(
        err(&offline).contains("CLYOTE_SOURCES_URL"),
        "{}",
        err(&offline)
    );

    let mirror = mirror();
    mirror.put("/sources/index.json", 503, "busy");
    refused_with(
        &pull(&mirror.url(), &bundle.0, &["items"]),
        "CLY-SOURCE-PULL-HTTP-STATUS",
    );
    mirror.put("/sources/index.json", 200, "<html>not an index</html>");
    refused_with(
        &pull(&mirror.url(), &bundle.0, &["items"]),
        "CLY-SOURCE-PULL-INDEX-INVALID",
    );
    assert!(!bundle.0.join("manifests").exists());
}

#[test]
fn plain_http_is_refused_for_a_mirror_that_is_not_on_this_machine() {
    let bundle = Bundle::new();
    refused_with(
        &pull(
            "http://mirror.example.invalid/sources",
            &bundle.0,
            &["items"],
        ),
        "CLY-SOURCE-PULL-OFFLINE",
    );
}

#[test]
fn a_failed_pull_writes_one_event_that_names_no_address() {
    let mirror = mirror();
    let bundle = Bundle::new();
    let output = pull(&mirror.url(), &bundle.0, &["nothing@1.2.3"]);
    refused_with(&output, "CLY-SOURCE-PULL-ID-UNKNOWN");
    let text = err(&output);
    let events: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("clyote_source_pull_failed"))
        .collect();
    assert_eq!(events.len(), 1, "{text}");
    assert!(
        events[0].contains("CLY-SOURCE-PULL-ID-UNKNOWN"),
        "{}",
        events[0]
    );
    assert!(!events[0].contains("127.0.0.1"), "{}", events[0]);
}

#[test]
fn a_version_with_a_sidecar_writes_both_files_and_a_bad_sidecar_writes_none() {
    let mirror = mirror();
    mirror.put("/sources/pairs/0.1.0/pairs.pb", 200, "not the descriptor");
    let bundle = Bundle::new();
    let refused = pull(&mirror.url(), &bundle.0, &["pairs"]);
    refused_with(&refused, "CLY-SOURCE-PULL-HASH-MISMATCH");
    assert!(err(&refused).contains("pairs.pb"), "{}", err(&refused));
    assert!(
        !bundle.0.join("manifests").exists(),
        "not even the manifest"
    );

    mirror.put("/sources/pairs/0.1.0/pairs.pb", 200, SIDECAR);
    let pulled = pull(&mirror.url(), &bundle.0, &["pairs"]);
    assert_eq!(pulled.status.code(), Some(0), "{}", err(&pulled));
    assert_eq!(
        out(&pulled).trim(),
        "pulled pairs 0.1.0 into manifests/pairs/manifest.yaml with pairs.pb"
    );
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("manifests/pairs/manifest.yaml")).unwrap(),
        PAIR
    );
    assert_eq!(
        std::fs::read_to_string(bundle.0.join("manifests/pairs/pairs.pb")).unwrap(),
        SIDECAR
    );
}

/// The binary with `args`, run in `project`, reading the registry at `url`.
fn clyote(url: &str, project: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(args)
        .current_dir(project)
        .env("CLYOTE_SOURCES_URL", url)
        .env_remove("CLYOTE_CONFIG_DIR")
        .output()
        .expect("clyote binary runs")
}

fn read(project: &Path, relative: &str) -> String {
    std::fs::read_to_string(project.join(relative))
        .unwrap_or_else(|error| panic!("{relative}: {error}"))
}

fn json_of(output: &Output) -> Value {
    assert_eq!(output.status.code(), Some(0), "{}", err(output));
    serde_json::from_slice(&output.stdout).expect("a JSON report")
}

const GITHUB_PIPELINE: [&str; 9] = [
    "create",
    "pipeline",
    "issues",
    "--source",
    "github",
    "--source-value",
    "owner=example",
    "--source-value",
    r#"repositories=["example"]"#,
];

fn github_notice() -> String {
    format!("source github is experimental: {}", registry::GITHUB_REASON)
}

#[test]
fn a_manifest_downloaded_by_name_keeps_what_the_index_says_of_it() {
    let published = registry::published();
    let bundle = Bundle::new();
    let output = pull(&published.url(), &bundle.0, &["github"]);
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert_eq!(
        out(&output).trim(),
        "pulled github 0.1.0 into manifests/github/manifest.yaml"
    );
    assert!(
        !err(&output).contains("--from-registry"),
        "{}",
        err(&output)
    );
    assert_eq!(
        read(&bundle.0, "manifests/github/manifest.yaml"),
        registry::GITHUB
    );
    let record: Value =
        serde_json::from_str(&read(&bundle.0, "manifests/github/registry.json")).unwrap();
    assert_eq!(
        record["sources"]["github"]["experimental_reason"],
        registry::GITHUB_REASON
    );
    assert!(record["sources"]["pokeapi"].is_null(), "{record}");
    assert_eq!(
        published.requests(),
        ["/sources/index.json", "/sources/github/0.1.0/manifest.yaml"]
    );
}

/// `create manifest` writes a manifest of your own: a name alone writes nothing and says what to
/// give it, and for a published name how that manifest comes into a project.
#[test]
fn create_manifest_with_a_name_alone_writes_nothing_and_says_the_way() {
    let published = registry::published();
    let bundle = Bundle::new();
    for name in ["github", "github@0.1.0", "nothing"] {
        let output = clyote(&published.url(), &bundle.0, &["create", "manifest", name]);
        refused_with(&output, "CLY-MANIFEST-CREATE-BASE-URL-INVALID");
        let text = err(&output);
        assert!(text.contains("--url"), "{name}: {text}");
        assert!(text.contains("--from-openapi"), "{name}: {text}");
        assert_eq!(
            text.contains(&format!("create pipeline PIPELINE --source {name}")),
            name != "nothing",
            "{name}: {text}"
        );
        assert!(!bundle.0.join("manifests").exists(), "{name}");
    }
    assert!(
        published
            .requests()
            .iter()
            .all(|path| path == "/sources/index.json"),
        "{:?}",
        published.requests()
    );
}

/// What 0.1.x shipped is known to be published with no network.
#[test]
fn create_manifest_with_a_published_name_names_the_way_offline_too() {
    let bundle = Bundle::new();
    let output = clyote(
        &registry::unreachable(),
        &bundle.0,
        &["create", "manifest", "github"],
    );
    refused_with(&output, "CLY-MANIFEST-CREATE-BASE-URL-INVALID");
    assert!(
        err(&output).contains("create pipeline PIPELINE --source github"),
        "{}",
        err(&output)
    );
}

#[test]
fn a_flag_that_drafts_a_manifest_reads_no_registry() {
    let published = registry::published();
    let bundle = Bundle::new();
    for args in [
        &["create", "manifest", "pokeapi", "--offline"][..],
        &["create", "manifest", "pokeapi", "--stream", "items=items"][..],
        &["create", "manifest", "postgres"][..],
    ] {
        let output = clyote(&published.url(), &bundle.0, args);
        assert_ne!(output.status.code(), Some(0), "{args:?}");
        assert!(
            !err(&output).contains("CLY-SOURCE-PULL"),
            "{args:?}: {}",
            err(&output)
        );
    }
    assert!(
        published.requests().is_empty(),
        "{:?}",
        published.requests()
    );
}

/// `create pipeline` says in one line that it brought a manifest, and `@x.y.z` picks the version.
#[test]
fn create_pipeline_says_what_it_brought_and_takes_a_version() {
    let mirror = mirror();
    let bundle = Bundle::new();
    let create = |name: &str, source: &str, more: &[&str]| {
        let mut args = vec!["create", "pipeline", name, "--source", source, "--yes"];
        args.extend_from_slice(more);
        clyote(&mirror.url(), &bundle.0, &args)
    };

    let planned = create("first", "items@0.1.0", &["--plan"]);
    assert_eq!(planned.status.code(), Some(0), "{}", err(&planned));
    assert!(
        out(&planned).contains("Would bring the published manifest items 0.1.0"),
        "{}",
        out(&planned)
    );
    assert!(!bundle.0.join("manifests").exists());

    let created = create("first", "items@0.1.0", &[]);
    assert_eq!(created.status.code(), Some(0), "{}", err(&created));
    assert!(
        out(&created).contains("Brought the published manifest items 0.1.0 into manifests/items/"),
        "{}",
        out(&created)
    );
    assert_eq!(read(&bundle.0, "manifests/items/manifest.yaml"), OLD);

    // The project holds it now: the same version, or none, reads it and brings nothing.
    for (name, source) in [("second", "items"), ("third", "items@0.1.0")] {
        let again = create(name, source, &[]);
        assert_eq!(again.status.code(), Some(0), "{source}: {}", err(&again));
        assert!(
            !out(&again).contains("published manifest"),
            "{}",
            out(&again)
        );
    }

    // Another version does not replace the one other pipelines read.
    let other = create("fourth", "items@0.1.1", &[]);
    refused_with(&other, "CLY-PIPELINE-WRITE-REFUSED");
    assert!(err(&other).contains("0.1.0"), "{}", err(&other));
    assert!(!bundle.0.join("pipelines/fourth").exists());
    assert_eq!(read(&bundle.0, "manifests/items/manifest.yaml"), OLD);
}

#[test]
fn create_pipeline_reports_the_version_it_brought_in_json() {
    let mirror = mirror();
    let bundle = Bundle::new();
    let report = json_of(&clyote(
        &mirror.url(),
        &bundle.0,
        &["--json", "create", "pipeline", "p", "--source", "items"],
    ));
    assert_eq!(
        report["published_manifest"],
        json!({"id": "items", "version": "0.1.1", "path": "manifests/items/manifest.yaml"})
    );
}

#[test]
fn create_pipeline_refuses_a_version_that_cannot_be_had() {
    let mirror = mirror();
    let bundle = Bundle::new();
    for (source, code) in [
        ("items@9.9.9", "CLY-SOURCE-PULL-VERSION-UNKNOWN"),
        ("items@0.1.2", "CLY-SOURCE-PULL-VERSION-UNSUPPORTED"),
        ("items@latest", "CLY-SOURCE-PULL-ARGUMENT-INVALID"),
        ("postgres@0.1.0", "CLY-SOURCE-PULL-ARGUMENT-INVALID"),
    ] {
        let output = clyote(
            &mirror.url(),
            &bundle.0,
            &["create", "pipeline", "p", "--source", source, "--yes"],
        );
        refused_with(&output, code);
        assert!(!bundle.0.join("manifests").exists(), "{source}");
        assert!(!bundle.0.join("pipelines").exists(), "{source}");
    }
}

#[test]
fn list_manifests_lists_what_is_published_and_says_when_it_cannot_be_read() {
    let published = registry::published();
    let bundle = Bundle::new();
    bundle.put("manifests/mine/manifest.yaml", OLD);
    let report = json_of(&clyote(
        &published.url(),
        &bundle.0,
        &["--json", "list", "manifests"],
    ));
    let source = |report: &Value, id: &str| {
        report["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|source| source["id"] == id)
            .cloned()
    };
    let github = source(&report, "github").expect("github is listed");
    assert_eq!(github["origin"], "registry");
    assert_eq!(github["version"], "0.1.0");
    assert_eq!(github["kind"], "manifest");
    assert_eq!(github["path"], Value::Null);
    assert_eq!(github["stability"], "experimental");
    assert_eq!(github["versions"][0]["version"], "0.1.0");
    assert_eq!(source(&report, "mine").unwrap()["origin"], "local");
    assert!(report.get("registry_unavailable").is_none(), "{report}");

    let offline = clyote(
        &registry::unreachable(),
        &bundle.0,
        &["--json", "list", "manifests"],
    );
    let report = json_of(&offline);
    assert!(source(&report, "github").is_none(), "{report}");
    assert!(source(&report, "mine").is_some(), "{report}");
    assert_eq!(
        report["registry_unavailable"]["code"],
        "CLY-SOURCE-PULL-OFFLINE"
    );

    let offline = clyote(&registry::unreachable(), &bundle.0, &["list", "manifests"]);
    assert_eq!(offline.status.code(), Some(0), "{}", err(&offline));
    assert!(out(&offline).contains("mine"), "{}", out(&offline));
    assert!(
        err(&offline).contains("CLY-SOURCE-PULL-OFFLINE"),
        "{}",
        err(&offline)
    );
}

#[test]
fn show_manifest_reads_a_published_manifest_and_writes_nothing() {
    let published = registry::published();
    let bundle = Bundle::new();
    let report = json_of(&clyote(
        &published.url(),
        &bundle.0,
        &["--json", "show", "manifest", "github"],
    ));
    assert_eq!(report["origin"], "registry");
    assert_eq!(report["path"], Value::Null);
    assert_eq!(report["stability"], "experimental");
    assert!(!bundle.0.join("manifests").exists());

    let unknown = clyote(
        &published.url(),
        &bundle.0,
        &["show", "manifest", "nothing"],
    );
    refused_with(&unknown, "CLY-MANIFEST-NOT-FOUND");
    let offline = clyote(
        &registry::unreachable(),
        &bundle.0,
        &["show", "manifest", "github"],
    );
    refused_with(&offline, "CLY-SOURCE-PULL-OFFLINE");
}

#[test]
fn create_pipeline_downloads_its_source_and_a_plan_writes_nothing() {
    let published = registry::published();
    let bundle = Bundle::new();
    let mut planned = GITHUB_PIPELINE.to_vec();
    planned.push("--plan");
    let output = clyote(&published.url(), &bundle.0, &planned);
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert!(!bundle.0.join("manifests").exists());

    let mut confirmed = GITHUB_PIPELINE.to_vec();
    confirmed.push("--yes");
    let output = clyote(&published.url(), &bundle.0, &confirmed);
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    assert!(out(&output).contains(&github_notice()), "{}", out(&output));
    assert_eq!(
        read(&bundle.0, "manifests/github/manifest.yaml"),
        registry::GITHUB
    );
    assert!(bundle.0.join("manifests/github/registry.json").is_file());

    // The project holds the manifest now: nothing more is downloaded or needed.
    let checked = clyote(
        &registry::unreachable(),
        &bundle.0,
        &["validate", "--pipeline", "pipelines/issues/pipeline.yaml"],
    );
    assert_eq!(checked.status.code(), Some(0), "{}", err(&checked));
    assert!(
        out(&checked).contains(&github_notice()),
        "{}",
        out(&checked)
    );
}

#[test]
fn create_pipeline_refuses_an_unknown_source_and_says_when_it_cannot_download_one() {
    let published = registry::published();
    let bundle = Bundle::new();
    let unknown = clyote(
        &published.url(),
        &bundle.0,
        &["create", "pipeline", "p", "--source", "nothing", "--yes"],
    );
    refused_with(&unknown, "CLY-MANIFEST-NOT-FOUND");
    let mut confirmed = GITHUB_PIPELINE.to_vec();
    confirmed.push("--yes");
    let offline = clyote(&registry::unreachable(), &bundle.0, &confirmed);
    refused_with(&offline, "CLY-SOURCE-PULL-OFFLINE");
    assert!(
        err(&offline).contains("CLYOTE_SOURCES_URL"),
        "{}",
        err(&offline)
    );
    assert!(!bundle.0.join("manifests").exists());
    assert!(!bundle.0.join("pipelines").exists());
}

/// A project made by 0.1.0 or 0.1.1 holds the manifest that release shipped, and no record.
#[test]
fn a_project_of_an_earlier_release_keeps_running_offline_and_keeps_its_notice() {
    let bundle = Bundle::new();
    bundle.put("manifests/github/manifest.yaml", registry::GITHUB);
    let offline = registry::unreachable();
    let mut confirmed = GITHUB_PIPELINE.to_vec();
    confirmed.push("--yes");
    let created = clyote(&offline, &bundle.0, &confirmed);
    assert_eq!(created.status.code(), Some(0), "{}", err(&created));
    assert!(
        out(&created).contains(&github_notice()),
        "{}",
        out(&created)
    );
    let checked = clyote(
        &offline,
        &bundle.0,
        &[
            "--json",
            "validate",
            "--pipeline",
            "pipelines/issues/pipeline.yaml",
        ],
    );
    assert_eq!(
        json_of(&checked)["experimental_source"]["notice"],
        github_notice()
    );
    assert!(!bundle.0.join("manifests/github/registry.json").exists());
}

#[test]
fn remove_manifest_takes_the_record_and_the_sidecars_with_it() {
    let mirror = mirror();
    let bundle = Bundle::new();
    let pulled = pull(&mirror.url(), &bundle.0, &["pairs"]);
    assert_eq!(pulled.status.code(), Some(0), "{}", err(&pulled));
    let removed = clyote(
        &registry::unreachable(),
        &bundle.0,
        &["remove", "manifest", "pairs", "--yes"],
    );
    assert_eq!(removed.status.code(), Some(0), "{}", err(&removed));
    assert!(
        !bundle.0.join("manifests/pairs").exists(),
        "{}",
        out(&removed)
    );
}
