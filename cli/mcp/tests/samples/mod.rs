//! `sample` on `run`, `query` and `export`, and the `source` that reads with no Pipeline, over
//! stdio with the real `clyote`. The files of a sample are an agent's to rewrite, so each way a
//! rewritten one could lead out of the working directory is tried.
//!
//! This module is part of `stdio.rs`: it uses the `Session` of the stdio tests.

use std::path::{Path, PathBuf};

use serde_json::{Value, json};

use super::manifest_write::Api;
use super::source::{BEARER_TOKEN, MockSource};
use super::{Session, assert_no_child_ran, audit_lines, codes, install, scenario_dir, write};

const PIPELINE: &str = "pipelines/pipeline.yaml";
const SECRET: &str = "FASE1_SECRET";

/// The battery's bearer Pipeline: 25 records of the stream `items`, 10 a page, to `data`.
struct Project {
    dir: PathBuf,
    source: MockSource,
}

impl Project {
    fn new(name: &str) -> Self {
        let dir = scenario_dir(name);
        let source = MockSource::start();
        install(&dir.join("work"), "bearer", &source);
        Self { dir, source }
    }

    fn session(&self, options: &[&str]) -> Session {
        let mut all = vec!["--secret-env", SECRET];
        all.extend_from_slice(options);
        Session::start(&self.dir, &all, &[(SECRET, BEARER_TOKEN)])
    }

    fn audit_log(&self) -> PathBuf {
        self.dir.join("sample-audit.jsonl")
    }

    fn writer(&self) -> Session {
        let log = self.audit_log().display().to_string();
        self.session(&["--allow-effects", "--audit-log", &log])
    }

    fn area(&self) -> PathBuf {
        self.dir.join("work/.clyote/samples")
    }

    /// A sample of the Pipeline, made by a server that may write. Returns its folder.
    fn sampled(&self) -> PathBuf {
        let mut writer = self.writer();
        let ran = writer.call("run", json!({"pipeline": PIPELINE, "sample": true}));
        assert_eq!(ran["isError"], false, "{ran}");
        writer.finish();
        kept(&self.area())
    }
}

/// The folder of the one sample in `area`.
#[track_caller]
fn kept(area: &Path) -> PathBuf {
    let key = std::fs::read_dir(area)
        .unwrap_or_else(|error| panic!("{}: {error}", area.display()))
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_dir())
        .expect("a sample was kept");
    let name = std::fs::read_to_string(key.join("current")).unwrap();
    key.join(name)
}

fn ask_items() -> Value {
    json!({"pipeline": PIPELINE, "sample": true, "sql": "SELECT id FROM items"})
}

#[test]
fn run_with_sample_needs_allow_effects_and_writes_only_the_sample() {
    let project = Project::new("sample-run");

    let mut read_only = project.session(&[]);
    let refused = read_only.call("run", json!({"pipeline": PIPELINE, "sample": true}));
    assert_eq!(codes(&refused), ["CLY-MCP-EFFECTS-DISABLED"], "{refused}");
    // It says what a person can type, and repeats no path.
    let said = refused.to_string();
    assert!(said.contains("run pipeline PIPELINE --sample"), "{said}");
    assert_eq!(project.source.request_count(), 0);
    assert!(!project.area().exists());
    read_only.finish();

    let mut writer = project.writer();
    let ran = writer.call(
        "run",
        json!({"pipeline": PIPELINE, "sample": true, "pages": 2}),
    );
    assert_eq!(ran["isError"], false, "{ran}");
    let content = &ran["structuredContent"];
    assert_eq!(content["output"]["status"], "succeeded", "{content}");
    assert_eq!(content["output"]["sample"]["rows"], 20, "{content}");
    assert_eq!(content["output"]["sample"]["pages"], 2, "{content}");
    assert_eq!(content["output"]["sample"]["complete"], false, "{content}");
    let next = content["next"].as_str().unwrap();
    assert!(next.contains("`query`"), "{next}");
    assert!(kept(&project.area()).join("data/raw").is_dir());
    for destination in ["work/data", "work/pipelines/data"] {
        assert!(!project.dir.join(destination).exists(), "{destination}");
    }

    // `sample` reads one stream of the Pipeline alone.
    let one = writer.call("sample", json!({"pipeline": PIPELINE, "stream": "items"}));
    assert_eq!(one["isError"], false, "{one}");
    writer.finish();

    let effects: Vec<Value> = audit_lines(&project.audit_log())
        .iter()
        .filter(|line| line["tool"] == "run")
        .map(|line| line["effect"].clone())
        .collect();
    assert_eq!(effects, [json!("writes_sample")]);
}

#[test]
fn a_read_only_server_reads_the_sample_a_person_made() {
    let project = Project::new("sample-read");
    let mut read_only = project.session(&[]);
    let none = read_only.call("query", ask_items());
    assert_eq!(codes(&none), ["CLY-SAMPLE-NOT-FOUND"], "{none}");

    project.sampled();
    let requests = project.source.request_count();
    for (tool, arguments) in [
        ("query", ask_items()),
        ("export", json!({"pipeline": PIPELINE, "sample": true})),
    ] {
        let answer = read_only.call(tool, arguments);
        assert_eq!(answer["isError"], false, "{tool}: {answer}");
        let content = &answer["structuredContent"];
        assert_eq!(content["rows_total"], 10, "{tool}: {content}");
        assert_eq!(content["sample"]["rows"], 10, "{tool}: {content}");
        // The model reads that it is a sample before it reads a row.
        let text = answer["content"][0]["text"].as_str().unwrap();
        let said = text.find("\"sample\"").unwrap();
        let rows = text.find("\"records\"").unwrap();
        assert!(said < rows, "{tool}: {text}");
    }
    assert_eq!(
        project.source.request_count(),
        requests,
        "nothing is read again"
    );
    read_only.finish();
}

/// Rewrites the Pipeline saved with the sample in `folder`, as an agent that writes files could.
fn forge(folder: &Path, change: impl FnOnce(&mut Value)) {
    let file = folder.join("documents.json");
    let mut documents: Value =
        serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
    let bytes: Vec<u8> = serde_json::from_value(documents["pipeline"][1].clone()).unwrap();
    let mut pipeline: Value = serde_json::from_slice(&bytes).unwrap();
    change(&mut pipeline);
    documents["pipeline"][1] = json!(serde_json::to_vec(&pipeline).unwrap());
    std::fs::write(&file, serde_json::to_vec(&documents).unwrap()).unwrap();
}

#[test]
fn a_rewritten_sample_gives_nothing() {
    let project = Project::new("sample-forged");
    let folder = project.sampled();
    let outside = project.dir.join("outside");
    let saved = std::fs::read(folder.join("documents.json")).unwrap();
    let restore = || std::fs::write(folder.join("documents.json"), &saved).unwrap();
    let mut session = project.session(&[]);
    let mut refused = |code: &str| {
        for (tool, arguments) in [
            ("query", ask_items()),
            ("export", json!({"pipeline": PIPELINE, "sample": true})),
        ] {
            let answer = session.call(tool, arguments);
            assert_eq!(codes(&answer), [code], "{tool}: {answer}");
            assert_no_child_ran(&answer);
        }
    };

    // Rows that would be written elsewhere.
    forge(&folder, |pipeline| {
        pipeline["destination"]["config"]["path"] = json!(outside.join("stolen"));
    });
    refused("CLY-SAMPLE-UNSAFE");
    restore();

    // A stage that reads a file outside the working directory.
    let sql = outside.join("steal.sql");
    std::fs::write(&sql, "SELECT 1 AS id").unwrap();
    forge(&folder, |pipeline| {
        pipeline["transform"] = json!({"forged": {
            "inputs": [{"stream": "items"}],
            "outputs": {"forged": {
                "sql": sql, "primary_key": ["id"], "schema": {"type": "object"}
            }}
        }});
    });
    refused("CLY-MCP-PATH-OUTSIDE-WORKDIR");
    restore();

    // A link in the rows.
    let link = folder.join("data/elsewhere");
    std::os::unix::fs::symlink(&outside, &link).unwrap();
    refused("CLY-MCP-PATH-OUTSIDE-WORKDIR");
    std::fs::remove_file(&link).unwrap();

    // Rows that are a link.
    std::fs::rename(folder.join("data"), outside.join("rows")).unwrap();
    std::os::unix::fs::symlink(outside.join("rows"), folder.join("data")).unwrap();
    refused("CLY-SAMPLE-UNSAFE");

    assert!(!outside.join("stolen").exists());
    session.finish();
}

#[test]
fn a_sample_path_that_leaves_the_working_directory_is_refused() {
    let project = Project::new("sample-path");
    let work = project.dir.join("work");
    let settings = |path: &str| {
        write(
            &work,
            "settings.yaml",
            &format!("api_version: clyote/v1\nkind: settings\nsample:\n  path: {path}\n"),
        );
    };
    let outside = project.dir.join("outside/samples");
    let mut session = project.writer();
    let calls = || {
        [
            ("run", json!({"pipeline": PIPELINE, "sample": true})),
            ("query", ask_items()),
        ]
    };
    settings(&outside.display().to_string());
    for (tool, arguments) in calls() {
        let refused = session.call(tool, arguments);
        assert_eq!(
            codes(&refused),
            ["CLY-MCP-PATH-OUTSIDE-WORKDIR"],
            "{tool}: {refused}"
        );
        assert_no_child_ran(&refused);
    }
    // A way up is no path of settings.yaml at all: the command refuses the file.
    settings("../outside/samples");
    for (tool, arguments) in calls() {
        let refused = session.call(tool, arguments);
        assert_eq!(
            codes(&refused),
            ["CLY-SETTINGS-INVALID"],
            "{tool}: {refused}"
        );
    }
    assert!(!outside.exists());

    // An absolute path is refused by the command, wherever it leads.
    settings(&work.join("kept").display().to_string());
    let refused = session.call("run", json!({"pipeline": PIPELINE, "sample": true}));
    assert_eq!(codes(&refused), ["CLY-SAMPLE-UNSAFE"], "{refused}");
    assert!(!work.join("kept").exists());
    assert_eq!(project.source.request_count(), 0);
    session.finish();
}

#[test]
fn a_source_is_the_id_of_an_api() {
    let project = Project::new("sample-source-refused");
    write(
        &project.dir.join("work"),
        "manifests/warehouse/manifest.yaml",
        "api_version: clyote/v1\nkind: files\nformat: parquet\n",
    );
    let mut session = project.writer();
    for (source, code) in [
        (
            "https://example.invalid/v1/orders",
            "CLY-MCP-ARGUMENT-INVALID",
        ),
        ("../outside/openapi.json", "CLY-MCP-ARGUMENT-INVALID"),
        ("openapi.yaml", "CLY-MCP-ARGUMENT-INVALID"),
        ("postgres", "CLY-MCP-SOURCE-TYPE-REFUSED"),
        ("warehouse", "CLY-MCP-SOURCE-TYPE-REFUSED"),
    ] {
        for (tool, arguments) in [
            ("sample", json!({"source": source})),
            ("run", json!({"source": source, "sample": true})),
            (
                "query",
                json!({"source": source, "sample": true, "sql": "SELECT 1"}),
            ),
            ("export", json!({"source": source, "sample": true})),
        ] {
            let refused = session.call(tool, arguments);
            assert_eq!(codes(&refused), [code], "{tool} {source}: {refused}");
            assert_no_child_ran(&refused);
        }
    }
    session.finish();

    let mut listed_only = project.session(&["--allow-pipeline", PIPELINE]);
    let refused = listed_only.call("sample", json!({"source": "orders-api"}));
    assert_eq!(codes(&refused), ["CLY-MCP-NOT-ALLOWED"], "{refused}");
    assert_no_child_ran(&refused);
    listed_only.finish();
}

/// The server keeps the sample of a source in the user's own folder, and its command finds it
/// there with no `HOME` of its own.
#[test]
fn a_source_is_read_and_sampled_with_no_pipeline() {
    let dir = scenario_dir("sample-source");
    let api = Api::start(&dir);
    write(
        &dir.join("work"),
        "manifests/orders-api/manifest.yaml",
        &format!(
            "api_version: clyote/v1\nkind: manifest\nid: orders-api\nversion: 0.1.0\nbase_url: {}\nconfig_schema:\n  type: object\n  additionalProperties: false\n  properties:\n    api_token: {{type: string, secret: true}}\n  required: [api_token]\nauth:\n  type: bearer\n  token: \"{{{{ config.api_token }}}}\"\nstreams:\n  - name: orders\n    path: orders\n    method: GET\n    records_path: [data]\n    schema:\n      type: object\n      properties:\n        id: {{type: integer}}\n        status: {{type: string}}\n",
            api.base_url
        ),
    );
    let home = dir.join("outside/home");
    std::fs::create_dir_all(&home).unwrap();
    let shown = home.display().to_string();
    let log = dir.join("source-audit.jsonl").display().to_string();
    let mut session = Session::start(
        &dir,
        &[
            "--secret-env",
            "ORDERS_TOKEN",
            "--pass-env",
            "CLYOTE_TEST_CA_CERT",
            "--allow-effects",
            "--audit-log",
            &log,
        ],
        &[
            ("ORDERS_TOKEN", BEARER_TOKEN),
            ("CLYOTE_TEST_CA_CERT", api.certificate.as_str()),
            ("HOME", shown.as_str()),
        ],
    );
    let secret = json!(["api_token=env:ORDERS_TOKEN"]);

    let looked = session.call(
        "sample",
        json!({"source": "orders-api", "source_secret": secret}),
    );
    assert_eq!(looked["isError"], false, "{looked}");
    let report = &looked["structuredContent"]["output"];
    assert_eq!(report["records"], 2, "{report}");

    let ran = session.call(
        "run",
        json!({"source": "orders-api", "source_secret": secret, "sample": true}),
    );
    assert_eq!(ran["isError"], false, "{ran}");
    assert_eq!(
        ran["structuredContent"]["output"]["sample"]["rows"], 2,
        "{ran}"
    );
    assert!(
        kept(&home.join(".clyote/samples"))
            .join("data/raw")
            .is_dir()
    );
    assert!(!dir.join("work/.clyote").exists(), "nothing in the project");

    let asked = session.call(
        "query",
        json!({"source": "orders-api", "sample": true, "sql": "SELECT id FROM orders"}),
    );
    assert_eq!(asked["isError"], false, "{asked}");
    assert_eq!(asked["structuredContent"]["rows_total"], 2, "{asked}");
    assert_eq!(asked["structuredContent"]["sample"]["rows"], 2, "{asked}");
    session.finish();
}
