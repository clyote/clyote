//! A source that keeps records of its own, in a Pipeline to ClickHouse, which has no place for
//! them: refused before a request to the source or to the server. The addresses of both are one
//! listener of the test, which nothing may reach.

use std::io::ErrorKind;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Output;

use super::{BINARY, run, scratch, text};

const CODE: &str = "CLY-SOURCE-DESTINATION-INCOMPATIBLE";

/// An API with a stream read by pages, one read by a job, and a child of that one.
const API: &str = r#"api_version: clyote/v1
kind: manifest
id: api
version: "1.0.0"
base_url: "http://ADDRESS"
streams:
  - name: pages
    path: /pages
    records_path: [items]
    primary_key: [id]
    schema: {type: object, properties: {id: {type: integer}}}
  - name: jobs
    primary_key: [id]
    incremental: {cursor_field: at, format: "%Y-%m-%d", start: "2026-02-01"}
    job:
      create: {path: /jobs, method: POST}
      poll:
        request: {path: "/jobs/{{ creation_response.id }}"}
        status_path: [status]
        statuses: {running: [QUEUED], completed: [READY], failed: [ERROR], timeout: [EXPIRED]}
      target_path: [result]
      download:
        request: {base_url: "http://ADDRESS", path: "/results/{{ download_target }}"}
        records_path: [items]
        decoder: json
    schema: {type: object, properties: {id: {type: integer}, at: {type: string}}}
  - name: children
    path: "/children/{{ stream_partition.job }}"
    records_path: [items]
    primary_key: [id]
    partitions: {resolve: {parent_stream: jobs, parent_key: id, param: job, inject_into: path}}
    schema: {type: object, properties: {id: {type: integer}}}
"#;

struct Project {
    directory: PathBuf,
    listener: TcpListener,
    address: String,
}

impl Project {
    fn new(name: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a listener");
        listener.set_nonblocking(true).expect("no wait");
        let address = listener.local_addr().expect("its address").to_string();
        let project = Self {
            directory: scratch(name),
            listener,
            address,
        };
        project.write(
            "manifests/api/manifest.yaml",
            &API.replace("ADDRESS", &project.address),
        );
        project.write("rows/orders.jsonl", "{\"id\":1}\n{\"id\":2}\n");
        project.write(
            "manifests/folder/manifest.yaml",
            &format!(
                "api_version: clyote/v1
kind: files
format: jsonl
streams:
  - name: orders
    path: file://{}/
    columns: [{{name: id, type: integer}}]
",
                project.directory.join("rows").display()
            ),
        );
        project
    }

    fn write(&self, name: &str, contents: &str) {
        let path = self.directory.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    fn pipeline(&self, manifest: &str, stream: &str, mode: &str, clickhouse: bool) {
        let network = match manifest {
            "api" => format!(
                "\n    network: {{insecure_http_hosts: [\"{}\"]}}",
                self.address
            ),
            _ => String::new(),
        };
        let (destination, prefix) = if clickhouse {
            (
                format!(
                    "manifest: clickhouse
    config: {{url: \"http://{}\", database: default, allow_insecure_loopback: true}}
    secrets: {{user_secret: env:E2E_USER, password_secret: env:E2E_PASSWORD}}",
                    self.address
                ),
                "\n    table_prefix: records",
            )
        } else {
            (
                "manifest: local\n    config: {format: parquet}".to_owned(),
                "",
            )
        };
        self.write(
            "pipelines/load.yaml",
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: load
extract:
  source:
    manifest: {manifest}{network}
  destination:
    {destination}
  streams:
    - {{name: {stream}, sync_mode: {mode}}}
  output:
    write_mode: append{prefix}
    schema: {{type: object, properties: {{id: {{type: integer}}}}}}
"
            ),
        );
    }

    fn clyote(&self, words: &[&str]) -> Output {
        let path = self.directory.join("pipelines/load.yaml");
        let path = path.to_str().unwrap();
        let args = [&words[..2], &[path], &words[2..]].concat();
        run(
            BINARY.as_ref(),
            &args,
            &[("E2E_USER", "clyote"), ("E2E_PASSWORD", "clyote-test")],
        )
    }

    fn nothing_was_asked(&self, case: &str) {
        let asked = self.listener.accept();
        assert!(
            matches!(&asked, Err(error) if error.kind() == ErrorKind::WouldBlock),
            "{case}: a request was sent: {asked:?}"
        );
    }
}

const VALIDATE: &[&str] = &["validate", "pipeline"];

#[test]
fn a_source_with_records_of_its_own_is_refused_before_a_request() {
    let project = Project::new("source-records-refused");
    for (manifest, stream, mode) in [
        ("folder", "orders", "incremental"),
        ("folder", "orders", "full_refresh"),
        ("api", "jobs", "incremental"),
        ("api", "jobs", "full_refresh"),
        ("api", "children", "full_refresh"),
    ] {
        project.pipeline(manifest, stream, mode, true);
        for words in [
            VALIDATE,
            &["run", "pipeline"],
            &["run", "pipeline", "--plan"],
        ] {
            let case = format!("{words:?} {stream} {mode}");
            let output = project.clyote(words);
            let printed = format!("{}{}", text(&output.stdout), text(&output.stderr));
            assert_eq!(output.status.code(), Some(2), "{case}: {printed}");
            assert!(printed.contains(CODE), "{case}: {printed}");
            assert!(printed.contains("/extract/streams/0"), "{case}: {printed}");
            project.nothing_was_asked(&case);
        }
    }
}

#[test]
fn another_destination_takes_these_sources_and_clickhouse_takes_the_others() {
    let project = Project::new("source-records-accepted");
    for (manifest, stream, mode, clickhouse) in [
        ("folder", "orders", "incremental", false),
        ("api", "jobs", "incremental", false),
        ("api", "jobs", "full_refresh", false),
        ("api", "children", "full_refresh", false),
        ("api", "pages", "full_refresh", true),
    ] {
        project.pipeline(manifest, stream, mode, clickhouse);
        let output = project.clyote(VALIDATE);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{stream} {mode}: {}{}",
            text(&output.stdout),
            text(&output.stderr)
        );
    }
    project.pipeline("folder", "orders", "incremental", false);
    let output = project.clyote(&["run", "pipeline"]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
}
