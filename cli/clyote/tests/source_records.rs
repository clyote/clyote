//! A source that keeps records of its own, in a Pipeline to a destination with no place for them:
//! ClickHouse and devnull, and a topic or a spreadsheet without a control location. It is refused
//! before a request to the source or to the destination. The addresses of both are one listener of
//! the test, which nothing may reach.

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

#[derive(Clone, Copy, Debug)]
enum To {
    ClickHouse,
    Devnull,
    Local,
    Kafka { control: bool },
    Sheets { control: bool },
    PubSub { control: bool },
}

impl To {
    /// The types that keep nothing of a run but in a control location, with or without one, as far
    /// as this build has them.
    fn of_control(control: bool) -> Vec<Self> {
        [
            (cfg!(feature = "kafka"), Self::Kafka { control }),
            (cfg!(feature = "sheets"), Self::Sheets { control }),
            (cfg!(feature = "pubsub"), Self::PubSub { control }),
        ]
        .into_iter()
        .filter_map(|(held, to)| held.then_some(to))
        .collect()
    }
}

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

    /// The `destination` block for `to`, and the prefix of its tables where it needs one.
    fn destination(&self, to: To) -> (String, &'static str) {
        let address = &self.address;
        let control = |with: bool| {
            if with {
                let path = self.directory.join("control");
                format!(", control: {{type: local, path: {}}}", path.display())
            } else {
                String::new()
            }
        };
        let token = "\n    secrets: {access_token_secret: env:E2E_PASSWORD}";
        match to {
            To::ClickHouse => (
                format!(
                    "manifest: clickhouse
    config: {{url: \"http://{address}\", database: default, allow_insecure_loopback: true}}
    secrets: {{user_secret: env:E2E_USER, password_secret: env:E2E_PASSWORD}}"
                ),
                "\n    table_prefix: records",
            ),
            To::Devnull => ("manifest: devnull".to_owned(), ""),
            To::Local => (
                "manifest: local\n    config: {format: parquet}".to_owned(),
                "",
            ),
            To::Kafka { control: with } => (
                format!(
                    "manifest: kafka\n    config: {{bootstrap_servers: [\"{address}\"], topic: rows{}}}",
                    control(with)
                ),
                "",
            ),
            To::Sheets { control: with } => (
                format!(
                    "manifest: sheets\n    config: {{spreadsheet_id: rows, endpoint: \"http://{address}\"{}}}{token}",
                    control(with)
                ),
                "",
            ),
            To::PubSub { control: with } => (
                format!(
                    "manifest: pubsub\n    config: {{project: acme-project, topic: rows, endpoint: \"http://{address}\"{}}}{token}",
                    control(with)
                ),
                "",
            ),
        }
    }

    fn pipeline(&self, manifest: &str, stream: &str, mode: &str, to: To) {
        let network = match manifest {
            "api" => format!(
                "\n    network: {{insecure_http_hosts: [\"{}\"]}}",
                self.address
            ),
            _ => String::new(),
        };
        let (destination, prefix) = self.destination(to);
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

    /// `validate`, a run and its plan all refuse the Pipeline at its stream, and ask nothing.
    fn is_refused(&self, case: &str, hint: &str) {
        for words in [
            VALIDATE,
            &["run", "pipeline"],
            &["run", "pipeline", "--plan"],
        ] {
            let output = self.clyote(words);
            let printed = format!("{}{}", text(&output.stdout), text(&output.stderr));
            let case = format!("{words:?} {case}: {printed}");
            assert_eq!(output.status.code(), Some(2), "{case}");
            assert!(printed.contains(CODE), "{case}");
            assert!(printed.contains("/extract/streams/0"), "{case}");
            assert!(printed.contains(hint), "{case}");
            self.nothing_was_asked(&case);
        }
    }

    fn is_valid(&self, case: &str) {
        let output = self.clyote(VALIDATE);
        let printed = format!("{}{}", text(&output.stdout), text(&output.stderr));
        assert_eq!(output.status.code(), Some(0), "{case}: {printed}");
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

const ELSEWHERE: &str = "Load the stream into another destination.";
const CONTROL: &str = "Set control to the store that keeps it";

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
        project.pipeline(manifest, stream, mode, To::ClickHouse);
        project.is_refused(&format!("{stream} {mode}"), ELSEWHERE);
    }
}

/// These keep nothing of a run without a control location, and devnull keeps nothing at all. They
/// take no incremental stream so, and a files source is always one: that has its own refusal.
#[test]
fn a_job_is_refused_where_a_run_keeps_nothing_and_taken_with_a_control_location() {
    let project = Project::new("source-records-control");
    for stream in ["jobs", "children"] {
        project.pipeline("api", stream, "full_refresh", To::Devnull);
        project.is_refused(&format!("{stream} devnull"), ELSEWHERE);
        for to in To::of_control(false) {
            project.pipeline("api", stream, "full_refresh", to);
            project.is_refused(&format!("{stream} {to:?}"), CONTROL);
        }
    }
    for (manifest, stream, mode) in [
        ("api", "jobs", "full_refresh"),
        ("api", "jobs", "incremental"),
        ("api", "children", "full_refresh"),
        ("folder", "orders", "incremental"),
    ] {
        for to in To::of_control(true) {
            project.pipeline(manifest, stream, mode, to);
            project.is_valid(&format!("{stream} {mode} {to:?}"));
        }
    }
    for to in [vec![To::Devnull], To::of_control(false)].concat() {
        project.pipeline("api", "pages", "full_refresh", to);
        project.is_valid(&format!("pages {to:?}"));
    }
}

#[test]
fn another_destination_takes_these_sources_and_clickhouse_takes_the_others() {
    let project = Project::new("source-records-accepted");
    for (manifest, stream, mode, to) in [
        ("folder", "orders", "incremental", To::Local),
        ("api", "jobs", "incremental", To::Local),
        ("api", "jobs", "full_refresh", To::Local),
        ("api", "children", "full_refresh", To::Local),
        ("api", "pages", "full_refresh", To::ClickHouse),
    ] {
        project.pipeline(manifest, stream, mode, to);
        project.is_valid(&format!("{stream} {mode} {to:?}"));
    }
    project.pipeline("folder", "orders", "incremental", To::Local);
    let output = project.clyote(&["run", "pipeline"]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
}
