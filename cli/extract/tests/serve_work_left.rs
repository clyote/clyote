//! A run of the service that read a part and left the rest says so in its answer, because the
//! caller sees nothing else of it: one Pipeline, a serve project and a Pub/Sub push.
#![cfg(all(unix, feature = "http", feature = "duckdb"))]

#[path = "support/serve_port.rs"]
mod serve_port;

use std::{
    io::{Read, Write},
    net::TcpStream,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A Pipeline `orders` over a table of three rows, of which one run reads two.
struct Project(PathBuf);

impl Project {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-serve-work-left-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("pipelines")).unwrap();
        std::fs::create_dir_all(dir.join("manifests/shop")).unwrap();
        let project = Self(dir.canonicalize().unwrap());
        clyote_duckdb::open(project.0.join("source.duckdb"))
            .expect("open the source")
            .execute_batch("CREATE TABLE orders AS SELECT range AS id FROM range(1, 4)")
            .expect("write the source");
        std::fs::write(
            project.0.join("manifests/shop/manifest.yaml"),
            "api_version: clyote/v1
kind: duckdb
streams:
  - name: orders
    primary_key: [id]
    cursor_field: id
    json_schema:
      type: object
      properties:
        id: {type: integer}
",
        )
        .unwrap();
        std::fs::write(
            project.0.join("pipelines/orders.yaml"),
            format!(
                "api_version: clyote/v1
kind: pipeline
id: orders
extract:
  source:
    manifest: shop
    config: {{path: {source}}}
  destination:
    manifest: duckdb
    config: {{path: {written}}}
  streams:
    - {{name: orders, sync_mode: incremental}}
  output: {{write_mode: append}}
  limits: {{max_records: 2}}
",
                source = project.0.join("source.duckdb").display(),
                written = project.0.join("written.duckdb").display(),
            ),
        )
        .unwrap();
        std::fs::write(
            project.0.join("serve.yaml"),
            "api_version: clyote/v1
kind: serve
pipelines:
  - pipeline: pipelines/orders.yaml
",
        )
        .unwrap();
        project
    }

    /// The service over `file`, which `option` names.
    fn serve(&self, option: &str, file: &str) -> serve_port::Serve {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
        command
            .args(["serve", "--bind", "127.0.0.1", "--port", "0", option, file])
            .current_dir(&self.0)
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_SERVE_AUTH_TOKEN")
            .env_remove("CLYOTE_SERVE_AUTH_PREVIOUS_TOKEN");
        serve_port::Serve::start(command)
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The answer to a `POST` of `body` to `path`, which has to be `200`.
#[track_caller]
fn post(serve: &serve_port::Serve, path: &str, headers: &str, body: &str) -> Value {
    let mut stream = TcpStream::connect(("127.0.0.1", serve.port())).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(60)))
        .unwrap();
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: localhost\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert!(
        answer.starts_with("HTTP/1.1 200"),
        "{answer}{}",
        serve.stderr_text()
    );
    serde_json::from_str(answer.split("\r\n\r\n").nth(1).unwrap()).expect("a JSON answer")
}

/// The answer to a `POST` to `path` with `key`.
#[track_caller]
fn run(serve: &serve_port::Serve, path: &str, key: &str) -> Value {
    let key = format!("x-clyote-idempotency-key: {key}\r\n");
    post(serve, path, &key, "")
}

#[test]
fn the_answer_of_a_run_that_left_work_says_so_and_its_stored_one_too() {
    for (option, file, path) in [
        ("--pipeline", "pipelines/orders.yaml", "/run"),
        ("--serve-project", "serve.yaml", "/run?pipeline=orders"),
    ] {
        let project = Project::new();
        let serve = project.serve(option, file);
        let first = run(&serve, path, "one");
        assert_eq!(first["windows_remaining"], true, "{option}: {first}");
        let stored = run(&serve, path, "one");
        assert_eq!(stored["reused"], true, "{option}: {stored}");
        assert_eq!(stored["windows_remaining"], true, "{option}: {stored}");
        // The next run reads the rest, and has nothing to say.
        let last = run(&serve, path, "two");
        assert_eq!(last["reused"], false, "{option}: {last}");
        assert!(last["windows_remaining"].is_null(), "{option}: {last}");
    }
}

#[test]
fn the_answer_to_a_push_says_that_work_is_left() {
    let project = Project::new();
    let serve = project.serve("--pipeline", "pipelines/orders.yaml");
    let push =
        r#"{"message":{"messageId":"1"},"subscription":"projects/example/subscriptions/orders"}"#;
    let answer = post(
        &serve,
        "/pubsub",
        "Content-Type: application/json\r\n",
        push,
    );
    assert_eq!(answer["windows_remaining"], true, "{answer}");
}
