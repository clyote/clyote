//! A workspace, a loopback API of two orders and the runs the `record_as` tests make over them.

// Each test module uses a subset of these helpers.
#![allow(dead_code)]

use std::{
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Output},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

static NEXT: AtomicUsize = AtomicUsize::new(0);

pub(crate) struct Workspace(pub(crate) PathBuf);

impl Workspace {
    pub(crate) fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-record-as-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("pipelines")).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    pub(crate) fn write(&self, relative: &str, contents: &str) -> PathBuf {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        path
    }

    /// The Pipeline `orders`. `source`, `destination` and `output` are the lines of those blocks.
    pub(crate) fn pipeline(
        &self,
        source: &str,
        destination: &str,
        sync_mode: &str,
        output: &str,
    ) -> PathBuf {
        self.write(
            "pipelines/orders.yaml",
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: orders

extract:
  source:
{source}
  destination:
{destination}
  streams:
    - name: orders
      sync_mode: {sync_mode}
  output:
{output}"
            ),
        )
    }

    /// `clyote` with `args` over the Pipeline at `pipelines/orders.yaml`.
    pub(crate) fn clyote(&self, args: &[&str]) -> Output {
        self.command(args).output().expect("run clyote")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
        command
            .args(args)
            .arg("--pipeline")
            .arg(self.0.join("pipelines/orders.yaml"))
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_TEST_EGRESS_STRICT")
            .current_dir(&self.0);
        command
    }

    pub(crate) fn run(&self, attempt: &str) -> Output {
        self.clyote(&["run", "--json", "--idempotency-key", attempt])
    }

    /// [`run`](Self::run) with one variable more in the environment: a server's password.
    pub(crate) fn run_with(&self, attempt: &str, variable: &str, value: &str) -> Output {
        self.command(&["run", "--json", "--idempotency-key", attempt])
            .env(variable, value)
            .output()
            .expect("run clyote")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The `record_as` line of a destination block; none for `fields`, which is what no key means.
pub(crate) fn record_as_line(word: &str) -> String {
    if word == "fields" {
        String::new()
    } else {
        format!("    record_as: {word}\n")
    }
}

/// Two orders: one with a customer inside, one whose customer is null.
const ORDERS: &str = r#"[
  {"id": 1, "updated_at": "2026-01-01T00:00:00Z", "customer": {"name": "Ana", "address": {"city": "Recife"}}, "items": [1, 2]},
  {"id": 2, "updated_at": "2026-01-02T00:00:00Z", "customer": null, "items": []}
]"#;

const MANIFEST: &str = r#"api_version: clyote/v1
kind: manifest
id: orders-api
version: 0.1.0
base_url: http://127.0.0.1:PORT/
check: {stream_names: [orders]}
streams:
  - name: orders
    path: orders
    primary_key: [id]
    records_path: []
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%dT%H:%M:%SZ"
      start: "2026-01-01T00:00:00Z"
      start_param: since
    schema:
      type: object
      properties:
        id: {type: integer}
        updated_at: {type: string, format: date-time}
        customer:
          type: [object, "null"]
          properties:
            name: {type: string}
            address: {type: object, properties: {city: {type: string}}}
        items: {type: array, items: {type: integer}}
"#;

/// The same stream, read in windows of ten days of a month.
const WINDOWED_MANIFEST: &str = r#"api_version: clyote/v1
kind: manifest
id: orders-api
version: 0.1.0
base_url: http://127.0.0.1:PORT/
check: {stream_names: [orders]}
streams:
  - name: orders
    path: orders
    primary_key: [id]
    records_path: []
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "2026-01-01"
      end: "2026-01-31"
      start_param: since
      end_param: until
      inject_into: request_parameter
      step: P10D
      granularity: P1D
    schema:
      type: object
      properties:
        id: {type: integer}
        updated_at: {type: string, format: date}
        customer:
          type: [object, "null"]
          properties:
            name: {type: string}
"#;

/// One order in each of the three windows, with its day.
const WINDOWED_ORDERS: [(&str, &str); 3] = [
    (
        "2026-01-05",
        r#"{"id": 1, "updated_at": "2026-01-05", "customer": {"name": "Ana"}}"#,
    ),
    (
        "2026-01-15",
        r#"{"id": 2, "updated_at": "2026-01-15", "customer": {"name": "Bia"}}"#,
    ),
    (
        "2026-01-25",
        r#"{"id": 3, "updated_at": "2026-01-25", "customer": {"name": "Caio"}}"#,
    ),
];

/// The value of the parameter `name` in the first line of `request`.
fn parameter<'a>(request: &'a str, name: &str) -> &'a str {
    request
        .split_whitespace()
        .nth(1)
        .and_then(|target| target.split_once('?'))
        .into_iter()
        .flat_map(|(_, query)| query.split('&'))
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
        .unwrap_or_default()
}

/// A loopback API of orders.
pub(crate) struct Api {
    port: u16,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Api {
    /// The API that answers every request with the same two orders, with its manifest written
    /// into `workspace`.
    pub(crate) fn start(workspace: &Workspace) -> Self {
        Self::serve(workspace, MANIFEST, |_| ("200 OK", ORDERS.to_owned()))
    }

    /// The API of three orders read in three windows, which fails from the second window on
    /// while `stopped` says so.
    pub(crate) fn windowed(workspace: &Workspace, stopped: Arc<AtomicBool>) -> Self {
        Self::serve(workspace, WINDOWED_MANIFEST, move |request| {
            let (since, until) = (parameter(request, "since"), parameter(request, "until"));
            if stopped.load(Ordering::SeqCst) && since >= "2026-01-11" {
                return ("500 Internal Server Error", "[]".to_owned());
            }
            let orders: Vec<&str> = WINDOWED_ORDERS
                .iter()
                .filter(|(day, _)| *day >= since && *day <= until)
                .map(|(_, order)| *order)
                .collect();
            ("200 OK", format!("[{}]", orders.join(",")))
        })
    }

    fn serve(
        workspace: &Workspace,
        manifest: &str,
        answer: impl Fn(&str) -> (&'static str, String) + Send + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        workspace.write(
            "manifests/orders-api/manifest.yaml",
            &manifest.replace("PORT", &port.to_string()),
        );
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
                    let (status, body) = answer(&String::from_utf8_lossy(&head));
                    let _ = socket.write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    );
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

    /// The lines of the `source` block of a Pipeline that reads this API.
    pub(crate) fn source(&self) -> String {
        format!(
            "    manifest: orders-api\n    network:\n      insecure_http_hosts: [\"127.0.0.1:{}\"]",
            self.port
        )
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
