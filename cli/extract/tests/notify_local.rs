//! `notify` through the binary: a Pipeline that writes to a local directory tells a loopback
//! receiver that a run failed and that the next one succeeded, without changing what the run
//! does, and neither a row nor the address is in a notice or in what the command printed.
//!
//! The API and the receiver are invented.
#![cfg(all(feature = "localfs", feature = "http"))]

use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::PathBuf,
    process::{Command, Output},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU16, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);

const ADDRESS_VARIABLE: &str = "NOTIFY_E2E_URL";
/// The token in the address, and a value in a row: neither may be seen anywhere.
const ADDRESS_CANARY: &str = "address-canary-7731";
const ROW_CANARY: &str = "row-canary-5529@example.com";

/// The head of a request and its body.
fn request(stream: &mut impl Read) -> (String, String) {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") && head.len() < 16_384 {
        if stream.read_exact(&mut byte).is_err() {
            break;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let length = head
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    let _ = stream.read_exact(&mut body);
    (head, String::from_utf8_lossy(&body).into_owned())
}

fn respond(stream: &mut impl Write, status: u16, body: &str) {
    let _ = write!(
        stream,
        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.flush();
}

/// Serve each connection on a thread of its own, until the test process ends.
fn serve(listener: TcpListener, handle: impl Fn(TcpStream) + Send + Sync + 'static) {
    let handle = Arc::new(handle);
    thread::spawn(move || {
        for socket in listener.incoming().flatten() {
            let handle = handle.clone();
            thread::spawn(move || {
                let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
                handle(socket);
            });
        }
    });
}

/// What the API answers next.
const ROWS: u16 = 0;
const NOTHING: u16 = 1;
const REFUSED: u16 = 2;

fn api(mode: Arc<AtomicU16>) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    serve(listener, move |mut socket| {
        request(&mut socket);
        match mode.load(Ordering::SeqCst) {
            ROWS => {
                let rows = json!([{"id": 1, "email": ROW_CANARY,
                    "updated_at": "2026-01-02T00:00:00Z"}]);
                respond(&mut socket, 200, &rows.to_string());
            }
            NOTHING => respond(&mut socket, 200, "[]"),
            _ => respond(&mut socket, 401, "{}"),
        }
    });
    port
}

struct Receiver {
    port: u16,
    /// The status it answers.
    status: Arc<AtomicU16>,
    bodies: Arc<Mutex<Vec<String>>>,
}

impl Receiver {
    fn start(certificate: &std::path::Path) -> Self {
        let signed = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        std::fs::write(certificate, signed.cert.pem()).unwrap();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(signed.signing_key.serialize_der());
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![signed.cert.der().clone()], key.into())
            .unwrap(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let status = Arc::new(AtomicU16::new(200));
        let bodies: Arc<Mutex<Vec<String>>> = Arc::default();
        let (answer, seen) = (status.clone(), bodies.clone());
        serve(listener, move |socket| {
            let connection = rustls::ServerConnection::new(config.clone()).unwrap();
            let mut tls = rustls::StreamOwned::new(connection, socket);
            let (head, body) = request(&mut tls);
            if head.starts_with("POST ") {
                seen.lock().unwrap().push(body);
                respond(&mut tls, answer.load(Ordering::SeqCst), "");
            }
        });
        Self {
            port,
            status,
            bodies,
        }
    }

    fn address(&self) -> String {
        format!("https://localhost:{}/hooks/{ADDRESS_CANARY}", self.port)
    }

    /// The notices received since the last call.
    fn take(&self) -> Vec<Value> {
        std::mem::take(&mut *self.bodies.lock().unwrap())
            .iter()
            .map(|body| {
                assert!(!body.contains(ADDRESS_CANARY) && !body.contains(ROW_CANARY));
                serde_json::from_str(body).expect("a JSON notice")
            })
            .collect()
    }
}

struct Workspace {
    directory: PathBuf,
    mode: Arc<AtomicU16>,
    receiver: Receiver,
    pipeline: PathBuf,
}

impl Workspace {
    fn new(name: &str) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "clyote-notify-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(directory.join("pipelines")).unwrap();
        std::fs::create_dir_all(directory.join("manifests/people-api")).unwrap();
        let directory = directory.canonicalize().unwrap();
        let receiver = Receiver::start(&directory.join("ca.pem"));
        let mode = Arc::new(AtomicU16::new(ROWS));
        let api = api(mode.clone());
        std::fs::write(
            directory.join("manifests/people-api/manifest.yaml"),
            format!(
                "api_version: clyote/v1
kind: manifest
id: people-api
version: 0.1.0
base_url: http://127.0.0.1:{api}/
check:
  stream_names:
    - people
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
    schema:
      type: object
      properties:
        id:
          type: integer
        email:
          type: string
        updated_at:
          type: string
"
            ),
        )
        .unwrap();
        let pipeline = directory.join("pipelines/people.yaml");
        std::fs::write(
            &pipeline,
            format!(
                "api_version: clyote/v1
kind: pipeline
id: people
source:
  manifest: people-api
  network:
    allow_hosts:
      - 127.0.0.1
    insecure_http_hosts:
      - 127.0.0.1:{api}
    extra_ca_file: {}
destination:
  manifest: local
  config:
    path: {}
    format: jsonl
streams:
  - name: people
    sync_mode: incremental
output:
  write_mode: append
notify:
  - url: env:{ADDRESS_VARIABLE}
    on:
      - failure
      - recovery
      - schema_change
",
                directory.join("ca.pem").display(),
                directory.join("store").display()
            ),
        )
        .unwrap();
        Self {
            directory,
            mode,
            receiver,
            pipeline,
        }
    }

    /// `clyote` with `args` over the Pipeline, the address of the receiver being `address`.
    fn clyote(&self, args: &[&str], address: &str, strict: bool) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
        command
            .args(args)
            .arg("--pipeline")
            .arg(&self.pipeline)
            .env(ADDRESS_VARIABLE, address)
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .env_remove("CLYOTE_LOCAL_SECRETS_FILE")
            .env_remove("CLYOTE_TEST_CA_CERT")
            .env_remove("CLYOTE_TEST_EGRESS_STRICT")
            .current_dir(&self.directory);
        if strict {
            command.env("CLYOTE_TEST_EGRESS_STRICT", "1");
        }
        let output = command.output().expect("run clyote");
        let printed = printed(&output);
        assert!(!printed.contains(ADDRESS_CANARY), "{printed}");
        output
    }

    fn run(&self, key: &str) -> Output {
        self.clyote(
            &["run", "--json", "--idempotency-key", key],
            &self.receiver.address(),
            false,
        )
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn printed(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn events(notices: &[Value]) -> Vec<&str> {
    notices
        .iter()
        .filter_map(|notice| notice["event"].as_str())
        .collect()
}

#[test]
fn a_failure_is_told_once_and_so_is_the_first_success_after_it() {
    let workspace = Workspace::new("recovery");

    let first = workspace.run("run-1");
    assert_eq!(first.status.code(), Some(0), "{}", printed(&first));
    assert_eq!(events(&workspace.receiver.take()), [""; 0]);

    workspace.mode.store(REFUSED, Ordering::SeqCst);
    let failed = workspace.run("run-2");
    assert_eq!(failed.status.code(), Some(3), "{}", printed(&failed));
    let notices = workspace.receiver.take();
    assert_eq!(events(&notices), ["failure"], "{}", printed(&failed));
    let notice = &notices[0];
    let mut keys: Vec<&String> = notice.as_object().unwrap().keys().collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "action",
            "code",
            "counts",
            "event",
            "finished_at",
            "outcome",
            "pipeline",
            "run_id",
            "stage",
            "started_at",
            "step",
            "test",
            "text",
            "version",
        ]
    );
    assert_eq!(notice["pipeline"], "people");
    assert_eq!(notice["step"], "extract");
    assert_eq!(notice["outcome"], "failed");
    assert_eq!(notice["test"], false);
    assert!(notice["run_id"].is_string() && notice["code"].is_string());

    // The source has nothing new: the run that would otherwise leave no record still says that
    // the Pipeline is back, and the one after it says nothing.
    workspace.mode.store(NOTHING, Ordering::SeqCst);
    let back = workspace.run("run-3");
    assert_eq!(back.status.code(), Some(0), "{}", printed(&back));
    assert_eq!(
        events(&workspace.receiver.take()),
        ["recovery"],
        "{}",
        printed(&back)
    );
    let quiet = workspace.run("run-4");
    assert_eq!(quiet.status.code(), Some(0), "{}", printed(&quiet));
    assert_eq!(events(&workspace.receiver.take()), [""; 0]);
}

#[test]
fn a_notice_that_is_not_delivered_is_one_log_line_and_changes_nothing() {
    let workspace = Workspace::new("refused");
    workspace.mode.store(REFUSED, Ordering::SeqCst);
    workspace.receiver.status.store(500, Ordering::SeqCst);

    let failed = workspace.run("run-1");

    assert_eq!(failed.status.code(), Some(3), "{}", printed(&failed));
    assert_eq!(workspace.receiver.take().len(), 2, "two tries");
    let log = printed(&failed);
    let lines: Vec<&str> = log
        .lines()
        .filter(|line| line.contains("CLY-NOTIFY-NOT-DELIVERED"))
        .collect();
    assert_eq!(lines.len(), 1, "{log}");
    assert!(lines[0].contains("server_error"), "{log}");

    let plain = workspace.clyote(
        &["run", "--json", "--idempotency-key", "run-2"],
        &format!("http://localhost/{ADDRESS_CANARY}"),
        false,
    );
    assert_eq!(plain.status.code(), Some(3), "{}", printed(&plain));
    assert!(
        printed(&plain).contains("url_not_https"),
        "{}",
        printed(&plain)
    );
    assert!(workspace.receiver.take().is_empty());
}

#[test]
fn check_sends_only_when_asked_and_under_the_network_rules() {
    let workspace = Workspace::new("check");
    let address = workspace.receiver.address();

    let checked = workspace.clyote(&["check", "--only", "source"], &address, false);
    assert_eq!(checked.status.code(), Some(0), "{}", printed(&checked));
    assert!(workspace.receiver.take().is_empty(), "check sends nothing");

    let asked = workspace.clyote(
        &["check", "--only", "source", "--notify", "--json"],
        &address,
        false,
    );
    assert_eq!(asked.status.code(), Some(0), "{}", printed(&asked));
    let report: Value = serde_json::from_slice(&asked.stdout).expect("a JSON report");
    assert_eq!(report["notify"]["status"], "accepted");
    let notices = workspace.receiver.take();
    assert_eq!(events(&notices), ["test"]);
    assert_eq!(notices[0]["test"], true);

    // A loopback name that `network.allow_hosts` does not list is not posted to.
    let strict = workspace.clyote(&["check", "--only", "source", "--notify"], &address, true);
    assert_eq!(strict.status.code(), Some(2), "{}", printed(&strict));
    assert!(
        printed(&strict).contains("address_refused"),
        "{}",
        printed(&strict)
    );
    assert!(workspace.receiver.take().is_empty());

    let described = workspace.clyote(&["validate"], &address, false);
    let line = format!("Notify env:{ADDRESS_VARIABLE} on: failure, recovery, schema_change");
    assert!(
        printed(&described).contains(&line),
        "{}",
        printed(&described)
    );
    let planned = workspace.clyote(&["run", "--plan", "--json"], &address, false);
    let plan: Value = serde_json::from_slice(&planned.stdout).expect("a JSON plan");
    assert_eq!(plan["notify"][0]["url"], format!("env:{ADDRESS_VARIABLE}"));
}
