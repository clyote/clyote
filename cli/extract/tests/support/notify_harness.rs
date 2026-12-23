//! What the `notify` tests share: an invented API, a loopback HTTPS receiver, and a Pipeline of
//! one stream that tells the receiver what its runs came to, over the destination a test gives.
#![allow(dead_code)]

use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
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

pub const ADDRESS_VARIABLE: &str = "NOTIFY_E2E_URL";
/// The token in the address, and a value in a row: neither may be seen anywhere.
pub const ADDRESS_CANARY: &str = "address-canary-7731";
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
pub const ROWS: u16 = 0;
pub const NOTHING: u16 = 1;
pub const REFUSED: u16 = 2;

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

pub struct Receiver {
    port: u16,
    /// The status it answers.
    pub status: Arc<AtomicU16>,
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

    pub fn address(&self) -> String {
        format!("https://localhost:{}/hooks/{ADDRESS_CANARY}", self.port)
    }

    /// The notices received since the last call.
    pub fn take(&self) -> Vec<Value> {
        std::mem::take(&mut *self.bodies.lock().unwrap())
            .iter()
            .map(|body| {
                assert!(!body.contains(ADDRESS_CANARY) && !body.contains(ROW_CANARY));
                serde_json::from_str(body).expect("a JSON notice")
            })
            .collect()
    }
}

pub struct Workspace {
    directory: PathBuf,
    pub mode: Arc<AtomicU16>,
    pub receiver: Receiver,
    pipeline: PathBuf,
    /// Variables every command gets besides the address.
    pub variables: Vec<(&'static str, String)>,
}

impl Workspace {
    /// `destination` writes the `destination` and `output` keys of the Pipeline, given the
    /// directory of the test.
    pub fn new(name: &str, destination: impl FnOnce(&Path) -> String) -> Self {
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
streams:
  - name: people
    sync_mode: incremental
notify:
  - url: env:{ADDRESS_VARIABLE}
    on:
      - failure
      - recovery
      - schema_change
{}",
                directory.join("ca.pem").display(),
                destination(&directory)
            ),
        )
        .unwrap();
        Self {
            directory,
            mode,
            receiver,
            pipeline,
            variables: Vec::new(),
        }
    }

    /// `clyote` with `args` over the Pipeline, the address of the receiver being `address`.
    pub fn clyote(&self, args: &[&str], address: &str, strict: bool) -> Output {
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
            .env_remove("CLYOTE_GCS_LOOPBACK_ENDPOINT")
            .env_remove("GOOGLE_APPLICATION_CREDENTIALS")
            .current_dir(&self.directory);
        for (name, value) in &self.variables {
            command.env(name, value);
        }
        if strict {
            command.env("CLYOTE_TEST_EGRESS_STRICT", "1");
        }
        let output = command.output().expect("run clyote");
        let printed = printed(&output);
        assert!(!printed.contains(ADDRESS_CANARY), "{printed}");
        output
    }

    pub fn run(&self, key: &str) -> Output {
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

pub fn printed(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

pub fn events(notices: &[Value]) -> Vec<&str> {
    notices
        .iter()
        .filter_map(|notice| notice["event"].as_str())
        .collect()
}

/// The `output` of a Pipeline whose destination types its columns.
pub const TYPED_OUTPUT: &str = "output:
  write_mode: append
  schema:
    type: object
    properties:
      id:
        type: integer
      email:
        type: string
      updated_at:
        type: string
";

/// A run that fails, one that succeeds and one more: one `failure`, one `recovery`, then nothing.
/// Each run reads how the one before it ended from what the destination keeps.
pub fn tells_one_failure_and_one_recovery(workspace: &Workspace) {
    let runs: [(&str, u16, i32, &[&str]); 3] = [
        ("run-1", REFUSED, 3, &["failure"]),
        ("run-2", ROWS, 0, &["recovery"]),
        ("run-3", ROWS, 0, &[]),
    ];
    for (key, mode, code, expected) in runs {
        workspace.mode.store(mode, Ordering::SeqCst);
        let output = workspace.run(key);
        let printed = printed(&output);
        assert_eq!(output.status.code(), Some(code), "{key}: {printed}");
        assert_eq!(
            events(&workspace.receiver.take()),
            expected,
            "{key}: {printed}"
        );
        // A history that cannot be read, or a notice that is not delivered, says so here.
        assert!(
            !printed.contains("CLY-NOTIFY-NOT-DELIVERED"),
            "{key}: {printed}"
        );
    }
}
