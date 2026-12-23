//! A Pub/Sub destination whose `control` block names PostgreSQL, run through the binary: the
//! cursor, the lease and the receipts are rows of the control table of a disposable server, and a
//! loopback server stands in for both the source and the topic.
//!
//! Ignored by default: each test needs `CLYOTE_TEST_POSTGRES_DISPOSABLE=1` and
//! `CLYOTE_TEST_POSTGRES_PORT`, the disposable server the other PostgreSQL tests use (role and
//! database `clyote_test`). `dev/scripts/test-postgres-local.sh` runs them one at a time.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tiny_http::{Header, Response, Server};

/// The longest a test waits for the binary to reach the topic.
const PUBLISH_WAIT: Duration = Duration::from_secs(60);

/// The exit code of a run that found the lease of its pipeline held.
const RETRY_LATER: i32 = 75;

/// A publication that waits: the server says it received the batch, then answers when released.
struct Gate {
    received: Sender<()>,
    release: Receiver<()>,
}

#[derive(Default)]
struct ServerState {
    /// The rows the source serves.
    rows: Mutex<Vec<Value>>,
    /// The query of every source request.
    queries: Mutex<Vec<String>>,
    /// The ordering keys of the messages of every publish request the topic took.
    published: Mutex<Vec<Vec<String>>>,
    gate: Mutex<Option<Gate>>,
}

struct Loopback {
    authority: String,
    state: Arc<ServerState>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Loopback {
    fn start() -> Self {
        let server = Server::http("127.0.0.1:0").expect("a loopback server");
        let port = server.server_addr().to_ip().expect("an IP address").port();
        let state = Arc::new(ServerState::default());
        let stop = Arc::new(AtomicBool::new(false));
        let (shared, flag) = (Arc::clone(&state), Arc::clone(&stop));
        let handle = std::thread::spawn(move || {
            while !flag.load(Ordering::SeqCst) {
                let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(50)) else {
                    continue;
                };
                let shared = Arc::clone(&shared);
                // A held publication must not stop the source of a second run.
                std::thread::spawn(move || serve(request, &shared));
            }
        });
        Self {
            authority: format!("127.0.0.1:{port}"),
            state,
            stop,
            handle: Some(handle),
        }
    }

    /// The source rows, one for each `(id, day of January 2026)`.
    fn rows(&self, rows: &[(u64, u32)]) {
        *self.state.rows.lock().unwrap() = rows
            .iter()
            .map(|(id, day)| {
                json!({"id": id, "name": format!("r{id}"), "updated_at": format!("2026-01-{day:02}")})
            })
            .collect();
    }

    /// Makes the next publish request wait. The first receiver hears that the topic has the batch;
    /// the sender lets the answer go out.
    fn hold_next_publish(&self) -> (Receiver<()>, Sender<()>) {
        let (received, heard) = channel();
        let (release, released) = channel();
        *self.state.gate.lock().unwrap() = Some(Gate {
            received,
            release: released,
        });
        (heard, release)
    }

    /// The names published by the requests after the first `from`, in order.
    fn published_after(&self, from: usize) -> Vec<String> {
        self.state.published.lock().unwrap()[from..].concat()
    }

    fn publishes(&self) -> usize {
        self.state.published.lock().unwrap().len()
    }

    fn queries_after(&self, from: usize) -> Vec<String> {
        self.state.queries.lock().unwrap()[from..].to_vec()
    }

    fn queries(&self) -> usize {
        self.state.queries.lock().unwrap().len()
    }
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn serve(mut request: tiny_http::Request, state: &ServerState) {
    let url = request.url().to_owned();
    let answer = if url.ends_with(":publish") {
        let mut body = String::new();
        let _ = request.as_reader().read_to_string(&mut body);
        let body: Value = serde_json::from_str(&body).unwrap_or_default();
        let keys: Vec<String> = body["messages"]
            .as_array()
            .map(|messages| {
                messages
                    .iter()
                    .map(|message| message["orderingKey"].as_str().unwrap_or("?").to_owned())
                    .collect()
            })
            .unwrap_or_default();
        let ids: Vec<String> = (0..keys.len()).map(|index| format!("m{index}")).collect();
        state.published.lock().unwrap().push(keys);
        let gate = state.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.received.send(());
            let _ = gate.release.recv_timeout(Duration::from_secs(120));
        }
        json!({"messageIds": ids})
    } else {
        state.queries.lock().unwrap().push(url.clone());
        page(&url, &state.rows.lock().unwrap())
    };
    let header =
        Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).expect("a header");
    let _ = request.respond(Response::from_string(answer.to_string()).with_header(header));
}

/// One page of the rows at or after `updated_since`.
fn page(url: &str, rows: &[Value]) -> Value {
    let (mut since, mut offset, mut limit) = (String::new(), 0, 100);
    for pair in url
        .split_once('?')
        .map_or("", |(_, query)| query)
        .split('&')
    {
        match pair.split_once('=') {
            Some(("updated_since", value)) => value.clone_into(&mut since),
            Some(("offset", value)) => offset = value.parse().unwrap_or(0),
            Some(("limit", value)) => limit = value.parse().unwrap_or(100),
            _ => {}
        }
    }
    let page: Vec<&Value> = rows
        .iter()
        .filter(|row| {
            row["updated_at"]
                .as_str()
                .is_some_and(|at| at >= since.as_str())
        })
        .skip(offset)
        .take(limit)
        .collect();
    json!({ "results": page })
}

fn password() -> String {
    std::env::var("CLYOTE_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "clyote-test".to_owned())
}

fn server_port() -> u16 {
    assert_eq!(
        std::env::var("CLYOTE_TEST_POSTGRES_DISPOSABLE").as_deref(),
        Ok("1"),
        "set CLYOTE_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
    );
    std::env::var("CLYOTE_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .expect("CLYOTE_TEST_POSTGRES_PORT must be an explicit nonzero port")
}

fn connect(port: u16) -> Result<postgres::Client, postgres::Error> {
    postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("clyote_test")
        .password(password())
        .dbname("clyote_test")
        .connect(postgres::NoTls)
}

/// A schema of one test, dropped whatever the outcome.
struct Schema {
    name: String,
    port: u16,
}

impl Schema {
    fn new(label: &str, port: u16) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        Self {
            name: format!(
                "control_{label}_{}_{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::SeqCst)
            ),
            port,
        }
    }

    /// The names of the rows of the control table, sorted.
    fn control_rows(&self) -> Vec<String> {
        connect(self.port)
            .expect("connect")
            .query(
                &format!(
                    "SELECT path FROM \"{}\".clyote_control_objects ORDER BY path",
                    self.name
                ),
                &[],
            )
            .expect("read the control table")
            .iter()
            .map(|row| row.get(0))
            .collect()
    }
}

impl Schema {
    /// Ends every connection that last spoke about this schema, as a server or a network does to
    /// one that sat idle. The number ended.
    fn close_connections(&self) -> i64 {
        connect(self.port)
            .expect("connect")
            .query_one(
                "SELECT count(*) FILTER (WHERE pg_terminate_backend(pid)) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND query LIKE '%' || $1 || '%'",
                &[&self.name],
            )
            .expect("end the connections")
            .get(0)
    }
}

/// A forwarder in front of the server that can lose the answer of one publication of the commit
/// pointer: the server runs the statement, and the client sees its connection close.
struct Proxy {
    port: u16,
    armed: Arc<AtomicBool>,
    lost: Arc<AtomicUsize>,
}

impl Proxy {
    fn start(server: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a proxy port");
        let port = listener.local_addr().expect("an address").port();
        let armed = Arc::new(AtomicBool::new(false));
        let lost = Arc::new(AtomicUsize::new(0));
        let (arm, count) = (Arc::clone(&armed), Arc::clone(&lost));
        // The threads end with the connections; the listener ends with the test process.
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let Ok(upstream) = TcpStream::connect(("127.0.0.1", server)) else {
                    continue;
                };
                forward(client, upstream, Arc::clone(&arm), Arc::clone(&count));
            }
        });
        Self { port, armed, lost }
    }
}

/// Carries one connection both ways. `armed` makes the next write of the commit pointer that names a
/// receipt of the topic lose its answer.
fn forward(client: TcpStream, upstream: TcpStream, armed: Arc<AtomicBool>, lost: Arc<AtomicUsize>) {
    let drop_answer = Arc::new(AtomicBool::new(false));
    let (Ok(mut from_client), Ok(mut to_server)) = (client.try_clone(), upstream.try_clone())
    else {
        return;
    };
    let flag = Arc::clone(&drop_answer);
    std::thread::spawn(move || {
        let mut chunk = [0_u8; 65_536];
        // The messages since the last Sync, which ends one statement.
        let mut statement = Vec::new();
        while let Ok(read) = from_client.read(&mut chunk) {
            if read == 0 {
                break;
            }
            statement.extend_from_slice(&chunk[..read]);
            let names = |needle: &[u8]| statement.windows(needle.len()).any(|part| part == needle);
            if statement.ends_with(&[b'S', 0, 0, 0, 4]) {
                if names(b"commit-pointer.json")
                    && names(b"pubsub-commits/")
                    && armed.swap(false, Ordering::SeqCst)
                {
                    flag.store(true, Ordering::SeqCst);
                }
                statement.clear();
            }
            if to_server.write_all(&chunk[..read]).is_err() {
                break;
            }
        }
        let _ = to_server.shutdown(Shutdown::Both);
    });
    let (mut from_server, mut to_client) = (upstream, client);
    std::thread::spawn(move || {
        let mut chunk = [0_u8; 65_536];
        let mut answer = Vec::new();
        while let Ok(read) = from_server.read(&mut chunk) {
            if read == 0 {
                break;
            }
            if drop_answer.load(Ordering::SeqCst) {
                answer.extend_from_slice(&chunk[..read]);
                // ReadyForQuery: the statement has run and is committed.
                if answer.ends_with(&[b'Z', 0, 0, 0, 5, b'I']) {
                    lost.fetch_add(1, Ordering::SeqCst);
                    break;
                }
            } else if to_client.write_all(&chunk[..read]).is_err() {
                break;
            }
        }
        let _ = to_client.shutdown(Shutdown::Both);
        let _ = from_server.shutdown(Shutdown::Both);
    });
}

impl Drop for Schema {
    fn drop(&mut self) {
        if let Ok(mut client) = connect(self.port) {
            let _ =
                client.batch_execute(&format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.name));
        }
    }
}

/// A bundle directory with the source manifest and the pipelines of one test.
struct Bundle {
    root: PathBuf,
    server: Loopback,
    schema: Schema,
    /// The port the `control` block names: the server's, unless a test puts a forwarder there.
    control_port: u16,
}

impl Bundle {
    fn new(label: &str) -> Self {
        let port = server_port();
        let server = Loopback::start();
        let root = super::scratch(&format!("control-{label}"));
        let manifest = format!(
            "api_version: clyote/v1
kind: manifest
id: items-source
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    start_date:
      type: string
base_url: http://{}/api/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    primary_key: [id]
    records_path: [results]
    pagination:
      type: offset
      page_size: 50
      offset_param: offset
      limit_param: limit
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%d\"
      start: \"{{{{ config.start_date }}}}\"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id:
          type: integer
        name:
          type: string
        updated_at:
          type: string
          format: date
      required: [id, name, updated_at]
",
            server.authority
        );
        std::fs::create_dir_all(root.join("manifests/items-source")).expect("a manifest folder");
        std::fs::create_dir_all(root.join("pipelines")).expect("a pipeline folder");
        std::fs::write(root.join("manifests/items-source/manifest.yaml"), manifest)
            .expect("write the manifest");
        Self {
            root,
            server,
            schema: Schema::new(label, port),
            control_port: port,
        }
    }

    /// Writes `pipelines/<file>.yaml` with the ID `id`, and returns its path.
    fn write(
        &self,
        file: &str,
        id: &str,
        destination: &str,
        sync_mode: &str,
        limits: &str,
    ) -> String {
        let authority = &self.server.authority;
        let document = format!(
            "api_version: clyote/v1
kind: pipeline
id: {id}
{limits}source:
  manifest: items-source
  config:
    start_date: \"2026-01-01\"
  network:
    insecure_http_hosts: [\"{authority}\"]
{destination}streams:
  - name: items
    sync_mode: {sync_mode}
output:
  write_mode: append
  schema:
    type: object
    properties:
      id:
        type: integer
      name:
        type: string
      updated_at:
        type: string
        format: date
    required: [id, name, updated_at]
"
        );
        let path = self.root.join(format!("pipelines/{file}.yaml"));
        std::fs::write(&path, document).expect("write the pipeline");
        path.display().to_string()
    }

    /// A topic whose control records are in the schema of the test.
    fn topic(&self, id: &str, limits: &str) -> String {
        let destination = format!(
            "destination:
  manifest: pubsub
  config:
    project: acme
    topic: events
    api_root: http://{}/v1
    ordering_key_field: name
    control:
      type: postgres
      host: 127.0.0.1
      port: {}
      database: clyote_test
      username: clyote_test
      target_schema: {}
      ssl_mode: disable
  secrets:
    access_token_secret: env:CLYOTE_TEST_PUBSUB_TOKEN
    control_secret: env:CLYOTE_TEST_PG_PASSWORD
",
            self.server.authority, self.control_port, self.schema.name
        );
        self.write(id, id, &destination, "incremental", limits)
    }

    /// A `postgres` destination in the same schema, in a file of its own.
    fn table(&self, id: &str) -> String {
        let destination = format!(
            "destination:
  manifest: postgres
  config:
    host: 127.0.0.1
    port: {}
    database: clyote_test
    username: clyote_test
    target_schema: {}
    ssl_mode: disable
  secrets:
    password_secret: env:CLYOTE_TEST_PG_PASSWORD
",
            self.schema.port, self.schema.name
        );
        self.write(&format!("{id}-table"), id, &destination, "full_refresh", "")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(super::BINARY);
        command
            .args(args)
            .current_dir(&self.root)
            .stdin(Stdio::null())
            .env("HOME", &self.root)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("CLYOTE_CONFIG_DIR")
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_TEST_EGRESS_STRICT")
            .env("CLYOTE_TEST_PUBSUB_TOKEN", "a-test-token")
            .env("CLYOTE_TEST_PG_PASSWORD", password());
        command
    }

    fn clyote(&self, args: &[&str]) -> Output {
        self.command(args).output().expect("the binary starts")
    }

    /// The command, which must succeed; its standard output.
    fn succeeds(&self, args: &[&str]) -> String {
        let output = self.clyote(args);
        assert!(output.status.success(), "{args:?}: {}", rendered(&output));
        super::text(&output.stdout)
    }

    fn json(&self, args: &[&str]) -> Value {
        let text = self.succeeds(args);
        serde_json::from_str(&text).unwrap_or_else(|_| panic!("{args:?} is not JSON: {text}"))
    }

    /// `clyote run`, started and left running.
    fn start(&self, pipeline: &str) -> Child {
        self.command(&["run", "--json", "--pipeline", pipeline])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the binary starts")
    }
}

/// Waits until the run in `child` has published. A run that never does is ended and shown.
fn reaches_the_topic(received: &Receiver<()>, mut child: Child) -> Child {
    if received.recv_timeout(PUBLISH_WAIT).is_err() {
        let _ = child.kill();
        let output = child.wait_with_output().expect("the run ends");
        panic!("the run did not reach the topic: {}", rendered(&output));
    }
    child
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}{}",
        output.status,
        super::text(&output.stdout),
        super::text(&output.stderr)
    )
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn an_incremental_stream_keeps_its_cursor_in_postgres() {
    let bundle = Bundle::new("cursor");
    bundle.server.rows(&[(1, 2), (2, 4)]);
    let pipeline = bundle.topic("orders", "");

    let first = bundle.json(&["run", "--json", "--pipeline", &pipeline]);
    assert_eq!(first["status"], "succeeded", "{first}");
    assert_eq!(bundle.server.published_after(0), ["r1", "r2"]);

    // The second run asks from the cursor the first one committed.
    bundle.server.rows(&[(1, 2), (2, 4), (3, 6)]);
    let (queries, publishes) = (bundle.server.queries(), bundle.server.publishes());
    let second = bundle.json(&["run", "--json", "--pipeline", &pipeline]);
    assert_eq!(second["status"], "succeeded", "{second}");
    let asked = bundle.server.queries_after(queries);
    assert!(
        asked
            .iter()
            .all(|query| query.contains("updated_since=2026-01-04")),
        "{asked:?}"
    );
    let sent = bundle.server.published_after(publishes);
    assert!(sent.contains(&"r3".to_owned()), "{sent:?}");
    assert!(!sent.contains(&"r1".to_owned()), "{sent:?}");

    // The operator commands read the same store.
    let run_id = second["run_id"].as_str().expect("a run id");
    let shown = bundle.json(&["show", "run", run_id, "--pipeline", &pipeline, "--json"]);
    assert_eq!(shown["state"], "succeeded", "{shown}");
    let listed = bundle.json(&["status", &pipeline, "--json"]);
    assert!(listed.to_string().contains(run_id), "{listed}");
    let state = bundle.json(&["show", "state", &pipeline, "--json"]);
    assert!(
        state["streams"].to_string().contains("2026-01-06"),
        "{state}"
    );
    let migrated = bundle.succeeds(&["ops", "migrate", &pipeline, "--plan", "--json"]);
    assert!(migrated.contains("version_only"), "{migrated}");

    // The records of the protocol are under the hidden root and the receipts of the topic under
    // their own name, as in a bucket: none has a name a `postgres` destination writes.
    let rows = bundle.schema.control_rows();
    let pointer = "_clyote/control/pipelines/orders/commit-pointer.json";
    assert!(rows.iter().any(|row| row == pointer), "{rows:?}");
    assert!(
        rows.iter()
            .all(|row| row.starts_with("_clyote/") || row.starts_with("pubsub-commits/orders/")),
        "{rows:?}"
    );

    bundle.succeeds(&["reset", "state", &pipeline, "--stream", "items", "--yes"]);
    let queries = bundle.server.queries();
    let third = bundle.json(&["run", "--json", "--pipeline", &pipeline]);
    assert_eq!(third["status"], "succeeded", "{third}");
    let asked = bundle.server.queries_after(queries);
    assert!(
        asked
            .iter()
            .any(|query| query.contains("updated_since=2026-01-01")),
        "{asked:?}"
    );
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn of_two_competing_runs_one_holds_the_lease() {
    let bundle = Bundle::new("lease");
    bundle.server.rows(&[(1, 2), (2, 4)]);
    let pipeline = bundle.topic("orders", "");

    let (received, release) = bundle.server.hold_next_publish();
    let first = reaches_the_topic(&received, bundle.start(&pipeline));

    let second = bundle.clyote(&["run", "--json", "--pipeline", &pipeline]);
    assert_eq!(
        second.status.code(),
        Some(RETRY_LATER),
        "{}",
        rendered(&second)
    );
    assert!(
        rendered(&second).contains("pipeline_active"),
        "{}",
        rendered(&second)
    );

    release.send(()).expect("the server waits");
    let first = first.wait_with_output().expect("the first run ends");
    assert!(first.status.success(), "{}", rendered(&first));
    // The run that was refused published nothing.
    assert_eq!(bundle.server.published_after(0), ["r1", "r2"]);
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn a_control_connection_the_server_closed_is_opened_again() {
    let bundle = Bundle::new("closed");
    bundle.server.rows(&[(1, 2), (2, 4)]);
    let pipeline = bundle.topic("orders", "");

    let (received, release) = bundle.server.hold_next_publish();
    let first = reaches_the_topic(&received, bundle.start(&pipeline));
    // The run waits for the topic, so its control connection sits idle: the server ends it.
    assert!(
        bundle.schema.close_connections() > 0,
        "no connection of the run"
    );
    release.send(()).expect("the server waits");
    let first = first.wait_with_output().expect("the run ends");
    assert!(first.status.success(), "{}", rendered(&first));
    let state = bundle.json(&["show", "state", &pipeline, "--json"]);
    assert!(
        state["streams"].to_string().contains("2026-01-04"),
        "{state}"
    );
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn a_pointer_write_whose_answer_is_lost_is_read_back() {
    let mut bundle = Bundle::new("lost");
    let proxy = Proxy::start(bundle.control_port);
    bundle.control_port = proxy.port;
    bundle.server.rows(&[(1, 2), (2, 4)]);
    let pipeline = bundle.topic("orders", "");

    let (received, release) = bundle.server.hold_next_publish();
    let first = reaches_the_topic(&received, bundle.start(&pipeline));
    // The next write of the pointer is the publication's: the server does it, the answer is lost.
    proxy.armed.store(true, Ordering::SeqCst);
    release.send(()).expect("the server waits");
    let first = first.wait_with_output().expect("the run ends");
    assert_eq!(proxy.lost.load(Ordering::SeqCst), 1, "{}", rendered(&first));
    assert!(first.status.success(), "{}", rendered(&first));

    // The write had landed, and the run said so: nothing is published twice.
    bundle.server.rows(&[(1, 2), (2, 4), (3, 6)]);
    let publishes = bundle.server.publishes();
    bundle.succeeds(&["run", "--json", "--pipeline", &pipeline]);
    let sent = bundle.server.published_after(publishes);
    assert!(sent.contains(&"r3".to_owned()), "{sent:?}");
    assert!(!sent.contains(&"r1".to_owned()), "{sent:?}");
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn a_run_killed_between_publication_and_the_pointer_is_published_again() {
    let bundle = Bundle::new("killed");
    bundle.server.rows(&[(1, 2), (2, 4)]);
    // A short deadline, so that the lease of the dead run ends soon: the deadline and a minute.
    // A run under a control location needs more than the 30 seconds it reserves for its commit.
    let pipeline = bundle.topic("orders", "limits:\n  deadline_seconds: 45\n");

    let (received, release) = bundle.server.hold_next_publish();
    let mut first = reaches_the_topic(&received, bundle.start(&pipeline));
    // The topic has the batch and the run has no answer: the pointer is not written.
    first.kill().expect("kill the run");
    first.wait().expect("the killed run ends");
    drop(release);

    let started = Instant::now();
    let held = bundle.clyote(&["run", "--json", "--pipeline", &pipeline]);
    assert_eq!(held.status.code(), Some(RETRY_LATER), "{}", rendered(&held));

    let queries = bundle.server.queries();
    let publishes = bundle.server.publishes();
    let next = loop {
        std::thread::sleep(Duration::from_secs(5));
        let output = bundle.clyote(&["run", "--json", "--pipeline", &pipeline]);
        if output.status.code() != Some(RETRY_LATER) {
            break output;
        }
        assert!(
            started.elapsed() < Duration::from_secs(180),
            "the lease of the dead run did not expire: {}",
            rendered(&output)
        );
    };
    assert!(next.status.success(), "{}", rendered(&next));
    // The cursor had not moved, so the same range is read and published again.
    let asked = bundle.server.queries_after(queries);
    assert!(
        asked
            .iter()
            .any(|query| query.contains("updated_since=2026-01-01")),
        "{asked:?}"
    );
    assert_eq!(bundle.server.published_after(publishes), ["r1", "r2"]);
    let state = bundle.json(&["show", "state", &pipeline, "--json"]);
    assert!(
        state["streams"].to_string().contains("2026-01-04"),
        "{state}"
    );
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn pipelines_and_a_postgres_destination_share_one_schema() {
    let bundle = Bundle::new("shared");
    bundle.server.rows(&[(1, 2), (2, 4)]);
    let orders = bundle.topic("orders", "");
    let events = bundle.topic("events", "");

    let topic_run = bundle.json(&["run", "--json", "--pipeline", &orders]);
    // The second pipeline has a cursor of its own: it starts at the beginning.
    let publishes = bundle.server.publishes();
    let other_run = bundle.json(&["run", "--json", "--pipeline", &events]);
    assert_eq!(bundle.server.published_after(publishes), ["r1", "r2"]);

    // A postgres destination of a Pipeline with the same ID, in the same schema and table.
    let table = bundle.table("orders");
    let table_run = bundle.json(&["run", "--json", "--pipeline", &table]);
    assert_eq!(table_run["status"], "succeeded", "{table_run}");

    // The destination keeps its rows under `pipelines/`, the control block under `_clyote/`.
    let rows = bundle.schema.control_rows();
    assert!(
        rows.iter().any(|row| row.starts_with("pipelines/orders/")),
        "{rows:?}"
    );
    assert!(
        rows.iter().any(|row| row.starts_with("_clyote/")),
        "{rows:?}"
    );

    let listed = bundle.json(&["status", &table, "--json"]).to_string();
    let topic_id = topic_run["run_id"].as_str().expect("a run id");
    let other_id = other_run["run_id"].as_str().expect("a run id");
    let table_id = table_run["run_id"].as_str().expect("a run id");
    assert!(listed.contains(table_id), "{listed}");
    assert!(!listed.contains(topic_id), "{listed}");
    let listed = bundle.json(&["status", &orders, "--json"]).to_string();
    assert!(listed.contains(topic_id), "{listed}");
    assert!(!listed.contains(table_id), "{listed}");
    assert!(!listed.contains(other_id), "{listed}");
}
