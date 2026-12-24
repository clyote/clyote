//! A project published to PostgreSQL with `clyote publish config` and run from there, through the
//! binary: a run keeps the version it read, two publishers at once, a connection lost in the middle
//! of a publication, the rights a reader and a publisher need, a certificate nobody signed and an
//! address with a password.
//!
//! Ignored by default: each test needs `CLYOTE_TEST_POSTGRES_DISPOSABLE=1` and
//! `CLYOTE_TEST_POSTGRES_PORT`, the disposable server the other PostgreSQL tests use (role and
//! database `clyote_test`). `dev/scripts/test-postgres-local.sh` runs them one at a time.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tiny_http::{Header, Response, Server};

/// The longest a test waits for the binary to reach the place it waits for.
const WAIT: Duration = Duration::from_secs(60);
const PASSWORD_VARIABLE: &str = "CLYOTE_TEST_PG_PASSWORD";
const ROLE_VARIABLE: &str = "CLYOTE_TEST_PG_ROLE_PASSWORD";
const ROLE_PASSWORD: &str = "role-test";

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

fn connect(port: u16) -> postgres::Client {
    postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("clyote_test")
        .password(password())
        .dbname("clyote_test")
        .connect(postgres::NoTls)
        .expect("connect to the disposable server")
}

fn unique(label: &str) -> String {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    format!(
        "{label}_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::SeqCst)
    )
}

/// A schema of one test, dropped whatever the outcome.
struct Schema {
    name: String,
    port: u16,
}

impl Schema {
    fn new(label: &str, port: u16) -> Self {
        Self {
            name: unique(label),
            port,
        }
    }
}

impl Drop for Schema {
    fn drop(&mut self) {
        let _ = connect(self.port)
            .batch_execute(&format!("DROP SCHEMA IF EXISTS \"{}\" CASCADE", self.name));
    }
}

/// A role of one test, dropped with what it was granted.
struct Role {
    name: String,
    port: u16,
}

impl Role {
    fn new(label: &str, port: u16) -> Self {
        let name = unique(label);
        connect(port)
            .batch_execute(&format!(
                "CREATE ROLE \"{name}\" LOGIN PASSWORD '{ROLE_PASSWORD}'"
            ))
            .expect("create a role");
        Self { name, port }
    }
}

impl Drop for Role {
    fn drop(&mut self) {
        let _ = connect(self.port).batch_execute(&format!(
            "DROP OWNED BY \"{0}\"; DROP ROLE \"{0}\"",
            self.name
        ));
    }
}

type Gate = (Sender<()>, Receiver<()>);

/// A source of one row, which can hold one request until it is released.
struct Source {
    authority: String,
    gate: Arc<Mutex<Option<Gate>>>,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl Source {
    fn start() -> Self {
        let server = Server::http("127.0.0.1:0").expect("a loopback server");
        let port = server.server_addr().to_ip().expect("an IP address").port();
        let gate = Arc::new(Mutex::new(None::<Gate>));
        let stop = Arc::new(AtomicBool::new(false));
        let (held, flag) = (Arc::clone(&gate), Arc::clone(&stop));
        let handle = std::thread::spawn(move || {
            while !flag.load(Ordering::SeqCst) {
                let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(50)) else {
                    continue;
                };
                let gate = held.lock().unwrap().take();
                if let Some((heard, release)) = gate {
                    let _ = heard.send(());
                    let _ = release.recv_timeout(Duration::from_secs(120));
                }
                let header = Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..])
                    .expect("a header");
                let body = json!({"results": [{"id": 1, "name": "a"}]}).to_string();
                let _ = request.respond(Response::from_string(body).with_header(header));
            }
        });
        Self {
            authority: format!("127.0.0.1:{port}"),
            gate,
            stop,
            handle: Some(handle),
        }
    }

    /// Makes the next request wait: the receiver hears it, the sender releases it.
    fn hold_next(&self) -> (Receiver<()>, Sender<()>) {
        let (heard, hears) = channel();
        let (release, released) = channel();
        *self.gate.lock().unwrap() = Some((heard, released));
        (hears, release)
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// A project folder with a source manifest and the pipeline `orders`, which writes to the schema
/// `data`.
struct Project {
    root: PathBuf,
}

impl Project {
    fn new(label: &str, authority: &str, data: &Schema) -> Self {
        let root = super::scratch(&format!("config-{label}"));
        std::fs::create_dir_all(root.join("manifests/items-source")).expect("a manifest folder");
        std::fs::create_dir_all(root.join("pipelines/orders")).expect("a pipeline folder");
        std::fs::write(
            root.join("manifests/items-source/manifest.yaml"),
            format!(
                "api_version: clyote/v1
kind: manifest
id: items-source
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    label:
      type: string
base_url: http://{authority}/api/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    primary_key:
      - id
    records_path:
      - results
    pagination:
      type: offset
      page_size: 50
      offset_param: offset
      limit_param: limit
    schema:
      type: object
      properties:
        id:
          type: integer
        name:
          type: string
      required:
        - id
        - name
"
            ),
        )
        .expect("write the manifest");
        let project = Self { root };
        std::fs::write(
            project.pipeline(),
            format!(
                "api_version: clyote/v1
kind: pipeline
id: orders
source:
  manifest: items-source
  config:
    label: orders
  network:
    insecure_http_hosts:
      - \"{authority}\"
destination:
  manifest: postgres
  config:
    host: 127.0.0.1
    port: {}
    database: clyote_test
    username: clyote_test
    target_schema: {}
    ssl_mode: disable
  secrets:
    password_secret: env:{PASSWORD_VARIABLE}
streams:
  - name: items
    sync_mode: full_refresh
output:
  write_mode: append
  schema:
    type: object
    properties:
      id:
        type: integer
      name:
        type: string
    required:
      - id
      - name
",
                data.port, data.name
            ),
        )
        .expect("write the pipeline");
        project
    }

    fn pipeline(&self) -> PathBuf {
        self.root.join("pipelines/orders/pipeline.yaml")
    }

    /// Makes the project differ from what it was, as an edit does.
    fn edit(&self, note: &str) {
        let mut text = std::fs::read_to_string(self.pipeline()).expect("read the pipeline");
        text.push_str(&format!("# {note}\n"));
        std::fs::write(self.pipeline(), text).expect("write the pipeline");
    }
}

fn address(port: u16, user: &str, variable: &str, schema: &str) -> String {
    format!(
        "postgres://127.0.0.1:{port}/clyote_test?username={user}&password_secret=env:{variable}\
         &target_schema={schema}&ssl_mode=disable"
    )
}

fn command(directory: &Path, args: &[&str]) -> Command {
    let mut command = Command::new(super::BINARY);
    command
        .args(args)
        .current_dir(directory)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .env("HOME", directory)
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("CLYOTE_CONFIG_DIR")
        .env_remove("CLYOTE_CONFIG_LOCATION")
        .env_remove("CLYOTE_CONFIG_SNAPSHOT")
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .env_remove("CLYOTE_TEST_EGRESS_STRICT")
        .env(PASSWORD_VARIABLE, password())
        .env(ROLE_VARIABLE, ROLE_PASSWORD);
    command
}

fn clyote(directory: &Path, args: &[&str]) -> Output {
    command(directory, args)
        .output()
        .expect("the binary starts")
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}{}",
        output.status,
        super::text(&output.stdout),
        super::text(&output.stderr)
    )
}

/// The JSON document of a command that succeeded.
fn document(output: &Output) -> Value {
    assert!(output.status.success(), "{}", rendered(output));
    serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|_| panic!("not JSON: {}", rendered(output)))
}

fn publish_args(to: &str) -> [&str; 6] {
    ["publish", "config", "--to", to, "--yes", "--json"]
}

fn publish(project: &Project, to: &str) -> Value {
    document(&clyote(&project.root, &publish_args(to)))
}

fn run_from(directory: &Path, location: &str) -> Output {
    clyote(
        directory,
        &["run", "orders", "--json", "--config-location", location],
    )
}

/// Each version and whether it is current.
fn versions(directory: &Path, location: &str) -> Vec<(u64, bool)> {
    let listed = document(&clyote(
        directory,
        &[
            "list",
            "config-versions",
            "--json",
            "--config-location",
            location,
        ],
    ));
    listed["versions"]
        .as_array()
        .expect("versions")
        .iter()
        .map(|version| {
            (
                version["version"].as_u64().expect("a number"),
                version["current"].as_bool().expect("a state"),
            )
        })
        .collect()
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn a_run_reads_one_version_while_another_is_published() {
    let port = server_port();
    let source = Source::start();
    let config = Schema::new("config_pinned", port);
    let data = Schema::new("data_pinned", port);
    let project = Project::new("pinned", &source.authority, &data);
    let location = address(port, "clyote_test", PASSWORD_VARIABLE, &config.name);
    let elsewhere = super::scratch("config-pinned-elsewhere");
    std::fs::write(
        project.root.join("settings.yaml"),
        "api_version: clyote/v1\nkind: settings\n",
    )
    .expect("write the settings");

    let first = publish(&project, &location);
    assert_eq!(first["status"], "published", "{first}");
    assert_eq!(first["version"], 1, "{first}");
    assert_eq!(first["compared_with"], Value::Null, "{first}");
    let again = publish(&project, &location);
    assert_eq!(again["status"], "unchanged", "{again}");
    assert_eq!(again["version"], 1, "{again}");

    let (heard, release) = source.hold_next();
    let mut run = command(
        &elsewhere,
        &["run", "orders", "--json", "--config-location", &location],
    )
    .spawn()
    .expect("the binary starts");
    if heard.recv_timeout(WAIT).is_err() {
        let _ = run.kill();
        let output = run.wait_with_output().expect("the run ends");
        panic!("the run did not reach the source: {}", rendered(&output));
    }
    project.edit("second");
    let planned = document(&clyote(
        &project.root,
        &["publish", "config", "--to", &location, "--plan", "--json"],
    ));
    assert_eq!(planned["status"], "planned", "{planned}");
    assert_eq!(planned["version"], Value::Null, "{planned}");
    assert_eq!(planned["compared_with"], 1, "{planned}");
    let second = publish(&project, &location);
    assert_eq!(second["version"], 2, "{second}");
    release.send(()).expect("the source waits");
    let report = document(&run.wait_with_output().expect("the run ends"));
    assert_eq!(report["status"], "succeeded", "{report}");
    assert_eq!(report["config"]["version"], 1, "{report}");
    assert_eq!(report["config"]["digest"], first["digest"], "{report}");

    // The next run reads the new one, and says where its config came from.
    let next = command(&elsewhere, &["run", "orders"])
        .env("CLYOTE_CONFIG_LOCATION", &location)
        .output()
        .expect("the binary starts");
    assert!(next.status.success(), "{}", rendered(&next));
    let said = super::text(&next.stderr);
    assert!(
        said.contains("Using config from postgres://") && said.contains("version 2"),
        "{said}"
    );
    assert!(!said.contains("password_secret"), "{said}");

    // The `settings.yaml` of the version is read beside its pipelines.
    let checked = document(&clyote(
        &elsewhere,
        &[
            "validate",
            "pipeline",
            "orders",
            "--json",
            "--config-location",
            &location,
        ],
    ));
    assert!(checked["settings"].is_object(), "{checked}");

    // An older version is made current again, from a folder with no project.
    let back = document(&clyote(
        &elsewhere,
        &[
            "publish",
            "config",
            "--to",
            &location,
            "--version",
            "1",
            "--yes",
            "--json",
        ],
    ));
    assert_eq!(back["status"], "published", "{back}");
    assert_eq!(versions(&elsewhere, &location), [(1, true), (2, false)]);
    let report = document(&run_from(&elsewhere, &location));
    assert_eq!(report["config"]["version"], 1, "{report}");
}

/// A Pipeline written as one file, `pipelines/orders.yaml`, is validated by a publication and run
/// by its name from the version.
#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn a_pipeline_written_as_one_file_is_published_and_run_by_its_name() {
    let port = server_port();
    let source = Source::start();
    let config = Schema::new("config_flat", port);
    let data = Schema::new("data_flat", port);
    let project = Project::new("flat", &source.authority, &data);
    let location = address(port, "clyote_test", PASSWORD_VARIABLE, &config.name);
    let elsewhere = super::scratch("config-flat-elsewhere");
    let file = project.root.join("pipelines/orders.yaml");
    std::fs::rename(project.pipeline(), &file).expect("move the pipeline");
    std::fs::remove_dir(project.root.join("pipelines/orders")).expect("remove its folder");
    let written = std::fs::read_to_string(&file).expect("read the pipeline");

    std::fs::write(&file, format!("{written}unknown_key: 1\n")).expect("write the pipeline");
    let refused = clyote(&project.root, &publish_args(&location));
    assert!(!refused.status.success(), "{}", rendered(&refused));
    assert!(
        rendered(&refused).contains("nothing was published"),
        "{}",
        rendered(&refused)
    );

    std::fs::write(&file, written).expect("write the pipeline");
    let published = publish(&project, &location);
    assert_eq!(published["version"], 1, "{published}");
    let report = document(&run_from(&elsewhere, &location));
    assert_eq!(report["status"], "succeeded", "{report}");
    assert_eq!(report["config"]["version"], 1, "{report}");
}

/// The publishers that wait for the lock `key`.
fn waiting(client: &mut postgres::Client, key: &str) -> i64 {
    client
        .query_one(
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted \
             AND objsubid = 1 AND ((classid::bigint << 32) | objid::bigint) = hashtextextended($1, 0)",
            &[&key],
        )
        .expect("read the locks")
        .get(0)
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn of_two_publishers_at_once_the_second_is_refused() {
    let port = server_port();
    let source = Source::start();
    let config = Schema::new("config_race", port);
    let data = Schema::new("data_race", port);
    let location = address(port, "clyote_test", PASSWORD_VARIABLE, &config.name);
    let one = Project::new("race-one", &source.authority, &data);
    assert_eq!(publish(&one, &location)["version"], 1);
    let two = Project::new("race-two", &source.authority, &data);
    one.edit("one");
    two.edit("two");

    // The lock a publication writes under, held here until both have read version 1.
    let key = format!("clyote:config:{}", config.name);
    let mut holder = connect(port);
    holder
        .execute("SELECT pg_advisory_lock(hashtextextended($1, 0))", &[&key])
        .expect("take the lock");
    let mut publishers: Vec<Child> = [&one, &two]
        .iter()
        .map(|project| {
            command(&project.root, &publish_args(&location))
                .spawn()
                .expect("the binary starts")
        })
        .collect();
    let mut watcher = connect(port);
    let started = Instant::now();
    while waiting(&mut watcher, &key) < 2 {
        if started.elapsed() > Duration::from_secs(25) {
            for publisher in &mut publishers {
                let _ = publisher.kill();
            }
            let outputs: Vec<String> = publishers
                .into_iter()
                .map(|publisher| rendered(&publisher.wait_with_output().expect("it ends")))
                .collect();
            panic!("the publishers did not wait for the lock: {outputs:?}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    holder
        .execute(
            "SELECT pg_advisory_unlock(hashtextextended($1, 0))",
            &[&key],
        )
        .expect("release the lock");

    let (won, lost): (Vec<Output>, Vec<Output>) = publishers
        .into_iter()
        .map(|publisher| publisher.wait_with_output().expect("it ends"))
        .partition(|output| output.status.success());
    assert_eq!((won.len(), lost.len()), (1, 1));
    assert_eq!(document(&won[0])["version"], 2);
    assert_eq!(lost[0].status.code(), Some(2), "{}", rendered(&lost[0]));
    let said = super::text(&lost[0].stderr);
    assert!(
        said.contains("CLY-CONFIG-VERSION-MOVED") && said.contains("version 2 of"),
        "{said}"
    );
    assert_eq!(versions(&one.root, &location), [(1, false), (2, true)]);
}

#[derive(Clone, Copy)]
enum Cut {
    /// Before the files of the version are written: the transaction never commits.
    BeforeCommit,
    /// After the server committed: its answer is lost.
    AfterCommit,
}

/// A forwarder in front of the server that can break one publication.
struct Proxy {
    port: u16,
    cut: Arc<Mutex<Option<Cut>>>,
    broken: Arc<AtomicUsize>,
}

impl Proxy {
    fn start(server: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("a proxy port");
        let port = listener.local_addr().expect("an address").port();
        let cut = Arc::new(Mutex::new(None));
        let broken = Arc::new(AtomicUsize::new(0));
        let (shared, count) = (Arc::clone(&cut), Arc::clone(&broken));
        // The threads end with the connections; the listener ends with the test process.
        std::thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let Ok(upstream) = TcpStream::connect(("127.0.0.1", server)) else {
                    continue;
                };
                forward(client, upstream, Arc::clone(&shared), Arc::clone(&count));
            }
        });
        Self { port, cut, broken }
    }

    fn arm(&self, cut: Cut) {
        *self.cut.lock().unwrap() = Some(cut);
    }
}

fn contains(bytes: &[u8], needle: &[u8]) -> bool {
    bytes.windows(needle.len()).any(|part| part == needle)
}

/// Carries one connection both ways until the armed cut is reached.
fn forward(
    client: TcpStream,
    upstream: TcpStream,
    cut: Arc<Mutex<Option<Cut>>>,
    broken: Arc<AtomicUsize>,
) {
    let drop_answer = Arc::new(AtomicBool::new(false));
    let (Ok(mut from_client), Ok(mut to_server)) = (client.try_clone(), upstream.try_clone())
    else {
        return;
    };
    let (flag, count) = (Arc::clone(&drop_answer), Arc::clone(&broken));
    std::thread::spawn(move || {
        let mut chunk = [0_u8; 65_536];
        let mut sent = Vec::new();
        let mut publishing = false;
        while let Ok(read) = from_client.read(&mut chunk) {
            if read == 0 {
                break;
            }
            sent.extend_from_slice(&chunk[..read]);
            {
                let mut armed = cut.lock().unwrap();
                match *armed {
                    Some(Cut::BeforeCommit)
                        if contains(&sent, b"config_files\" (version, path, digest, content)") =>
                    {
                        *armed = None;
                        count.fetch_add(1, Ordering::SeqCst);
                        let _ = from_client.shutdown(Shutdown::Both);
                        break;
                    }
                    Some(Cut::AfterCommit)
                        if publishing && contains(&chunk[..read], b"COMMIT\0") =>
                    {
                        *armed = None;
                        flag.store(true, Ordering::SeqCst);
                    }
                    _ => {}
                }
            }
            publishing |= contains(&sent, b"config_versions\" (version, digest, is_current)");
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
                // ReadyForQuery, outside a transaction: the commit has run.
                if answer.ends_with(&[b'Z', 0, 0, 0, 5, b'I']) {
                    broken.fetch_add(1, Ordering::SeqCst);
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

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn a_connection_lost_in_a_publication_leaves_a_whole_version_or_none() {
    let port = server_port();
    let source = Source::start();
    let config = Schema::new("config_lost", port);
    let data = Schema::new("data_lost", port);
    let project = Project::new("lost", &source.authority, &data);
    let proxy = Proxy::start(port);
    let through = address(proxy.port, "clyote_test", PASSWORD_VARIABLE, &config.name);
    let direct = address(port, "clyote_test", PASSWORD_VARIABLE, &config.name);
    assert_eq!(publish(&project, &through)["version"], 1);

    project.edit("second");
    proxy.arm(Cut::BeforeCommit);
    let output = clyote(&project.root, &publish_args(&through));
    assert_eq!(proxy.broken.load(Ordering::SeqCst), 1);
    assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
    assert!(
        super::text(&output.stderr).contains("CLY-CONFIG-STORE-UNAVAILABLE"),
        "{}",
        rendered(&output)
    );
    assert_eq!(versions(&project.root, &direct), [(1, true)]);

    // The commit ran and its answer was lost: the publication reads and says it was made.
    proxy.arm(Cut::AfterCommit);
    let report = publish(&project, &through);
    assert_eq!(proxy.broken.load(Ordering::SeqCst), 2);
    assert_eq!(report["status"], "published", "{report}");
    assert_eq!(report["version"], 2, "{report}");
    assert_eq!(versions(&project.root, &direct), [(1, false), (2, true)]);
    let files: i64 = connect(port)
        .query_one(
            &format!(
                "SELECT count(*) FROM \"{}\".config_files WHERE version = 2",
                config.name
            ),
            &[],
        )
        .expect("count the files")
        .get(0);
    assert_eq!(files, 2);
}

#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn a_reader_reads_without_write_access_and_a_publisher_needs_only_the_listed_rights() {
    let port = server_port();
    let source = Source::start();
    let config = Schema::new("config_rights", port);
    let data = Schema::new("data_rights", port);
    let project = Project::new("rights", &source.authority, &data);
    let owner = address(port, "clyote_test", PASSWORD_VARIABLE, &config.name);
    assert_eq!(publish(&project, &owner)["version"], 1);

    let reader = Role::new("config_reader", port);
    let publisher = Role::new("config_publisher", port);
    // The two lists of docs/operations/clyote-config-outside-image.md.
    connect(port)
        .batch_execute(&format!(
            "GRANT USAGE ON SCHEMA \"{schema}\" TO \"{reader}\";
             GRANT SELECT ON \"{schema}\".config_versions, \"{schema}\".config_files TO \"{reader}\";
             GRANT USAGE ON SCHEMA \"{schema}\" TO \"{publisher}\";
             GRANT SELECT, INSERT ON \"{schema}\".config_versions, \"{schema}\".config_files TO \"{publisher}\";
             GRANT UPDATE (is_current) ON \"{schema}\".config_versions TO \"{publisher}\";",
            schema = config.name,
            reader = reader.name,
            publisher = publisher.name,
        ))
        .expect("grant the rights");
    let reading = address(port, &reader.name, ROLE_VARIABLE, &config.name);
    let publishing = address(port, &publisher.name, ROLE_VARIABLE, &config.name);

    let elsewhere = super::scratch("config-rights-elsewhere");
    let report = document(&run_from(&elsewhere, &reading));
    assert_eq!(report["config"]["version"], 1, "{report}");
    assert_eq!(versions(&elsewhere, &reading), [(1, true)]);

    // The time of a version is UTC, whatever the time zone of the session.
    connect(port)
        .batch_execute(&format!(
            "ALTER ROLE \"{}\" SET TimeZone = 'Asia/Kolkata'",
            reader.name
        ))
        .expect("set the time zone of the role");
    let listed = document(&clyote(
        &elsewhere,
        &[
            "list",
            "config-versions",
            "--json",
            "--config-location",
            &reading,
        ],
    ));
    let said = listed["versions"][0]["published_at"]
        .as_str()
        .expect("a time");
    let published = chrono::DateTime::parse_from_rfc3339(said).expect("an RFC 3339 time");
    let age = chrono::Utc::now().signed_duration_since(published);
    assert!(age.num_minutes().abs() < 30, "{said}");
    project.edit("second");
    let refused = clyote(&project.root, &publish_args(&reading));
    assert_eq!(refused.status.code(), Some(2), "{}", rendered(&refused));
    let said = super::text(&refused.stderr);
    assert!(
        said.contains("CLY-CONFIG-STORE-UNAVAILABLE") && said.contains("GRANT"),
        "{said}"
    );
    assert_eq!(versions(&elsewhere, &reading), [(1, true)]);

    assert_eq!(publish(&project, &publishing)["version"], 2);
    let back = document(&clyote(
        &elsewhere,
        &[
            "publish",
            "config",
            "--to",
            &publishing,
            "--version",
            "1",
            "--yes",
            "--json",
        ],
    ));
    assert_eq!(back["status"], "published", "{back}");
    assert_eq!(versions(&elsewhere, &reading), [(1, true), (2, false)]);
}

/// A server that offers TLS with a certificate it signed itself, and says whether a client went on
/// past the handshake.
fn self_signed_server() -> (u16, Receiver<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    let port = listener.local_addr().expect("an address").port();
    let certificate =
        rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).expect("a certificate");
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der());
    let tls = Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certificate.cert.der().clone()], key.into())
        .expect("a server configuration"),
    );
    let (accepted, heard) = channel();
    std::thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let _ = stream.set_read_timeout(Some(WAIT));
            // SSLRequest, answered with `S`: TLS follows.
            let mut request = [0_u8; 8];
            if stream.read_exact(&mut request).is_err() || stream.write_all(b"S").is_err() {
                continue;
            }
            let Ok(mut session) = rustls::ServerConnection::new(Arc::clone(&tls)) else {
                continue;
            };
            let mut trusted = false;
            while session.is_handshaking() {
                if session.complete_io(&mut stream).is_err() {
                    break;
                }
            }
            if !session.is_handshaking() {
                // The handshake ends on the client's side: what it sends next says it went on.
                let mut byte = [0_u8; 1];
                trusted = rustls::Stream::new(&mut session, &mut stream)
                    .read(&mut byte)
                    .is_ok_and(|read| read > 0);
            }
            let _ = accepted.send(trusted);
        }
    });
    (port, heard)
}

#[test]
#[ignore = "run with the PostgreSQL tests: dev/scripts/test-postgres-local.sh"]
fn a_certificate_nobody_signed_is_refused() {
    let (port, heard) = self_signed_server();
    let directory = super::scratch("config-certificate");
    let location = format!(
        "postgres://127.0.0.1:{port}/clyote_test?username=clyote_test&password_secret=env:{PASSWORD_VARIABLE}"
    );
    let output = command(
        &directory,
        &["list", "config-versions", "--config-location", &location],
    )
    .env(PASSWORD_VARIABLE, "never-sent")
    .env_remove("SSL_CERT_FILE")
    .output()
    .expect("the binary starts");
    assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
    let said = super::text(&output.stderr);
    assert!(
        said.contains("CLY-CONFIG-STORE-UNAVAILABLE") && said.contains("certificate"),
        "{said}"
    );
    assert!(!said.contains("never-sent"), "{said}");
    assert!(
        !heard.recv_timeout(WAIT).expect("a client came"),
        "the client went on past a certificate nobody signed"
    );
}

#[test]
#[ignore = "run with the PostgreSQL tests: dev/scripts/test-postgres-local.sh"]
fn a_password_in_the_address_is_refused_before_anything_connects() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a port");
    listener.set_nonblocking(true).expect("a nonblocking port");
    let port = listener.local_addr().expect("an address").port();
    let directory = super::scratch("config-password");
    let inside = format!("postgres://clyote_test:s3cret-value@127.0.0.1:{port}/clyote_test");
    let parameter = format!(
        "postgres://127.0.0.1:{port}/clyote_test?username=clyote_test&password=s3cret-value"
    );
    for location in [&inside, &parameter] {
        for args in [
            &["list", "config-versions", "--config-location", location][..],
            &["publish", "config", "--to", location, "--yes"],
            &["run", "orders", "--config-location", location],
        ] {
            let output = clyote(&directory, args);
            assert_eq!(output.status.code(), Some(2), "{}", rendered(&output));
            let said = rendered(&output);
            assert!(said.contains("CLY-CONFIG-LOCATION-INVALID"), "{said}");
            assert!(!said.contains("s3cret-value"), "{said}");
        }
    }
    assert_eq!(
        listener.accept().expect_err("nothing connected").kind(),
        std::io::ErrorKind::WouldBlock
    );
}
