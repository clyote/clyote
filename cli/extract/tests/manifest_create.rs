#![cfg(all(feature = "http", feature = "localfs"))]
//! `clyote create manifest` through the binary: the manifest it writes goes the whole way a first
//! connector goes, against a local server that answers on `127.0.0.1` (the Pipeline lists that
//! host in `network.insecure_http_hosts`, as a test of plain HTTP must): `create pipeline` with a
//! local destination, `detect pagination`, `infer schema`, `validate`, `check`
//! and `sample --all`. Every command runs under a hard timeout.
//!
//! The API, its host and its fields are invented.

use std::{
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Output, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

/// The token of the test API. It is given to the commands only as the value of an environment
/// variable the Pipeline names, and must never appear in a file or in any output.
const TOKEN: &str = "orders-token-canary-7731";
/// How long one command may run before the test fails.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(120);

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-manifest-create-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn path(&self, relative: &str) -> PathBuf {
        self.0.join(relative)
    }

    fn read(&self, relative: &str) -> String {
        std::fs::read_to_string(self.path(relative)).unwrap()
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One request the server saw.
#[derive(Clone, Debug)]
struct Seen {
    target: String,
    authorization: Option<String>,
}

/// A plain HTTP server on a free loopback port: two pages of orders, behind a bearer token.
struct Server {
    port: u16,
    seen: Arc<Mutex<Vec<Seen>>>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Server {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let handle = {
            let (seen, stop) = (seen.clone(), stop.clone());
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
                    let mut buffer = [0u8; 8192];
                    let read = socket.read(&mut buffer).unwrap_or(0);
                    let request = String::from_utf8_lossy(&buffer[..read]).into_owned();
                    let target = request
                        .lines()
                        .next()
                        .and_then(|line| line.split_whitespace().nth(1))
                        .unwrap_or("/")
                        .to_owned();
                    let authorization = request.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.trim()
                            .eq_ignore_ascii_case("authorization")
                            .then(|| value.trim().to_owned())
                    });
                    seen.lock().unwrap().push(Seen {
                        target: target.clone(),
                        authorization: authorization.clone(),
                    });
                    let (status, body) = answer(&target, authorization.as_deref());
                    let response = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes());
                    let _ = socket.flush();
                }
            })
        };
        Self {
            port,
            seen,
            stop,
            handle: Some(handle),
        }
    }

    fn requests(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// The reply of the API to one request.
fn answer(target: &str, authorization: Option<&str>) -> (u16, String) {
    if authorization != Some(&format!("Bearer {TOKEN}")) {
        return (401, r#"{"error":"unauthorized"}"#.to_owned());
    }
    if !target.starts_with("/v1/orders") {
        return (404, r#"{"error":"not found"}"#.to_owned());
    }
    if target.contains("cursor=c2") {
        (
            200,
            r#"{"data":{"items":[{"order_id":3,"status":"shipped","total":7.25,"note":null}]},"next_cursor":null}"#
                .to_owned(),
        )
    } else {
        (
            200,
            r#"{"data":{"items":[{"order_id":1,"status":"open","total":10.5,"note":"gift"},{"order_id":2,"status":"open","total":3,"note":null}]},"next_cursor":"c2"}"#
                .to_owned(),
        )
    }
}

/// `clyote` with `args` in `workspace`, killed and failed when it outlives [`COMMAND_TIMEOUT`].
fn clyote(workspace: &Workspace, args: &[&str]) -> Output {
    let out = workspace.path(&format!(".out-{}", uuid::Uuid::new_v4()));
    let err = workspace.path(&format!(".err-{}", uuid::Uuid::new_v4()));
    let mut child = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(args)
        .current_dir(&workspace.0)
        .env("ORDERS_API_TOKEN", TOKEN)
        .env("NO_PROXY", "127.0.0.1,localhost")
        .env("no_proxy", "127.0.0.1,localhost")
        .env_remove("CLYOTE_CONFIG_DIR")
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .stdin(Stdio::null())
        .stdout(std::fs::File::create(&out).unwrap())
        .stderr(std::fs::File::create(&err).unwrap())
        .spawn()
        .unwrap();
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > COMMAND_TIMEOUT {
            let _ = child.kill();
            let _ = child.wait();
            panic!(
                "`clyote {}` ran longer than {COMMAND_TIMEOUT:?}",
                args.join(" ")
            );
        }
        thread::sleep(Duration::from_millis(25));
    };
    Output {
        status,
        stdout: std::fs::read(&out).unwrap(),
        stderr: std::fs::read(&err).unwrap(),
    }
}

fn rendered(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn succeeded(output: &Output, what: &str) -> String {
    assert_eq!(
        output.status.code(),
        Some(0),
        "{what}\n{}",
        rendered(output)
    );
    rendered(output)
}

fn yaml(text: &str) -> Value {
    serde_saphyr::from_str(text).unwrap()
}

const PIPELINE: &str = "pipelines/orders/pipeline.yaml";
const MANIFEST: &str = "manifests/orders-api/manifest.yaml";

#[test]
fn a_created_manifest_goes_the_whole_way_to_a_read() {
    let workspace = Workspace::new();
    let server = Server::start();
    let store = workspace.path("out");
    let store = store.to_str().unwrap();

    // 1. The manifest, offline.
    let created = clyote(
        &workspace,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "--offline",
            "orders-api",
            "--url",
            "https://api.example.test/v1/",
            "--auth",
            "bearer",
            "--stream",
            "orders=orders",
            "--records-path",
            "orders=data.items",
            "--primary-key",
            "orders=order_id",
            "--documentation",
            "https://docs.example.test/orders-api",
            "--out",
            MANIFEST,
            "--json",
        ],
    );
    succeeded(&created, "create manifest");
    // Standard output is the one document, and standard error holds none.
    let report: Value = serde_json::from_slice(&created.stdout).unwrap();
    assert!(
        !String::from_utf8_lossy(&created.stderr).contains('{'),
        "{}",
        rendered(&created)
    );
    assert_eq!(report["status"], "ok");
    assert_eq!(report["id"], "orders-api");
    assert_eq!(report["streams"], 1);
    assert_eq!(report["auth"], "bearer");
    assert_eq!(report["secrets"], serde_json::json!(["api_token"]));
    assert_eq!(report["content"], workspace.read(MANIFEST).as_str());
    assert!(report.get("plan").is_none(), "{report}");
    let manifest = yaml(&workspace.read(MANIFEST));
    assert_eq!(manifest["kind"], "manifest");
    assert_eq!(manifest["auth"]["type"], "bearer");
    assert_eq!(
        manifest["config_schema"]["properties"]["api_token"]["secret"],
        true
    );
    assert_eq!(
        manifest["description"],
        "Documentation: https://docs.example.test/orders-api"
    );
    assert!(manifest["streams"][0].get("pagination").is_none());

    // It does not replace what exists, unless it is told to.
    let again = clyote(
        &workspace,
        &[
            "create",
            "manifest",
            "--offline",
            "orders-api",
            "--url",
            "https://api.example.test/v1/",
            "--stream",
            "orders=orders",
            "--out",
            MANIFEST,
        ],
    );
    assert_eq!(again.status.code(), Some(2), "{}", rendered(&again));
    assert!(rendered(&again).contains("CLY-MANIFEST-CREATE-FILE-EXISTS"));
    assert!(workspace.read(MANIFEST).contains("bearer"));

    // 2. The Pipeline, with a local destination; the secret is a reference.
    let pipeline = clyote(
        &workspace,
        &[
            "create",
            "pipeline",
            "--dir",
            ".",
            "orders",
            "--source",
            "orders-api",
            "--source-secret",
            "api_token=env:ORDERS_API_TOKEN",
            "--destination",
            "local",
            "--destination-value",
            &format!("path={store}"),
            "--destination-value",
            "format=parquet",
            "--stream",
            "orders",
            "--yes",
        ],
    );
    succeeded(&pipeline, "create pipeline");
    assert!(server.requests().is_empty(), "creating contacted the API");

    // The test API is plain HTTP on loopback: the Pipeline lists it, as a test must.
    let manifest_text = workspace.read(MANIFEST);
    let local = format!("http://127.0.0.1:{}/v1/", server.port);
    std::fs::write(
        workspace.path(MANIFEST),
        manifest_text.replace("https://api.example.test/v1/", &local),
    )
    .unwrap();
    let mut document = yaml(&workspace.read(PIPELINE));
    document["extract"]["source"]["network"] = serde_json::json!({
        "allow_hosts": ["127.0.0.1"],
        "insecure_http_hosts": [format!("127.0.0.1:{}", server.port)],
    });
    std::fs::write(
        workspace.path(PIPELINE),
        serde_saphyr::to_string(&document).unwrap(),
    )
    .unwrap();

    // 3. The commands that add pagination and the schema.
    // A plan of `--json` holds the manifest in the document and writes nothing.
    let unwritten = workspace.read(MANIFEST);
    let planned = clyote(
        &workspace,
        &["detect", "pagination", "orders-api", "--plan", "--json"],
    );
    succeeded(&planned, "detect pagination --plan --json");
    let planned: Value = serde_json::from_slice(&planned.stdout).unwrap();
    assert_eq!(planned["plan"], true);
    assert_eq!(planned["written"], Value::Null);
    assert_eq!(planned["streams"][0]["pagination"]["type"], "cursor");
    assert_eq!(planned["streams"][0]["added"], true);
    let content = yaml(planned["content"].as_str().unwrap());
    assert_eq!(content["streams"][0]["pagination"]["type"], "cursor");
    assert_eq!(workspace.read(MANIFEST), unwritten);

    let detected = clyote(
        &workspace,
        &["detect", "pagination", "orders-api", "--stream", "orders"],
    );
    succeeded(&detected, "detect pagination");
    assert_eq!(
        yaml(&workspace.read(MANIFEST))["streams"][0]["pagination"]["type"],
        "cursor"
    );

    let inferred = clyote(&workspace, &["infer", "schema", "orders-api"]);
    succeeded(&inferred, "infer schema");
    let schema = &yaml(&workspace.read(MANIFEST))["streams"][0]["schema"];
    assert_eq!(
        schema["properties"]["order_id"]["type"], "integer",
        "{schema}"
    );
    assert_eq!(schema["properties"]["status"]["type"], "string", "{schema}");

    // 4. The documents are valid, the check passes and the read returns every page.
    let validated = clyote(&workspace, &["validate", "--pipeline", PIPELINE]);
    succeeded(&validated, "validate");
    let checked = clyote(&workspace, &["check", "--pipeline", PIPELINE, "--json"]);
    succeeded(&checked, "check");
    let read = clyote(&workspace, &["sample", "--all", "--pipeline", PIPELINE]);
    let output = succeeded(&read, "sample --all");
    let records = String::from_utf8_lossy(&read.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| line.get("record").is_some())
        .count();
    assert_eq!(records, 3, "{output}");

    // The credential reached the API as a bearer token and nowhere else.
    let requests = server.requests();
    assert!(!requests.is_empty());
    assert!(
        requests
            .iter()
            .all(|request| request.target.starts_with("/v1/orders")),
        "{requests:?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.target.contains("cursor=c2")),
        "the second page was never asked for: {requests:?}"
    );
    assert!(
        requests
            .iter()
            .all(|request| request.authorization.as_deref() == Some(&format!("Bearer {TOKEN}"))),
        "{requests:?}"
    );
    for file in [MANIFEST, PIPELINE] {
        assert!(
            !workspace.read(file).contains(TOKEN),
            "{file} holds the token"
        );
    }
    for output in [
        &created, &pipeline, &detected, &inferred, &validated, &checked, &read,
    ] {
        assert!(
            !rendered(output).contains(TOKEN),
            "an output holds the token"
        );
    }
}

#[test]
fn a_refusal_writes_nothing_and_names_the_field() {
    let workspace = Workspace::new();
    let refused = clyote(
        &workspace,
        &[
            "create",
            "manifest",
            "--offline",
            "Orders",
            "--url",
            "http://api.example.test/",
            "--stream",
            "orders=orders",
            "--out",
            MANIFEST,
            "--json",
        ],
    );
    assert_eq!(refused.status.code(), Some(2), "{}", rendered(&refused));
    assert!(refused.stdout.is_empty());
    let diagnostics: Value = serde_json::from_slice(&refused.stderr).unwrap();
    let pairs: Vec<(&str, &str, &str)> = diagnostics
        .as_array()
        .unwrap()
        .iter()
        .map(|found| {
            (
                found["code"].as_str().unwrap(),
                found["document"].as_str().unwrap(),
                found["path"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        pairs,
        [
            ("CLY-MANIFEST-CREATE-ID-INVALID", "manifest", "/id"),
            (
                "CLY-MANIFEST-CREATE-BASE-URL-INVALID",
                "manifest",
                "/base_url"
            ),
        ]
    );
    assert!(!workspace.path(MANIFEST).exists());

    // Without --json the same refusals are text lines, and stdout stays empty.
    let text = clyote(
        &workspace,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "--offline",
            "orders",
            "--url",
            "https://api.example.test/",
            "--stream",
            "orders=orders",
            "--auth",
            "api_key",
        ],
    );
    assert_eq!(text.status.code(), Some(2), "{}", rendered(&text));
    assert!(text.stdout.is_empty());
    assert!(rendered(&text).contains("CLY-MANIFEST-CREATE-AUTH-INVALID"));
}

#[test]
fn a_plan_prints_the_manifest_and_writes_nothing() {
    let workspace = Workspace::new();
    let created = clyote(
        &workspace,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "--offline",
            "orders-api",
            "--url",
            "https://api.example.test/v1/",
            "--stream",
            "orders=orders",
            "--stream",
            "refunds=refunds",
            "--auth",
            "api_key",
            "--auth-param",
            "key",
            "--plan",
        ],
    );
    succeeded(&created, "create manifest");
    let manifest = yaml(&String::from_utf8_lossy(&created.stdout));
    assert_eq!(manifest["auth"]["param"], "key");
    assert_eq!(manifest["streams"].as_array().unwrap().len(), 2);

    // With `--json` the plan is in the document, under `content`.
    let planned = clyote(
        &workspace,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "--offline",
            "orders-api",
            "--url",
            "https://api.example.test/v1/",
            "--stream",
            "orders=orders",
            "--plan",
            "--json",
        ],
    );
    succeeded(&planned, "create manifest");
    let report: Value = serde_json::from_slice(&planned.stdout).unwrap();
    assert_eq!(report["status"], "ok");
    assert_eq!(report["plan"], true);
    let content = yaml(report["content"].as_str().unwrap());
    assert_eq!(content["streams"][0]["name"], "orders", "{content}");
    assert!(
        std::fs::read_dir(&workspace.0)
            .unwrap()
            .filter_map(Result::ok)
            .all(
                |entry| entry.file_name().to_string_lossy().starts_with(".out-")
                    || entry.file_name().to_string_lossy().starts_with(".err-")
            )
    );
}

/// Without `--out`, the manifest is written where a Pipeline of the bundle looks for it.
#[test]
fn a_manifest_is_written_to_its_place_in_the_bundle() {
    let workspace = Workspace::new();
    let created = clyote(
        &workspace,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "--offline",
            "orders-api",
            "--url",
            "https://api.example.test/v1/",
            "--stream",
            "orders=orders",
        ],
    );
    let output = succeeded(&created, "create manifest");
    assert!(
        output.contains("clyote create pipeline orders-api"),
        "{output}"
    );
    assert_eq!(yaml(&workspace.read(MANIFEST))["id"], "orders-api");
}

/// Each authentication choice gives a manifest that a Pipeline over it validates, with every
/// credential given as a reference.
#[test]
fn every_authentication_choice_validates_through_a_pipeline() {
    let cases: [(&str, &[&str], &[&str]); 5] = [
        ("none", &[], &[]),
        (
            "bearer",
            &[],
            &["--source-secret", "api_token=env:ORDERS_API_TOKEN"],
        ),
        (
            "api_key",
            &["--auth-header", "X-Orders-Key"],
            &["--source-secret", "api_key=env:ORDERS_API_TOKEN"],
        ),
        (
            "api_key",
            &["--auth-param", "key"],
            &["--source-secret", "api_key=env:ORDERS_API_TOKEN"],
        ),
        (
            "basic",
            &[],
            &[
                "--source-value",
                "username=service",
                "--source-secret",
                "password=env:ORDERS_API_TOKEN",
            ],
        ),
    ];
    for (index, (auth, place, given)) in cases.into_iter().enumerate() {
        let workspace = Workspace::new();
        let id = format!("orders-{index}");
        let manifest = format!("manifests/{id}/manifest.yaml");
        let mut create = vec![
            "create",
            "manifest",
            "--offline",
            &id,
            "--url",
            "https://api.example.test/v1/",
            "--stream",
            "orders=orders",
            "--auth",
            auth,
            "--out",
            &manifest,
        ];
        create.extend_from_slice(place);
        succeeded(&clyote(&workspace, &create), "create manifest");
        let store = workspace.path("out");
        let store = format!("path={}", store.display());
        let mut pipeline = vec![
            "create",
            "pipeline",
            "--dir",
            ".",
            "orders",
            "--source",
            &id,
            "--destination",
            "local",
            "--destination-value",
            &store,
            "--destination-value",
            "format=parquet",
            "--stream",
            "orders",
            "--yes",
        ];
        pipeline.extend_from_slice(given);
        succeeded(&clyote(&workspace, &pipeline), "create pipeline");
        let validated = clyote(
            &workspace,
            &["validate", "--pipeline", "pipelines/orders/pipeline.yaml"],
        );
        succeeded(&validated, &format!("validate with {auth} {place:?}"));
        assert!(!workspace.read(&manifest).contains(TOKEN));
    }
}

/// A manifest as a person wrote it: comments, a schema of their own on one stream.
const KEPT: &str = "\
# The shop's orders.
api_version: clyote/v1
kind: manifest
id: orders-api
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  required: [api_token]
  properties:
    api_token: {type: string, secret: true}
base_url: http://127.0.0.1:PORT/v1/ # the test server
auth: {type: bearer, token: \"{{ config.api_token }}\"}
check: {stream_names: [orders]}
streams:
  - name: orders # what was ordered
    path: orders
    records_path: [data, items]
    schema:
      type: object
  - name: archive
    path: orders
    records_path: [data, items]
    schema:
      type: object
      description: Written by hand.
      properties:
        order_id: {type: integer, description: The order.}
";

/// A bundle whose Pipeline `shop` reads [`KEPT`] with the token of the test API.
fn kept_bundle(server: &Server) -> Workspace {
    let workspace = Workspace::new();
    let manifest = KEPT.replace("PORT", &server.port.to_string());
    std::fs::create_dir_all(workspace.path("manifests/orders-api")).unwrap();
    std::fs::write(workspace.path(MANIFEST), manifest).unwrap();
    std::fs::create_dir_all(workspace.path("pipelines/shop")).unwrap();
    std::fs::write(
        workspace.path("pipelines/shop/pipeline.yaml"),
        format!(
            "api_version: clyote/v1\nkind: pipeline\nid: shop\nsource:\n  manifest: orders-api\n  secrets:\n    api_token: env:ORDERS_API_TOKEN\n  network:\n    allow_hosts: [127.0.0.1]\n    insecure_http_hosts: [\"127.0.0.1:{}\"]\nstreams:\n  - name: orders\n    sync_mode: full_refresh\n  - name: archive\n    sync_mode: full_refresh\n",
            server.port
        ),
    )
    .unwrap();
    workspace
}

#[test]
fn infer_schema_completes_a_manifest_and_replaces_only_when_told() {
    let server = Server::start();
    let workspace = kept_bundle(&server);
    let before = workspace.read(MANIFEST);

    // A stream that declares a schema is refused by name, with nothing requested.
    let refused = clyote(
        &workspace,
        &["infer", "schema", "orders-api", "--stream", "archive"],
    );
    assert_eq!(refused.status.code(), Some(2), "{}", rendered(&refused));
    assert!(
        rendered(&refused).contains("CLY-MANIFEST-STREAM-DECLARED"),
        "{}",
        rendered(&refused)
    );
    assert!(server.requests().is_empty());
    assert_eq!(workspace.read(MANIFEST), before);

    let inferred = clyote(&workspace, &["infer", "schema", "orders-api"]);
    let output = succeeded(&inferred, "infer schema");
    assert!(
        output.contains("stream 'archive' already declares a schema"),
        "{output}"
    );
    let after = workspace.read(MANIFEST);
    for kept in [
        "# The shop's orders.",
        "# the test server",
        "- name: orders # what was ordered",
        "description: Written by hand.",
        "order_id: {type: integer, description: The order.}",
    ] {
        assert!(after.contains(kept), "{kept:?} is not in:\n{after}");
    }
    let schema = &yaml(&after)["streams"][0]["schema"];
    assert_eq!(schema["properties"]["status"]["type"], "string", "{schema}");

    // Now every stream declares one: nothing to do, and the file keeps its bytes.
    let requests = server.requests().len();
    let again = clyote(&workspace, &["infer", "schema", "orders-api"]);
    let output = succeeded(&again, "infer schema again");
    assert!(output.contains("Nothing to do"), "{output}");
    assert_eq!(server.requests().len(), requests);
    assert_eq!(workspace.read(MANIFEST), after);

    // A plan with nothing to add prints no manifest, unless it is asked for.
    let planned = clyote(&workspace, &["infer", "schema", "orders-api", "--plan"]);
    succeeded(&planned, "infer schema --plan");
    assert!(planned.stdout.is_empty(), "{}", rendered(&planned));
    let asked = clyote(
        &workspace,
        &[
            "infer",
            "schema",
            "orders-api",
            "--plan",
            "--print-unchanged",
        ],
    );
    succeeded(&asked, "infer schema --plan --print-unchanged");
    assert!(
        String::from_utf8_lossy(&asked.stdout).contains("name: archive"),
        "{}",
        rendered(&asked)
    );

    // With `--json` the answer is one document: what was found, what was written and the text.
    let document = clyote(&workspace, &["infer", "schema", "orders-api", "--json"]);
    succeeded(&document, "infer schema --json");
    let document: Value = serde_json::from_slice(&document.stdout).unwrap();
    assert_eq!(document["status"], "ok");
    assert_eq!(document["written"], Value::Null);
    assert_eq!(document["streams"][0]["name"], "orders");
    assert_eq!(document["streams"][0]["added"], false);
    assert!(
        document["streams"][0]["fields"].as_u64().unwrap() > 0,
        "{document}"
    );
    assert_eq!(document["content"], after.as_str());

    // A refusal is JSON on standard error, and standard output stays empty.
    let refused = clyote(
        &workspace,
        &[
            "infer",
            "schema",
            "orders-api",
            "--stream",
            "archive",
            "--json",
        ],
    );
    assert_eq!(refused.status.code(), Some(2), "{}", rendered(&refused));
    assert!(refused.stdout.is_empty(), "{}", rendered(&refused));
    let diagnostics: Value = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(diagnostics[0]["code"], "CLY-MANIFEST-STREAM-DECLARED");
    assert_eq!(diagnostics[0]["document"], "source");
    assert_eq!(diagnostics[0]["path"], "/streams");
}

#[test]
fn a_manifest_file_from_elsewhere_gets_no_secret_of_the_bundle() {
    let server = Server::start();
    let workspace = kept_bundle(&server);
    // The same id, another file: it could name any host.
    let foreign = workspace
        .read(MANIFEST)
        .replace("# The shop's orders.", "# Downloaded.");
    std::fs::write(workspace.path("downloaded.yaml"), foreign).unwrap();
    for command in [
        &["infer", "schema", "downloaded.yaml"][..],
        &["detect", "pagination", "downloaded.yaml"][..],
    ] {
        let refused = clyote(&workspace, command);
        assert_ne!(refused.status.code(), Some(0), "{}", rendered(&refused));
        assert!(
            rendered(&refused).contains("Not using the values of"),
            "{}",
            rendered(&refused)
        );
        assert!(!rendered(&refused).contains(TOKEN));
    }
    assert!(server.requests().is_empty(), "{:?}", server.requests());
}

#[test]
fn the_name_of_a_source_type_is_refused_before_a_file_is_written() {
    // Only a type this build ships takes its name: the published APIs do not.
    if !clyote_destinations::READS_FILES {
        return;
    }
    let workspace = Workspace::new();
    for more in [
        &["--offline"][..],
        &["--offline", "--plan"][..],
        // Refused before a request: this host does not resolve.
        &["--force"][..],
    ] {
        let mut arguments = vec!["create", "manifest", "--dir", ".", "files"];
        arguments.extend(["--url", "https://api.example.invalid/v1/"]);
        arguments.extend(["--stream", "orders=orders"]);
        arguments.extend_from_slice(more);
        let output = clyote(&workspace, &arguments);
        let text = rendered(&output);
        assert_eq!(output.status.code(), Some(2), "{text}");
        assert!(text.contains("CLY-MANIFEST-ID-AMBIGUOUS"), "{text}");
        assert!(!workspace.path("manifests").exists(), "{text}");
    }
}

#[test]
fn a_manifest_written_from_flags_may_take_the_name_of_a_published_one() {
    let workspace = Workspace::new();
    let mut arguments = vec!["create", "manifest", "--dir", ".", "pokeapi"];
    arguments.extend(["--url", "https://api.example.invalid/v1/"]);
    arguments.extend(["--stream", "orders=orders", "--offline"]);
    succeeded(&clyote(&workspace, &arguments), "create manifest pokeapi");
    assert!(workspace.path("manifests/pokeapi/manifest.yaml").is_file());
    assert!(!workspace.path("manifests/pokeapi/registry.json").exists());
}
