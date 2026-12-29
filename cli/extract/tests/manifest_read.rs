#![cfg(feature = "http")]
//! `clyote create manifest` reads the API before it writes: one command gives what `create
//! manifest --offline`, `detect pagination` and `detect schema` give in a row, a read that cannot
//! be made or fails leaves a draft, and the last line says what finishes it.
//!
//! The API is a TLS server on loopback, trusted through the test certificate hook of the binary.
//! The API, its host and its fields are invented.

use std::{
    io::{Read, Write},
    net::TcpListener,
    path::PathBuf,
    process::{Command, Output},
    sync::{Arc, Mutex},
};

use serde_json::{Value, json};

/// The token of the test API, given only as the value of an environment variable.
const TOKEN: &str = "read-token-canary-4418";
const MANIFEST: &str = "manifests/orders/manifest.yaml";

struct Workspace(PathBuf);

impl Workspace {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("clyote-manifest-read-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn manifest(&self) -> Value {
        yaml(&std::fs::read(self.0.join(MANIFEST)).unwrap())
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn yaml(bytes: &[u8]) -> Value {
    serde_saphyr::from_slice(bytes).unwrap()
}

/// One request the server saw: its target and its `Authorization` header.
type Seen = Arc<Mutex<Vec<(String, Option<String>)>>>;

/// A document that says an endpoint answers a list, where the API answers an object that holds it:
/// the records are taken from the page, which is said, and the pagination found leaves no gap.
#[test]
fn a_page_that_holds_the_list_of_the_document_elsewhere_wins() {
    let api = Api::start();
    let workspace = Workspace::new();
    let order = json!({
        "type": "object",
        "properties": {"order_id": {"type": "integer"}, "status": {"type": "string"}}
    });
    let list = json!({"type": "array", "items": order});
    let responses = json!({
        "200": {"description": "ok", "content": {"application/json": {"schema": list}}}
    });
    let document = json!({
        "openapi": "3.0.3",
        "info": {"title": "Orders", "version": "1.0.0"},
        "servers": [{"url": api.url()}],
        "paths": {"/orders": {"get": {"responses": responses}}}
    });
    std::fs::write(workspace.0.join("orders.json"), document.to_string()).unwrap();
    let text = told(&api.run(
        &workspace,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "orders",
            "--from-openapi",
            "orders.json",
        ],
    ));
    assert!(text.contains("has them under `results`"), "{text}");
    assert!(!text.contains("openapi gap: pagination"), "{text}");
    let written =
        std::fs::read_to_string(workspace.0.join("manifests/orders/manifest.yaml")).unwrap();
    assert!(!written.contains("# GAP: pagination"), "{written}");
    assert!(written.contains("# GAP: cursor_sync"), "{written}");
    let stream = workspace.manifest()["streams"][0].clone();
    assert_eq!(stream["records_path"], json!(["results"]));
    assert_eq!(stream["pagination"]["type"], "next_url");
}

/// Two pages of orders under `/v1/orders`, the same behind a bearer token under `/v1/private`, and
/// a response with two lists under `/v1/two`. `/v1/unknown-charset` is a page that names a charset
/// nothing knows.
struct Api {
    port: u16,
    seen: Seen,
    certificate: Workspace,
}

impl Api {
    fn start() -> Self {
        let certificate = Workspace::new();
        let signed = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        std::fs::write(certificate.0.join("ca.pem"), signed.cert.pem()).unwrap();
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
        let seen: Seen = Arc::default();
        let requests = seen.clone();
        // The thread ends with the test process.
        std::thread::spawn(move || {
            for socket in listener.incoming().flatten() {
                let mut tls = rustls::StreamOwned::new(
                    rustls::ServerConnection::new(config.clone()).unwrap(),
                    socket,
                );
                let mut request = Vec::new();
                let mut byte = [0; 1];
                while !request.ends_with(b"\r\n\r\n") && request.len() < 16_384 {
                    if tls.read_exact(&mut byte).is_err() {
                        break;
                    }
                    request.push(byte[0]);
                }
                let request = String::from_utf8_lossy(&request).into_owned();
                let target = request.split_whitespace().nth(1).unwrap_or("/").to_owned();
                let authorization = request.lines().find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.trim()
                        .eq_ignore_ascii_case("authorization")
                        .then(|| value.trim().to_owned())
                });
                requests
                    .lock()
                    .unwrap()
                    .push((target.clone(), authorization.clone()));
                let (status, body) = answer(port, &target, authorization.as_deref());
                let content_type = if target.starts_with("/v1/unknown-charset") {
                    "text/html; charset=no-such"
                } else {
                    "application/json"
                };
                let _ = write!(
                    tls,
                    "HTTP/1.1 {status} X\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = tls.flush();
            }
        });
        Self {
            port,
            seen,
            certificate,
        }
    }

    fn url(&self) -> String {
        format!("https://localhost:{}/v1/", self.port)
    }

    fn requests(&self) -> Vec<(String, Option<String>)> {
        self.seen.lock().unwrap().clone()
    }

    /// `clyote` with `args` in `workspace`, trusting this server.
    fn run(&self, workspace: &Workspace, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(args)
            .current_dir(&workspace.0)
            .env("CLYOTE_TEST_CA_CERT", self.certificate.0.join("ca.pem"))
            .env("ORDERS_API_TOKEN", TOKEN)
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("no_proxy", "127.0.0.1,localhost")
            .env_remove("CLYOTE_CONFIG_DIR")
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_LOG_LEVEL")
            .env_remove("CLYOTE_QUIET")
            .output()
            .unwrap()
    }

    /// `create manifest orders` of the list at `path`.
    fn create(&self, workspace: &Workspace, stream: &str, extra: &[&str]) -> Output {
        let url = self.url();
        let mut args = vec![
            "create", "manifest", "--dir", ".", "orders", "--url", &url, "--stream", stream,
        ];
        args.extend_from_slice(extra);
        self.run(workspace, &args)
    }
}

fn answer(port: u16, target: &str, authorization: Option<&str>) -> (u16, String) {
    if target.starts_with("/v1/private") && authorization != Some(&format!("Bearer {TOKEN}")) {
        return (401, r#"{"error":"unauthorized"}"#.to_owned());
    }
    let path = target.split('?').next().unwrap_or_default();
    match path {
        "/v1/orders" | "/v1/private" if target.contains("page=2") => (
            200,
            r#"{"results":[{"order_id":3,"status":"paid"}],"next":null}"#.to_owned(),
        ),
        "/v1/orders" | "/v1/private" => (
            200,
            format!(
                r#"{{"results":[{{"order_id":1,"status":"open"}},{{"order_id":2,"status":"paid"}}],"next":"https://localhost:{port}{path}?page=2"}}"#
            ),
        ),
        "/v1/guide" | "/v1/unknown-charset" => (
            200,
            "<!doctype html><html><body><h1>Guide</h1><p>Read me.</p></body></html>".to_owned(),
        ),
        "/v1/two" => (
            200,
            r#"{"open":[{"order_id":1}],"closed":[{"order_id":2}]}"#.to_owned(),
        ),
        _ => (404, r#"{"error":"not found"}"#.to_owned()),
    }
}

/// Standard error of a command that ended with exit code 0.
fn told(output: &Output) -> String {
    let text = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(output.status.code(), Some(0), "{text}");
    assert!(!text.contains(TOKEN), "{text}");
    text
}

fn last(text: &str) -> &str {
    text.lines().last().unwrap_or_default()
}

/// Nothing but the manifest is in its folder.
fn alone(workspace: &Workspace) {
    let names: Vec<_> = std::fs::read_dir(workspace.0.join("manifests/orders"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names, [std::ffi::OsString::from("manifest.yaml")]);
}

#[test]
fn one_command_gives_the_manifest_of_the_three_in_a_row() {
    let api = Api::start();
    let one = Workspace::new();
    let text = told(&api.create(&one, "orders=orders", &[]));
    for line in [
        "Reading one page of stream orders",
        "The records are under `results`",
        "Looking for the pagination of stream orders",
        "detected pagination 'body next URL' for stream 'orders'",
        "Inferring the schema of stream orders",
        "inferred schema for stream 'orders'",
    ] {
        assert!(text.contains(line), "{line}: {text}");
    }
    assert_eq!(
        last(&text),
        "Wrote manifests/orders/manifest.yaml. Next: run `clyote create pipeline orders --source orders`."
    );
    alone(&one);

    let three = Workspace::new();
    told(&api.create(&three, "orders=orders", &["--offline"]));
    told(&api.run(&three, &["detect", "pagination", "orders"]));
    told(&api.run(&three, &["infer", "schema", "orders"]));

    let manifest = one.manifest();
    assert_eq!(manifest, three.manifest());
    assert_eq!(manifest["streams"][0]["records_path"], json!(["results"]));
    assert_eq!(manifest["streams"][0]["pagination"]["type"], "next_url");
    assert!(manifest["streams"][0]["schema"]["properties"]["status"].is_object());
}

#[test]
fn offline_sends_no_request() {
    let api = Api::start();
    let workspace = Workspace::new();
    let text = told(&api.create(&workspace, "orders=orders", &["--offline"]));
    assert!(api.requests().is_empty(), "{:?}", api.requests());
    assert!(text.contains("detect pagination source orders"), "{text}");
    assert!(
        workspace.manifest()["streams"][0]
            .get("pagination")
            .is_none()
    );
}

#[test]
fn a_secret_without_its_reference_sends_nothing_and_names_the_commands() {
    let api = Api::start();
    let workspace = Workspace::new();
    let text = told(&api.create(&workspace, "orders=private", &["--auth", "bearer"]));
    assert!(api.requests().is_empty(), "{:?}", api.requests());
    assert_eq!(
        last(&text),
        "Wrote manifests/orders/manifest.yaml as a draft. The API was not read, for want of api_token: finish it with `clyote detect pagination source orders --source-secret api_token=env:VARIABLE` and `clyote detect schema source orders --source-secret api_token=env:VARIABLE`."
    );
    assert!(
        workspace.manifest()["streams"][0]
            .get("pagination")
            .is_none()
    );

    // With the reference given, those commands finish it.
    let secret = "api_token=env:ORDERS_API_TOKEN";
    for command in [["detect", "pagination"], ["infer", "schema"]] {
        told(&api.run(
            &workspace,
            &[command[0], command[1], "orders", "--source-secret", secret],
        ));
    }
    assert_eq!(
        workspace.manifest()["streams"][0]["pagination"]["type"],
        "next_url"
    );
}

#[test]
fn with_the_reference_the_api_is_read_and_the_report_says_what_was_found() {
    let api = Api::start();
    let workspace = Workspace::new();
    let output = api.create(
        &workspace,
        "orders=private",
        &[
            "--auth",
            "bearer",
            "--source-secret",
            "api_token=env:ORDERS_API_TOKEN",
            "--json",
        ],
    );
    assert_eq!(told(&output), "");
    // Standard output is the report alone.
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["status"], "ok");
    assert_eq!(report["secrets"], json!(["api_token"]));
    assert_eq!(
        report["looked_at"],
        json!([{"stream": "orders", "records_path": ["results"], "pagination": "next_url",
                "schema": 2, "problems": []}])
    );
    let requests = api.requests();
    assert!(!requests.is_empty());
    let bearer = format!("Bearer {TOKEN}");
    assert!(
        requests
            .iter()
            .all(|(_, authorization)| authorization.as_deref() == Some(&bearer)),
        "{requests:?}"
    );
    let written = std::fs::read_to_string(workspace.0.join(MANIFEST)).unwrap();
    assert!(!written.contains(TOKEN));
}

#[test]
fn an_api_that_does_not_answer_leaves_a_draft() {
    let api = Api::start();
    let workspace = Workspace::new();
    // Nothing listens on port 1.
    let text = told(&api.run(
        &workspace,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "orders",
            "--url",
            "https://127.0.0.1:1/v1/",
            "--stream",
            "orders=orders",
        ],
    ));
    assert!(text.contains("Stream orders was not read: CLY-"), "{text}");
    assert_eq!(
        last(&text),
        "Wrote manifests/orders/manifest.yaml as a draft. Finish it with `clyote detect pagination source orders` and `clyote detect schema source orders`."
    );
    assert_eq!(workspace.manifest()["id"], "orders");
    alone(&workspace);
}

#[test]
fn several_lists_leave_a_draft_that_names_them() {
    let api = Api::start();
    let workspace = Workspace::new();
    let text = told(&api.create(&workspace, "orders=two", &[]));
    assert!(text.contains("CLY-VALUE-REQUIRED"), "{text}");
    assert!(
        text.contains("holds several lists (closed, open)"),
        "{text}"
    );
    assert_eq!(
        last(&text),
        "Wrote manifests/orders/manifest.yaml as a draft. Say which list holds the records: run this again with `--records-path orders=FIELD --force`."
    );
    let stream = workspace.manifest()["streams"][0].clone();
    assert!(stream.get("records_path").is_none(), "{stream}");
    assert_eq!(stream["schema"], json!({"type": "object"}));
}

#[test]
fn a_target_that_exists_is_refused_before_any_request() {
    let api = Api::start();
    let workspace = Workspace::new();
    std::fs::create_dir_all(workspace.0.join("manifests/orders")).unwrap();
    std::fs::write(workspace.0.join(MANIFEST), "kept").unwrap();
    let refused = api.create(&workspace, "orders=orders", &[]);
    let text = String::from_utf8_lossy(&refused.stderr);
    assert_eq!(refused.status.code(), Some(2), "{text}");
    assert!(text.contains("CLY-MANIFEST-CREATE-FILE-EXISTS"), "{text}");
    assert!(api.requests().is_empty(), "{:?}", api.requests());
    assert_eq!(
        std::fs::read_to_string(workspace.0.join(MANIFEST)).unwrap(),
        "kept"
    );
}

#[test]
fn a_plan_reads_the_api_and_writes_nothing() {
    let api = Api::start();
    let workspace = Workspace::new();
    let planned = api.create(&workspace, "orders=orders", &["--plan"]);
    told(&planned);
    assert_eq!(
        yaml(&planned.stdout)["streams"][0]["pagination"]["type"],
        "next_url"
    );
    assert!(!workspace.0.join("manifests").exists());
}

#[test]
fn what_an_openapi_document_declares_is_kept() {
    let api = Api::start();
    let workspace = Workspace::new();
    // `note` is in no response: a schema inferred from them would lose it.
    let order = json!({
        "type": "object",
        "properties": {"order_id": {"type": "integer"}, "note": {"type": "string"}}
    });
    let page = json!({
        "type": "object",
        "properties": {
            "results": {"type": "array", "items": order},
            "next": {"type": "string"}
        }
    });
    let responses = json!({
        "200": {"description": "ok", "content": {"application/json": {"schema": page}}}
    });
    let document = json!({
        "openapi": "3.0.3",
        "info": {"title": "Orders", "version": "1.0.0"},
        "servers": [{"url": api.url()}],
        "paths": {"/orders": {"get": {"responses": responses}}}
    });
    std::fs::write(workspace.0.join("orders.json"), document.to_string()).unwrap();
    told(&api.run(
        &workspace,
        &[
            "create",
            "manifest",
            "--dir",
            ".",
            "orders",
            "--from-openapi",
            "orders.json",
        ],
    ));
    let stream = workspace.manifest()["streams"][0].clone();
    assert_eq!(stream["records_path"], json!(["results"]));
    assert_eq!(stream["pagination"]["type"], "next_url");
    assert!(
        stream["schema"]["properties"]["note"].is_object(),
        "{stream}"
    );
    assert!(stream["schema"]["properties"].get("status").is_none());
}

/// A web page is read whole: the draft says `decoder: text` and its one column, and `detect schema`
/// writes the same over a draft made without reading, which is what finds it over MCP.
#[test]
fn a_web_page_is_written_with_the_text_decoder() {
    let api = Api::start();
    let read = Workspace::new();
    let text = told(&api.create(&read, "guide=guide", &[]));
    assert!(
        text.contains("is an HTML page, not JSON: it is read with `decoder: text`"),
        "{text}"
    );
    assert_eq!(
        last(&text),
        "Wrote manifests/orders/manifest.yaml. Next: run `clyote create pipeline orders --source orders`."
    );
    let stream = read.manifest()["streams"][0].clone();
    assert_eq!(stream["decoder"], "text");
    assert_eq!(stream["schema"]["required"], json!(["text"]));
    assert!(stream.get("pagination").is_none());

    let detected = Workspace::new();
    told(&api.create(&detected, "guide=guide", &["--offline"]));
    let text = told(&api.run(&detected, &["detect", "schema", "source", "orders"]));
    let stream = detected.manifest()["streams"][0].clone();
    assert_eq!(stream["decoder"], "text", "{text}");
    assert_eq!(
        stream["schema"]["properties"]["text"]["type"], "string",
        "{text}"
    );
}

/// A web page that a run could not read is said when the draft is written: the draft still says
/// `decoder: text`.
#[test]
fn a_web_page_that_is_no_text_of_its_charset_leaves_a_draft_that_says_why() {
    let api = Api::start();
    let workspace = Workspace::new();
    let text = told(&api.create(&workspace, "guide=unknown-charset", &[]));
    assert!(
        text.contains("Stream guide was not read: CLY-EXECUTION-TEXT-ENCODING"),
        "{text}"
    );
    assert!(last(&text).contains(" as a draft. "), "{text}");
    assert_eq!(workspace.manifest()["streams"][0]["decoder"], "text");
}
