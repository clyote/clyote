//! `write` on `create_manifest`, `detect_pagination` and `detect_schema`, over stdio with the real
//! `clyote`: the command writes its own file, only where effects are allowed, and an agent with no
//! file tools goes from an API to a run.
//!
//! This module is part of `stdio.rs`: it uses the `Session` of the stdio tests. The API is a TLS
//! server on loopback, which `clyote` trusts through the test certificate variable of its debug
//! builds.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};

use super::result_shapes::Shapes;
use super::source::{BEARER_TOKEN, MockSource};
use super::{
    Session, assert_no_credential, audit_lines, codes, install, manifest_file, scenario_dir, write,
};

/// The variable that holds the API's token.
const TOKEN: &str = "ORDERS_TOKEN";

const WRITTEN_TOOLS: &[&str] = &["create_source", "detect_pagination", "detect_schema"];

/// The file of the manifest `orders-api`, under the working directory.
const ORDERS: &str = "manifests/orders-api/manifest.yaml";

/// A TLS API on loopback: a list of three orders in two pages, the second named by the body of the
/// first. A request without the bearer token is refused.
pub(super) struct Api {
    pub(super) base_url: String,
    pub(super) certificate: String,
    requests: Arc<AtomicUsize>,
}

impl Api {
    /// The certificate goes into `dir`, which is not the working directory of a server.
    pub(super) fn start(dir: &Path) -> Self {
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let pem = dir.join("ca.pem");
        std::fs::write(&pem, certificate.cert.pem()).unwrap();
        let key =
            rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der());
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![certificate.cert.der().clone()], key.into())
            .unwrap(),
        );
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let base_url = format!("https://localhost:{port}/v1/");
        let requests = Arc::new(AtomicUsize::new(0));
        let (counted, base) = (requests.clone(), base_url.clone());
        // The threads end with the test process.
        std::thread::spawn(move || {
            for socket in listener.incoming().flatten() {
                let (config, counted, base) = (config.clone(), counted.clone(), base.clone());
                std::thread::spawn(move || {
                    let mut tls = rustls::StreamOwned::new(
                        rustls::ServerConnection::new(config).unwrap(),
                        socket,
                    );
                    let mut request = Vec::new();
                    let mut byte = [0; 1];
                    while !request.ends_with(b"\r\n\r\n") && request.len() < 16_384 {
                        if tls.read_exact(&mut byte).is_err() {
                            return;
                        }
                        request.push(byte[0]);
                    }
                    counted.fetch_add(1, Ordering::SeqCst);
                    let request = String::from_utf8_lossy(&request).to_ascii_lowercase();
                    let token = format!("authorization: bearer {BEARER_TOKEN}");
                    // The one address that asks for no token: a web page.
                    if request.lines().next().unwrap_or("").contains("/v1/guide ") {
                        let page = "<!doctype html><html><body><h1>Guide</h1></body></html>";
                        let _ = write!(
                            tls,
                            "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{page}",
                            page.len()
                        );
                        let _ = tls.flush();
                        return;
                    }
                    let (status, body) = if !request.contains(&token.to_ascii_lowercase()) {
                        ("401 Unauthorized", json!({"error": "unauthorized"}))
                    } else if request.lines().next().unwrap_or("").contains("page=2") {
                        ("200 OK", json!({"data": [{"id": 3, "status": "open"}]}))
                    } else {
                        (
                            "200 OK",
                            json!({
                                "data": [{"id": 1, "status": "open"}, {"id": 2, "status": "paid"}],
                                "next": format!("{base}orders?page=2"),
                            }),
                        )
                    };
                    let body = body.to_string();
                    let _ = write!(
                        tls,
                        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = tls.flush();
                });
            }
        });
        Self {
            base_url,
            certificate: pem.display().to_string(),
            requests,
        }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    /// A server in `dir/work` that reaches this API and holds its token.
    fn session(&self, dir: &Path, options: &[&str]) -> Session {
        let mut all = vec!["--secret-env", TOKEN, "--pass-env", "CLYOTE_TEST_CA_CERT"];
        all.extend_from_slice(options);
        let envs = [
            (TOKEN, BEARER_TOKEN),
            ("CLYOTE_TEST_CA_CERT", self.certificate.as_str()),
        ];
        Session::start(dir, &all, &envs)
    }

    /// The arguments of `create_manifest` for this API.
    fn manifest_arguments(&self) -> Value {
        json!({
            "name": "orders-api",
            "url": self.base_url,
            "stream": ["orders=orders"],
            "primary_key": ["orders=id"],
            "auth": "bearer",
        })
    }
}

/// `arguments` and the keys of `more`.
fn with(arguments: &Value, more: Value) -> Value {
    let mut all = arguments.as_object().unwrap().clone();
    all.extend(more.as_object().unwrap().clone());
    Value::Object(all)
}

#[track_caller]
fn text(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

#[track_caller]
fn succeeded(result: &Value) -> &Value {
    assert_eq!(result["isError"], false, "{result}");
    &result["structuredContent"]
}

/// The effect of each line the audit log `path` has for `tool`.
fn effects(path: &Path, tool: &str) -> Vec<String> {
    audit_lines(path)
        .iter()
        .filter(|line| line["tool"] == tool)
        .map(|line| line["effect"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn audit_log(dir: &Path) -> (PathBuf, String) {
    let path = dir.join("write-audit.jsonl");
    let shown = path.display().to_string();
    (path, shown)
}

#[test]
fn create_manifest_writes_the_file_only_when_asked() {
    let dir = scenario_dir("write-create");
    let work = dir.join("work");
    write(&work, "orders-openapi.json", super::ORDERS_OPENAPI);
    let arguments = json!({"name": "orders-api", "from_openapi": "orders-openapi.json"});
    let file = work.join(ORDERS);

    let mut read_only = Session::start(&dir, &[], &[]);
    let refused = read_only.call("create_source", with(&arguments, json!({"write": true})));
    assert_eq!(codes(&refused), ["CLY-MCP-EFFECTS-DISABLED"], "{refused}");
    assert!(!work.join("manifests").exists());
    let planned = read_only.call(
        "create_source",
        with(&arguments, json!({"write": true, "plan": true})),
    );
    let planned = succeeded(&planned);
    assert_eq!(planned["would_write"], ORDERS, "{planned}");
    let next = planned["next"].as_str().unwrap();
    assert!(next.contains("writes no file"), "{next}");
    assert!(!work.join("manifests").exists());
    read_only.finish();

    let (log, log_path) = audit_log(&dir);
    let mut session = Session::start(&dir, &["--allow-effects", "--audit-log", &log_path], &[]);
    let shapes = Shapes::of(&mut session);
    let answered = session.call("create_source", arguments.clone());
    let answered = succeeded(&answered);
    assert!(answered.get("written").is_none(), "{answered}");
    assert!(answered.get("would_write").is_none(), "{answered}");
    assert!(!work.join("manifests").exists());
    let planned = session.call(
        "create_source",
        with(&arguments, json!({"write": true, "plan": true})),
    );
    assert_eq!(succeeded(&planned)["would_write"], ORDERS, "{planned}");
    assert!(!work.join("manifests").exists());

    let written = session.call("create_source", with(&arguments, json!({"write": true})));
    shapes.assert_success(WRITTEN_TOOLS, "create_source", &written);
    let body = succeeded(&written);
    assert_eq!(body["written"], ORDERS, "{body}");
    assert_eq!(body["manifest"].as_str(), Some(text(&file).as_str()));
    let next = body["next"].as_str().unwrap();
    assert!(next.contains("detect_pagination"), "{next}");
    assert!(!next.contains("Save"), "{next}");

    // A file that exists is replaced only with `force`, as the command does.
    let before = format!("# kept by hand\n{}", text(&file));
    std::fs::write(&file, &before).unwrap();
    let refused = session.call("create_source", with(&arguments, json!({"write": true})));
    assert_eq!(refused["isError"], true, "{refused}");
    assert!(
        codes(&refused).contains(&"CLY-MANIFEST-CREATE-FILE-EXISTS".to_owned()),
        "{refused}"
    );
    assert!(refused["structuredContent"].get("written").is_none());
    assert_eq!(text(&file), before);
    let replaced = session.call(
        "create_source",
        with(
            &arguments,
            json!({"write": true, "force": true, "url": "https://other.example.test/v2/"}),
        ),
    );
    assert_eq!(succeeded(&replaced)["written"], ORDERS, "{replaced}");
    assert!(text(&file).contains("https://other.example.test/v2/"));

    // A link that leaves the working directory is not written through.
    std::os::unix::fs::symlink(dir.join("outside"), work.join("manifests/linked")).unwrap();
    let refused = session.call(
        "create_source",
        with(&arguments, json!({"name": "linked", "write": true})),
    );
    assert_eq!(
        codes(&refused),
        ["CLY-MCP-PATH-OUTSIDE-WORKDIR"],
        "{refused}"
    );
    assert_eq!(std::fs::read_dir(dir.join("outside")).unwrap().count(), 0);
    session.finish();

    assert_eq!(
        effects(&log, "create_source"),
        [
            "none",
            "none",
            "writes_files",
            "writes_files",
            "writes_files",
            "writes_files"
        ]
    );
}

#[test]
fn a_manifest_that_a_listed_pipeline_reads_is_not_replaced() {
    let dir = scenario_dir("write-listed");
    let work = dir.join("work");
    let source = MockSource::start();
    install(&work, "native", &source);
    let own = work.join(manifest_file("native"));
    let before = text(&own);
    let mut session = Session::start(
        &dir,
        &[
            "--allow-effects",
            "--allow-pipeline",
            "pipelines/pipeline.yaml",
        ],
        &[],
    );
    let arguments = json!({
        "name": "fase1-items",
        "url": "https://other.example.test/",
        "stream": ["items=items"],
        "write": true,
        "force": true,
    });
    let refused = session.call("create_source", arguments.clone());
    assert_eq!(codes(&refused), ["CLY-MCP-NOT-ALLOWED"], "{refused}");
    assert_eq!(text(&own), before);
    // Nor by the published manifest of the same name: refused before anything is downloaded.
    let published = session.call(
        "create_source",
        json!({"name": "fase1-items", "from_registry": true, "force": true}),
    );
    assert_eq!(codes(&published), ["CLY-MCP-NOT-ALLOWED"], "{published}");
    assert_eq!(text(&own), before);
    let other = session.call("create_source", with(&arguments, json!({"name": "other"})));
    assert_eq!(
        succeeded(&other)["written"],
        "manifests/other/manifest.yaml",
        "{other}"
    );
    session.finish();
}

#[test]
fn detect_pagination_and_infer_schema_write_the_manifest_they_read() {
    let dir = scenario_dir("write-complete");
    let work = dir.join("work");
    let api = Api::start(&dir);
    let file = work.join(ORDERS);
    let secret = json!([format!("api_token=env:{TOKEN}")]);
    let arguments = json!({"manifest": ORDERS, "source_secret": secret});

    let (log, log_path) = audit_log(&dir);
    let mut session = api.session(&dir, &["--allow-effects", "--audit-log", &log_path]);
    let shapes = Shapes::of(&mut session);
    let created = session.call(
        "create_source",
        with(&api.manifest_arguments(), json!({"write": true})),
    );
    succeeded(&created);
    let mut draft = text(&file);
    draft = draft.replacen("streams:\n", "# kept by hand\nstreams:\n", 1);
    std::fs::write(&file, &draft).unwrap();

    let mut read_only = api.session(&dir, &[]);
    for tool in ["detect_pagination", "detect_schema"] {
        let refused = read_only.call(tool, with(&arguments, json!({"write": true})));
        assert_eq!(codes(&refused), ["CLY-MCP-EFFECTS-DISABLED"], "{refused}");
    }
    assert_eq!(api.requests(), 0, "a refused call sends nothing");
    assert_eq!(text(&file), draft);
    read_only.finish();

    for tool in ["detect_pagination", "detect_schema"] {
        let start = text(&file);
        // Without `write` the answer is what it was, and the file stays.
        let answered = session.call(tool, arguments.clone());
        let answered = succeeded(&answered);
        assert!(answered.get("written").is_none(), "{answered}");
        assert!(answered.get("would_write").is_none(), "{answered}");
        assert_ne!(answered["manifest"].as_str(), Some(start.as_str()));
        assert_eq!(text(&file), start);
        let planned = session.call(tool, with(&arguments, json!({"write": true, "plan": true})));
        assert_eq!(succeeded(&planned)["would_write"], ORDERS, "{planned}");
        assert_eq!(text(&file), start);

        let written = session.call(tool, with(&arguments, json!({"write": true})));
        shapes.assert_success(WRITTEN_TOOLS, tool, &written);
        let body = succeeded(&written);
        assert_eq!(body["written"], ORDERS, "{body}");
        let now = text(&file);
        assert_ne!(now, start, "{tool}");
        assert!(now.contains("# kept by hand"), "{now}");
        assert_eq!(body["manifest"].as_str(), Some(now.as_str()));

        // There is nothing left to add: nothing is written, and the answer says so.
        let again = session.call(tool, with(&arguments, json!({"write": true})));
        let again = succeeded(&again);
        assert_eq!(again["written"], Value::Null, "{again}");
        let next = again["next"].as_str().unwrap();
        assert!(next.starts_with("Nothing was written"), "{next}");
        assert_eq!(text(&file), now);
        // `force` is not a reason to write what the file says already.
        let forced = session.call(
            tool,
            with(&arguments, json!({"write": true, "force": true})),
        );
        succeeded(&forced);
    }
    let manifest = text(&file);
    for added in ["next_url", "records_path", "status"] {
        assert!(manifest.contains(added), "{added}: {manifest}");
    }

    // A manifest that is a link out of the working directory is not written through.
    let outside = dir.join("outside/manifest.yaml");
    std::fs::write(&outside, &draft).unwrap();
    std::fs::create_dir_all(work.join("linked")).unwrap();
    std::os::unix::fs::symlink(&outside, work.join("linked/manifest.yaml")).unwrap();
    let requests = api.requests();
    for tool in ["detect_pagination", "detect_schema"] {
        let refused = session.call(
            tool,
            with(
                &arguments,
                json!({"manifest": "linked/manifest.yaml", "write": true}),
            ),
        );
        assert_eq!(
            codes(&refused),
            ["CLY-MCP-PATH-OUTSIDE-WORKDIR"],
            "{refused}"
        );
    }
    assert_eq!(api.requests(), requests);
    assert_eq!(text(&outside), draft);

    let (transcript, stderr) = session.finish();
    for tool in ["detect_pagination", "detect_schema"] {
        assert_eq!(
            effects(&log, tool),
            [
                "none",
                "none",
                "writes_files",
                "writes_files",
                "writes_files",
                "writes_files"
            ],
            "{tool}"
        );
    }
    let audit = std::fs::read(&log).unwrap();
    assert_no_credential(
        &[
            ("answers", transcript.as_slice()),
            ("standard error", stderr.as_slice()),
            ("manifest", manifest.as_bytes()),
            ("audit log", audit.as_slice()),
        ],
        &[BEARER_TOKEN],
    );
}

/// A web page over MCP: `detect_schema` reads it and writes how it is read.
#[test]
fn detect_schema_writes_the_text_decoder_for_a_web_page() {
    let dir = scenario_dir("write-web-page");
    let work = dir.join("work");
    let api = Api::start(&dir);
    let file = "manifests/docs/manifest.yaml";
    write(
        &work,
        file,
        &format!(
            "api_version: clyote/v1\nkind: manifest\nid: docs\nversion: 0.1.0\nbase_url: {}\nstreams:\n  - name: guide\n    path: guide\n    method: GET\n",
            api.base_url
        ),
    );
    let mut session = api.session(&dir, &["--allow-effects"]);
    let completed = session.call("detect_schema", json!({"manifest": file, "write": true}));
    let body = succeeded(&completed);
    assert_eq!(body["written"], file, "{body}");
    let written = text(&work.join(file));
    assert!(written.contains("decoder: text"), "{written}");
    session.finish();
}

/// With `pipeline`, the file written is the manifest its source names.
#[test]
fn write_through_a_pipeline_completes_the_manifest_its_source_names() {
    let dir = scenario_dir("write-through-pipeline");
    let work = dir.join("work");
    let api = Api::start(&dir);
    let file = work.join(ORDERS);
    let mut session = api.session(&dir, &["--allow-effects"]);
    let created = session.call(
        "create_source",
        with(&api.manifest_arguments(), json!({"write": true})),
    );
    succeeded(&created);
    let pipeline = session.call(
        "create_pipeline",
        json!({
            "name": "orders",
            "source": "orders-api",
            "source_secret": [format!("api_token=env:{TOKEN}")],
            "destination": "local",
            "destination_value": [format!("path={}", work.join("data").display()), "format=parquet"],
            "stream": ["orders"],
        }),
    );
    succeeded(&pipeline);
    for (tool, then) in [
        ("detect_pagination", "Call detect_schema."),
        ("detect_schema", "Call validate."),
    ] {
        let before = text(&file);
        let completed = session.call(tool, json!({"pipeline": "orders", "write": true}));
        let body = succeeded(&completed);
        assert_eq!(body["written"], ORDERS, "{body}");
        assert_eq!(body["next"], then, "{body}");
        assert_ne!(text(&file), before, "{tool}");
        assert_eq!(body["manifest"].as_str(), Some(text(&file).as_str()));
    }
    session.finish();
}

/// From an API to a run over MCP alone: the test writes no file in the working directory.
#[test]
fn an_agent_without_file_tools_goes_from_an_api_to_a_run() {
    let dir = scenario_dir("write-whole-way");
    let work = dir.join("work");
    let api = Api::start(&dir);
    let secret = json!([format!("api_token=env:{TOKEN}")]);
    let (log, log_path) = audit_log(&dir);
    let mut session = api.session(&dir, &["--allow-effects", "--audit-log", &log_path]);

    let created = session.call(
        "create_source",
        with(&api.manifest_arguments(), json!({"write": true})),
    );
    let manifest = succeeded(&created)["written"].clone();
    assert_eq!(manifest, ORDERS, "{created}");
    for (tool, then) in [
        ("detect_pagination", "Call detect_schema."),
        ("detect_schema", "Call create_pipeline."),
    ] {
        let completed = session.call(
            tool,
            json!({"manifest": manifest, "source_secret": secret, "write": true}),
        );
        let body = succeeded(&completed);
        assert_eq!(body["written"], ORDERS, "{body}");
        assert_eq!(body["next"], then, "{body}");
    }
    let pipeline = session.call(
        "create_pipeline",
        json!({
            "name": "orders",
            "source": "orders-api",
            "source_secret": secret,
            "destination": "local",
            "destination_value": [format!("path={}", work.join("data").display()), "format=parquet"],
            "stream": ["orders"],
        }),
    );
    succeeded(&pipeline);
    for tool in ["validate", "sample"] {
        let result = session.call(tool, json!({"pipeline": "orders"}));
        succeeded(&result);
    }
    let run = session.call("run", json!({"pipeline": "orders"}));
    assert_eq!(succeeded(&run)["rows"], 3, "both pages: {run}");

    let (transcript, stderr) = session.finish();
    let written = text(&work.join(ORDERS));
    let audit = std::fs::read(&log).unwrap();
    assert_no_credential(
        &[
            ("answers", transcript.as_slice()),
            ("standard error", stderr.as_slice()),
            ("manifest", written.as_bytes()),
            ("audit log", audit.as_slice()),
        ],
        &[BEARER_TOKEN],
    );
}
