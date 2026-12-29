#![allow(dead_code, unused_imports)]
#![cfg(feature = "http")]

#[path = "support/document_args.rs"]
mod document_args;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::thread;
use std::time::Duration;

struct TestRequest {
    target: String,
    host: String,
}

impl TestRequest {
    fn url(&self) -> &str {
        &self.target
    }

    fn host_header(&self) -> &str {
        &self.host
    }
}

fn clyote(args: &[&str]) -> Command {
    let args: Vec<String> = args.iter().map(|argument| (*argument).to_owned()).collect();
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    command.args(document_args::expand(&args));
    command
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "clyote-manifest-bootstrap-{label}-{}",
        uuid::Uuid::new_v4()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct MockServer {
    addr: String,
    hits: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl MockServer {
    fn start<F>(handler: F) -> Self
    where
        F: Fn(&TestRequest) -> (u16, Vec<(&'static str, String)>, String) + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let hits_bg = Arc::clone(&hits);
        let stop_bg = Arc::clone(&stop);

        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let mut buf = [0u8; 8192];
                        let n = stream.read(&mut buf).unwrap_or(0);
                        let raw = String::from_utf8_lossy(&buf[..n]);
                        let mut lines = raw.lines();
                        let request_line = lines.next().unwrap_or("");
                        let target = request_line
                            .split_whitespace()
                            .nth(1)
                            .unwrap_or("/")
                            .to_owned();
                        let host = lines
                            .find_map(|line| {
                                let (name, val) = line.split_once(':')?;
                                name.trim()
                                    .eq_ignore_ascii_case("host")
                                    .then(|| val.trim().to_owned())
                            })
                            .unwrap_or_else(|| "127.0.0.1".to_owned());
                        hits_bg.fetch_add(1, Ordering::Relaxed);
                        let req = TestRequest { target, host };
                        let (status, headers, body) = handler(&req);
                        let reason = if status == 200 { "OK" } else { "Error" };
                        let mut response = format!(
                            "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
                            body.len()
                        );
                        for (name, val) in headers {
                            response.push_str(&format!("{name}: {val}\r\n"));
                        }
                        response.push_str("\r\n");
                        response.push_str(&body);
                        let _ = stream.write_all(response.as_bytes());
                        let _ = stream.flush();
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(15));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            addr,
            hits,
            stop,
            handle: Some(handle),
        }
    }

    fn hit_count(&self) -> usize {
        self.hits.load(Ordering::Relaxed)
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

/// `value` as YAML. `serde_json` keeps numbers as they were written here
/// (`arbitrary_precision`), and another serializer given one writes a map instead of a number.
fn to_yaml(value: &serde_json::Value) -> String {
    serde_saphyr::to_string(&PlainNumbers(value)).unwrap()
}

struct PlainNumbers<'a>(&'a serde_json::Value);

impl serde::Serialize for PlainNumbers<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde_json::Value;
        match self.0 {
            Value::Number(number) => match (number.as_u64(), number.as_i64()) {
                (Some(whole), _) => serializer.serialize_u64(whole),
                (None, Some(negative)) => serializer.serialize_i64(negative),
                (None, None) => serializer.serialize_f64(number.as_f64().expect("a number")),
            },
            Value::Array(items) => serializer.collect_seq(items.iter().map(PlainNumbers)),
            Value::Object(map) => {
                serializer.collect_map(map.iter().map(|(key, value)| (key, PlainNumbers(value))))
            }
            other => serde::Serialize::serialize(other, serializer),
        }
    }
}

/// A native manifest of one `items` stream that `method` requests at `stream_path` under
/// `base_url`, with `paging_rule` when there is one, and a Pipeline that selects the stream and
/// lets plain HTTP reach the loopback test server. The third path is a local destination.
fn write_source_and_pipeline(
    dir: &Path,
    base_url: &str,
    method: &str,
    stream_path: &str,
    paginator: Option<serde_json::Value>,
) -> (PathBuf, PathBuf, PathBuf) {
    let source_path = dir.join("manifest.yaml");
    let conn_path = dir.join("pipeline.yaml");
    let dest_path = dir.join("destination.yaml");

    let mut stream = serde_json::json!({
        "name": "items",
        "path": stream_path,
        "method": method,
        "records_path": ["data"],
        "schema": {
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {},
            "additionalProperties": true
        }
    });
    if let Some(p) = paginator {
        stream["pagination"] = p;
    }

    let source_doc = serde_json::json!({
        "api_version": "clyote/v1",
        "kind": "manifest",
        "id": "items-source",
        "version": "0.1.0",
        "base_url": format!("{base_url}/"),
        "check": {"stream_names": ["items"]},
        "streams": [stream]
    });
    let source_yaml = to_yaml(&source_doc);

    let conn_doc = serde_json::json!({
        "id": "demo-conn",
        "network": {"insecure_http_hosts": ["127.0.0.1"]},
        "streams": [{
            "name": "items",
            "sync_mode": "full_refresh"
        }]
    });
    let conn_yaml = to_yaml(&conn_doc);

    let dest_doc = serde_json::json!({
        "type": "local",
        "path": dir.join("out").to_string_lossy(),
        "format": "parquet",
        "write_mode": "overwrite",
        "schema": {
            "type": "object",
            "properties": {},
            "additionalProperties": true
        }
    });
    let dest_yaml = to_yaml(&dest_doc);

    std::fs::write(&source_path, source_yaml).unwrap();
    std::fs::write(&conn_path, conn_yaml).unwrap();
    std::fs::write(&dest_path, dest_yaml).unwrap();
    (source_path, conn_path, dest_path)
}

fn assert_validate_passes(source: &Path, conn: &Path, dest: &Path) {
    // The probe only requires HTTP; validating the generated pipeline also needs its sink.
    if !cfg!(feature = "localfs") {
        return;
    }
    let out = clyote(&[
        "validate",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--destination",
        dest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "clyote validate failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn infer_schema_merges_types_nullability_dates_nested_and_omits_values() {
    let secret_canary = "canary-value-never-leak-98765";
    let server = MockServer::start(move |_req| {
        let body = serde_json::json!({
            "data": [
                {
                    "id": 1,
                    "amount": 10,
                    "created_at": "2026-11-25T10:00:00Z",
                    "issued_on": "2026-11-25",
                    "active": true,
                    "meta": { "code": "A1" },
                    "tags": ["alpha"],
                    "note": secret_canary
                },
                {
                    "id": 2,
                    "amount": 12.5,
                    "created_at": "2026-11-25T11:30:00+00:00",
                    "issued_on": "2026-11-26",
                    "active": null,
                    "meta": { "code": "B2", "extra": 42 },
                    "tags": ["beta"]
                }
            ]
        })
        .to_string();
        (200, vec![], body)
    });

    let dir = temp_dir("infer-merge");
    let (source, conn, dest) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let out_manifest = dir.join("inferred.yaml");

    let out = clyote(&[
        "infer",
        "schema",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let written = std::fs::read_to_string(&out_manifest).unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !written.contains(secret_canary),
        "sample value leaked into manifest"
    );
    assert!(
        !stdout.contains(secret_canary),
        "sample value leaked into stdout"
    );
    assert!(
        !stderr.contains(secret_canary),
        "sample value leaked into stderr"
    );

    let doc: serde_json::Value = serde_saphyr::from_str(&written).unwrap();
    let props = &doc["streams"][0]["schema"]["properties"];
    assert_eq!(props["id"]["type"], serde_json::json!("integer"));
    assert_eq!(props["amount"]["type"], serde_json::json!("number"));
    assert_eq!(props["created_at"]["type"], serde_json::json!("string"));
    assert_eq!(
        props["created_at"]["format"],
        serde_json::json!("date-time")
    );
    assert_eq!(props["issued_on"]["type"], serde_json::json!("string"));
    assert_eq!(props["issued_on"]["format"], serde_json::json!("date"));
    assert_eq!(
        props["active"]["type"],
        serde_json::json!(["boolean", "null"])
    );
    assert_eq!(props["note"]["type"], serde_json::json!(["string", "null"]));
    assert_eq!(props["tags"]["type"], serde_json::json!("array"));
    assert_eq!(props["tags"]["items"]["type"], serde_json::json!("string"));
    assert_eq!(
        props["meta"]["properties"]["extra"]["type"],
        serde_json::json!(["integer", "null"])
    );

    assert_validate_passes(&out_manifest, &conn, &dest);
}

/// A native manifest of two streams called `items`, one per namespace, and a pipeline that
/// selects `selected` of them (a pipeline reads one stream at a time here). A third stream, `ping`, comes first and has a name of its own: the check of a
/// source names a stream by its name alone, so it needs one that no other stream shares.
fn write_two_namespaces(dir: &Path, base_url: &str, selected: &[&str]) -> (PathBuf, PathBuf) {
    let stream = |namespace: &str| {
        serde_json::json!({
            "name": "items", "namespace": namespace, "path": namespace,
            "records_path": ["data"],
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        })
    };
    let source = dir.join("manifest.yaml");
    let manifest = serde_json::json!({
        "api_version": "clyote/v1", "kind": "manifest", "id": "two-namespaces",
        "version": "0.1.0", "base_url": format!("{base_url}/"),
        "streams": [
            {"name": "ping", "path": "ping", "records_path": ["data"],
             "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}},
            stream("north"), stream("south")
        ]
    });
    std::fs::write(&source, to_yaml(&manifest)).unwrap();
    let select = |namespace: &str| {
        serde_json::json!({
            "name": "items", "namespace": namespace, "raw_name": format!("items_{namespace}"),
            "sync_mode": "full_refresh"
        })
    };
    let conn = dir.join("pipeline.yaml");
    let pipeline = serde_json::json!({
        "id": "demo-conn",
        "network": {"insecure_http_hosts": ["127.0.0.1"]},
        "streams": selected.iter().map(|namespace| select(namespace)).collect::<Vec<_>>()
    });
    std::fs::write(&conn, to_yaml(&pipeline)).unwrap();
    (source, conn)
}

#[test]
fn infer_schema_keeps_two_streams_of_one_name_in_different_namespaces_apart() {
    let server = MockServer::start(move |req| {
        let body = if req.url().starts_with("/north") {
            serde_json::json!({"data": [{"id": 1, "north_only": "a"}]})
        } else {
            serde_json::json!({"data": [{"id": 2, "south_only": true}]}) // never sampled
        };
        (200, vec![], body.to_string())
    });
    let dir = temp_dir("infer-namespaces");
    // Only the north stream is sampled; the south stream of the same name must stay as it was.
    let (source, conn) = write_two_namespaces(&dir, &server.addr, &["north"]);
    let output = dir.join("inferred.yaml");
    let out = clyote(&[
        "infer",
        "schema",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        // Both streams declare a schema; it is replaced only when told.
        "--force",
        "--out",
        output.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&output).unwrap()).unwrap();
    let properties = |index: usize| -> Vec<String> {
        doc["streams"][index]["schema"]["properties"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    };
    assert_eq!(properties(1), ["id", "north_only"]);
    assert_eq!(
        properties(2),
        ["id"],
        "the south stream keeps its own schema"
    );
}

#[test]
fn detect_pagination_needs_the_namespace_when_two_streams_share_a_name() {
    let server = MockServer::start(|req| {
        let host = req.host_header();
        let link = format!("<http://{host}{}?cursor=abc>; rel=\"next\"", req.url());
        (
            200,
            vec![("Link", link)],
            serde_json::json!({ "data": [{ "id": 1 }] }).to_string(),
        )
    });
    let dir = temp_dir("detect-namespaces");
    let (source, conn) = write_two_namespaces(&dir, &server.addr, &["north", "south"]);
    let detect = |stream: &str, output: &Path| {
        clyote(&[
            "detect",
            "pagination",
            "--source",
            source.to_str().unwrap(),
            "--pipeline",
            conn.to_str().unwrap(),
            "--stream",
            stream,
            "--out",
            output.to_str().unwrap(),
        ])
        .output()
        .unwrap()
    };
    let refused = detect("items", &dir.join("refused.yaml"));
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains("CLY-MANIFEST-STREAM-AMBIGUOUS"),
        "stderr: {}",
        String::from_utf8_lossy(&refused.stderr)
    );
    assert_eq!(server.hit_count(), 0, "no request before the refusal");
    let output = dir.join("south.yaml");
    let out = detect("south/items", &output);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&output).unwrap()).unwrap();
    assert!(doc["streams"][1].get("pagination").is_none());
    assert!(doc["streams"][2].get("pagination").is_some());
}

#[test]
fn infer_schema_respects_max_records_and_rejects_excessive_caps() {
    let server = MockServer::start(move |req| {
        let page = if req.url().contains("page=2") { 2 } else { 1 };
        let body = if page == 1 {
            serde_json::json!({
                "data": [{ "id": 1 }, { "id": 2 }],
                "next": "2"
            })
        } else {
            serde_json::json!({
                "data": [{ "id": 3, "page2_only": "x" }]
            })
        };
        (200, vec![], body.to_string())
    });

    let dir = temp_dir("infer-bounds");
    // The cursor of the next page is the `next` field of the body; the last page carries none.
    let paginator = serde_json::json!({
        "type": "cursor",
        "cursor_path": ["next"],
        "param": "page",
        "inject_into": "request_parameter"
    });
    let (source, conn, _) =
        write_source_and_pipeline(&dir, &server.addr, "GET", "items", Some(paginator));

    let bounded = clyote(&[
        "infer",
        "schema",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--max-pages",
        "1",
        "--max-records",
        "2",
        "--plan",
    ])
    .output()
    .unwrap();
    assert!(
        bounded.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&bounded.stderr)
    );
    assert_eq!(server.hit_count(), 1);
    let stdout = String::from_utf8_lossy(&bounded.stdout);
    assert!(!stdout.contains("page2_only"));
    // Reaching a bound is not a failure: the schema is of what was read, and it says so.
    let stderr = String::from_utf8_lossy(&bounded.stderr);
    assert!(
        stderr.contains("the sample stopped at its limit"),
        "{stderr}"
    );

    let bad_pages = clyote(&[
        "infer",
        "schema",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--max-pages",
        "11",
        "--plan",
    ])
    .output()
    .unwrap();
    assert!(!bad_pages.status.success());
    assert_eq!(bad_pages.status.code(), Some(2));
}

#[test]
fn detect_pagination_refuses_post_stream_before_any_request() {
    let server = MockServer::start(|_| (200, vec![], "{\"data\": []}".to_owned()));
    let dir = temp_dir("detect-post");
    let (source, conn, _) = write_source_and_pipeline(&dir, &server.addr, "POST", "items", None);

    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--plan",
    ])
    .output()
    .unwrap();
    assert!(!out.status.success());
    assert_eq!(out.status.code(), Some(2));
    assert_eq!(
        server.hit_count(),
        0,
        "GET-only guard must refuse POST before any HTTP request"
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("CLY-MANIFEST-DETECT-GET-ONLY"));
}

#[test]
fn detect_pagination_link_header_next() {
    let server = MockServer::start(|req| {
        let host = req.host_header();
        let link = format!("<http://{host}/items?cursor=abc>; rel=\"next\"");
        (
            200,
            vec![("Link", link)],
            serde_json::json!({ "data": [{ "id": 1 }] }).to_string(),
        )
    });

    let dir = temp_dir("detect-link");
    let (source, conn, dest) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let out_manifest = dir.join("out.yaml");
    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "link_header");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

#[test]
fn detect_pagination_body_next_url() {
    let server = MockServer::start(|_| {
        (
            200,
            vec![],
            serde_json::json!({
                "data": [{ "id": 1 }],
                "links": { "next": "/items?page=2" }
            })
            .to_string(),
        )
    });
    let dir = temp_dir("detect-next-url");
    let (source, conn, dest) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let out_manifest = dir.join("out.yaml");
    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "next_url");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

/// With `--force` the probe reads through the pagination the stream declares, which asks for a
/// second page the probe does not give it: what it looks at is the first response.
#[test]
fn detect_pagination_again_over_a_declared_one_reads_the_first_response() {
    let server = MockServer::start(|req| {
        let body = if req.url().contains("page=2") {
            serde_json::json!({ "data": [{ "id": 2 }], "links": { "next": null } })
        } else {
            serde_json::json!({ "data": [{ "id": 1 }], "links": { "next": "/items?page=2" } })
        };
        (200, vec![], body.to_string())
    });
    let dir = temp_dir("detect-again");
    let declared = serde_json::json!({"type": "next_url", "next_url_path": ["links", "next"]});
    let (source, conn, _) =
        write_source_and_pipeline(&dir, &server.addr, "GET", "items", Some(declared));
    let out_manifest = dir.join("out.yaml");
    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--force",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "stderr: {said}");
    assert!(said.contains("detected pagination"), "{said}");
    assert!(!said.contains("CLY-RUN-BUDGET"), "{said}");
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    assert_eq!(doc["streams"][0]["pagination"]["type"], "next_url");
}

#[test]
fn detect_pagination_cursor_token() {
    let server = MockServer::start(|req| {
        if req.url().contains("cursor=tok_2") {
            (
                200,
                vec![],
                serde_json::json!({ "data": [{ "id": 2 }] }).to_string(),
            )
        } else {
            (
                200,
                vec![],
                serde_json::json!({ "data": [{ "id": 1 }], "next_cursor": "tok_2" }).to_string(),
            )
        }
    });
    let dir = temp_dir("detect-cursor");
    let (source, conn, dest) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let out_manifest = dir.join("out.yaml");
    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(server.hit_count(), 2);
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "cursor");
    assert_eq!(paginator["param"], "cursor");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

#[test]
fn detect_pagination_offset_limit() {
    let server = MockServer::start(|req| {
        // The second page holds other records, which is what proves the parameters.
        let first = if req.url().contains("offset=2") { 3 } else { 1 };
        (
            200,
            vec![],
            serde_json::json!({
                "data": [{ "id": first }, { "id": first + 1 }],
                "offset": first - 1,
                "limit": 2,
                "total": 10
            })
            .to_string(),
        )
    });
    let dir = temp_dir("detect-offset");
    let (source, conn, dest) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let out_manifest = dir.join("out.yaml");
    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "offset");
    assert_eq!(paginator["page_size"], 2);
    assert_eq!(paginator["offset_param"], "offset");
    assert_eq!(paginator["limit_param"], "limit");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

#[test]
fn detect_pagination_page_increment() {
    let server = MockServer::start(|req| {
        let page = if req.url().contains("page=2") { 2 } else { 1 };
        let records: Vec<_> = (0..25)
            .map(|row| serde_json::json!({ "id": (page - 1) * 25 + row }))
            .collect();
        (
            200,
            vec![],
            serde_json::json!({
                "data": records,
                "page": page,
                "total_pages": 5,
                "per_page": 25
            })
            .to_string(),
        )
    });
    let dir = temp_dir("detect-page");
    let (source, conn, dest) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let out_manifest = dir.join("out.yaml");
    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    let paginator = &doc["streams"][0]["pagination"];
    assert_eq!(paginator["type"], "page_number");
    assert_eq!(paginator["page_size"], 25);
    assert_eq!(paginator["start_page"], 1);
    assert_eq!(paginator["page_param"], "page");
    assert_validate_passes(&out_manifest, &conn, &dest);
}

/// Three rows, then a short page of two, then three more: eight in all, which `total` says.
fn uneven_pages(url: &str) -> serde_json::Value {
    let rows: &[u32] = if url.contains("page=4") {
        &[]
    } else if url.contains("page=3") {
        &[6, 7, 8]
    } else if url.contains("page=2") {
        &[4, 5]
    } else {
        &[1, 2, 3]
    };
    let data: Vec<_> = rows
        .iter()
        .map(|id| serde_json::json!({ "id": id }))
        .collect();
    serde_json::json!({ "data": data, "total": 8 })
}

/// The records `sample --all` prints, and what it says besides.
fn sample_all(source: &Path, pipeline: &Path) -> (usize, String) {
    let mut command = clyote(&[
        "sample",
        "--all",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        pipeline.to_str().unwrap(),
    ]);
    // `sample` writes nothing. A build with neither destination the stand-in can name reads the
    // Pipeline without one.
    if !cfg!(any(feature = "localfs", feature = "gcs")) {
        let (_, composed) = document_args::last_documents().expect("the composed Pipeline");
        let mut document: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&composed).unwrap()).unwrap();
        let blocks = document.as_object_mut().expect("a Pipeline is a mapping");
        assert!(blocks.remove("destination").is_some());
        blocks.remove("output");
        std::fs::write(&composed, serde_json::to_vec_pretty(&document).unwrap()).unwrap();
    }
    let out = command.output().unwrap();
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{said}");
    let rows = String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|line| line.starts_with("{\"record\""))
        .count();
    (rows, said)
}

#[test]
fn a_detected_pagination_reads_past_a_short_page_in_the_middle() {
    let server = MockServer::start(|req| (200, vec![], uneven_pages(req.url()).to_string()));
    let dir = temp_dir("detect-uneven");
    let (source, conn, _) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let out_manifest = dir.join("out.yaml");
    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    // The three rows of the first page are not a page size: none is sent and none is repeated.
    assert_eq!(
        doc["streams"][0]["pagination"],
        serde_json::json!({"type": "page_number", "page_param": "page", "start_page": 1,
                           "inject_into": "request_parameter"})
    );
    let (rows, said) = sample_all(&out_manifest, &conn);
    assert_eq!(rows, 8, "{said}");
    assert!(!said.contains("records can be missing"), "{said}");
}

#[test]
fn a_short_page_that_ends_a_read_with_more_stated_is_warned_about() {
    let server = MockServer::start(|req| (200, vec![], uneven_pages(req.url()).to_string()));
    let dir = temp_dir("short-page");
    let paginator = serde_json::json!({
        "type": "page_number", "page_param": "page", "start_page": 1, "page_size": 3
    });
    let (source, conn, dest) =
        write_source_and_pipeline(&dir, &server.addr, "GET", "items", Some(paginator));
    let (rows, said) = sample_all(&source, &conn);
    assert_eq!(rows, 5, "{said}");
    assert!(said.contains("records can be missing"), "{said}");
    assert!(said.contains("`total` is 8 and 5 were read"), "{said}");

    if !cfg!(feature = "localfs") {
        return;
    }
    // A destination that takes the columns of the stream's schema, which has to name one.
    let text = std::fs::read_to_string(&source).unwrap();
    let mut manifest: serde_json::Value = serde_saphyr::from_str(&text).unwrap();
    manifest["streams"][0]["schema"] =
        serde_json::json!({"type": "object", "properties": {"id": {"type": "integer"}}});
    std::fs::write(&source, to_yaml(&manifest)).unwrap();
    let local = serde_json::json!({
        "type": "local", "path": dir.join("out").to_string_lossy(), "format": "jsonl",
        "write_mode": "overwrite"
    });
    std::fs::write(&dest, to_yaml(&local)).unwrap();
    let out = clyote(&[
        "run",
        "--json",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--destination",
        dest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let result: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    let warning = result["warnings"][0].as_str().unwrap_or_default();
    assert!(warning.contains("records can be missing"), "{result}");
}

/// A column that is null in every sampled row, as an API gives for what has not happened yet:
/// `detect schema` writes a type a destination takes and says it is a guess, and a manifest that
/// says `null` is refused at the column, where it is written.
// The destination of the composed Pipeline is a local directory.
#[cfg(feature = "localfs")]
#[test]
fn an_always_null_column_is_guessed_and_a_null_type_is_refused_at_its_column() {
    let server = MockServer::start(|_| {
        let body = serde_json::json!({"data": [{ "id": 1, "closed_at": null }]});
        (200, vec![], body.to_string())
    });
    let dir = temp_dir("null-column");
    let (source, conn, dest) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    // The destination takes the columns of the manifest: it declares none of its own.
    let local = serde_json::json!({
        "type": "local", "path": dir.join("out").to_string_lossy(), "format": "parquet",
        "write_mode": "overwrite"
    });
    std::fs::write(&dest, to_yaml(&local)).unwrap();
    let run = |command: &[&str], manifest: &Path| {
        let mut args: Vec<String> = command.iter().map(|part| (*part).to_owned()).collect();
        for (flag, file) in [("--source", manifest), ("--pipeline", conn.as_path())] {
            args.extend([flag.to_owned(), file.display().to_string()]);
        }
        if command[0] == "validate" {
            args.extend(["--destination".to_owned(), dest.display().to_string()]);
        }
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        clyote(&args).output().unwrap()
    };

    let written = dir.join("inferred.yaml");
    let inferred = run(
        &[
            "infer",
            "schema",
            "--force",
            "--out",
            written.to_str().unwrap(),
        ],
        &source,
    );
    let said = String::from_utf8_lossy(&inferred.stderr);
    assert!(inferred.status.success(), "{said}");
    assert!(
        said.contains("every sampled value of closed_at was null"),
        "{said}"
    );
    let text = std::fs::read_to_string(&written).unwrap();
    assert!(
        text.lines()
            .any(|line| line.starts_with('#') && line.contains("closed_at")),
        "{text}"
    );
    let validated = run(&["validate"], &written);
    assert!(
        validated.status.success(),
        "{}",
        String::from_utf8_lossy(&validated.stderr)
    );

    let mut manifest: serde_json::Value = serde_saphyr::from_str(&text).unwrap();
    manifest["streams"][0]["schema"]["properties"]["closed_at"] =
        serde_json::json!({"type": "null"});
    std::fs::write(&written, to_yaml(&manifest)).unwrap();
    let refused = run(&["validate"], &written);
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&refused.stdout),
        String::from_utf8_lossy(&refused.stderr)
    );
    assert!(!refused.status.success(), "{said}");
    assert!(
        said.contains("CLY-DESTINATION-MAPPING-UNSUPPORTED"),
        "{said}"
    );
    assert!(
        said.contains("/streams/0/schema/properties/closed_at"),
        "{said}"
    );
}

#[test]
fn detect_pagination_unknown_envelope_writes_gap_without_guessing() {
    let server = MockServer::start(|_| {
        (
            200,
            vec![],
            serde_json::json!({ "data": [{ "id": 1 }] }).to_string(),
        )
    });
    let dir = temp_dir("detect-gap");
    let (source, conn, dest) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let out_manifest = dir.join("out.yaml");
    let out = clyote(&[
        "detect",
        "pagination",
        "--source",
        source.to_str().unwrap(),
        "--pipeline",
        conn.to_str().unwrap(),
        "--stream",
        "items",
        "--out",
        out_manifest.to_str().unwrap(),
    ])
    .output()
    .unwrap();
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let text = std::fs::read_to_string(&out_manifest).unwrap();
    assert!(text.starts_with("# GAP: pagination for stream 'items' was not detected"));
    let doc: serde_json::Value = serde_saphyr::from_str(&text).unwrap();
    assert!(doc["streams"][0].get("pagination").is_none());
    assert_validate_passes(&out_manifest, &conn, &dest);
}

/// Two rows of three, with the paging under `info`: the shape that loaded one page and said
/// nothing. `check` warns about it, `detect pagination` finds it, and every row is then read.
// The stand-in destination of the composed Pipeline is a local directory or Cloud Storage.
#[cfg(any(feature = "localfs", feature = "gcs"))]
#[test]
fn paging_under_an_envelope_object_is_warned_about_then_detected() {
    let server = MockServer::start(|req| {
        let body = if req.url().contains("page=2") {
            serde_json::json!({
                "info": {"count": 3, "pages": 2, "next": null},
                "data": [{ "id": 3 }]
            })
        } else {
            let next = format!("http://{}/items?page=2", req.host_header());
            serde_json::json!({
                "info": {"count": 3, "pages": 2, "next": next},
                "data": [{ "id": 1 }, { "id": 2 }]
            })
        };
        (200, vec![], body.to_string())
    });
    let dir = temp_dir("detect-info");
    let (source, conn, _) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let args = |command: &[&str], manifest: &Path| {
        let mut args: Vec<String> = command.iter().map(|part| (*part).to_owned()).collect();
        for (flag, file) in [("--source", manifest), ("--pipeline", conn.as_path())] {
            args.extend([flag.to_owned(), file.display().to_string()]);
        }
        let args: Vec<&str> = args.iter().map(String::as_str).collect();
        let out = clyote(&args).output().unwrap();
        assert!(
            out.status.success(),
            "{command:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        out
    };

    let checked = args(&["check", "--only", "source", "--json"], &source);
    let report: serde_json::Value = serde_json::from_slice(&checked.stdout).unwrap();
    let warning = report["warnings"][0].as_str().unwrap();
    assert!(
        warning.contains("`info.count` is 3 and 2 were read"),
        "{warning}"
    );

    let out_manifest = dir.join("out.yaml");
    args(
        &[
            "detect",
            "pagination",
            "--stream",
            "items",
            "--out",
            out_manifest.to_str().unwrap(),
        ],
        &source,
    );
    let doc: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&out_manifest).unwrap()).unwrap();
    assert_eq!(
        doc["streams"][0]["pagination"],
        serde_json::json!({"type": "next_url", "next_url_path": ["info", "next"]})
    );

    let read = args(&["sample", "--all"], &out_manifest);
    let rows = String::from_utf8_lossy(&read.stdout)
        .lines()
        .filter(|line| line.starts_with("{\"record\""))
        .count();
    assert_eq!(rows, 3);
    assert!(!String::from_utf8_lossy(&read.stderr).contains("shows more pages"));
}

#[test]
fn a_stream_without_records_path_gets_it_from_infer_and_detect() {
    let server = MockServer::start(|_| {
        let body = serde_json::json!({
            "products": [{ "id": 1, "title": "a" }, { "id": 2, "title": "b" }],
            "total": 2
        });
        (200, vec![], body.to_string())
    });
    let dir = temp_dir("records-path");
    let (source, conn, _) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let mut manifest: serde_json::Value =
        serde_saphyr::from_str(&std::fs::read_to_string(&source).unwrap()).unwrap();
    let stream = manifest["streams"][0].as_object_mut().unwrap();
    stream.remove("records_path");
    std::fs::write(&source, to_yaml(&manifest)).unwrap();

    for command in [["infer", "schema"], ["detect", "pagination"]] {
        let written = dir.join(format!("{}.yaml", command[0]));
        let out = clyote(&[
            command[0],
            command[1],
            "--source",
            source.to_str().unwrap(),
            "--pipeline",
            conn.to_str().unwrap(),
            "--stream",
            "items",
            "--out",
            written.to_str().unwrap(),
        ])
        .output()
        .unwrap();
        let said = String::from_utf8_lossy(&out.stderr);
        assert!(out.status.success(), "{command:?}: {said}");
        assert!(said.contains("are under `products`"), "{command:?}: {said}");
        let doc: serde_json::Value =
            serde_saphyr::from_str(&std::fs::read_to_string(&written).unwrap()).unwrap();
        assert_eq!(
            doc["streams"][0]["records_path"],
            serde_json::json!(["products"]),
            "{command:?}"
        );
        if command[0] == "infer" {
            let properties = &doc["streams"][0]["schema"]["properties"];
            assert!(properties.get("title").is_some(), "{properties}");
            assert!(properties.get("products").is_none(), "{properties}");
        }
    }
}

#[test]
fn detect_pagination_takes_the_name_of_a_pipeline() {
    let server = MockServer::start(|req| (200, vec![], uneven_pages(req.url()).to_string()));
    let dir = temp_dir("detect-by-name");
    let (source, _, _) = write_source_and_pipeline(&dir, &server.addr, "GET", "items", None);
    let manifest = dir.join("manifests/items-source/manifest.yaml");
    std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
    std::fs::rename(&source, &manifest).unwrap();
    let pipeline = dir.join("pipelines/items/pipeline.yaml");
    std::fs::create_dir_all(pipeline.parent().unwrap()).unwrap();
    std::fs::write(
        &pipeline,
        format!(
            "api_version: clyote/v1\nkind: pipeline\nid: items\nsource:\n  manifest: items-source\n  network:\n    insecure_http_hosts: [\"127.0.0.1\"]\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: items\n    sync_mode: full_refresh\n",
            dir.join("data").display()
        ),
    )
    .unwrap();
    let detect = |from: &Path, tail: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["detect", "pagination"])
            .args(tail)
            .current_dir(from)
            .env("CLYOTE_CONFIG_DIR", dir.join("config"))
            .output()
            .unwrap()
    };
    let elsewhere = temp_dir("detect-by-name-elsewhere");
    let bundle = dir.to_str().unwrap();
    for (from, tail) in [
        (dir.as_path(), vec!["--pipeline", "items"]),
        (
            elsewhere.as_path(),
            vec!["--pipeline", "items", "--dir", bundle],
        ),
    ] {
        let out = detect(from, &[tail.as_slice(), &["--out", "found.yaml"]].concat());
        assert!(
            out.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(from.join("found.yaml").is_file());
    }
    let unknown = detect(&dir, &["--pipeline", "nothing"]);
    assert_eq!(unknown.status.code(), Some(64));
    assert!(
        String::from_utf8_lossy(&unknown.stderr).contains("no pipeline named `nothing`"),
        "{}",
        String::from_utf8_lossy(&unknown.stderr)
    );
}
