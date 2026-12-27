//! What the client puts on the wire: the URL carries the encoding the signature is over, a listing
//! has one deadline, and a conditional request that met a concurrent write is a failure.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

use super::*;
use crate::sigv4::{hmac_sha256, signing_key};

const KEY_ID: &str = "AKIAIOSFODNN7EXAMPLE";
const SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
const DATE: &str = "20130524T000000Z";
/// The SHA-256 of no bytes.
const EMPTY: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const LONG: Duration = Duration::from_secs(30);
const ETAG: &str = "\"abc\"";

/// Keys as they are named, and as Signature Version 4 for S3 writes them: every byte but the
/// unreserved ones encoded once, in upper-case hexadecimal, and `/` kept.
const KEYS: &[(&str, &str)] = &[
    ("data/orders/Az09-_.~", "data/orders/Az09-_.~"),
    ("data/50%off", "data/50%25off"),
    ("data/stream=orders%2Ev1/x", "data/stream%3Dorders%252Ev1/x"),
    ("data/user events", "data/user%20events"),
    ("data/a+b", "data/a%2Bb"),
    ("data/day=1", "data/day%3D1"),
    ("data/a#b", "data/a%23b"),
    ("data/a?b", "data/a%3Fb"),
    ("data/ação", "data/a%C3%A7%C3%A3o"),
    ("data/a\\b", "data/a%5Cb"),
];

fn client_at(config: S3Config) -> S3StorageClient {
    S3StorageClient::new(
        config,
        Arc::new(StaticCredentials::new(KEY_ID, SECRET, None)),
        EgressPolicy::permissive(),
    )
    .expect("an S3 client")
}

fn config(endpoint: Option<&str>, path_style: bool) -> S3Config {
    S3Config {
        region: "us-east-1".to_owned(),
        endpoint: endpoint.map(str::to_owned),
        path_style,
        allow_insecure_loopback: true,
        ..S3Config::default()
    }
}

/// The `Authorization` value of a canonical request written out in full.
fn authorization_over(canonical_request: &str, signed_headers: &str) -> String {
    let scope = "20130524/us-east-1/s3/aws4_request";
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{DATE}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let key = signing_key(SECRET, "20130524", "us-east-1", "s3");
    let signature = hex::encode(hmac_sha256(&key, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={KEY_ID}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
    )
}

/// One `PUT` of `key`, checked against the URL expected and the canonical request expected.
fn check_put(client: &S3StorageClient, key: &str, url: &str, host: &str, path: &str) {
    let creds = client
        .credentials
        .credentials()
        .expect("static credentials");
    let prepared = client.prepare("PUT", "bkt", Some(key), &[], &[], EMPTY, DATE, &creds);
    assert_eq!(prepared.url, url, "{key}");
    // The HTTP client parses the URL again: it must send the path as written.
    let parsed = url::Url::parse(&prepared.url).expect("a URL");
    assert_eq!(parsed.path(), path, "{key}");
    assert_eq!(parsed.query(), None, "{key}");
    assert_eq!(parsed.fragment(), None, "{key}");
    let canonical = format!(
        "PUT\n{path}\n\nhost:{host}\nx-amz-content-sha256:{EMPTY}\nx-amz-date:{DATE}\n\n\
         host;x-amz-content-sha256;x-amz-date\n{EMPTY}"
    );
    assert_eq!(
        prepared.headers["authorization"],
        authorization_over(&canonical, "host;x-amz-content-sha256;x-amz-date"),
        "{key}"
    );
}

#[test]
fn a_path_style_url_carries_the_encoding_that_is_signed() {
    // A slash at the end of the endpoint adds no empty segment.
    for endpoint in ["http://127.0.0.1:9000", "http://127.0.0.1:9000/"] {
        let client = client_at(config(Some(endpoint), true));
        for (key, encoded) in KEYS {
            check_put(
                &client,
                key,
                &format!("http://127.0.0.1:9000/bkt/{encoded}"),
                "127.0.0.1:9000",
                &format!("/bkt/{encoded}"),
            );
        }
    }
}

#[test]
fn a_virtual_host_url_carries_the_encoding_that_is_signed() {
    let custom = client_at(config(Some("https://objects.example.com"), false));
    let public = client_at(config(None, false));
    for (client, host) in [
        (&custom, "bkt.objects.example.com"),
        (&public, "bkt.s3.us-east-1.amazonaws.com"),
    ] {
        for (key, encoded) in KEYS {
            check_put(
                client,
                key,
                &format!("https://{host}/{encoded}"),
                host,
                &format!("/{encoded}"),
            );
        }
    }
}

#[test]
fn a_query_follows_a_key_that_holds_a_question_mark_or_a_number_sign() {
    let client = client_at(config(None, false));
    let creds = client
        .credentials
        .credentials()
        .expect("static credentials");
    let query = [("uploadId".to_owned(), "a/b=".to_owned())];
    let prepared = client.prepare(
        "POST",
        "bkt",
        Some("a?b#c"),
        &query,
        &[],
        EMPTY,
        DATE,
        &creds,
    );
    let host = "bkt.s3.us-east-1.amazonaws.com";
    assert_eq!(
        prepared.url,
        format!("https://{host}/a%3Fb%23c?uploadId=a%2Fb%3D")
    );
    let canonical = format!(
        "POST\n/a%3Fb%23c\nuploadId=a%2Fb%3D\nhost:{host}\nx-amz-content-sha256:{EMPTY}\n\
         x-amz-date:{DATE}\n\nhost;x-amz-content-sha256;x-amz-date\n{EMPTY}"
    );
    assert_eq!(
        prepared.headers["authorization"],
        authorization_over(&canonical, "host;x-amz-content-sha256;x-amz-date")
    );
}

/// The request heads a loopback store received.
type Heads = Arc<Mutex<Vec<String>>>;

/// Reads one request: its head, then the body its `Content-Length` announces.
fn read_request(stream: &mut TcpStream) -> Option<String> {
    let mut head = Vec::new();
    let mut byte = [0u8; 1];
    while !head.ends_with(b"\r\n\r\n") {
        if stream.read(&mut byte).ok()? == 0 {
            return None;
        }
        head.push(byte[0]);
    }
    let head = String::from_utf8_lossy(&head).into_owned();
    let length = head_value(&head, "content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).ok()?;
    Some(head)
}

fn head_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().find_map(|line| {
        let (found, value) = line.split_once(':')?;
        found.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

fn request_line(head: &str) -> &str {
    head.lines().next().unwrap_or_default()
}

/// A whole response. `headers` is zero or more lines, each ended by CRLF.
fn response(status: &str, headers: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn found() -> String {
    response("200 OK", &format!("ETag: {ETAG}\r\n"), "")
}

fn missing() -> String {
    response("404 Not Found", "", "<Error><Code>NoSuchKey</Code></Error>")
}

fn concurrent_write() -> String {
    response(
        "409 Conflict",
        "",
        "<Error><Code>ConditionalRequestConflict</Code></Error>",
    )
}

/// A store on a loopback port that answers each request head with what `answer` returns.
fn serve(answer: impl Fn(&str) -> String + Send + 'static) -> (String, Heads) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let endpoint = format!("http://{}", listener.local_addr().expect("its address"));
    let heads = Heads::default();
    let received = Arc::clone(&heads);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let Some(head) = read_request(&mut stream) else {
                continue;
            };
            let reply = answer(&head);
            received.lock().expect("the heads").push(head);
            let _ = stream.write_all(reply.as_bytes());
        }
    });
    (endpoint, heads)
}

fn lines(heads: &Heads) -> Vec<String> {
    let heads = heads.lock().expect("the heads");
    heads
        .iter()
        .map(|head| request_line(head).to_owned())
        .collect()
}

#[test]
fn the_request_line_on_the_wire_is_the_encoded_key() {
    let (endpoint, heads) = serve(|_| missing());
    let mut client = S3StorageClient::loopback(&endpoint).expect("loopback S3 client");
    for (key, _) in KEYS {
        assert_eq!(client.read_control("bkt", key, LONG), Ok(None), "{key}");
    }
    let expected: Vec<String> = KEYS
        .iter()
        .map(|(_, encoded)| format!("GET /bkt/{encoded} HTTP/1.1"))
        .collect();
    assert_eq!(lines(&heads), expected);
}

#[test]
fn a_copy_names_its_source_and_destination_in_the_same_encoding() {
    let (endpoint, heads) = serve(|head| {
        if request_line(head).starts_with("HEAD") {
            found()
        } else {
            response(
                "200 OK",
                "",
                "<CopyObjectResult><ETag>&quot;def&quot;</ETag></CopyObjectResult>",
            )
        }
    });
    let mut client = S3StorageClient::loopback(&endpoint).expect("loopback S3 client");
    let generation = generation_of_etag(ETAG).expect("a generation");
    let copied = client.copy_object_create_only(
        "bkt",
        "raw/a b+%2E=#?ç",
        generation,
        "data/orders%2Ev1/x",
        LONG,
    );
    assert_eq!(copied, Ok(generation_of_etag("\"def\"")));
    let source = "raw/a%20b%2B%252E%3D%23%3F%C3%A7";
    assert_eq!(
        lines(&heads),
        [
            format!("HEAD /bkt/{source} HTTP/1.1"),
            "PUT /bkt/data/orders%252Ev1/x HTTP/1.1".to_owned(),
        ]
    );
    let heads = heads.lock().expect("the heads");
    assert_eq!(
        head_value(&heads[1], "x-amz-copy-source"),
        Some(format!("/bkt/{source}").as_str())
    );
}

#[test]
fn a_concurrent_write_is_a_store_failure_and_never_a_success_or_a_taken_name() {
    let generation = generation_of_etag(ETAG).expect("a generation");
    let (endpoint, _) = serve(|head| {
        let line = request_line(head);
        if line.starts_with("HEAD") {
            found()
        } else if line.starts_with("GET") {
            missing()
        } else {
            concurrent_write()
        }
    });
    let mut client = S3StorageClient::loopback(&endpoint).expect("loopback S3 client");
    assert_eq!(
        client.copy_object_create_only("bkt", "raw", generation, "data", LONG),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        client.delete_generation("bkt", "data", generation, LONG),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        client.compare_exchange_control("bkt", "pointer", None, b"new".to_vec(), LONG),
        Err(CommitError::StoreFailure)
    );
    assert_eq!(
        client.put("bkt", "data", b"x".to_vec(), LONG),
        Err(ExecutionError::Http)
    );
}

#[test]
fn a_concurrent_write_on_a_multipart_completion_aborts_the_upload_and_fails() {
    let (endpoint, heads) = serve(|head| {
        let line = request_line(head);
        if line.starts_with("POST") && line.contains("?uploads=") {
            response(
                "200 OK",
                "",
                "<InitiateMultipartUploadResult><UploadId>id</UploadId></InitiateMultipartUploadResult>",
            )
        } else if line.starts_with("PUT") {
            found()
        } else if line.starts_with("DELETE") {
            response("204 No Content", "", "")
        } else {
            concurrent_write()
        }
    });
    let mut client = client_at(S3Config {
        multipart_threshold_bytes: 1,
        ..config(Some(&endpoint), true)
    });
    assert_eq!(
        client.put("bkt", "data", b"xy".to_vec(), LONG),
        Err(ExecutionError::Http)
    );
    assert!(lines(&heads)[3].starts_with("DELETE /bkt/data?uploadId=id"));
}

#[test]
fn a_listing_has_one_deadline_over_all_its_pages() {
    // Every page takes a while and says there is another.
    let (endpoint, heads) = serve(|_| {
        thread::sleep(Duration::from_millis(200));
        response(
            "200 OK",
            "",
            "<ListBucketResult><IsTruncated>true</IsTruncated>\
             <NextContinuationToken>next</NextContinuationToken>\
             <Contents><Key>p/a</Key><LastModified>2026-12-05T00:00:00.000Z</LastModified>\
             <ETag>&quot;abc&quot;</ETag><Size>1</Size></Contents></ListBucketResult>",
        )
    });
    let mut client = S3StorageClient::loopback(&endpoint).expect("loopback S3 client");
    // Without the deadline the listing goes on to its 50 objects, ten seconds of pages.
    let listed = client.list_sized_objects("bkt", "p/", 50, Duration::from_secs(1));
    assert_eq!(listed, Err(CommitError::StoreFailure));
    assert!(heads.lock().expect("the heads").len() <= 6);
}
