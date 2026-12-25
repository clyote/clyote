//! A load that dies at any commit between two pages, run again, ends as a load that never died:
//! the same rows, each once, the same cursor and the same rows counted at it.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use serde_json::Value;

use crate::driver::Workspace;
use crate::suite::{
    Harness, PIPELINE_ID, Pair, Row, RunReport, RunRequest, STREAM, Seen, Source, day,
};

/// How long a run that died holds its lease, and a little more.
const LEASE_WAIT: Duration = Duration::from_secs(100);

/// A destination whose runs can be killed: its workspace and the lines of its destination.
pub trait Killable: Harness {
    fn documents(&self) -> (&Workspace, String);
}

/// Serve eight records, oldest first, two a page, those at or after `since`. The thread lives as
/// long as the test process.
fn paged_source() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the loopback source");
    let port = listener.local_addr().expect("source address").port();
    let rows: Vec<Value> = (1..=8)
        .map(|id| Row::new(i64::from(id), "row", &day(id)).json())
        .collect();
    thread::spawn(move || {
        for socket in listener.incoming() {
            let mut socket = socket.expect("a connection");
            let mut head = Vec::new();
            let mut byte = [0_u8];
            while !head.ends_with(b"\r\n\r\n") && head.len() < 8192 {
                if socket.read_exact(&mut byte).is_err() {
                    break;
                }
                head.push(byte[0]);
            }
            let head = String::from_utf8_lossy(&head).into_owned();
            let target = head
                .lines()
                .next()
                .and_then(|line| line.split(' ').nth(1))
                .unwrap_or("");
            let parameter = |name: &str| {
                target
                    .split(['?', '&'])
                    .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
                    .map(|value| value.replace("%3A", ":").replace("%3a", ":"))
            };
            let since = parameter("since").unwrap_or_default();
            let page: usize = parameter("page")
                .and_then(|page| page.parse().ok())
                .unwrap_or(1);
            let body: Vec<&Value> = rows
                .iter()
                .filter(|row| row["updated_at"].as_str().unwrap_or("") >= since.as_str())
                .skip(page.saturating_sub(1) * 2)
                .take(2)
                .collect();
            let body = serde_json::to_vec(&body).expect("source body");
            let _ = socket.write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .as_bytes(),
            );
            let _ = socket.write_all(&body);
            let _ = socket.flush();
        }
    });
    port
}

/// Make the workspace of `harness` read the paged source. A tenth of `max_records` is one page, so
/// a commit is due between every two pages.
fn prepare<H: Killable>(harness: &mut H, unused: &Source, port: u16) {
    let pair = Pair {
        sync_mode: "incremental",
        write_mode: "append",
    };
    harness.begin(pair, unused);
    let (workspace, _) = harness.documents();
    workspace.write(
        "source.yaml",
        &format!(
            "api_version: clyote/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: http://127.0.0.1:{port}/
check: {{stream_names: [{STREAM}]}}
streams:
  - name: {STREAM}
    path: items
    primary_key: [id]
    records_path: []
    pagination: {{type: page_number, page_size: 2, page_param: page, start_page: 1}}
    incremental:
      cursor_field: updated_at
      format: \"%Y-%m-%dT%H:%M:%SZ\"
      start: \"2026-01-01T00:00:00Z\"
      start_param: since
      oldest_first: true
    schema: {{type: object, properties: {{id: {{type: integer}}, name: {{type: string}}, updated_at: {{type: string}}}}}}
"
        ),
    );
    workspace.write(
        "pipeline.yaml",
        &format!(
            "id: {PIPELINE_ID}\nnetwork:\n  insecure_http_hosts: [\"127.0.0.1:{port}\"]\nlimits:\n  deadline_seconds: 30\n  max_records: 20\n  max_retries: 1\n  max_retry_delay_seconds: 1\nstreams:\n  - name: {STREAM}\n    sync_mode: incremental\n"
        ),
    );
}

fn run<H: Killable>(harness: &mut H, key: &str) -> RunReport {
    harness.run(&RunRequest::new(key))
}

/// The rows a reader sees, in order, and the committed cursor state.
fn committed<H: Killable>(harness: &mut H) -> (Vec<Seen>, Value) {
    let mut rows = harness.view();
    rows.sort();
    (rows, harness.committed_cursors())
}

pub fn a_load_killed_at_every_commit<H: Killable>(new: impl Fn() -> H) {
    let (unused, port) = (Source::start(), paged_source());

    let mut whole = new();
    prepare(&mut whole, &unused, port);
    let report = run(&mut whole, "run-1");
    assert!(report.succeeded(), "{report:?}");
    let expected = committed(&mut whole);
    assert_eq!(
        expected.0.iter().map(|row| row.id).collect::<Vec<_>>(),
        (1..=8).collect::<Vec<i64>>()
    );

    // Eight records make three commits between pages; each dies at each of its three points.
    let mut killed = Vec::new();
    for point in [
        "page_commit_before",
        "page_commit_sent",
        "page_commit_after",
    ] {
        for commit in 1..=3 {
            let at = format!("{point}:{commit}");
            let mut harness = new();
            prepare(&mut harness, &unused, port);
            let (workspace, fields) = harness.documents();
            let report = workspace.run_aborted_at(&fields, &RunRequest::new("run-1"), &at);
            assert!(!report.succeeded(), "{at}: {report:?}");
            killed.push((at, harness));
        }
    }
    thread::sleep(LEASE_WAIT);
    for (at, mut harness) in killed {
        let report = run(&mut harness, "run-2");
        assert!(report.succeeded(), "{at}: {report:?}");
        assert_eq!(committed(&mut harness), expected, "{at}");
    }
}
