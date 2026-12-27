#![cfg(all(feature = "http", feature = "localfs"))]
//! `clyote repair` of two stream shapes, through the real `clyote` binary and a loopback source,
//! on the `local` destination (always) and on `duckdb` (with its feature):
//!
//! 1. A child of parent records: `partitions.resolve` with `incremental_dependency: true`, a
//!    datetime cursor that sends both window bounds, and a live cursor for each partition. A
//!    repair reads every window through every partition the parent range yields, commits the
//!    window once, and never writes a live cursor.
//! 2. A stream whose API takes no end bound (and two list partitions): refused without
//!    `--client-side-range`, and with it read to the present once for each partition, keeping the
//!    rows of the range and counting the others as outside it.
//!
//! 3. The first shape with a parents' list that takes both bounds: a repair lists the parents again
//!    whatever day they changed and whatever their bounds say of the clock, and `replace` stops at
//!    an ignored refusal.
//!
//! 4. The second shape without its partitions on a date-partitioned `local` destination: `replace`
//!    holds each row once also where a row lies in the folder of another day.
//!
//! Until now these shapes were proven only by core tests with fake sinks.

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tiny_http::{Header, Response, Server};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Longest one `clyote` child may run before the test kills it and fails with its output.
const CHILD_TIMEOUT: Duration = Duration::from_secs(240);

/// The pipeline of both shapes and the file that holds it, from the workspace directory.
const PIPELINE_ID: &str = "shape-repair";
const PIPELINE_FILE: &str = "pipelines/shape-repair/pipeline.yaml";

/// One row of the destination: id, day, value.
type Row = (i64, String, String);

fn day(n: u32) -> String {
    format!("2026-02-{n:02}")
}

/// The day of the month of a seeded day.
fn day_number(day: &str) -> u32 {
    day[8..10].parse().expect("a seeded day")
}

/// Midnight UTC on the day, in milliseconds.
fn milliseconds(n: u32) -> String {
    format!("{}T00:00:00.000Z", day(n))
}

/// The day of a bound: the source compares days.
fn day_of(bound: &str) -> &str {
    bound.get(..10).unwrap_or(bound)
}

// ---- The source ----

/// A row the source serves: the partition it belongs to (a parent's id, or a region), its id, day
/// and value.
#[derive(Clone)]
struct Item {
    partition: String,
    id: i64,
    day: String,
    val: String,
}

/// Six days of two rows in each partition: the id is the partition's base plus ten times the day
/// plus one or two.
fn seeded_items(partitions: &[(&str, i64)]) -> Vec<Item> {
    partitions
        .iter()
        .flat_map(|(partition, base)| {
            (1..=6_u32).flat_map(move |n| {
                (1..=2_i64).map(move |k| Item {
                    partition: (*partition).to_owned(),
                    id: base + i64::from(n) * 10 + k,
                    day: day(n),
                    val: "v1".to_owned(),
                })
            })
        })
        .collect()
}

/// A data request the source saw: the partition it names (empty for the parents' own list) and its
/// start bound.
struct Seen {
    partition: String,
    since: String,
}

struct SourceState {
    items: Mutex<Vec<Item>>,
    /// Every request of a data endpoint, in the order the source received them.
    log: Mutex<Vec<Seen>>,
    /// A request of this partition is answered with a server error.
    fail_partition: Mutex<Option<String>>,
    /// A request whose start bound is this day or later is answered with a server error.
    fail_from: Mutex<Option<String>>,
    /// The parents the source lists: id and the day each was last updated.
    parents: Mutex<Vec<(String, String)>>,
    /// A request of this partition is answered with this status.
    deny: Mutex<Option<(String, u16)>>,
}

/// The parents the child shape lists at first: all updated after every range the tests of that shape
/// repair, so that a parent read from the range's first instant still names them.
const PARENTS: [&str; 2] = ["p1", "p2"];
const PARENT_UPDATED_AT: &str = "2026-02-06";

fn serve(request: tiny_http::Request, state: &SourceState) {
    let url = request.url().to_owned();
    let (path, query) = url.split_once('?').unwrap_or((url.as_str(), ""));
    let (mut since, mut until, mut region) = (String::new(), String::new(), String::new());
    for pair in query.split('&') {
        match pair.split_once('=') {
            Some(("updated_since", value)) => since = value.to_owned(),
            Some(("updated_until", value)) => until = value.to_owned(),
            Some(("region", value)) => region = value.to_owned(),
            _ => {}
        }
    }
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    let partition = match segments.as_slice() {
        ["parents", parent, "children"] => (*parent).to_owned(),
        ["items"] => region,
        _ => String::new(),
    };
    state.log.lock().unwrap().push(Seen {
        partition: partition.clone(),
        since: since.clone(),
    });
    let header = Header::from_bytes("Content-Type", "application/json").unwrap();
    if matches!(segments.as_slice(), ["parents"]) {
        let parents: Vec<Value> = state
            .parents
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, updated_at)| {
                (since.is_empty() || day_of(&since) <= updated_at.as_str())
                    && (until.is_empty() || day_of(&until) >= updated_at.as_str())
            })
            .map(|(id, updated_at)| json!({"id": id, "updated_at": updated_at}))
            .collect();
        let body = serde_json::to_vec(&json!({ "items": parents })).unwrap();
        let _ = request.respond(Response::from_data(body).with_header(header));
        return;
    }
    let denied = state
        .deny
        .lock()
        .unwrap()
        .as_ref()
        .filter(|(denied, _)| *denied == partition)
        .map(|(_, status)| *status);
    if let Some(status) = denied {
        let _ = request.respond(Response::from_string("refused").with_status_code(status));
        return;
    }
    let partition_down = !partition.is_empty()
        && state.fail_partition.lock().unwrap().as_deref() == Some(partition.as_str());
    let from_down = state
        .fail_from
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|from| !since.is_empty() && day_of(&since) >= from.as_str());
    if partition_down || from_down {
        let _ = request.respond(Response::from_string("unavailable").with_status_code(500));
        return;
    }
    let rows: Vec<Value> = state
        .items
        .lock()
        .unwrap()
        .iter()
        .filter(|item| {
            item.partition == partition
                && (since.is_empty() || day_of(&item.day) >= day_of(&since))
                && (until.is_empty() || day_of(&item.day) <= day_of(&until))
        })
        .map(|item| json!({"id": item.id, "updated_at": item.day, "val": item.val}))
        .collect();
    let body = serde_json::to_vec(&json!({ "items": rows })).unwrap();
    let _ = request.respond(Response::from_data(body).with_header(header));
}

struct Source {
    host: String,
    base_url: String,
    state: Arc<SourceState>,
    shutdown: Arc<AtomicBool>,
    handle: Option<thread::JoinHandle<()>>,
}

impl Source {
    fn start(items: Vec<Item>) -> Self {
        let server = Server::http("127.0.0.1:0").expect("bind loopback source");
        let addr = server.server_addr().to_ip().expect("ip addr");
        let host = format!("127.0.0.1:{}", addr.port());
        let state = Arc::new(SourceState {
            items: Mutex::new(items),
            log: Mutex::new(Vec::new()),
            fail_partition: Mutex::new(None),
            fail_from: Mutex::new(None),
            parents: Mutex::new(
                PARENTS
                    .iter()
                    .map(|id| ((*id).to_owned(), PARENT_UPDATED_AT.to_owned()))
                    .collect(),
            ),
            deny: Mutex::new(None),
        });
        let shutdown = Arc::new(AtomicBool::new(false));
        let (served, stop) = (Arc::clone(&state), Arc::clone(&shutdown));
        let handle = thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(50)) else {
                    continue;
                };
                let served = Arc::clone(&served);
                thread::spawn(move || serve(request, &served));
            }
        });
        Self {
            base_url: format!("http://{host}"),
            host,
            state,
            shutdown,
            handle: Some(handle),
        }
    }

    /// Replace the rows of one partition and one day with `rows`.
    fn set_day(&self, partition: &str, n: u32, rows: &[(i64, &str)]) {
        let mut items = self.state.items.lock().unwrap();
        items.retain(|item| !(item.partition == partition && item.day == day(n)));
        items.extend(rows.iter().map(|(id, val)| Item {
            partition: partition.to_owned(),
            id: *id,
            day: day(n),
            val: (*val).to_owned(),
        }));
    }

    /// The rows the source serves now, ordered by id.
    fn served(&self) -> Vec<Row> {
        let mut rows: Vec<Row> = self
            .state
            .items
            .lock()
            .unwrap()
            .iter()
            .map(|item| (item.id, item.day.clone(), item.val.clone()))
            .collect();
        rows.sort();
        rows
    }

    /// How many requests the source has answered or refused, parents' lists included.
    fn requests(&self) -> usize {
        self.state.log.lock().unwrap().len()
    }

    /// How many requests of `partition` named `since` as their start bound so far.
    fn requests_of(&self, partition: &str, since: &str) -> usize {
        self.state
            .log
            .lock()
            .unwrap()
            .iter()
            .filter(|seen| seen.partition == partition && seen.since == since)
            .count()
    }

    /// Replace the parents the source lists.
    fn set_parents(&self, parents: &[(&str, &str)]) {
        *self.state.parents.lock().unwrap() = parents
            .iter()
            .map(|(id, updated_at)| ((*id).to_owned(), (*updated_at).to_owned()))
            .collect();
    }

    fn set_parent(&self, id: &str, updated_at: &str) {
        for parent in self.state.parents.lock().unwrap().iter_mut() {
            if parent.0 == id {
                parent.1 = updated_at.to_owned();
            }
        }
    }

    fn deny(&self, denied: Option<(&str, u16)>) {
        *self.state.deny.lock().unwrap() =
            denied.map(|(partition, status)| (partition.to_owned(), status));
    }

    fn fail_partition(&self, partition: Option<&str>) {
        *self.state.fail_partition.lock().unwrap() = partition.map(str::to_owned);
    }

    fn fail_from(&self, from: Option<&str>) {
        *self.state.fail_from.lock().unwrap() = from.map(str::to_owned);
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

// ---- Running the binary ----

fn drain<R: Read + Send + 'static>(pipe: Option<R>) -> thread::JoinHandle<Vec<u8>> {
    thread::spawn(move || {
        let mut bytes = Vec::new();
        if let Some(mut pipe) = pipe {
            let _ = pipe.read_to_end(&mut bytes);
        }
        bytes
    })
}

/// Waits for a child for at most `limit`; a child still running then is killed and the test fails
/// with what it printed.
fn finish(mut child: std::process::Child, what: &str, limit: Duration) -> std::process::Output {
    let stdout = drain(child.stdout.take());
    let stderr = drain(child.stderr.take());
    let deadline = Instant::now() + limit;
    let status = loop {
        match child.try_wait().expect("poll child") {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                panic!(
                    "{what} did not end within {limit:?}\nstdout: {}\nstderr: {}",
                    String::from_utf8_lossy(&stdout.join().unwrap_or_default()),
                    String::from_utf8_lossy(&stderr.join().unwrap_or_default())
                );
            }
            None => thread::sleep(Duration::from_millis(50)),
        }
    };
    std::process::Output {
        status,
        stdout: stdout.join().unwrap_or_default(),
        stderr: stderr.join().unwrap_or_default(),
    }
}

// ---- The destinations ----

/// How the test reaches what a destination holds.
trait Dest {
    fn label(&self) -> &'static str;
    /// The `destination:` block of the pipeline.
    fn destination(&self) -> String;
    /// What the output schema adds to the cursor column's type: a date column for a table.
    fn date_column(&self) -> &'static str;
    /// Every row of the stream, ordered by id.
    fn rows(&mut self, stream: &str) -> Vec<Row>;
    /// The commit pointer of the pipeline.
    fn pointer(&mut self) -> Value;
}

/// The stream's key as the commit pointer stores it.
fn stream_key(stream: &str) -> String {
    serde_json::to_string(&(None::<&str>, stream)).expect("a stream key serializes")
}

/// The name, generation and body of a local object file, or `None` when its size does not agree
/// with its header: generation (u64), name length (u32) and body length (u64), big-endian.
fn parse_local_object(bytes: &[u8]) -> Option<(String, i64, Vec<u8>)> {
    if bytes.len() < 20 {
        return None;
    }
    let generation = u64::from_be_bytes(bytes[0..8].try_into().ok()?);
    let name_len = u32::from_be_bytes(bytes[8..12].try_into().ok()?) as usize;
    let body_len = u64::from_be_bytes(bytes[12..20].try_into().ok()?) as usize;
    if 20 + name_len + body_len != bytes.len() {
        return None;
    }
    let name = String::from_utf8(bytes[20..20 + name_len].to_vec()).ok()?;
    Some((name, generation as i64, bytes[20 + name_len..].to_vec()))
}

/// The objects of a `local` destination directory, by name: one file each under `objects/`.
fn local_objects(root: &Path) -> BTreeMap<String, (i64, Vec<u8>)> {
    let mut objects = BTreeMap::new();
    if let Ok(entries) = fs::read_dir(root.join("_clyote/objects")) {
        for entry in entries.flatten() {
            // A file that starts with a dot is a write that never reached its rename.
            if entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            let Ok(bytes) = fs::read(entry.path()) else {
                continue;
            };
            if let Some((name, generation, body)) = parse_local_object(&bytes) {
                objects.insert(name, (generation, body));
            }
        }
    }
    objects
}

/// A `local` destination: a directory, Parquet objects, the commit pointer beside them.
struct Local {
    dir: PathBuf,
}

impl Local {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-repair-shapes-local-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).expect("create the destination directory");
        Self { dir }
    }

    /// The paths of the objects the stream's view lists, those of its segments first.
    fn view_paths(&mut self, stream: &str) -> Vec<String> {
        let objects = local_objects(&self.dir);
        let pointer = self.pointer();
        let view = &pointer["streams"][stream_key(stream).as_str()];
        let mut listed: Vec<Value> = Vec::new();
        for segment in view["segments"].as_array().into_iter().flatten() {
            let path = segment["path"].as_str().unwrap_or("");
            let (_, body) = objects
                .get(path)
                .unwrap_or_else(|| panic!("the view segment {path} is missing"));
            let document: Value = serde_json::from_slice(body).expect("a view segment is JSON");
            listed.extend(document["objects"].as_array().cloned().unwrap_or_default());
        }
        listed.extend(view["objects"].as_array().cloned().unwrap_or_default());
        listed
            .iter()
            .map(|object| object["path"].as_str().unwrap_or("").to_owned())
            .collect()
    }

    /// Overwrites the bytes of the object `name` with zeros of the same length, so that a read of
    /// it fails. Returns its file and what the file held.
    fn damage(&self, name: &str) -> (PathBuf, Vec<u8>) {
        for entry in fs::read_dir(self.dir.join("_clyote/objects"))
            .expect("the objects")
            .flatten()
        {
            let Ok(bytes) = fs::read(entry.path()) else {
                continue;
            };
            let Some((found, _, body)) = parse_local_object(&bytes) else {
                continue;
            };
            if found == name {
                let mut damaged = bytes.clone();
                damaged[bytes.len() - body.len()..].fill(0);
                fs::write(entry.path(), damaged).expect("damage the object");
                return (entry.path(), bytes);
            }
        }
        panic!("local: no object {name}");
    }
}

impl Drop for Local {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

impl Dest for Local {
    fn label(&self) -> &'static str {
        "local"
    }

    fn destination(&self) -> String {
        format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            self.dir.display()
        )
    }

    fn date_column(&self) -> &'static str {
        ""
    }

    fn rows(&mut self, stream: &str) -> Vec<Row> {
        let paths = self.view_paths(stream);
        let objects = local_objects(&self.dir);
        let mut rows: Vec<Row> = Vec::new();
        for path in &paths {
            let (_, body) = objects
                .get(path)
                .unwrap_or_else(|| panic!("the view object {path} is missing"));
            let decoded = clyote_formats::decode_parquet_records(body, 64 << 20, 1_000_000)
                .unwrap_or_else(|error| panic!("{path} is not readable Parquet: {error:?}"));
            for row in decoded {
                rows.push((
                    row["id"].as_i64().expect("a row has an integer id"),
                    row["updated_at"]
                        .as_str()
                        .expect("a row has a day")
                        .to_owned(),
                    row["val"].as_str().expect("a row has a value").to_owned(),
                ));
            }
        }
        rows.sort();
        rows
    }

    fn pointer(&mut self) -> Value {
        let name = format!("pipelines/{PIPELINE_ID}/commit-pointer.json");
        let objects = local_objects(&self.dir);
        let (_, body) = objects
            .get(&name)
            .unwrap_or_else(|| panic!("local: no commit pointer {name}"));
        serde_json::from_slice(body).expect("the pointer is JSON")
    }
}

/// A DuckDB file: one table for the stream, the commit pointer in the control table.
#[cfg(feature = "duckdb")]
struct DuckDb {
    path: PathBuf,
    dir: PathBuf,
}

#[cfg(feature = "duckdb")]
impl DuckDb {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-repair-shapes-duckdb-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).expect("create the database directory");
        Self {
            path: dir.join("warehouse.duckdb"),
            dir,
        }
    }
}

#[cfg(feature = "duckdb")]
impl Drop for DuckDb {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[cfg(feature = "duckdb")]
impl Dest for DuckDb {
    fn label(&self) -> &'static str {
        "duckdb"
    }

    fn destination(&self) -> String {
        format!(
            "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
            self.path.display()
        )
    }

    fn date_column(&self) -> &'static str {
        ", format: date"
    }

    fn rows(&mut self, stream: &str) -> Vec<Row> {
        let connection = clyote_duckdb::open(&self.path).expect("open the database file");
        let mut statement = connection
            .prepare(&format!(
                "SELECT id, CAST(updated_at AS VARCHAR), val FROM clyote_{stream} ORDER BY id"
            ))
            .expect("prepare");
        statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .expect("query")
            .map(|row| row.expect("row"))
            .collect()
    }

    fn pointer(&mut self) -> Value {
        let connection = clyote_duckdb::open(&self.path).expect("open the database file");
        let mut statement = connection
            .prepare("SELECT decode(bytes) FROM clyote_control_objects")
            .expect("prepare");
        let texts: Vec<String> = statement
            .query_map([], |row| row.get::<_, String>(0))
            .expect("query")
            .map(|row| row.expect("row"))
            .collect();
        texts
            .into_iter()
            .filter_map(|text| serde_json::from_str::<Value>(&text).ok())
            .filter(|value| {
                value.get("cursor_states").is_some()
                    && value.get("streams").is_some()
                    && value.get("history").is_some()
            })
            // The control table holds earlier copies of the pointer's parts too: the pointer is
            // the one with the longest history.
            .max_by_key(|value| value["history"].as_array().map_or(0, Vec::len))
            .expect("duckdb: no commit pointer in the control table")
    }
}

// ---- The documents ----

#[derive(Clone, Copy, PartialEq, Eq)]
enum Shape {
    /// `children`: a child of the records of `parents`, read through `incremental_dependency`.
    Children,
    /// `items`: two list partitions, a start bound and no end bound.
    ClientSide,
    /// `Children` with a parents' list that takes both bounds, and children that ignore a refusal.
    ChildrenBounded,
    /// `Children` with a parents' list from 30 days ago to 10 days ago, both read from the clock.
    ChildrenClock,
    /// `Children` with a granularity of zero: a window's end is the next window's start.
    ChildrenNoGranularity,
    /// `ChildrenNoGranularity`, the children's cursor in milliseconds.
    ChildrenFraction,
}

impl Shape {
    fn stream(self) -> &'static str {
        match self {
            Self::Children
            | Self::ChildrenBounded
            | Self::ChildrenClock
            | Self::ChildrenNoGranularity
            | Self::ChildrenFraction => "children",
            Self::ClientSide => "items",
        }
    }
}

const CHILDREN_MANIFEST: &str = r#"api_version: clyote/v1
kind: manifest
id: shape
version: "1.0.0"
config_schema:
  type: object
  additionalProperties: false
  properties:
    start_date: { type: string }
    end_date: { type: string }
  required: [start_date, end_date]
base_url: "@BASE@"
auth:
  type: none
streams:
  - name: parents
    path: /parents
    method: GET
    primary_key: [id]
    records_path: [items]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{ config.start_date }}"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      additionalProperties: true
  - name: children
    path: "/parents/{{ stream_partition['parent_id'] }}/children"
    method: GET
    primary_key: [id]
    records_path: [items]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{ config.start_date }}"
      end: "{{ config.end_date }}"
      start_param: updated_since
      end_param: updated_until
      inject_into: request_parameter
      step: P10D
      granularity: P1D
    partitions:
      resolve:
        parent_stream: parents
        parent_key: id
        param: parent_id
        inject_into: path
        incremental_dependency: true
    schema:
      type: object
      properties:
        id: { type: integer }
        updated_at: { type: string }
        val: { type: string }
      required: [id, updated_at, val]
"#;

/// [`CHILDREN_MANIFEST`] whose parents' list takes an end bound too, and whose children ignore a
/// refused or absent parent.
fn bounded_manifest() -> String {
    CHILDREN_MANIFEST
        .replacen(
            "      start_param: updated_since\n",
            "      start_param: updated_since\n      end_param: updated_until\n",
            1,
        )
        .replace(
            "  - name: children\n",
            "  - name: children\n    retry:\n      rules:\n        - action: ignore\n          http_codes:\n            - 403\n            - 404\n",
        )
}

/// [`CHILDREN_MANIFEST`] whose parents' list starts and ends at instants read from the clock.
fn clock_manifest() -> String {
    CHILDREN_MANIFEST.replacen(
        "      start: \"{{ config.start_date }}\"\n      start_param: updated_since\n",
        "      start: \"{{ (now_utc() - duration('P30D')).strftime('%Y-%m-%d') }}\"\n      \
         end: \"{{ (now_utc() - duration('P10D')).strftime('%Y-%m-%d') }}\"\n      \
         start_param: updated_since\n      end_param: updated_until\n",
        1,
    )
}

/// The children's cursor in milliseconds, with no granularity. It reads a bare day too, which is
/// how the bounds are written.
fn fraction_manifest() -> String {
    CHILDREN_MANIFEST
        .replacen(
            "format: \"%Y-%m-%d\"\n      start: \"{{ config.start_date }}\"\n      end:",
            "format: \"%Y-%m-%dT%H:%M:%S.%_msZ\"\n      read_formats:\n        - \"%Y-%m-%d\"\n      start: \"{{ config.start_date }}\"\n      end:",
            1,
        )
        .replacen("granularity: P1D", "granularity: PT0S", 1)
}

const CLIENT_SIDE_MANIFEST: &str = r#"api_version: clyote/v1
kind: manifest
id: shape
version: "1.0.0"
config_schema:
  type: object
  additionalProperties: false
  properties:
    start_date: { type: string }
  required: [start_date]
base_url: "@BASE@"
auth:
  type: none
streams:
  - name: items
    path: /items
    method: GET
    primary_key: [id]
    records_path: [items]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{ config.start_date }}"
      start_param: updated_since
      inject_into: request_parameter
    partitions:
      values: [a, b]
      param: region
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: { type: integer }
        updated_at: { type: string }
        val: { type: string }
      required: [id, updated_at, val]
"#;

const PIPELINE: &str = r#"api_version: clyote/v1
kind: pipeline
id: @ID@
source:
  manifest: shape
  config:
@CONFIG@  network:
    insecure_http_hosts: ["@HOST@"]
@DESTINATION@limits:
  deadline_seconds: 20
streams:
  - name: @STREAM@
    sync_mode: incremental
output:
  write_mode: append
  schema:
    type: object
    properties:
      id: { type: integer }
      updated_at: { type: string@DATE@ }
      val: { type: string }
    required: [id, updated_at, val]
"#;

struct Workspace {
    dir: PathBuf,
    shape: Shape,
}

impl Workspace {
    fn new(dest: &dyn Dest, api: &Source, shape: Shape) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-repair-shapes-{}-{}-{}",
            dest.label(),
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(dir.join("manifests/shape")).expect("create the manifest directory");
        fs::create_dir_all(dir.join("pipelines/shape-repair"))
            .expect("create the pipeline directory");
        let both = "    start_date: \"2026-02-01\"\n    end_date: \"2026-02-07\"\n";
        let (manifest, config) = match shape {
            Shape::Children => (CHILDREN_MANIFEST.to_owned(), both),
            Shape::ChildrenBounded => (bounded_manifest(), both),
            Shape::ChildrenClock => (clock_manifest(), both),
            Shape::ChildrenNoGranularity => (
                CHILDREN_MANIFEST.replacen("granularity: P1D", "granularity: PT0S", 1),
                both,
            ),
            Shape::ChildrenFraction => (fraction_manifest(), both),
            Shape::ClientSide => (
                CLIENT_SIDE_MANIFEST.to_owned(),
                "    start_date: \"2026-02-01\"\n",
            ),
        };
        fs::write(
            dir.join("manifests/shape/manifest.yaml"),
            manifest.replace("@BASE@", &api.base_url),
        )
        .expect("write the manifest");
        fs::write(
            dir.join(PIPELINE_FILE),
            PIPELINE
                .replace("@ID@", PIPELINE_ID)
                .replace("@CONFIG@", config)
                .replace("@HOST@", &api.host)
                .replace("@DESTINATION@", &dest.destination())
                .replace("@STREAM@", shape.stream())
                .replace("@DATE@", dest.date_column()),
        )
        .expect("write the pipeline");
        Self { dir, shape }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
        command
            .current_dir(&self.dir)
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("TMPDIR", std::env::temp_dir())
            .envs(
                ["LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH"]
                    .into_iter()
                    .filter_map(|name| std::env::var(name).ok().map(|value| (name, value))),
            )
            .stdin(Stdio::null());
        command
    }

    /// Run `clyote` with `args`: its exit code, the JSON document on standard output (`Null` when
    /// there is none) and standard error.
    fn exec(&self, args: &[&str]) -> (Option<i32>, Value, String) {
        let child = self
            .command()
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start clyote");
        let out = finish(child, &format!("clyote {}", args.join(" ")), CHILD_TIMEOUT);
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        (
            out.status.code(),
            serde_json::from_str(stdout.trim()).unwrap_or(Value::Null),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }

    fn live(&self) -> (Option<i32>, Value, String) {
        self.exec(&["run", "--pipeline", PIPELINE_FILE, "--json"])
    }

    /// The arguments of `repair` over `[from, to)` in windows of one day, with `--plan` for the
    /// operation `plan`.
    fn repair_args<'a>(
        &self,
        operation: &str,
        from: &'a str,
        to: &'a str,
        dedup: &'a str,
        extra: &[&'a str],
    ) -> Vec<&'a str> {
        let mut args = vec![
            "repair",
            "--pipeline",
            PIPELINE_FILE,
            "--stream",
            self.shape.stream(),
            "--from",
            from,
            "--to",
            to,
            "--dedup",
            dedup,
            "--step",
            "P1D",
            "--json",
        ];
        args.extend_from_slice(extra);
        args.push(if operation == "plan" {
            "--plan"
        } else {
            "--yes"
        });
        args
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// What a refused command printed, whichever stream it used.
fn printed(result: &(Option<i32>, Value, String)) -> String {
    format!("{} {}", result.1, result.2)
}

fn by_day(rows: &[Row], n: u32) -> Vec<(i64, String)> {
    rows.iter()
        .filter(|(_, date, _)| *date == day(n))
        .map(|(id, _, val)| (*id, val.clone()))
        .collect()
}

fn pairs(rows: &[(i64, &str)]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|(id, val)| (*id, (*val).to_owned()))
        .collect()
}

/// The live cursors of every stream, as the pointer holds them.
fn cursors(dest: &mut dyn Dest) -> Value {
    dest.pointer()["cursor_states"].clone()
}

// ---- A child of parent records ----

/// The whole scenario of a child of parent records, on one destination.
fn run_children_scenario(dest: &mut dyn Dest) {
    let label = dest.label();
    let stream = Shape::Children.stream();
    let api = Source::start(seeded_items(&[("p1", 1000), ("p2", 2000)]));
    let ws = Workspace::new(dest, &api, Shape::Children);

    // 1. The live run reads both parents' children and keeps a live cursor for each partition.
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = dest.rows(stream);
    assert_eq!(seeded, api.served(), "{label}: the live run's rows");
    assert_eq!(seeded.len(), 24, "{label}: two parents, six days, two rows");
    let cursor_before = cursors(dest);
    assert!(
        cursor_before
            .as_object()
            .is_some_and(|states| !states.is_empty()),
        "{label}: the live run set a cursor: {cursor_before}"
    );

    // 2. The plan names the parent stream and the cursor of each partition, and sends no request.
    let requests = api.requests();
    let (code, plan, err) =
        ws.exec(&ws.repair_args("plan", "2026-02-03", "2026-02-05", "replace", &[]));
    assert_eq!(code, Some(0), "{label}: plan: {plan} {err}");
    assert_eq!(plan["windows"], 2, "{label}: {plan}");
    assert_eq!(plan["partitions"]["known"], Value::Null, "{label}: {plan}");
    assert_eq!(
        plan["partitions"]["parents"],
        json!(["parents"]),
        "{label}: {plan}"
    );
    assert_eq!(
        plan["partitions"]["cursor_per_partition"], true,
        "{label}: {plan}"
    );
    assert_eq!(
        plan["partitions"]["requests_bounded"], false,
        "{label}: {plan}"
    );
    assert_eq!(api.requests(), requests, "{label}: a plan sends no request");

    // 3. One parent is down: the window commits nothing for either, and no cursor moves.
    api.set_day("p1", 3, &[(1031, "v2")]);
    api.set_day("p2", 3, &[(2031, "v1"), (2032, "v1"), (2033, "v1")]);
    api.fail_partition(Some("p2"));
    let args = ws.repair_args("run", "2026-02-03", "2026-02-04", "replace", &[]);
    let (code, failed, err) = ws.exec(&args);
    assert_ne!(code, Some(0), "{label}: a partition failed: {failed} {err}");
    assert_eq!(
        dest.rows(stream),
        seeded,
        "{label}: a window with one partition down changes no row of either"
    );
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: no live cursor moved"
    );

    // 4. The parent is back: the day holds the rows of both partitions, once each.
    api.fail_partition(None);
    let (code, repair, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(repair["repair_status"], "complete", "{label}: {repair}");
    assert_eq!(repair["rows"]["written"], 4, "{label}: {repair}");
    let rows = dest.rows(stream);
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(1031, "v2"), (2031, "v1"), (2032, "v1"), (2033, "v1")]),
        "{label}: the day holds the source's rows of both partitions"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(
            by_day(&rows, n),
            by_day(&seeded, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: a repair never moves a live cursor"
    );

    // 5. The same repair again is answered as complete, reads nothing and changes nothing.
    let requests = api.requests();
    let (code, again, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repeated repair: {again} {err}");
    assert_eq!(again["ran"], false, "{label}: {again}");
    assert_eq!(
        api.requests(),
        requests,
        "{label}: a complete repair sends no request"
    );
    assert_eq!(
        dest.rows(stream),
        rows,
        "{label}: a repeated repair converges"
    );

    // 6. A failure at the second window keeps the first, and the next run never reads it again.
    api.set_day("p1", 4, &[(1041, "v3"), (1042, "v1")]);
    api.set_day("p1", 5, &[(1051, "v3")]);
    api.set_day("p2", 5, &[(2051, "v3"), (2052, "v1")]);
    api.fail_from(Some("2026-02-05"));
    let args = ws.repair_args("run", "2026-02-04", "2026-02-06", "replace", &[]);
    let (code, failed, err) = ws.exec(&args);
    assert_ne!(
        code,
        Some(0),
        "{label}: the second window fails: {failed} {err}"
    );
    let partial = dest.rows(stream);
    assert_eq!(
        by_day(&partial, 4),
        pairs(&[(1041, "v3"), (1042, "v1"), (2041, "v1"), (2042, "v1")]),
        "{label}: the first window stayed, for both partitions"
    );
    assert_eq!(
        by_day(&partial, 5),
        by_day(&rows, 5),
        "{label}: the failed window changed nothing"
    );
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: no live cursor moved"
    );
    let first_window_reads: usize = ["p1", "p2"]
        .iter()
        .map(|partition| api.requests_of(partition, "2026-02-04"))
        .sum();
    assert!(
        first_window_reads >= 2,
        "{label}: the first window read both partitions: {first_window_reads}"
    );
    api.fail_from(None);
    let (code, resumed, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: resumed repair: {resumed} {err}");
    assert_eq!(resumed["repair_status"], "complete", "{label}: {resumed}");
    assert_eq!(
        resumed["windows"]["committed_total"], 2,
        "{label}: {resumed}"
    );
    let completed = dest.rows(stream);
    assert_eq!(
        by_day(&completed, 5),
        pairs(&[(1051, "v3"), (2051, "v3"), (2052, "v1")]),
        "{label}: the re-run repaired the second window for both partitions"
    );
    assert_eq!(by_day(&completed, 4), by_day(&partial, 4), "{label}");
    let reads_after: usize = ["p1", "p2"]
        .iter()
        .map(|partition| api.requests_of(partition, "2026-02-04"))
        .sum();
    assert_eq!(
        reads_after, first_window_reads,
        "{label}: the committed window was not read again"
    );
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: no live cursor moved"
    );

    // 7. `skip_existing` adds the row a day lacks, in either partition, and keeps the ones it has.
    api.set_day("p1", 2, &[(1021, "v1"), (1022, "v9"), (1023, "v1")]);
    let (code, skipped, err) =
        ws.exec(&ws.repair_args("run", "2026-02-02", "2026-02-03", "skip_existing", &[]));
    assert_eq!(code, Some(0), "{label}: skip_existing: {skipped} {err}");
    assert_eq!(skipped["rows"]["written"], 1, "{label}: {skipped}");
    assert_eq!(skipped["rows"]["skipped_existing"], 4, "{label}: {skipped}");
    assert_eq!(
        by_day(&dest.rows(stream), 2),
        pairs(&[
            (1021, "v1"),
            (1022, "v1"),
            (1023, "v1"),
            (2021, "v1"),
            (2022, "v1")
        ]),
        "{label}: skip_existing kept 1022 and added 1023"
    );
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: no live cursor moved"
    );
}

#[test]
fn local_repair_of_a_child_of_parent_records_replaces_each_window_once_for_every_partition() {
    run_children_scenario(&mut Local::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_of_a_child_of_parent_records_replaces_each_window_once_for_every_partition() {
    run_children_scenario(&mut DuckDb::new());
}

// ---- Parents outside the range ----

/// Each part on `local` (always) and on `duckdb` (with its feature).
macro_rules! on_both {
    ($part:ident, $local:ident, $duckdb:ident) => {
        #[test]
        fn $local() {
            $part(&mut Local::new());
        }

        #[cfg(feature = "duckdb")]
        #[test]
        fn $duckdb() {
            $part(&mut DuckDb::new());
        }
    };
}

/// A child of two parents after its live run.
struct Family {
    api: Source,
    ws: Workspace,
    /// The destination's rows after the live run.
    seeded: Vec<Row>,
    /// The live cursors after the live run.
    cursors: Value,
}

/// The live run of the shape `shape`, with both parents last updated on `updated_at`.
fn family(dest: &mut dyn Dest, shape: Shape, updated_at: &str) -> Family {
    let label = dest.label();
    let api = Source::start(seeded_items(&[("p1", 1000), ("p2", 2000)]));
    api.set_parent("p1", updated_at);
    api.set_parent("p2", updated_at);
    let ws = Workspace::new(dest, &api, shape);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = dest.rows(shape.stream());
    assert_eq!(seeded, api.served(), "{label}: the live run's rows");
    let cursors = cursors(dest);
    Family {
        api,
        ws,
        seeded,
        cursors,
    }
}

/// Repairs day `n` alone with `dedup`: it must succeed and leave the live cursors as they were.
/// Returns the JSON document the run printed.
fn repair_day(dest: &mut dyn Dest, family: &Family, n: u32, dedup: &str) -> Value {
    let label = dest.label();
    let (from, to) = (day(n), day(n + 1));
    let (code, repair, err) = family
        .ws
        .exec(&family.ws.repair_args("run", &from, &to, dedup, &[]));
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(
        cursors(dest),
        family.cursors,
        "{label}: a repair never moves a live cursor"
    );
    repair
}

/// `replace` of a day whose `p1` rows changed at the source: both parents must be read again.
fn replaces_a_day_of_both(dest: &mut dyn Dest, family: &Family) {
    let label = dest.label();
    let stream = Shape::Children.stream();
    family.api.set_day("p1", 3, &[(1031, "v2"), (1032, "v1")]);
    repair_day(dest, family, 3, "replace");
    assert_eq!(
        by_day(&dest.rows(stream), 3),
        pairs(&[(1031, "v2"), (1032, "v1"), (2031, "v1"), (2032, "v1")]),
        "{label}: both parents were read again"
    );
}

fn replace_reads_a_parent_changed_after_the_range(dest: &mut dyn Dest) {
    let family = family(dest, Shape::ChildrenBounded, PARENT_UPDATED_AT);
    family.api.set_parent("p1", "2026-02-09");
    family.api.set_parent("p2", "2026-02-03");
    replaces_a_day_of_both(dest, &family);
}

on_both!(
    replace_reads_a_parent_changed_after_the_range,
    local_replace_reads_a_parent_changed_after_the_range,
    duckdb_replace_reads_a_parent_changed_after_the_range
);

fn replace_reads_a_parent_changed_before_the_range(dest: &mut dyn Dest) {
    let family = family(dest, Shape::ChildrenBounded, PARENT_UPDATED_AT);
    family.api.set_parent("p1", "2026-02-01");
    family.api.set_parent("p2", "2026-02-03");
    replaces_a_day_of_both(dest, &family);
}

on_both!(
    replace_reads_a_parent_changed_before_the_range,
    local_replace_reads_a_parent_changed_before_the_range,
    duckdb_replace_reads_a_parent_changed_before_the_range
);

fn skip_existing_reads_a_parent_changed_after_the_range(dest: &mut dyn Dest) {
    let label = dest.label();
    let family = family(dest, Shape::ChildrenBounded, PARENT_UPDATED_AT);
    family.api.set_parent("p1", "2026-02-09");
    family.api.set_parent("p2", "2026-02-04");
    family
        .api
        .set_day("p1", 4, &[(1041, "v1"), (1042, "v1"), (1043, "v1")]);
    let added = repair_day(dest, &family, 4, "skip_existing");
    assert_eq!(added["rows"]["written"], 1, "{label}: {added}");
}

on_both!(
    skip_existing_reads_a_parent_changed_after_the_range,
    local_skip_existing_reads_a_parent_changed_after_the_range,
    duckdb_skip_existing_reads_a_parent_changed_after_the_range
);

/// The parents' list runs from 30 days ago to 10 days ago; `p1` changes today, after its end.
fn replace_reads_a_parent_changed_after_the_clock_end(dest: &mut dyn Dest) {
    let today = chrono::Utc::now().date_naive();
    let listed = (today - chrono::Duration::days(20)).to_string();
    let family = family(dest, Shape::ChildrenClock, &listed);
    family.api.set_parent("p1", &today.to_string());
    replaces_a_day_of_both(dest, &family);
}

on_both!(
    replace_reads_a_parent_changed_after_the_clock_end,
    local_replace_reads_a_parent_changed_after_the_clock_end,
    duckdb_replace_reads_a_parent_changed_after_the_clock_end
);

/// `p1` was last changed in the repaired period, long before the list's start of today.
fn replace_reads_a_parent_older_than_the_clock_start(dest: &mut dyn Dest) {
    let today = chrono::Utc::now().date_naive();
    let listed = (today - chrono::Duration::days(20)).to_string();
    let family = family(dest, Shape::ChildrenClock, &listed);
    family.api.set_parent("p1", "2026-02-04");
    replaces_a_day_of_both(dest, &family);
}

on_both!(
    replace_reads_a_parent_older_than_the_clock_start,
    local_replace_reads_a_parent_older_than_the_clock_start,
    duckdb_replace_reads_a_parent_older_than_the_clock_start
);

/// `p2` is gone and `p3` is new: a `replace` says that it cannot put their rows back.
fn replace_says_what_it_does_not_read_again(dest: &mut dyn Dest) {
    let label = dest.label();
    let stream = Shape::ChildrenBounded.stream();
    let family = family(dest, Shape::ChildrenBounded, PARENT_UPDATED_AT);
    family
        .api
        .set_parents(&[("p1", PARENT_UPDATED_AT), ("p3", PARENT_UPDATED_AT)]);
    let repair = repair_day(dest, &family, 3, "replace");
    let warnings = repair["warnings"].to_string();
    for said in [
        "1 partition(s) with a saved position are no longer listed",
        "1 listed partition(s) have no saved position",
    ] {
        assert!(warnings.contains(said), "{label}: {said}: {repair}");
    }
    assert_eq!(
        by_day(&dest.rows(stream), 3),
        pairs(&[(1031, "v1"), (1032, "v1")]),
        "{label}: the rows of the parent that is gone are deleted"
    );
}

on_both!(
    replace_says_what_it_does_not_read_again,
    local_replace_says_what_it_does_not_read_again,
    duckdb_replace_says_what_it_does_not_read_again
);

fn replace_stops_at_an_ignored_403(dest: &mut dyn Dest) {
    let label = dest.label();
    let stream = Shape::ChildrenBounded.stream();
    let family = family(dest, Shape::ChildrenBounded, PARENT_UPDATED_AT);
    family.api.set_day("p1", 5, &[(1051, "v2")]);
    family.api.deny(Some(("p2", 403)));
    let refused =
        family.ws.exec(
            &family
                .ws
                .repair_args("run", "2026-02-05", "2026-02-06", "replace", &[]),
        );
    assert_ne!(refused.0, Some(0), "{label}: {}", printed(&refused));
    assert!(
        printed(&refused).contains("CLY-REPAIR-REPLACE-IGNORED"),
        "{label}: {}",
        printed(&refused)
    );
    assert_eq!(dest.rows(stream), family.seeded, "{label}: no row changed");
}

on_both!(
    replace_stops_at_an_ignored_403,
    local_replace_stops_at_an_ignored_403,
    duckdb_replace_stops_at_an_ignored_403
);

/// An ignored 404 says the parent has no data, and the repair goes on.
fn replace_goes_on_past_an_ignored_404(dest: &mut dyn Dest) {
    let label = dest.label();
    let stream = Shape::ChildrenBounded.stream();
    let family = family(dest, Shape::ChildrenBounded, PARENT_UPDATED_AT);
    family.api.set_day("p1", 5, &[(1051, "v2")]);
    family.api.deny(Some(("p2", 404)));
    repair_day(dest, &family, 5, "replace");
    assert_eq!(
        by_day(&dest.rows(stream), 5),
        pairs(&[(1051, "v2")]),
        "{label}: the period holds what the source has"
    );
}

on_both!(
    replace_goes_on_past_an_ignored_404,
    local_replace_goes_on_past_an_ignored_404,
    duckdb_replace_goes_on_past_an_ignored_404
);

/// With no granularity, a partition's reads must still hold the rows on its own cursor: `p2`
/// stands inside the range and `p3` exactly at its start, while `p1` is ahead of both.
fn replaces_the_rows_on_each_cursor(dest: &mut dyn Dest, shape: Shape, stamp: fn(u32) -> String) {
    let label = dest.label();
    let mut items = seeded_items(&[("p1", 1000), ("p2", 2000), ("p3", 3000)]);
    items.retain(|item| match item.partition.as_str() {
        "p2" => item.day <= day(4),
        "p3" => item.day <= day(3),
        _ => true,
    });
    for item in &mut items {
        item.day = stamp(day_number(&item.day));
    }
    let api = Source::start(items);
    api.set_parents(&[
        ("p1", PARENT_UPDATED_AT),
        ("p2", PARENT_UPDATED_AT),
        ("p3", PARENT_UPDATED_AT),
    ]);
    let ws = Workspace::new(dest, &api, shape);
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = dest.rows(shape.stream());
    // A table's column is a date, so it holds the day of a cursor with a time.
    let by_day = |rows: &[Row]| -> Vec<Row> {
        let days = rows.iter();
        days.map(|(id, at, val)| (*id, day_of(at).to_owned(), val.clone()))
            .collect()
    };
    assert_eq!(
        by_day(&seeded),
        by_day(&api.served()),
        "{label}: the live run's rows"
    );
    let (code, repair, err) =
        ws.exec(&ws.repair_args("run", "2026-02-03", "2026-02-05", "replace", &[]));
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(
        dest.rows(shape.stream()),
        seeded,
        "{label}: the period holds every row once"
    );
}

fn replace_keeps_the_rows_on_a_cursor_with_no_granularity(dest: &mut dyn Dest) {
    replaces_the_rows_on_each_cursor(dest, Shape::ChildrenNoGranularity, day);
}

/// The same where the cursor's format has a fraction of a second.
fn replace_keeps_the_rows_on_a_cursor_in_milliseconds(dest: &mut dyn Dest) {
    replaces_the_rows_on_each_cursor(dest, Shape::ChildrenFraction, milliseconds);
}

on_both!(
    replace_keeps_the_rows_on_a_cursor_with_no_granularity,
    local_replace_keeps_the_rows_on_a_cursor_with_no_granularity,
    duckdb_replace_keeps_the_rows_on_a_cursor_with_no_granularity
);
on_both!(
    replace_keeps_the_rows_on_a_cursor_in_milliseconds,
    local_replace_keeps_the_rows_on_a_cursor_in_milliseconds,
    duckdb_replace_keeps_the_rows_on_a_cursor_in_milliseconds
);

// ---- A stream whose API takes no end bound ----

/// The whole scenario of `--client-side-range`, on one destination.
fn run_client_side_scenario(dest: &mut dyn Dest) {
    let label = dest.label();
    let stream = Shape::ClientSide.stream();
    let api = Source::start(seeded_items(&[("a", 1000), ("b", 2000)]));
    let ws = Workspace::new(dest, &api, Shape::ClientSide);

    // 1. The live run reads each region to the present and keeps a cursor for each.
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = dest.rows(stream);
    assert_eq!(seeded, api.served(), "{label}: the live run's rows");
    let cursor_before = cursors(dest);
    assert!(
        cursor_before
            .as_object()
            .is_some_and(|states| !states.is_empty()),
        "{label}: the live run set a cursor: {cursor_before}"
    );

    // 2. Without the flag, plan and run are refused before any request, and change nothing.
    let requests = api.requests();
    for verb in ["plan", "run"] {
        let result = ws.exec(&ws.repair_args(verb, "2026-02-03", "2026-02-05", "replace", &[]));
        assert_eq!(
            result.0,
            Some(2),
            "{label}: {verb} refuses: {}",
            printed(&result)
        );
        assert!(
            printed(&result).contains("CLY-REPAIR-NO-END-BOUND"),
            "{label}: {verb} names the code: {}",
            printed(&result)
        );
    }
    assert_eq!(
        api.requests(),
        requests,
        "{label}: no request before the refusal"
    );
    assert_eq!(dest.rows(stream), seeded, "{label}: nothing was written");
    assert_eq!(cursors(dest), cursor_before, "{label}");

    // 3. With the flag, the plan is one window for each partition, and says so.
    let (code, plan, err) = ws.exec(&ws.repair_args(
        "plan",
        "2026-02-03",
        "2026-02-05",
        "replace",
        &["--client-side-range"],
    ));
    assert_eq!(code, Some(0), "{label}: plan: {plan} {err}");
    assert_eq!(plan["whole_range"], true, "{label}: {plan}");
    assert_eq!(plan["windows"], 1, "{label}: {plan}");
    assert_eq!(plan["partitions"]["known"], 2, "{label}: {plan}");
    assert_eq!(
        plan["partitions"]["windows_per_partition"], 1,
        "{label}: {plan}"
    );
    assert_eq!(
        plan["run_arguments"]["client_side_range"], true,
        "{label}: the plan gives the flag back: {plan}"
    );
    assert_eq!(api.requests(), requests, "{label}: a plan sends no request");

    // 4. The run reads each region once, from the range's start, keeps the rows of the range and
    //    counts the rows after it as outside; the period ends as the source has it.
    api.set_day("a", 3, &[(1031, "v2")]);
    api.set_day("b", 3, &[(2031, "v1"), (2032, "v1"), (2033, "v1")]);
    let args = ws.repair_args(
        "run",
        "2026-02-03",
        "2026-02-05",
        "replace",
        &["--client-side-range"],
    );
    let (code, repair, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repair: {repair} {err}");
    assert_eq!(repair["repair_status"], "complete", "{label}: {repair}");
    assert_eq!(repair["rows"]["written"], 8, "{label}: {repair}");
    assert_eq!(
        repair["rows"]["outside_range"], 8,
        "{label}: the rows of days 5 and 6 the source returned: {repair}"
    );
    for partition in ["a", "b"] {
        assert_eq!(
            api.requests_of(partition, "2026-02-03"),
            1,
            "{label}: region {partition} was read once, in one window"
        );
    }
    let rows = dest.rows(stream);
    assert_eq!(
        by_day(&rows, 3),
        pairs(&[(1031, "v2"), (2031, "v1"), (2032, "v1"), (2033, "v1")]),
        "{label}: day 3 holds the source's rows of both regions"
    );
    for n in [1, 2, 4, 5, 6] {
        assert_eq!(
            by_day(&rows, n),
            by_day(&seeded, n),
            "{label}: day {n} was not touched"
        );
    }
    assert_eq!(
        cursors(dest),
        cursor_before,
        "{label}: a repair never moves a live cursor"
    );

    // 5. The same repair again is answered as complete and reads nothing.
    let requests = api.requests();
    let (code, again, err) = ws.exec(&args);
    assert_eq!(code, Some(0), "{label}: repeated repair: {again} {err}");
    assert_eq!(again["ran"], false, "{label}: {again}");
    assert_eq!(
        api.requests(),
        requests,
        "{label}: a complete repair sends no request"
    );
    assert_eq!(
        dest.rows(stream),
        rows,
        "{label}: a repeated repair converges"
    );
}

#[test]
fn local_repair_without_an_end_bound_is_refused_and_with_client_side_range_reads_each_partition_once()
 {
    run_client_side_scenario(&mut Local::new());
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_repair_without_an_end_bound_is_refused_and_with_client_side_range_reads_each_partition_once()
 {
    run_client_side_scenario(&mut DuckDb::new());
}

// ---- A date-partitioned destination ----

fn without_a_zone(n: u32) -> String {
    format!("{}T00:00:00", day(n))
}

/// Seconds since 1970 of midnight UTC on the day.
fn epoch_seconds(n: u32) -> String {
    (1_769_904_000 + 86_400 * i64::from(n - 1)).to_string()
}

fn with_a_zone(n: u32) -> String {
    format!("{}T00:00:00Z", day(n))
}

/// An `add_fields` that writes the cursor the source sends, on a stream that leaves
/// `transform_before_filtering` unset.
const WRITES_CURSOR: &str =
    "    transformations:\n      add_fields:\n        updated_at: \"{{ record['updated_at'] }}\"\n";

/// What the dated stream adds to its records: nothing, `seen_at`, a copy of `updated_at` that is
/// or is not the cursor, or `updated_at` over itself without `transform_before_filtering`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Adds {
    Nothing,
    Cursor,
    AnotherField,
    OverCursor,
}

/// One live run into a `local` destination partitioned by the day of the cursor: two rows on each
/// of six days, their dates written by `stamp` in the cursor's `format`, and an API that takes no
/// end bound.
fn dated(
    dest: &mut Local,
    format: &str,
    stamp: fn(u32) -> String,
    fallback_invalid: bool,
    adds: Adds,
) -> (Source, Workspace, Vec<Row>) {
    let cursor = if adds == Adds::Cursor {
        "seen_at"
    } else {
        "updated_at"
    };
    let items = seeded_items(&[("", 1000)])
        .into_iter()
        .map(|mut item| {
            item.day = stamp(day_number(&item.day));
            item
        })
        .collect();
    let api = Source::start(items);
    let ws = Workspace::new(dest, &api, Shape::ClientSide);
    let manifest = CLIENT_SIDE_MANIFEST
        .replacen(
            "    partitions:\n      values: [a, b]\n      param: region\n      inject_into: request_parameter\n",
            "",
            1,
        )
        .replacen(
            "format: \"%Y-%m-%d\"",
            &format!("format: \"{format}\""),
            1,
        )
        .replace("@BASE@", &api.base_url)
        .replacen("cursor_field: updated_at", &format!("cursor_field: {cursor}"), 1);
    let mut pipeline = fs::read_to_string(ws.dir.join(PIPELINE_FILE))
        .expect("read the pipeline")
        .replacen("\"2026-02-01\"", &format!("\"{}\"", stamp(1)), 1);
    let records = "    records_path: [items]\n";
    let manifest = match adds {
        Adds::Nothing => manifest,
        Adds::OverCursor => manifest.replacen(records, &format!("{records}{WRITES_CURSOR}"), 1),
        Adds::Cursor | Adds::AnotherField => {
            let column = "      val: { type: string }\n";
            pipeline = pipeline.replacen(
                column,
                &format!("{column}      seen_at: {{ type: string }}\n"),
                1,
            );
            let column = "        val: { type: string }\n";
            manifest
                .replacen(column, &format!("{column}        seen_at: {{ type: string }}\n"), 1)
                .replacen(
                    records,
                    "    records_path: [items]\n    transform_before_filtering: true\n    transformations:\n      add_fields:\n        seen_at: \"{{ record['updated_at'] }}\"\n",
                    1,
                )
        }
    };
    fs::write(ws.dir.join("manifests/shape/manifest.yaml"), manifest).expect("write the manifest");
    // The pipeline ends inside its `output` block, so the policy goes at its end.
    pipeline += &format!(
        "  date_partitioning:\n    source_path:\n      - {cursor}\n    source_type: date-time\n    fallback_invalid: {fallback_invalid}\n"
    );
    fs::write(ws.dir.join(PIPELINE_FILE), pipeline).expect("write the pipeline");
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "live run: {live} {err}");
    let seeded = dest.rows("items");
    assert_eq!(seeded, api.served(), "the live run's rows");
    (api, ws, seeded)
}

/// Replaces the third and fourth day: the four rows the destination held for them are removed.
fn replace_two_days(ws: &Workspace) {
    let (code, repair, err) = ws.exec(&ws.repair_args(
        "run",
        "2026-02-03",
        "2026-02-05",
        "replace",
        &["--client-side-range"],
    ));
    assert_eq!(code, Some(0), "repair: {repair} {err}");
    assert_eq!(repair["rows"]["removed"], 4, "{repair}");
}

/// The partitioner cannot read the cursor, so every row is filed under the day it was extracted,
/// which is outside the range.
fn replace_finds_rows_filed_under_the_day_of_their_extraction(
    format: &str,
    stamp: fn(u32) -> String,
) {
    let mut dest = Local::new();
    let (_api, ws, seeded) = dated(&mut dest, format, stamp, true, Adds::Nothing);
    let paths = dest.view_paths("items");
    assert!(
        paths
            .iter()
            .all(|path| !path.contains("partition_date=2026-02")),
        "{format}: {paths:?}"
    );
    replace_two_days(&ws);
    assert_eq!(dest.rows("items"), seeded, "{format}: each row once");
}

#[test]
fn local_replace_holds_each_row_once_when_a_cursor_without_a_zone_falls_back() {
    replace_finds_rows_filed_under_the_day_of_their_extraction("%Y-%m-%dT%H:%M:%S", without_a_zone);
}

#[test]
fn local_replace_holds_each_row_once_when_a_cursor_in_epoch_seconds_falls_back() {
    replace_finds_rows_filed_under_the_day_of_their_extraction("%s", epoch_seconds);
}

/// Each row lies in the folder of its cursor's day, so a folder outside the range is not read: a
/// repair that read the damaged object would fail.
fn replace_reads_no_folder_outside_the_range(format: &str, fallback_invalid: bool, adds: Adds) {
    let mut dest = Local::new();
    let (_api, ws, seeded) = dated(&mut dest, format, with_a_zone, fallback_invalid, adds);
    let outside = dest
        .view_paths("items")
        .into_iter()
        .find(|path| path.contains("partition_date=2026-02-01"))
        .expect("an object of the first day");
    let (file, held) = dest.damage(&outside);
    replace_two_days(&ws);
    fs::write(file, held).expect("put the object back");
    assert_eq!(dest.rows("items"), seeded, "each row once");
}

#[test]
fn local_replace_reads_no_folder_outside_the_range_when_the_policy_does_not_fall_back() {
    replace_reads_no_folder_outside_the_range("%Y-%m-%dT%H:%M:%SZ", false, Adds::Nothing);
}

#[test]
fn local_replace_reads_no_folder_outside_the_range_when_the_policy_reads_every_cursor_value() {
    replace_reads_no_folder_outside_the_range("%Y-%m-%dT%H:%M:%S%z", true, Adds::Nothing);
}

#[test]
fn local_replace_reads_no_folder_outside_the_range_when_add_fields_writes_another_field() {
    let format = "%Y-%m-%dT%H:%M:%S%z";
    replace_reads_no_folder_outside_the_range(format, true, Adds::AnotherField);
}

/// The partitioning reads the row before the cursor is added to it, and files the row under the
/// day it was extracted.
#[test]
fn local_replace_holds_each_row_once_when_add_fields_makes_the_cursor() {
    let mut dest = Local::new();
    let format = "%Y-%m-%dT%H:%M:%SZ";
    let (_api, ws, seeded) = dated(&mut dest, format, with_a_zone, false, Adds::Cursor);
    replace_two_days(&ws);
    assert_eq!(dest.rows("items"), seeded, "each row once");
}

/// The period's rows are found in date folders by the value `add_fields` wrote, and the records of
/// the source are judged by the value they were sent with: refused before anything happens.
#[test]
fn local_replace_is_refused_when_add_fields_writes_the_cursor_of_a_date_partitioned_stream() {
    let mut dest = Local::new();
    let format = "%Y-%m-%dT%H:%M:%SZ";
    let (api, ws, seeded) = dated(&mut dest, format, with_a_zone, false, Adds::OverCursor);
    let requests = api.requests();
    for operation in ["plan", "run"] {
        let refused = ws.exec(&ws.repair_args(
            operation,
            "2026-02-03",
            "2026-02-05",
            "replace",
            &["--client-side-range"],
        ));
        assert_eq!(refused.0, Some(2), "{operation}: {}", printed(&refused));
        assert!(
            printed(&refused).contains("CLY-REPAIR-REPLACE-ADDED-CURSOR"),
            "{operation}: {}",
            printed(&refused)
        );
    }
    assert_eq!(api.requests(), requests, "nothing was requested");
    assert_eq!(dest.rows("items"), seeded, "nothing was removed");
}

/// Without date folders the repair runs, and says once, not once for each window, that the cursor
/// is written after the records are judged by it.
fn replace_warns_once_where_add_fields_writes_the_cursor(dest: &mut dyn Dest) {
    let label = dest.label();
    let stream = Shape::Children.stream();
    let api = Source::start(seeded_items(&[("p1", 1000), ("p2", 2000)]));
    let ws = Workspace::new(dest, &api, Shape::Children);
    let path = ws.dir.join("manifests/shape/manifest.yaml");
    let after = "        incremental_dependency: true\n";
    let manifest = fs::read_to_string(&path)
        .expect("read the manifest")
        .replacen(after, &format!("{after}{WRITES_CURSOR}"), 1);
    fs::write(&path, manifest).expect("write the manifest");
    let (code, live, err) = ws.live();
    assert_eq!(code, Some(0), "{label}: live run: {live} {err}");
    let seeded = dest.rows(stream);
    for (operation, said) in [
        ("plan", "add_fields_writes_cursor"),
        ("run", "add_fields writes the cursor"),
    ] {
        let answer =
            ws.exec(&ws.repair_args(operation, "2026-02-03", "2026-02-05", "replace", &[]));
        assert_eq!(answer.0, Some(0), "{label}: {}", printed(&answer));
        let warnings = answer.1["warnings"].to_string();
        assert_eq!(warnings.matches(said).count(), 1, "{label}: {warnings}");
    }
    assert_eq!(
        dest.rows(stream),
        seeded,
        "{label}: the same values, each row once"
    );
}

on_both!(
    replace_warns_once_where_add_fields_writes_the_cursor,
    local_replace_warns_once_where_add_fields_writes_the_cursor,
    duckdb_replace_warns_once_where_add_fields_writes_the_cursor
);
