//! Runs started one by one over three BigQuery tables, through the binary, against a loopback
//! service that answers the REST calls of a table read: each table gets its turn.
#![cfg(all(feature = "duckdb", feature = "bigquery"))]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

const STREAMS: [&str; 3] = ["big", "mid", "small"];

/// How many rows each table has. Row `n` has the `id` and the `seq` *n*.
type Tables = Arc<Mutex<BTreeMap<&'static str, i64>>>;

/// The rows of a statement: the table it names, past the committed value, up to its limit.
fn select(tables: &Tables, body: &Value) -> (i64, i64) {
    let sql = body["query"].as_str().unwrap();
    let table = STREAMS
        .into_iter()
        .find(|name| sql.contains(&format!(".{name}`")))
        .unwrap_or_else(|| panic!("no table: {sql}"));
    let after = body["queryParameters"][0]["parameterValue"]["value"]
        .as_str()
        .map_or(0, |value| value.parse().unwrap());
    let limit = sql
        .rsplit_once(" LIMIT ")
        .map_or(i64::MAX, |(_, limit)| limit.parse().unwrap());
    let last = tables.lock().unwrap()[table];
    (after, last.min(after.saturating_add(limit)))
}

/// Serve the tables, and give the address.
fn serve(tables: Tables) -> String {
    let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
    let address = format!("http://{}", server.server_addr());
    std::thread::spawn(move || {
        let fields = ["id", "seq"]
            .map(|name| json!({"name": name, "type": "INT64", "mode": "REQUIRED"}))
            .to_vec();
        let mut jobs: Vec<(i64, i64)> = Vec::new();
        for mut request in server.incoming_requests() {
            let url = request.url().to_owned();
            let answer = if url.contains("/tables/") {
                json!({"schema": {"fields": fields}})
            } else {
                let number = |name: &str| -> Option<i64> {
                    let (_, query) = url.split_once('?')?;
                    let part = query.split('&').find_map(|part| part.strip_prefix(name))?;
                    part.parse().ok()
                };
                let (job, from, size) = if request.method() == &tiny_http::Method::Post {
                    let body: Value = serde_json::from_reader(request.as_reader()).unwrap();
                    jobs.push(select(&tables, &body));
                    let (after, _) = jobs[jobs.len() - 1];
                    (jobs.len() - 1, after, body["maxResults"].as_i64().unwrap())
                } else {
                    let (path, _) = url.split_once('?').unwrap();
                    let job = path.rsplit_once("job-").unwrap().1.parse().unwrap();
                    (
                        job,
                        number("pageToken=").unwrap(),
                        number("maxResults=").unwrap(),
                    )
                };
                let (after, last) = jobs[job];
                let to = last.min(from + size);
                let rows: Vec<Value> = (from + 1..=to)
                    .map(|row| json!({"f": [{"v": row.to_string()}, {"v": row.to_string()}]}))
                    .collect();
                let mut answer = json!({
                    "jobComplete": true,
                    "jobReference": {"jobId": format!("job-{job}"), "location": "US"},
                    "schema": {"fields": fields},
                    "totalRows": (last - after).max(0).to_string(),
                    "rows": rows,
                });
                if to < last {
                    answer["pageToken"] = json!(to.to_string());
                }
                answer
            };
            let _ = request.respond(tiny_http::Response::from_string(answer.to_string()));
        }
    });
    address
}

struct Project(PathBuf);

impl Project {
    fn new(address: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("clyote-turns-bigquery-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("pipelines")).unwrap();
        std::fs::create_dir_all(dir.join("manifests/shop")).unwrap();
        let streams = STREAMS.map(|name| {
            format!(
                "  - name: {name}
    primary_key: [id]
    cursor_field: seq
    cursor_kind: incrementing
    json_schema:
      type: object
      properties:
        id: {{type: integer}}
        seq: {{type: integer}}
"
            )
        });
        std::fs::write(
            dir.join("manifests/shop/manifest.yaml"),
            format!(
                "api_version: clyote/v1\nkind: bigquery\nstreams:\n{}",
                streams.concat()
            ),
        )
        .unwrap();
        let selected =
            STREAMS.map(|name| format!("    - name: {name}\n      sync_mode: incremental\n"));
        std::fs::write(
            dir.join("pipelines/orders.yaml"),
            format!(
                "api_version: clyote/v1
kind: pipeline
id: orders

extract:
  source:
    manifest: shop
    config:
      project: acme-data
      dataset: sales
      endpoint: {address}/bigquery/v2
    secrets:
      access_token: env:CLYOTE_TEST_BQ_TOKEN
  destination:
    manifest: duckdb
    config:
      path: {written}
  streams:
{selected}  output:
    write_mode: append
  limits:
    max_records: 100
",
                written = dir.join("written.duckdb").display(),
                selected = selected.concat(),
            ),
        )
        .unwrap();
        Self(dir)
    }

    fn run(&self, key: &str) -> Value {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["run", "--json", "--idempotency-key", key, "--pipeline"])
            .arg(self.0.join("pipelines/orders.yaml"))
            .env("CLYOTE_TEST_BQ_TOKEN", "token")
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
            .current_dir(&self.0)
            .output()
            .expect("run clyote");
        assert_eq!(output.status.code(), Some(0), "{output:?}");
        let text = String::from_utf8(output.stdout).unwrap();
        serde_json::from_str(text.lines().last().unwrap_or_default())
            .or_else(|_| serde_json::from_str(&text))
            .unwrap()
    }

    /// The rows of each table, none of them twice and none left out below the last.
    fn written(&self) -> [i64; 3] {
        let database = clyote_duckdb::open(self.0.join("written.duckdb")).unwrap();
        STREAMS.map(|name| {
            let table: String = database
                .query_row(
                    "SELECT table_name FROM information_schema.tables WHERE ends_with(table_name, ?)",
                    [format!("_{name}")],
                    |row| row.get(0),
                )
                .unwrap();
            let (rows, distinct, last): (i64, i64, i64) = database
                .query_row(
                    &format!("SELECT count(*), count(DISTINCT id), coalesce(max(id), 0) FROM \"{table}\""),
                    [],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .unwrap();
            assert_eq!((rows, distinct), (last, last), "{name}");
            rows
        })
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn single_runs_from_bigquery_serve_every_stream_in_turn() {
    let tables: Tables = Arc::new(Mutex::new(BTreeMap::from([
        ("big", 0),
        ("mid", 150),
        ("small", 10),
    ])));
    let project = Project::new(&serve(Arc::clone(&tables)));
    let mut loaded = Vec::new();
    for run in 1..=4 {
        // More new rows than a run may read, each time.
        *tables.lock().unwrap().get_mut("big").unwrap() += 300;
        let result = project.run(&format!("run-{run}"));
        assert_eq!(result["windows_remaining"], true, "{result}");
        loaded.push(project.written());
    }
    assert_eq!(
        loaded,
        [[100, 0, 0], [100, 100, 0], [190, 100, 10], [240, 150, 10]]
    );
}
