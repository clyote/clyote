//! A `gcs` Pipeline whose `control` block names a second bucket, walked through the commands of
//! the binary against a fake Cloud Storage: no command writes a record beside the data.
//!
//! Not walked here: `repair --abandon` (the repair of this walk completes), `ops publish files` (its
//! rewrite needs the gRPC surface, which the fake does not serve), `ops expire snapshots`,
//! `ops attachments`, `serve` and `notify`. `ops clean` stops at its listing, for the same
//! reason as `ops publish files`; the unit tests of the `gcs` store prove what it keeps.

#[path = "../../extract/tests/audit_regression/fake_gcs.rs"]
mod fake_gcs;
#[path = "../../extract/tests/audit_regression/source.rs"]
mod source;

use std::path::PathBuf;
use std::process::{Command, Stdio};

use fake_gcs::FakeGcs;
use serde_json::Value;
#[cfg(all(unix, feature = "postgres-destination", feature = "mcp"))]
use serde_json::json;
use source::{MockSource, Phase};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");
const DATA: &str = "data-bucket";
const RECORDS: &str = "records-bucket";
const PIPELINE: &str = "pipelines/items/pipeline.yaml";
/// The hidden folder of control records, under any destination prefix.
const CONTROL: &str = "_clyote/control/";
/// The marks of the output pipeline IDs a transform owns, which lie outside that folder.
const OWNER_MARKS: &str = "derived-outputs/";
const BLOCK: &str = "    control:
      type: gcs
      bucket: records-bucket
";
/// The same place as [`BLOCK`], as the default of every Pipeline of the folder.
const SETTINGS: &str = "api_version: clyote/v1
kind: settings
control:
  type: gcs
  bucket: records-bucket
";
const MANIFEST: &str = include_str!(
    "../../extract/tests/fixtures/audit-battery/native/manifests/fase1-items/manifest.yaml"
);

/// The password of the disposable PostgreSQL server, which only a test with a `postgres` control
/// place reads.
fn password() -> String {
    std::env::var("CLYOTE_TEST_POSTGRES_PASSWORD").unwrap_or_else(|_| "clyote-test".to_owned())
}

struct Bundle {
    dir: PathBuf,
    gcs: FakeGcs,
    source: MockSource,
}

impl Bundle {
    fn new(name: &str, control: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("control-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let bundle = Self {
            dir,
            gcs: FakeGcs::start(),
            source: MockSource::start(),
        };
        let host = format!("127.0.0.1:{}", bundle.source.port());
        std::fs::create_dir_all(bundle.dir.join("home")).expect("a home");
        bundle.write(
            "manifests/fase1-items/manifest.yaml",
            &MANIFEST.replace("127.0.0.1:18081", &host),
        );
        bundle.write(
            "pipelines/items/sql/names.sql",
            "SELECT id, name FROM items",
        );
        bundle.write(
            PIPELINE,
            &format!(
                "api_version: clyote/v1
kind: pipeline
id: items
source:
  manifest: fase1-items
  config:
    page_size: 10
    start_date: \"2026-01-01\"
  network:
    insecure_http_hosts: [\"{host}\"]
destination:
  manifest: gcs
  config:
    bucket: {DATA}
    format: parquet
{control}streams:
  - name: items
    sync_mode: incremental
output:
  prefix: lake
  write_mode: append
  date_partitioning:
    source_path: [updated_at]
    source_type: date-time
    fallback_invalid: true
  schema:
    type: object
    properties:
      id: {{ type: integer }}
      name: {{ type: string }}
      updated_at: {{ type: string }}
    required: [id, name]
transform:
  names-stage:
    inputs: [{{stream: items}}]
    outputs:
      item_names:
        sql: sql/names.sql
        primary_key: [id]
        schema:
          type: object
          required: [id, name]
          properties:
            id: {{type: integer}}
            name: {{type: string}}
"
            ),
        );
        bundle
    }

    fn write(&self, relative: &str, text: &str) {
        let path = self.dir.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("a folder");
        std::fs::write(path, text).expect("a file");
    }

    /// `clyote` with `args` in the bundle, with an environment that reaches no cloud.
    fn clyote(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&self.dir)
            .stdin(Stdio::null())
            .env_clear();
        for name in ["PATH", "TMPDIR", "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH"] {
            if let Some(value) = std::env::var_os(name) {
                command.env(name, value);
            }
        }
        let home = self.dir.join("home");
        let nowhere = home.join("missing.json");
        command
            .env("HOME", &home)
            .env("GOOGLE_APPLICATION_CREDENTIALS", &nowhere)
            .env("GCE_METADATA_HOST", "127.0.0.1:9")
            .env("NO_GCE_CHECK", "true")
            .env("CLYOTE_TEST_PG_PASSWORD", password())
            .env("CLYOTE_GCS_LOOPBACK_ENDPOINT", self.gcs.endpoint());
        let output = command.output().expect("the binary starts");
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    /// The command succeeds, and no record lies beside the data after it.
    fn ok(&self, args: &[&str]) -> String {
        let (code, stdout, stderr) = self.clyote(args);
        assert_eq!(code, Some(0), "{args:?}\n{stdout}\n{stderr}");
        let beside: Vec<String> = self
            .names(DATA)
            .into_iter()
            .filter(|name| name.contains(CONTROL) || name.starts_with(OWNER_MARKS))
            .collect();
        assert!(
            beside.is_empty(),
            "{args:?} wrote beside the data: {beside:?}"
        );
        stdout
    }

    /// The last line of standard output that is JSON.
    fn json(&self, args: &[&str]) -> Value {
        let stdout = self.ok(args);
        stdout
            .lines()
            .rev()
            .find_map(|line| serde_json::from_str(line).ok())
            .or_else(|| serde_json::from_str(&stdout).ok())
            .unwrap_or_else(|| panic!("{args:?} printed no JSON: {stdout}"))
    }

    fn names(&self, bucket: &str) -> Vec<String> {
        self.gcs.objects(bucket).into_keys().collect()
    }

    fn has_pointer(&self, bucket: &str, pipeline: &str) -> bool {
        let end = format!("{CONTROL}pipelines/{pipeline}/commit-pointer.json");
        self.names(bucket).iter().any(|name| name.ends_with(&end))
    }

    fn run(&self, key: &str) {
        self.ok(&["run", PIPELINE, "--json", "--idempotency-key", key]);
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

#[test]
fn every_command_of_a_pipeline_with_its_records_elsewhere_writes_none_beside_the_data() {
    walk(&Bundle::new("walk", BLOCK));
}

#[test]
fn every_command_takes_the_control_of_settings_yaml_as_it_takes_the_pipelines_own() {
    let bundle = Bundle::new("settings", "");
    bundle.write("settings.yaml", SETTINGS);
    walk(&bundle);
}

#[test]
fn settings_yaml_never_moves_the_records_of_a_pipeline_that_has_run() {
    let bundle = Bundle::new("settings-moved", "");
    let (code, stdout, stderr) = bundle.clyote(&["run", PIPELINE, "--idempotency-key", "first"]);
    assert_eq!(code, Some(0), "{stdout}\n{stderr}");
    let data = bundle.gcs.objects(DATA);
    let requests = bundle.source.request_count();

    bundle.write("settings.yaml", SETTINGS);
    let (code, stdout, stderr) = bundle.clyote(&["run", PIPELINE, "--idempotency-key", "second"]);
    assert_ne!(code, Some(0), "{stdout}\n{stderr}");
    assert!(
        format!("{stdout}{stderr}").contains("CLY-CONTROL-MOVED"),
        "{stdout}\n{stderr}"
    );
    assert_eq!(bundle.source.request_count(), requests, "nothing was read");
    assert_eq!(bundle.gcs.objects(DATA), data, "nothing changed");
    assert!(
        bundle.names(RECORDS).is_empty(),
        "{:?}",
        bundle.names(RECORDS)
    );

    std::fs::remove_file(bundle.dir.join("settings.yaml")).expect("the settings");
    bundle.source.set_phase(Phase::B);
    let (code, stdout, stderr) = bundle.clyote(&["run", PIPELINE, "--idempotency-key", "third"]);
    assert_eq!(code, Some(0), "{stdout}\n{stderr}");
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable PostgreSQL server: dev/scripts/test-postgres-local.sh"]
fn a_command_that_reads_creates_nothing_in_a_postgres_control_place() {
    assert_eq!(
        std::env::var("CLYOTE_TEST_POSTGRES_DISPOSABLE").as_deref(),
        Ok("1"),
        "set CLYOTE_TEST_POSTGRES_DISPOSABLE=1 for an owned disposable fixture"
    );
    let port: u16 = std::env::var("CLYOTE_TEST_POSTGRES_PORT")
        .ok()
        .and_then(|port| port.parse().ok())
        .expect("CLYOTE_TEST_POSTGRES_PORT must name the disposable server");
    let schema = format!("control_reading_{}", std::process::id());
    let block = format!(
        "    control:
      type: postgres
      host: 127.0.0.1
      port: {port}
      database: clyote_test
      username: clyote_test
      target_schema: {schema}
      ssl_mode: disable
  secrets:
    control_secret: env:CLYOTE_TEST_PG_PASSWORD
"
    );
    let bundle = Bundle::new("reading", &block);
    bundle.run("first");
    let mut server = postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("clyote_test")
        .password(password())
        .dbname("clyote_test")
        .connect(postgres::NoTls)
        .expect("connect");
    let dropped = "clyote_control_checks";
    let made = |server: &mut postgres::Client| -> bool {
        server
            .query_one(
                "SELECT to_regclass($1::text) IS NOT NULL",
                &[&format!("\"{schema}\".{dropped}")],
            )
            .expect("look for the view")
            .get(0)
    };
    assert!(made(&mut server), "the run made the views");
    server
        .batch_execute(&format!("DROP VIEW \"{schema}\".{dropped}"))
        .expect("drop a view");

    let exported = bundle.ok(&["export", PIPELINE, "--jsonl", "--max-records", "1000"]);
    assert!(exported.contains("item-001"), "{exported}");
    bundle.ok(&[
        "query",
        PIPELINE,
        "SELECT count(*) AS n FROM item_names",
        "--json",
    ]);
    bundle.ok(&["status", PIPELINE, "--json"]);
    // The table of the stage, which the first run wrote over a view it signed in for.
    let stage = format!("{PIPELINE}.names-stage");
    let staged = bundle.ok(&["export", &stage, "--jsonl", "--max-records", "1000"]);
    assert!(staged.contains("item-001"), "{staged}");
    #[cfg(all(unix, feature = "mcp"))]
    reads_over_mcp(&bundle, &format!("127.0.0.1:{port}/clyote_test/{schema}"));
    assert!(!made(&mut server), "a command that reads made a view");

    // A run writes, so it makes the view again.
    bundle.source.set_phase(Phase::B);
    bundle.run("second");
    assert!(made(&mut server), "the run did not make the view again");
    server
        .batch_execute(&format!("DROP SCHEMA \"{schema}\" CASCADE"))
        .expect("drop the schema of the test");
}

/// `query`, `export` and `status` over MCP, with the records in the place of the list entry
/// `records`. The server starts the binary through a script that gives it the fake Cloud Storage,
/// which the server itself passes on to no command.
#[cfg(all(unix, feature = "postgres-destination", feature = "mcp"))]
fn reads_over_mcp(bundle: &Bundle, records: &str) {
    use std::io::{BufRead as _, BufReader, Write as _};
    use std::os::unix::fs::PermissionsExt as _;

    let script = bundle.dir.join("home/clyote-fake-gcs");
    let endpoint = bundle.gcs.endpoint();
    bundle.write(
        "home/clyote-fake-gcs",
        &format!(
            "#!/bin/sh\nCLYOTE_GCS_LOOPBACK_ENDPOINT='{endpoint}' NO_GCE_CHECK=true GCE_METADATA_HOST=127.0.0.1:9 exec '{BINARY}' \"$@\"\n"
        ),
    );
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).expect("mode");
    let data = format!("gs://{DATA}");
    let mut command = Command::new(BINARY);
    command
        .args(["mcp", "--workdir"])
        .arg(&bundle.dir)
        .args(["--secret-env", "CLYOTE_TEST_PG_PASSWORD"])
        .args(["--allow-destination-location", &data])
        .args(["--allow-destination-location", records])
        .env_clear();
    for name in ["PATH", "TMPDIR", "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    let mut server = command
        .env("HOME", bundle.dir.join("home"))
        .env(clyote_core::product::env::BIN, &script)
        .env("CLYOTE_TEST_PG_PASSWORD", password())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("the server starts");
    let mut input = server.stdin.take().expect("its input");
    let mut lines = BufReader::new(server.stdout.take().expect("its output")).lines();
    let mut next = 0_u64;
    let mut ask = |method: &str, params: Value| -> Value {
        next += 1;
        let request = json!({"jsonrpc": "2.0", "id": next, "method": method, "params": params});
        writeln!(input, "{request}").expect("a request");
        loop {
            let line = lines.next().expect("an answer").expect("a line");
            let message: Value = serde_json::from_str(&line).expect("JSON");
            if message["id"] == next {
                return message;
            }
        }
    };
    ask(
        "initialize",
        json!({
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "control-elsewhere", "version": "0"}
        }),
    );
    for (tool, arguments) in [
        (
            "query",
            json!({"pipeline": PIPELINE, "sql": "SELECT count(*) AS n FROM item_names"}),
        ),
        ("export", json!({"pipeline": PIPELINE})),
        (
            "export",
            json!({"pipeline": PIPELINE, "stage": "names-stage"}),
        ),
        ("status", json!({"pipeline": PIPELINE})),
    ] {
        let answer = ask("tools/call", json!({"name": tool, "arguments": arguments}));
        assert_eq!(answer["result"]["isError"], false, "{tool}: {answer}");
    }
    drop(input);
    assert!(server.wait().expect("the server ends").success());
}

fn walk(bundle: &Bundle) {
    bundle.ok(&["validate", "pipeline", PIPELINE, "--json"]);
    bundle.run("first");
    bundle.source.set_phase(Phase::B);
    bundle.run("second");
    for pipeline in ["items", "names-stage", "names-stage--item_names"] {
        assert!(
            bundle.has_pointer(RECORDS, pipeline),
            "{pipeline}: {:?}",
            bundle.names(RECORDS)
        );
    }
    // The rows stay with the data, and none of them goes where the records are.
    assert!(
        bundle
            .names(DATA)
            .iter()
            .any(|name| name.starts_with("lake/_clyote/staging/items/")),
        "{:?}",
        bundle.names(DATA)
    );
    assert!(
        bundle
            .names(RECORDS)
            .iter()
            .all(|name| name.contains(CONTROL) || name.starts_with(OWNER_MARKS)),
        "{:?}",
        bundle.names(RECORDS)
    );

    bundle.ok(&["status", PIPELINE, "--json"]);
    let listed = bundle.json(&["list", "runs", PIPELINE, "--json"]);
    let runs = listed["runs"].as_array().expect("runs");
    assert!(runs.len() >= 2, "{listed}");
    let run_id = runs[0]["run_id"].as_str().expect("a run id");
    bundle.ok(&["show", "run", run_id, "--pipeline", PIPELINE, "--json"]);
    let state = bundle.ok(&["show", "state", PIPELINE, "--json"]);
    assert!(state.contains("\"cursor\""), "{state}");

    let exported = bundle.ok(&["export", PIPELINE, "--jsonl", "--max-records", "1000"]);
    assert!(exported.contains("item-040"), "{exported}");
    let stage = format!("{PIPELINE}.names-stage");
    let staged = bundle.ok(&["export", &stage, "--jsonl", "--max-records", "1000"]);
    assert!(staged.contains("item-040"), "{staged}");
    let counted = bundle.ok(&[
        "query",
        PIPELINE,
        "SELECT count(*) AS n FROM item_names",
        "--json",
    ]);
    assert!(counted.contains("\"n\""), "{counted}");

    // Before the repair: a repartition plan does not take the view a replacing repair leaves.
    bundle.ok(&["ops", "repartition", PIPELINE, "--plan", "--json"]);

    let stream = format!("{PIPELINE}.items");
    let repair = [
        "--from",
        "2026-01-01",
        "--to",
        "2026-02-01",
        "--dedup",
        "replace",
        "--step",
        "P10D",
        "--client-side-range",
    ];
    let mut plan = vec!["repair", &stream, "--plan", "--json"];
    plan.extend(repair);
    bundle.ok(&plan);
    let mut repaired = vec!["repair", &stream, "--yes", "--json"];
    repaired.extend(repair);
    bundle.ok(&repaired);
    let repairs = bundle.json(&["list", "repairs", PIPELINE, "--json"]);
    assert_eq!(
        repairs["repairs"].as_array().map(Vec::len),
        Some(1),
        "{repairs}"
    );

    bundle.ok(&["ops", "history", "audit", PIPELINE, "--json"]);
    bundle.ok(&["ops", "history", "index", PIPELINE, "--plan", "--json"]);
    bundle.ok(&["ops", "history", "index", PIPELINE, "--json"]);
    // `ops clean` lists the staged objects over the gRPC surface, which the fake does not serve.
    // It gets as far as the listing: the pointer it asks for first is found where the records are.
    let (_, stdout, stderr) = bundle.clyote(&[
        "ops",
        "clean",
        PIPELINE,
        "--plan",
        "--json",
        "--timeout-seconds",
        "5",
    ]);
    assert!(
        !format!("{stdout}{stderr}").contains("pipeline_not_found"),
        "{stdout}\n{stderr}"
    );
    let after = bundle.ok(&["export", PIPELINE, "--jsonl", "--max-records", "1000"]);
    assert!(after.contains("item-040"), "{after}");

    bundle.ok(&["reset", "state", &stream, "--yes"]);
    bundle.run("third");
}

#[test]
fn a_control_block_added_after_a_run_is_refused_before_the_source_is_read() {
    let bundle = Bundle::new("moved", "");
    let (code, stdout, stderr) = bundle.clyote(&["run", PIPELINE, "--idempotency-key", "first"]);
    assert_eq!(code, Some(0), "{stdout}\n{stderr}");
    assert!(
        bundle.has_pointer(DATA, "items"),
        "{:?}",
        bundle.names(DATA)
    );
    let data = bundle.gcs.objects(DATA);
    let requests = bundle.source.request_count();

    let path = bundle.dir.join(PIPELINE);
    let without = std::fs::read_to_string(&path).expect("the pipeline");
    let with = without.replacen(
        "    format: parquet\n",
        &format!("    format: parquet\n{BLOCK}"),
        1,
    );
    std::fs::write(&path, with).expect("the pipeline");

    let stream = format!("{PIPELINE}.items");
    for args in [
        &["run", PIPELINE, "--idempotency-key", "second"][..],
        &["reset", "state", &stream, "--yes"][..],
        &["ops", "clean", PIPELINE, "--yes"][..],
    ] {
        let (code, stdout, stderr) = bundle.clyote(args);
        assert_ne!(code, Some(0), "{args:?}\n{stdout}\n{stderr}");
        assert!(
            format!("{stdout}{stderr}").contains("CLY-CONTROL-MOVED"),
            "{args:?}\n{stdout}\n{stderr}"
        );
    }
    assert_eq!(bundle.source.request_count(), requests, "nothing was read");
    assert_eq!(bundle.gcs.objects(DATA), data, "nothing changed");
    assert!(
        bundle.names(RECORDS).is_empty(),
        "{:?}",
        bundle.names(RECORDS)
    );

    // Without the block the Pipeline goes on from its records.
    std::fs::write(&path, without).expect("the pipeline");
    bundle.source.set_phase(Phase::B);
    let (code, stdout, stderr) = bundle.clyote(&["run", PIPELINE, "--idempotency-key", "third"]);
    assert_eq!(code, Some(0), "{stdout}\n{stderr}");
}

/// Two copies of a project with one `control`: the second does not go on from the first one's
/// cursor. The same holds for a Pipeline whose bucket or prefix changed.
#[test]
fn a_pointer_of_other_data_is_refused_before_the_source_is_read() {
    let bundle = Bundle::new("copies", BLOCK);
    bundle.run("first");
    let path = bundle.dir.join(PIPELINE);
    let first = std::fs::read_to_string(&path).expect("the pipeline");
    let (data, records) = (bundle.gcs.objects(DATA), bundle.gcs.objects(RECORDS));
    let requests = bundle.source.request_count();
    let stream = format!("{PIPELINE}.items");
    for (from, to) in [
        ("bucket: data-bucket\n", "bucket: other-bucket\n"),
        ("prefix: lake\n", "prefix: other\n"),
    ] {
        let copy = first.replacen(from, to, 1);
        assert_ne!(copy, first, "{from}");
        std::fs::write(&path, copy).expect("the pipeline");
        for args in [
            &["run", PIPELINE, "--idempotency-key", "second"][..],
            &["reset", "state", &stream, "--yes"][..],
            &["reset", "state", PIPELINE, "--start-over", "--yes"][..],
            &["ops", "clean", PIPELINE, "--yes"][..],
        ] {
            let (code, stdout, stderr) = bundle.clyote(args);
            assert_ne!(code, Some(0), "{to} {args:?}\n{stdout}\n{stderr}");
            assert!(
                format!("{stdout}{stderr}").contains("CLY-CONTROL-MOVED"),
                "{to} {args:?}\n{stdout}\n{stderr}"
            );
        }
    }
    assert_eq!(bundle.source.request_count(), requests, "nothing was read");
    assert_eq!(bundle.gcs.objects(DATA), data, "nothing changed");
    assert_eq!(bundle.gcs.objects(RECORDS), records, "nothing changed");
    assert!(bundle.names("other-bucket").is_empty());

    // The first copy goes on.
    std::fs::write(&path, &first).expect("the pipeline");
    bundle.source.set_phase(Phase::B);
    bundle.run("third");
}

/// A records store that was emptied, made again or restored without the records: the next run
/// does not read everything again in silence.
#[test]
fn control_records_that_are_gone_are_refused_until_the_pipeline_starts_over() {
    let bundle = Bundle::new("lost", BLOCK);
    bundle.run("first");
    let records = bundle.names(RECORDS);
    assert!(
        bundle
            .gcs
            .delete_matching(|name| records.iter().any(|record| record == name))
            > 0
    );
    let data = bundle.gcs.objects(DATA);
    let requests = bundle.source.request_count();
    let stream = format!("{PIPELINE}.items");
    for args in [
        &["run", PIPELINE, "--idempotency-key", "second"][..],
        &["reset", "state", &stream, "--yes"][..],
        &["ops", "clean", PIPELINE, "--yes"][..],
    ] {
        let (code, stdout, stderr) = bundle.clyote(args);
        assert_ne!(code, Some(0), "{args:?}\n{stdout}\n{stderr}");
        assert!(
            format!("{stdout}{stderr}").contains("CLY-CONTROL-MOVED"),
            "{args:?}\n{stdout}\n{stderr}"
        );
    }
    assert_eq!(bundle.source.request_count(), requests, "nothing was read");
    assert_eq!(bundle.gcs.objects(DATA), data, "nothing changed");
    assert!(bundle.names(RECORDS).is_empty());

    bundle.ok(&["reset", "state", PIPELINE, "--start-over", "--yes"]);
    bundle.run("third");
    assert!(
        bundle.has_pointer(RECORDS, "items"),
        "{:?}",
        bundle.names(RECORDS)
    );
}

#[test]
fn a_removed_control_block_is_refused_until_the_state_is_reset() {
    let bundle = Bundle::new("removed", BLOCK);
    bundle.run("first");
    let record = "lake/_clyote/location/items/place.json";
    assert!(
        bundle.names(DATA).iter().any(|name| name == record),
        "{:?}",
        bundle.names(DATA)
    );

    let path = bundle.dir.join(PIPELINE);
    let with = std::fs::read_to_string(&path).expect("the pipeline");
    std::fs::write(&path, with.replacen(BLOCK, "", 1)).expect("the pipeline");
    let data = bundle.gcs.objects(DATA);
    let requests = bundle.source.request_count();
    for args in [
        &["run", PIPELINE, "--idempotency-key", "second"][..],
        &["ops", "clean", PIPELINE, "--yes"][..],
    ] {
        let (code, stdout, stderr) = bundle.clyote(args);
        assert_ne!(code, Some(0), "{args:?}\n{stdout}\n{stderr}");
        assert!(
            format!("{stdout}{stderr}").contains("CLY-CONTROL-MOVED"),
            "{args:?}\n{stdout}\n{stderr}"
        );
    }
    assert_eq!(bundle.source.request_count(), requests, "nothing was read");
    assert_eq!(bundle.gcs.objects(DATA), data, "nothing changed");

    let stream = format!("{PIPELINE}.items");
    // A reset of one stream is not a consent to start the whole Pipeline over.
    let (code, stdout, stderr) = bundle.clyote(&["reset", "state", &stream, "--yes"]);
    assert_ne!(code, Some(0), "{stdout}\n{stderr}");
    assert!(
        format!("{stdout}{stderr}").contains("CLY-STATE-RESET-START-OVER-REQUIRED"),
        "{stdout}\n{stderr}"
    );
    // A start over takes the Pipeline alone.
    let (code, stdout, stderr) =
        bundle.clyote(&["reset", "state", &stream, "--start-over", "--yes"]);
    assert_eq!(code, Some(64), "{stdout}\n{stderr}");
    let reset = ["reset", "state", PIPELINE, "--start-over", "--yes"];
    let (code, stdout, stderr) = bundle.clyote(&reset);
    assert_eq!(code, Some(0), "{stdout}\n{stderr}");
    assert!(stdout.contains(RECORDS), "{stdout}");
    let (code, stdout, stderr) = bundle.clyote(&["run", PIPELINE, "--idempotency-key", "third"]);
    assert_eq!(code, Some(0), "{stdout}\n{stderr}");
    assert!(
        bundle.has_pointer(DATA, "items"),
        "{:?}",
        bundle.names(DATA)
    );
}

#[test]
fn going_back_to_a_place_the_pipeline_left_is_refused() {
    let bundle = Bundle::new("back", BLOCK);
    bundle.run("first");
    let path = bundle.dir.join(PIPELINE);
    let with = std::fs::read_to_string(&path).expect("the pipeline");
    std::fs::write(&path, with.replacen(BLOCK, "", 1)).expect("the pipeline");
    let stream = format!("{PIPELINE}.items");
    bundle.ok(&["reset", "state", PIPELINE, "--start-over", "--yes"]);
    // Without the block the records are beside the data, those of the stages too.
    let (code, stdout, stderr) = bundle.clyote(&["run", PIPELINE, "--idempotency-key", "second"]);
    assert_eq!(code, Some(0), "{stdout}\n{stderr}");
    for id in ["items", "names-stage", "names-stage--item_names"] {
        assert!(
            bundle.has_pointer(DATA, id),
            "{id}: {:?}",
            bundle.names(DATA)
        );
    }

    // The block is written again: its pointer of the first run is still there.
    std::fs::write(&path, &with).expect("the pipeline");
    let (data, records) = (bundle.gcs.objects(DATA), bundle.gcs.objects(RECORDS));
    let requests = bundle.source.request_count();
    for args in [
        &["run", PIPELINE, "--idempotency-key", "third"][..],
        &["reset", "state", &stream, "--yes"][..],
        &["reset", "state", PIPELINE, "--start-over", "--yes"][..],
        &["ops", "clean", PIPELINE, "--yes"][..],
    ] {
        let (code, stdout, stderr) = bundle.clyote(args);
        assert_ne!(code, Some(0), "{args:?}\n{stdout}\n{stderr}");
        assert!(
            format!("{stdout}{stderr}").contains("CLY-CONTROL-MOVED"),
            "{args:?}\n{stdout}\n{stderr}"
        );
    }
    assert_eq!(bundle.source.request_count(), requests, "nothing was read");
    assert_eq!(bundle.gcs.objects(DATA), data, "nothing changed");
    assert_eq!(bundle.gcs.objects(RECORDS), records, "nothing changed");
}

/// A stage whose destination is in another bucket keeps its records where that destination says,
/// and a start over of the Pipeline reaches them.
#[test]
fn a_start_over_reaches_a_stage_whose_destination_is_in_another_bucket() {
    const MARTS: &str = "marts-bucket";
    const SHARED: &str = "  names-stage:
    inputs: [{stream: items}]
";
    const OWN: &str = "  names-stage:
    destination:
      manifest: gcs
      config:
        bucket: marts-bucket
        format: parquet
        control:
          type: gcs
          bucket: records-bucket
    inputs: [{stream: items}]
";
    const OWN_BLOCK: &str = "        control:
          type: gcs
          bucket: records-bucket
    inputs";
    let bundle = Bundle::new("stage-bucket", BLOCK);
    let path = bundle.dir.join(PIPELINE);
    let written = std::fs::read_to_string(&path).expect("the pipeline");
    let own = written.replacen(SHARED, OWN, 1);
    assert_ne!(own, written);
    std::fs::write(&path, &own).expect("the pipeline");
    bundle.run("first");
    let record = "_clyote/location/names-stage/place.json";
    assert!(
        bundle
            .names(MARTS)
            .iter()
            .any(|name| name.ends_with(record)),
        "{:?}",
        bundle.names(MARTS)
    );

    // Only the stage's block is removed: the Pipeline's own records stay where they are.
    let without = own.replacen(OWN_BLOCK, "    inputs", 1);
    assert_ne!(without, own);
    std::fs::write(&path, without).expect("the pipeline");
    let start_over = ["reset", "state", PIPELINE, "--start-over", "--yes"];
    let said = bundle.ok(&start_over);
    assert!(said.contains("stage `names-stage`"), "{said}");
    // The stage's record now names the place its document does.
    let (code, stdout, stderr) = bundle.clyote(&start_over);
    assert_ne!(code, Some(0), "{stdout}\n{stderr}");
    assert!(
        format!("{stdout}{stderr}").contains("CLY-STATE-RESET-START-OVER-NOT-NEEDED"),
        "{stdout}\n{stderr}"
    );
    bundle.source.set_phase(Phase::B);
    bundle.run("second");
    assert!(bundle.has_pointer(MARTS, "names-stage"));
}

/// A `clyote-view` of the origin, which keeps its records elsewhere, with `control` as the
/// `origin.control` of the view: a Pipeline with one stage that copies the items. It is in a
/// project of its own, in `consumer/`: beside its origin, the stage would belong in that file.
fn write_view(bundle: &Bundle, control: &str) {
    bundle.write(
        "consumer/manifests/items-view/manifest.yaml",
        &format!(
            "api_version: clyote/v1
kind: clyote-view
origin:
  pipeline_id: items
  bucket: {DATA}
  prefix: lake
  format: parquet
{control}streams:
  - name: items
"
        ),
    );
    bundle.write(
        "consumer/pipelines/item-copy/sql/copy.sql",
        "SELECT id, name FROM items",
    );
    bundle.write(
        "consumer/pipelines/item-copy/pipeline.yaml",
        "api_version: clyote/v1
kind: pipeline
id: item-copy
source:
  manifest: items-view
destination:
  manifest: gcs
  config:
    bucket: copy-bucket
    format: parquet
streams:
  - name: items
    sync_mode: incremental
transform:
  copy-stage:
    inputs: [{stream: items}]
    outputs:
      copied_items:
        sql: sql/copy.sql
        primary_key: [id]
        schema:
          type: object
          required: [id, name]
          properties:
            id: {type: integer}
            name: {type: string}
",
    );
}

/// A view that does not name the place of its origin's records must not take the origin for one
/// that committed nothing: it is refused with the block to write.
#[test]
fn a_view_without_the_control_of_its_origin_is_refused_with_the_block_to_write() {
    let bundle = Bundle::new("view", BLOCK);
    bundle.run("first");
    write_view(&bundle, "");
    let view = "consumer/pipelines/item-copy/pipeline.yaml";
    let copies = |bundle: &Bundle| {
        bundle
            .names("copy-bucket")
            .into_iter()
            .filter(|name| name.ends_with(".parquet"))
            .count()
    };

    let (code, stdout, stderr) = bundle.clyote(&["run", view, "--idempotency-key", "one"]);
    assert_ne!(code, Some(0), "{stdout}\n{stderr}");
    for part in [
        "CLY-CONTROL-MOVED",
        "origin.control",
        "control:\n  type: gcs\n  bucket: records-bucket",
    ] {
        assert!(stderr.contains(part), "{part}\n{stdout}\n{stderr}");
    }
    assert_eq!(copies(&bundle), 0, "nothing was written");

    write_view(
        &bundle,
        "  control:\n    type: gcs\n    bucket: records-bucket\n",
    );
    bundle.ok(&["run", view, "--idempotency-key", "two"]);
    assert!(copies(&bundle) > 0, "the view read its origin");
}
