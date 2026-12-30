//! A Pipeline that loads into DuckDB and the same one that loads into `local`: `run` says where the
//! rows are, `query` and `export` give the same rows from both, and `check` opens the database.

use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::{Map, Value, json};

use crate::stages::fake_vertex::{FakeVertex, Reply};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

const SELECT: &str = "select id, name, price, active, seen_at from items order by id";

struct Project {
    dir: PathBuf,
    _source: FakeVertex,
}

impl Project {
    fn new(name: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("duckdb-rows-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a directory");
        let dir = dir.canonicalize().expect("the directory");
        let source = FakeVertex::start_with(Box::new(|_, _| {
            Reply::json(json!([
                {"id": 1, "name": "bulbasaur", "price": 12.5, "active": true,
                 "seen_at": "2026-06-01T10:00:00Z"},
                {"id": 2, "name": "ivysaur", "price": null, "active": false, "seen_at": null},
            ]))
        }));
        let project = Self {
            dir,
            _source: source,
        };
        let endpoint = &project._source.endpoint;
        project.write(
            "manifests/items-api/manifest.yaml",
            &format!(
                "api_version: clyote/v1
kind: manifest
id: items-api
version: 0.1.0
base_url: {endpoint}/
check: {{stream_names: [items]}}
streams:
  - name: items
    path: items
    primary_key: [id]
    records_path: []
    schema:
      type: object
      required: [id, name]
      properties:
        id: {{type: integer}}
        name: {{type: string}}
        price: {{type: [number, \"null\"]}}
        active: {{type: boolean}}
        seen_at: {{type: [string, \"null\"], format: date-time}}
"
            ),
        );
        let host = endpoint.trim_start_matches("http://").to_owned();
        // Only a destination that names tables takes a prefix for them.
        for (id, destination, prefix) in [
            (
                "duck",
                "  manifest: duckdb\n  config:\n    path: warehouse/shop.duckdb\n",
                "  table_prefix: clyote\n",
            ),
            (
                "flat",
                "  manifest: local\n  config:\n    path: data\n    format: parquet\n",
                "",
            ),
            (
                "broken",
                "  manifest: duckdb\n  config:\n    path: notes/shop.duckdb\n",
                "  table_prefix: clyote\n",
            ),
        ] {
            project.write(
                &format!("pipelines/{id}/pipeline.yaml"),
                &format!(
                    "api_version: clyote/v1
kind: pipeline
id: {id}
source:
  manifest: items-api
  network:
    insecure_http_hosts: [\"{host}\"]
destination:
{destination}output:
  write_mode: overwrite
{prefix}streams:
  - name: items
    sync_mode: full_refresh
"
                ),
            );
        }
        project.write("pipelines/broken/notes", "a file where a folder should be");
        project
    }

    fn write(&self, relative: &str, text: &str) {
        let path = self.dir.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    }

    /// The exit code, standard output and standard error of `clyote` with `args`.
    fn clyote(&self, args: &[&str]) -> (Option<i32>, String, String) {
        let mut command = Command::new(BINARY);
        command
            .args(args)
            .current_dir(&self.dir)
            .stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        let output = command.output().expect("the binary starts");
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).into_owned(),
            String::from_utf8_lossy(&output.stderr).into_owned(),
        )
    }

    /// [`Self::clyote`] of a command that succeeds, and its standard output.
    fn succeeds(&self, args: &[&str]) -> String {
        let (code, stdout, stderr) = self.clyote(args);
        assert_eq!(code, Some(0), "{args:?}: {stdout}{stderr}");
        stdout
    }

    fn json(&self, args: &[&str]) -> Value {
        let stdout = self.succeeds(args);
        serde_json::from_str(&stdout).unwrap_or_else(|error| panic!("{args:?}: {error}: {stdout}"))
    }

    /// The records `export --jsonl` prints, in the order of `id`.
    fn exported(&self, pipeline: &str) -> Vec<Map<String, Value>> {
        let mut records: Vec<Map<String, Value>> = self
            .succeeds(&["export", pipeline, "--jsonl"])
            .lines()
            .map(|line| serde_json::from_str(line).expect("a record"))
            .collect();
        records.sort_by_key(|record| record["id"].as_i64());
        records
    }

    fn has_duckdb(&self) -> bool {
        self.json(&["--json", "list", "destinations"])["destinations"]
            .as_array()
            .expect("destinations")
            .iter()
            .any(|entry| entry["destination_type"] == "duckdb" && entry["available"] == true)
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The values a person wrote, without the columns the writer adds.
fn written(records: &[Map<String, Value>]) -> Vec<Map<String, Value>> {
    records
        .iter()
        .map(|record| {
            record
                .iter()
                .filter(|(name, _)| !name.starts_with("_clyote_"))
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect()
        })
        .collect()
}

#[test]
fn rows_loaded_into_duckdb_are_read_as_those_of_a_local_destination() {
    let project = Project::new("rows");
    if !project.has_duckdb() {
        return;
    }
    let (code, _, stderr) = project.clyote(&["query", "duck", SELECT]);
    assert_eq!(code, Some(2), "{stderr}");
    assert!(stderr.contains("CLY-QUERY-TABLE-NOT-COMMITTED"), "{stderr}");

    // The folder of the database did not exist.
    let stdout = project.succeeds(&["run", "duck"]);
    let database = project.dir.join("pipelines/duck/warehouse/shop.duckdb");
    assert!(database.is_file());
    let named = clyote_core::home::shown(&database);
    for line in [
        format!("DuckDB file: {named} (new file)"),
        "Committed DuckDB table: clyote_items".to_owned(),
        "Next: clyote query pipeline duck \"SELECT * FROM raw.items LIMIT 10\"".to_owned(),
    ] {
        assert!(stdout.contains(&line), "{line}: {stdout}");
    }
    project.succeeds(&["run", "flat"]);
    // The next run finds the file, and does not call it new.
    let again = project.succeeds(&["run", "duck"]);
    assert!(
        again.contains(&format!("DuckDB file: {named}\n")),
        "{again}"
    );
    // A folder that is not there, such as that of a disk that is not mounted, is made with a new
    // database, which the report says to a script too.
    std::fs::remove_dir_all(database.parent().expect("a folder")).expect("removed");
    let report = project.json(&["--json", "run", "duck"]);
    assert_eq!(report["new_database_file"], true, "{report}");
    assert!(project.json(&["--json", "run", "duck"])["new_database_file"].is_null());

    let duck = project.json(&["query", "duck", SELECT, "--json"]);
    let flat = project.json(&["query", "flat", SELECT, "--json"]);
    assert_eq!(duck, flat);
    assert_eq!(duck["rows"], 2);
    // The table has the name of its stream and the name DuckDB gives it.
    let named = SELECT.replace("from items", "from clyote_items");
    assert_eq!(project.json(&["query", "duck", &named, "--json"]), duck);

    let duck = project.exported("duck");
    let flat = project.exported("flat");
    assert_eq!(written(&duck), written(&flat));
    assert_eq!(
        duck[0].keys().collect::<Vec<_>>(),
        flat[0].keys().collect::<Vec<_>>()
    );

    let report = project.json(&["--json", "export", "duck", "--out", "files"]);
    assert_eq!(report["totals"]["records"], 2, "{report}");
    assert!(
        project
            .dir
            .join("files/items/part-00000000.parquet")
            .is_file()
    );
    let (code, _, stderr) = project.clyote(&["export", "duck", "--out", "files"]);
    assert_ne!(code, Some(0));
    assert!(stderr.contains("export_output_exists"), "{stderr}");
}

#[test]
fn a_self_join_and_a_limit_read_the_rows_of_a_duckdb_table() {
    let project = Project::new("scans");
    if !project.has_duckdb() {
        return;
    }
    project.succeeds(&["run", "duck"]);
    // Two scans of one table in one query, each from the first row.
    let joined = project.json(&[
        "query",
        "duck",
        "select a.id, b.name from items a join items b on a.id = b.id order by a.id",
        "--json",
    ]);
    assert_eq!(joined["rows"], 2, "{joined}");
    // A scan left early by LIMIT, then a whole one.
    let limited = project.json(&[
        "query",
        "duck",
        "select * from (select id from items order by id limit 1) as first_row \
         union all select count(*) from items",
        "--json",
    ]);
    // The first id and the number of rows, in whatever order the two branches answer.
    let mut values: Vec<i64> = limited["records"]
        .as_array()
        .expect("records")
        .iter()
        .map(|record| record["id"].as_i64().expect("a number"))
        .collect();
    values.sort_unstable();
    assert_eq!(values, [1, 2], "{limited}");
}

/// The SQL of a query never reaches DuckDB: what would read or write a file, or change the engine,
/// is refused as it is on a `local` destination.
#[test]
fn a_query_over_duckdb_only_reads_the_committed_tables() {
    let project = Project::new("refusals");
    if !project.has_duckdb() {
        return;
    }
    project.succeeds(&["run", "duck"]);
    project.write("outside.csv", "secret\n1\n");
    for sql in [
        "attach 'other.duckdb' as other",
        "copy items to 'copied.csv'",
        "install httpfs",
        "load httpfs",
        "pragma version",
        "set enable_external_access = true",
        "drop table items",
        "insert into items (id) values (3)",
        "select 1; select 2",
        "select * from read_csv('outside.csv')",
        "select * from 'outside.csv'",
        "select * from 'https://example.invalid/rows.csv'",
    ] {
        let (code, stdout, stderr) = project.clyote(&["query", "duck", sql]);
        assert!(matches!(code, Some(2 | 3)), "{sql}: {stdout}{stderr}");
        assert!(!stdout.contains("secret"), "{sql}: {stdout}");
    }
    assert!(!project.dir.join("copied.csv").exists());
    assert_eq!(
        project.json(&["query", "duck", SELECT, "--json"])["rows"],
        2
    );
}

#[test]
fn check_opens_the_database_and_says_why_it_cannot() {
    let project = Project::new("check");
    if !project.has_duckdb() {
        return;
    }
    let database = project.dir.join("pipelines/duck/warehouse");
    let stdout = project.succeeds(&["check", "duck", "--only", "destination"]);
    assert!(stdout.contains("Destination: reachable."), "{stdout}");
    assert!(!database.exists(), "check writes nothing");

    let notes = project.dir.join("pipelines/broken/notes");
    let reason = format!("{} is a file, not a folder", notes.display());
    let (code, stdout, stderr) = project.clyote(&["check", "broken"]);
    assert_eq!(code, Some(2), "{stdout}{stderr}");
    assert!(stderr.contains("storage_failed"), "{stderr}");
    assert!(stderr.contains(&reason), "{stderr}");
    // As before this release: the destination is left out.
    project.succeeds(&["check", "broken", "--only", "source"]);

    let (code, stdout, stderr) = project.clyote(&["run", "broken"]);
    assert_ne!(code, Some(0), "{stdout}{stderr}");
    assert!(stderr.contains("storage_failed"), "{stderr}");
    assert!(stderr.contains(&reason), "{stderr}");
}

#[test]
fn a_transform_stage_over_duckdb_is_refused_before_any_question() {
    let project = Project::new("stage");
    if !project.has_duckdb() {
        return;
    }
    let (code, stdout, stderr) =
        project.clyote(&["create", "stage", "--kind", "transform", "-s", "duck"]);
    assert_eq!(code, Some(2), "{stdout}{stderr}");
    assert!(
        stderr.contains("CLY-STAGE-DESTINATION-UNSUPPORTED"),
        "{stderr}"
    );
    assert!(stderr.contains("`--destination local`"), "{stderr}");
}
