//! `clyote run --sample` through the binary, offline: a `files` source over a folder of the test
//! into a `local` destination. The sample keeps its rows in the project's sample area, and the
//! destination, its state and its history are not touched.
#![cfg(all(feature = "files", feature = "localfs"))]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;
use sha2::{Digest, Sha256};

const ROWS: &str = "{\"id\":1,\"amount\":10}\n{\"id\":2,\"amount\":20}\n";

/// A project of one Pipeline, `orders`, and a home of its own.
struct Project(PathBuf);

impl Project {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-samples-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(path.join("home")).unwrap();
        let project = Self(path.canonicalize().unwrap());
        project.write("inbox/orders.jsonl", ROWS);
        project.write(
            "manifests/inbox/manifest.yaml",
            &format!(
                "api_version: clyote/v1\nkind: files\nformat: jsonl\nstreams:\n  - name: orders\n    path: file://{}/\n",
                project.0.join("inbox").display()
            ),
        );
        project.write("pipelines/orders.yaml", &project.pipeline(""));
        project
    }

    fn pipeline(&self, more: &str) -> String {
        format!(
            "api_version: clyote/v1
kind: pipeline
id: orders
source:
  manifest: inbox
destination:
  manifest: local
  config:
    path: {}
    format: parquet
streams:
  - name: orders
    sync_mode: incremental
output:
  write_mode: append
  schema:
    type: object
    properties:
      id: {{type: integer}}
      amount: {{type: integer}}
{more}",
            self.0.join("data").display()
        )
    }

    fn write(&self, relative: &str, contents: &str) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, contents).unwrap();
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
        command.args(arguments).current_dir(&self.0);
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        command.env("HOME", self.0.join("home"));
        command
    }

    fn run(&self, arguments: &[&str]) -> Output {
        self.command(arguments).output().expect("clyote starts")
    }

    fn samples(&self) -> PathBuf {
        self.0.join(".clyote/samples")
    }

    /// Every file of the project but those of the sample area, with its bytes.
    fn files(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        files_below(&self.0, &|path| path != self.samples())
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn files_below(folder: &Path, takes: &dyn Fn(&Path) -> bool) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let Ok(entries) = std::fs::read_dir(folder) else {
        return found;
    };
    for entry in entries {
        let path = entry.unwrap().path();
        if !takes(&path) {
            continue;
        }
        if path.is_dir() {
            found.extend(files_below(&path, takes));
        } else {
            found.insert(path.clone(), std::fs::read(path).unwrap());
        }
    }
    found
}

/// The files that an area with no sample holds.
fn of_the_area(path: &Path) -> bool {
    path.ends_with(".gitignore") || path.ends_with(".clyote-sample-area")
}

fn said(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// The object of the run: the last line of standard output that is one.
fn result(output: &Output) -> Value {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .rev()
        .find_map(|line| serde_json::from_str::<Value>(line).ok())
        .unwrap_or_else(|| panic!("no object: {}", said(output)))
}

#[test]
fn the_rows_of_a_sample_stay_in_its_area() {
    let project = Project::new();
    let output = project.run(&["run", "orders", "--sample", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let sample = &result(&output)["sample"];
    assert_eq!(sample["pages"], 1, "{sample}");
    assert_eq!(sample["streams"][0]["name"], "orders", "{sample}");
    assert_eq!(sample["streams"][0]["rows"], 2, "{sample}");
    assert!(!project.0.join("data").exists(), "{}", said(&output));
    let kept = files_below(&project.samples(), &|_| true);
    assert!(
        kept.keys().any(|path| path.ends_with("current")),
        "{:?}",
        kept.keys()
    );
    // The rows lie where a run would put them, below the sample's own folder.
    assert!(
        kept.keys().any(|path| {
            let text = path.display().to_string();
            text.contains("/data/raw/inbox/orders/") && text.ends_with(".parquet")
        }),
        "{:?}",
        kept.keys()
    );

    let output = project.run(&["run", "orders", "--sample"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let printed = String::from_utf8_lossy(&output.stdout);
    assert!(
        printed.contains(
            "clyote query pipeline orders --sample \"SELECT * FROM raw.orders LIMIT 10\""
        ),
        "{printed}"
    );
    assert!(
        printed.contains("The destination of the Pipeline was not written to."),
        "{printed}"
    );
    assert!(!printed.contains("clyote export"), "{printed}");
    assert!(printed.contains("/data, until "), "{printed}");
}

#[test]
fn a_sample_leaves_what_a_run_wrote_byte_for_byte() {
    let project = Project::new();
    let output = project.run(&["run", "orders"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let before = project.files();
    assert!(
        before
            .keys()
            .any(|path| path.starts_with(project.0.join("data"))),
        "{:?}",
        before.keys()
    );

    let output = project.run(&["run", "orders", "--sample", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    // The sample reads from the start, not from where the run stopped.
    assert_eq!(result(&output)["sample"]["streams"][0]["rows"], 2);
    let after = project.files();
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>()
    );
    assert!(before == after, "a file of the project changed");
}

#[test]
fn a_sample_that_fails_keeps_the_one_before() {
    let project = Project::new();
    let output = project.run(&["run", "orders", "--sample"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let former = files_below(&project.samples(), &|_| true);

    project.write("inbox/orders.jsonl", "{not json\n");
    let output = project.run(&["run", "orders", "--sample"]);
    assert_ne!(output.status.code(), Some(0), "{}", said(&output));
    assert!(
        said(&output).contains("The sample was not kept."),
        "{}",
        said(&output)
    );
    assert!(
        files_below(&project.samples(), &|_| true) == former,
        "the sample area changed"
    );
}

#[test]
fn a_stream_named_in_the_position_is_sampled_alone() {
    let project = Project::new();
    let output = project.run(&["run", "pipeline", "orders.orders", "--sample"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    assert!(
        said(&output).contains("One stream alone is read, so these rows are not kept."),
        "{}",
        said(&output)
    );
    assert!(!project.samples().exists(), "{}", said(&output));
    assert!(!project.0.join("data").exists(), "{}", said(&output));
}

#[test]
fn what_does_not_go_with_a_sample_is_refused_before_anything_is_made() {
    let project = Project::new();
    let refused: [&[&str]; 6] = [
        &["run", "orders", "--pages", "2"],
        &["run", "orders", "--sample", "--plan"],
        &["run", "orders", "--sample", "--idempotency-key", "one"],
        &["run", "orders", "--sample", "--max-runs", "2"],
        &["run", "orders", "--sample", "--backfill", "kind"],
        &["run", "-s", "orders.extract", "--sample"],
    ];
    for arguments in refused {
        let output = project.run(arguments);
        assert_eq!(
            output.status.code(),
            Some(64),
            "{arguments:?}: {}",
            said(&output)
        );
        assert!(said(&output).contains("--sample"), "{}", said(&output));
    }
    assert!(!project.samples().exists());
    assert!(!project.0.join("data").exists());
}

#[test]
fn a_key_a_sample_does_not_know_is_to_be_corrected() {
    let project = Project::new();
    project.write(
        "pipelines/orders.yaml",
        &project.pipeline("scheduel: daily\n"),
    );
    let output = project.run(&["run", "orders", "--sample"]);
    assert_eq!(output.status.code(), Some(2), "{}", said(&output));
    let said = said(&output);
    assert!(said.contains("CLY-SAMPLE-UNSAFE"), "{said}");
    assert!(said.contains("`/scheduel`"), "{said}");
    assert!(
        said.contains("Correct or remove that key in the Pipeline, then sample again."),
        "{said}"
    );
    assert!(!said.contains("sample.path"), "{said}");
}

/// What a sample refuses in the Pipeline is corrected there: the folder of samples has no part in
/// it.
#[test]
fn what_a_sample_refuses_in_a_pipeline_is_to_be_corrected_there() {
    let circle = "transform:
  first:
    inputs: [{stage: second, table: b}]
    outputs:
      a: {sql: a.sql, primary_key: [id]}
  second:
    inputs: [{stage: first, table: a}]
    outputs:
      b: {sql: b.sql, primary_key: [id]}
";
    for (from, to, refusal) in [
        (
            "streams:\n  - name: orders\n    sync_mode: incremental\n",
            "streams: {name: orders}\n",
            "`/streams` is not a list.",
        ),
        (
            "output:\n",
            &format!("{circle}output:\n"),
            "Stages of the Pipeline read each other in a circle.",
        ),
        (
            "output:\n",
            "extract:\n  streams: []\noutput:\n",
            "its extract block cannot be read",
        ),
    ] {
        let project = Project::new();
        let written = project.pipeline("");
        let changed = written.replace(from, to);
        assert_ne!(changed, written);
        project.write("pipelines/orders.yaml", &changed);
        for json in [false, true] {
            let mut arguments = vec!["run", "pipeline", "orders", "--sample"];
            arguments.extend(json.then_some("--json"));
            let output = project.run(&arguments);
            assert_eq!(output.status.code(), Some(2), "{}", said(&output));
            let said = said(&output);
            assert!(said.contains("CLY-SAMPLE-UNSAFE"), "{said}");
            assert!(said.contains(refusal), "{said}");
            assert!(
                said.contains("Correct the Pipeline, then sample again."),
                "{said}"
            );
            assert!(!said.contains("sample.path"), "{said}");
        }
    }
}

#[test]
fn the_pin_names_the_file_as_it_is_written() {
    let project = Project::new();
    let written = std::fs::read(project.0.join("pipelines/orders.yaml")).unwrap();
    let pinned = |digest: String| {
        project
            .command(&["run", "orders", "--sample"])
            .env("CLYOTE_PIPELINE_CONFIG_SHA256", digest)
            .output()
            .expect("clyote starts")
    };
    let output = pinned("0".repeat(64));
    assert_eq!(output.status.code(), Some(2), "{}", said(&output));
    assert!(
        said(&output).contains("CLY-RUN-PIPELINE-CONFIG-MISMATCH"),
        "{}",
        said(&output)
    );
    let output = pinned(hex::encode(Sha256::digest(&written)));
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
}

#[test]
fn a_files_source_with_a_stage_has_no_sample() {
    let project = Project::new();
    // A stream that stages read is loaded by its key.
    project.write(
        "manifests/inbox/manifest.yaml",
        &format!(
            "api_version: clyote/v1\nkind: files\nformat: jsonl\nstreams:\n  - name: orders\n    path: file://{}/\n    primary_key: [id]\n    columns:\n      - {{name: id, type: integer, nullable: false}}\n      - {{name: amount, type: integer}}\n",
            project.0.join("inbox").display()
        ),
    );
    project.write(
        "pipelines/orders.yaml",
        &project.pipeline(
            "transform:\n  totals:\n    inputs: [{stream: orders}]\n    outputs:\n      totals:\n        sql: totals.sql\n        primary_key: [id]\n",
        ),
    );
    project.write(
        "pipelines/totals.sql",
        "SELECT 1 AS id, sum(amount) AS total FROM orders\n",
    );
    // The form that is taught refuses as the former one: it never shows the rows instead.
    for arguments in [
        &["run", "orders", "--sample"][..],
        &["run", "pipeline", "orders", "--sample"],
    ] {
        let output = project.run(arguments);
        assert_eq!(output.status.code(), Some(2), "{}", said(&output));
        assert!(
            said(&output).contains("CLY-SAMPLE-IN-PLACE")
                && said(&output).contains("clyote run pipeline orders.totals --sample"),
            "{}",
            said(&output)
        );
    }
    assert!(files_below(&project.samples(), &|path| !of_the_area(path)).is_empty());
}

#[test]
fn an_ordinary_run_deletes_a_sample_older_than_the_days_kept() {
    let project = Project::new();
    let output = project.run(&["run", "orders", "--sample"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let records = || {
        files_below(&project.samples(), &|_| true)
            .into_iter()
            .filter(|(path, _)| path.ends_with("sample.json"))
            .collect::<Vec<_>>()
    };
    let (path, bytes) = records().pop().expect("a sample.json");

    // One that is not old stays.
    let output = project.run(&["run", "orders"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    assert_eq!(records().len(), 1);

    let mut record: Value = serde_json::from_slice(&bytes).unwrap();
    record["read_at"] = "2000-01-01T00:00:00Z".into();
    std::fs::write(&path, record.to_string()).unwrap();
    let output = project.run(&["run", "orders"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    assert!(records().is_empty(), "{:?}", records());
    // Silent about it: the folder of this test has `sample` in its name, the area does not show.
    assert!(
        !said(&output).contains(".clyote/samples"),
        "{}",
        said(&output)
    );
}

#[test]
fn remove_sample_says_what_it_would_delete_and_asks() {
    let project = Project::new();
    let output = project.run(&["run", "orders", "--sample"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let kept = files_below(&project.samples(), &|_| true);

    for arguments in [
        &["remove", "sample", "orders", "--plan"][..],
        &["remove", "sample", "-s", "orders", "--plan"],
        &["remove", "sample", "--all", "--plan"],
    ] {
        let output = project.run(arguments);
        assert_eq!(output.status.code(), Some(0), "{}", said(&output));
        assert!(said(&output).contains("sample in "), "{}", said(&output));
        assert!(
            said(&output).contains("Nothing was written."),
            "{}",
            said(&output)
        );
    }
    // There is no terminal to ask at.
    let output = project.run(&["remove", "sample", "orders"]);
    assert_eq!(output.status.code(), Some(64), "{}", said(&output));
    assert!(files_below(&project.samples(), &|_| true) == kept);

    let output = project.run(&["remove", "sample", "orders", "--yes"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    assert!(said(&output).contains("Removed:"), "{}", said(&output));
    assert!(project.0.join("pipelines/orders.yaml").is_file());
    let output = project.run(&["query", "orders", "--sample", "SELECT 1"]);
    assert_eq!(output.status.code(), Some(2), "{}", said(&output));
    assert!(
        said(&output).contains("CLY-SAMPLE-NOT-FOUND"),
        "{}",
        said(&output)
    );
    let output = project.run(&["remove", "sample", "orders", "--yes"]);
    assert_eq!(output.status.code(), Some(2), "{}", said(&output));
    assert!(
        said(&output).contains("there is no sample of orders."),
        "{}",
        said(&output)
    );
}

#[test]
fn remove_sample_all_deletes_every_sample_and_has_nothing_to_ask_after() {
    let project = Project::new();
    let output = project.run(&["run", "orders", "--sample"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let output = project.run(&["remove", "sample", "--all", "--yes"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let left = files_below(&project.samples(), &|path| !of_the_area(path));
    assert!(left.is_empty(), "{:?}", left.keys());
    // With nothing left there is nothing to ask about.
    let output = project.run(&["remove", "sample", "--all"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    assert!(
        said(&output).contains("There is no sample to remove."),
        "{}",
        said(&output)
    );
}

#[test]
fn remove_pipeline_deletes_its_sample_and_says_so() {
    let project = Project::new();
    let output = project.run(&["run", "orders", "--sample"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let kept = files_below(&project.samples(), &|_| true);

    let output = project.run(&["remove", "pipeline", "orders", "--plan"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    assert!(
        said(&output).contains("the sample in "),
        "{}",
        said(&output)
    );
    assert!(files_below(&project.samples(), &|_| true) == kept);

    let output = project.run(&["remove", "pipeline", "orders", "--yes"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    assert!(
        said(&output).contains("the sample in "),
        "{}",
        said(&output)
    );
    assert!(!project.0.join("pipelines/orders.yaml").exists());
    let left = files_below(&project.samples(), &|path| !of_the_area(path));
    assert!(left.is_empty(), "{:?}", left.keys());
}

#[test]
fn a_pipeline_of_a_config_location_that_is_a_folder_keeps_its_sample_beside_it() {
    let project = Project::new();
    let elsewhere = project.0.join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    let output = project
        .command(&["run", "orders", "--sample"])
        .current_dir(&elsewhere)
        .env("CLYOTE_CONFIG_LOCATION", &project.0)
        .output()
        .expect("clyote starts");
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let kept = files_below(&project.samples(), &|_| true);
    assert!(
        kept.keys().any(|path| path.ends_with("current")),
        "{:?}",
        kept.keys()
    );
    assert!(std::fs::read_dir(&elsewhere).unwrap().next().is_none());
    assert!(!project.0.join("data").exists(), "{}", said(&output));
}

#[test]
fn remove_sample_deletes_the_rows_of_a_run_that_was_killed_before_it_ended() {
    let project = Project::new();
    for command in ["sample", "pipeline"] {
        let output = project.run(&["run", "orders", "--sample"]);
        assert_eq!(output.status.code(), Some(0), "{}", said(&output));
        // What a killed first run leaves: its folder, and no `current`.
        for path in files_below(&project.samples(), &|_| true).keys() {
            if path.ends_with("current") {
                std::fs::remove_file(path).unwrap();
            }
        }
        let output = project.run(&["remove", command, "orders", "--yes"]);
        assert_eq!(output.status.code(), Some(0), "{}", said(&output));
        let left = files_below(&project.samples(), &|path| !of_the_area(path));
        assert!(left.is_empty(), "{:?}", left.keys());
    }
}

#[test]
fn remove_sample_looks_a_name_up_where_run_does() {
    let project = Project::new();
    let elsewhere = project.0.join("elsewhere");
    std::fs::create_dir_all(&elsewhere).unwrap();
    for arguments in [
        &["run", "orders", "--sample"][..],
        &["remove", "sample", "orders", "--yes"],
    ] {
        let output = project
            .command(arguments)
            .current_dir(&elsewhere)
            .env("CLYOTE_CONFIG_LOCATION", &project.0)
            .output()
            .expect("clyote starts");
        assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    }
    let left = files_below(&project.samples(), &|path| !of_the_area(path));
    assert!(left.is_empty(), "{:?}", left.keys());
}

#[test]
fn each_event_of_a_sample_says_that_it_is_one() {
    let project = Project::new();
    for (arguments, sample) in [
        (
            &["run", "orders", "--sample", "--log-format", "json"][..],
            true,
        ),
        (&["run", "orders", "--log-format", "json"], false),
    ] {
        let output = project.run(arguments);
        assert_eq!(output.status.code(), Some(0), "{}", said(&output));
        let events: Vec<Value> = String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .filter(|event: &Value| {
                event["event"]
                    .as_str()
                    .is_some_and(|name| name.starts_with("clyote_run_"))
            })
            .collect();
        assert!(!events.is_empty(), "{}", said(&output));
        for event in events {
            assert_eq!(event["sample"] == true, sample, "{event}");
        }
    }
}

#[cfg(feature = "view")]
#[test]
fn a_sample_of_a_view_stops_after_its_pages() {
    let project = Project::new();
    let rows: String = (0..600)
        .map(|id| format!("{{\"id\":{id},\"amount\":1}}\n"))
        .collect();
    project.write("inbox/orders.jsonl", &rows);
    let output = project.run(&["run", "orders"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    project.write(
        "manifests/view/manifest.yaml",
        &format!(
            "api_version: clyote/v1\nkind: clyote-view\norigin:\n  pipeline_id: orders\n  path: {}\n  format: parquet\nstreams:\n  - name: orders\n",
            project.0.join("data").display()
        ),
    );
    project.write(
        "pipelines/copy.yaml",
        &format!(
            "api_version: clyote/v1\nkind: pipeline\nid: copy\nsource:\n  manifest: view\ndestination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: orders\n    sync_mode: incremental\noutput:\n  write_mode: append_deduped\n  schema:\n    type: object\n    properties:\n      id: {{type: integer}}\n      amount: {{type: integer}}\n",
            project.0.join("copied").display()
        ),
    );

    let output = project.run(&["run", "copy", "--sample", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{}", said(&output));
    let sample = &result(&output)["sample"];
    assert_eq!(sample["streams"][0]["rows"], 512, "{sample}");
    assert_eq!(sample["complete"], false, "{sample}");
    assert!(!project.0.join("copied").exists());
}
