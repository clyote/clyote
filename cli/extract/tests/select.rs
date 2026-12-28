//! `-s PIPELINE[.PART]` on the binary: one selector, the position as its short form, and `run` over
//! several pipelines. A project is made as a person makes it, with `create pipeline`; nothing here
//! reaches a source.
#![cfg(all(feature = "http", feature = "localfs", feature = "gcs"))]
#[path = "support/registry.rs"]
mod registry;

use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::Value;

struct Project(PathBuf);

struct Said {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl Said {
    fn all(&self) -> String {
        format!(
            "exit {:?}\nstdout:\n{}\nstderr:\n{}",
            self.code, self.stdout, self.stderr
        )
    }
}

impl Project {
    /// A project with the pipelines `customers` and `orders`, from the published manifest
    /// `pokeapi` of the test registry, into a local directory.
    fn two() -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-select-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        let project = Self(path.canonicalize().unwrap());
        for name in ["customers", "orders"] {
            let path = format!("path={}", project.0.join("data").display());
            let made = project.run(&[
                "create",
                "pipeline",
                "--dir",
                ".",
                name,
                "--source",
                "pokeapi",
                "--destination",
                "local",
                "--destination-value",
                &path,
                "--destination-value",
                "format=parquet",
                "--yes",
            ]);
            assert_eq!(made.code, Some(0), "{}", made.all());
        }
        project
    }

    fn run(&self, arguments: &[&str]) -> Said {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(arguments)
            .current_dir(&self.0)
            .env("CLYOTE_CONFIG_DIR", self.0.join("config-root"))
            .env(registry::VARIABLE, registry::url())
            .stdin(Stdio::null())
            .output()
            .expect("clyote starts");
        Said {
            code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        }
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn the_position_is_the_short_form_of_select() {
    let project = Project::two();

    let position = project.run(&["validate", "pipeline", "orders", "--json"]);
    let select = project.run(&["validate", "pipeline", "-s", "orders", "--json"]);
    assert_eq!(position.code, Some(0), "{}", position.all());
    assert_eq!(select.stdout, position.stdout, "{}", select.all());

    // Named twice is named once.
    let twice = project.run(&["validate", "pipeline", "-s", "orders", "orders", "--json"]);
    assert_eq!(twice.stdout, position.stdout, "{}", twice.all());

    let both = project.run(&["validate", "pipeline", "orders", "-s", "orders"]);
    assert_eq!(both.code, Some(64), "{}", both.all());
}

#[test]
fn a_command_of_one_pipeline_refuses_two_and_a_part_it_does_not_take() {
    let project = Project::two();

    let two = project.run(&["validate", "pipeline", "-s", "orders", "customers"]);
    assert_eq!(two.code, Some(64), "{}", two.all());
    assert!(
        two.stderr.contains("works on one pipeline at a time"),
        "{}",
        two.all()
    );

    let part = project.run(&["check", "orders.pokemon"]);
    assert_eq!(part.code, Some(64), "{}", part.all());
    assert!(
        part.stderr.contains("works on a whole pipeline"),
        "{}",
        part.all()
    );

    let stream = project.run(&["run", "orders.pokemon"]);
    assert_eq!(stream.code, Some(64), "{}", stream.all());
    assert!(
        stream.stderr.contains("cannot run one stream alone yet"),
        "{}",
        stream.all()
    );

    let tables = project.run(&["run", "orders.raw"]);
    assert_eq!(tables.code, Some(64), "{}", tables.all());
    assert!(
        tables.stderr.contains(
            "`raw` names tables; the step is `extract`: clyote run pipeline orders.extract"
        ),
        "{}",
        tables.all()
    );

    let flag = project.run(&["run", "orders", "--stream", "pokemon"]);
    assert_eq!(flag.code, Some(64), "{}", flag.all());
    assert!(
        flag.stderr
            .contains("`run pipeline NAME --sample --stream NAME` reads one"),
        "{}",
        flag.all()
    );

    let unknown = project.run(&["run", "-s", "orders", "nothing"]);
    assert_eq!(unknown.code, Some(64), "{}", unknown.all());
    assert!(
        unknown.stderr.contains("no pipeline named `nothing`"),
        "{}",
        unknown.all()
    );
    assert!(!project.0.join("data").exists(), "nothing ran");
}

#[test]
fn run_plans_each_selected_pipeline_in_the_order_written() {
    let project = Project::two();

    let said = project.run(&["run", "-s", "orders", "customers", "--plan"]);

    assert_eq!(said.code, Some(0), "{}", said.all());
    let first = said.stderr.find("Running pipeline `orders` (1 of 2).");
    let second = said.stderr.find("Running pipeline `customers` (2 of 2).");
    assert!(first.is_some() && second > first, "{}", said.all());

    // `--all` with `--plan` writes nothing and asks nothing.
    let all = project.run(&["run", "--all", "--plan"]);
    assert_eq!(all.code, Some(0), "{}", all.all());
    assert!(
        all.stderr
            .contains("Running pipeline `customers` (1 of 2)."),
        "{}",
        all.all()
    );
    assert!(!project.0.join("data").exists(), "nothing was written");
}

#[test]
fn run_stops_at_the_first_pipeline_that_fails_and_says_what_did_not_run() {
    let project = Project::two();
    std::fs::write(
        project.0.join("pipelines/customers/pipeline.yaml"),
        "kind: pipeline\nid: customers\n",
    )
    .unwrap();

    let said = project.run(&["run", "-s", "customers", "orders", "--json"]);

    assert_eq!(said.code, Some(2), "{}", said.all());
    let lines: Vec<Value> = said
        .stdout
        .lines()
        .map(|line| serde_json::from_str(line).unwrap_or_else(|_| panic!("{}", said.all())))
        .collect();
    assert_eq!(
        lines.last(),
        Some(&serde_json::json!({"pipeline": "orders", "status": "not_run"})),
        "{}",
        said.all()
    );
    assert!(!project.0.join("data").exists(), "nothing ran");
}

#[test]
fn run_over_several_pipelines_is_asked_for_by_name_or_by_all() {
    let project = Project::two();

    let none = project.run(&["run"]);
    assert_eq!(none.code, Some(2), "{}", none.all());
    assert!(
        none.stderr
            .contains("`clyote run pipeline --all` runs every one."),
        "{}",
        none.all()
    );

    // Without a terminal `--all` needs `--yes`, because it writes.
    let asked = project.run(&["run", "--all"]);
    assert_eq!(asked.code, Some(64), "{}", asked.all());
    assert!(asked.stderr.contains("pass --yes"), "{}", asked.all());

    // `--yes` answers the question of `--all`, which names asked for one by one do not ask.
    let named = project.run(&["run", "-s", "orders", "customers", "--yes"]);
    assert_eq!(named.code, Some(64), "{}", named.all());
    assert!(
        named.stderr.contains("`--yes` goes with"),
        "{}",
        named.all()
    );

    let keyed = project.run(&["run", "--all", "--yes", "--idempotency-key", "k"]);
    assert_eq!(keyed.code, Some(64), "{}", keyed.all());
    assert!(keyed.stderr.contains("names one run"), "{}", keyed.all());
    assert!(!project.0.join("data").exists(), "nothing ran");
}

#[test]
fn the_sql_of_query_stays_the_sql_beside_select() {
    let project = Project::two();

    let said = project.run(&["query", "-s", "orders", "select 1"]);

    // It reaches the pipeline, which has committed nothing: no complaint about the words.
    assert_ne!(said.code, Some(64), "{}", said.all());
    assert!(!said.stderr.contains("needs one SELECT"), "{}", said.all());
}
