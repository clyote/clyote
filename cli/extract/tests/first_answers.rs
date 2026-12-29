//! The first answers a person gets: before the first run, with a name in the former option, and
//! with something that is no run ID. A project is made as a person makes it; the `pokeapi` manifest
//! it downloads comes from a server of this machine.
#![cfg(all(feature = "http", feature = "localfs", feature = "gcs"))]
#[path = "support/registry.rs"]
mod registry;

use std::path::PathBuf;
use std::process::Command;

struct Project(PathBuf);

impl Project {
    fn new(names: &[&str]) -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-first-answers-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        let project = Self(path.canonicalize().unwrap());
        for name in names {
            let data = format!("path={}", project.0.join("data").display());
            let (code, said) = project.run(&[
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
                &data,
                "--destination-value",
                "format=parquet",
                "--yes",
            ]);
            assert_eq!(code, Some(0), "{said}");
        }
        project
    }

    /// The exit code, and standard output and standard error together.
    fn run(&self, arguments: &[&str]) -> (Option<i32>, String) {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(arguments)
            .current_dir(&self.0)
            .env("CLYOTE_CONFIG_DIR", self.0.join("config-root"))
            .env(registry::VARIABLE, registry::url())
            .output()
            .expect("clyote starts");
        let said = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        (output.status.code(), said)
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const NEVER_RAN: &str = "nothing is committed yet for pipeline orders: no run has written to";
const RUN_IT: &str = "Run `clyote run pipeline orders` first";

#[test]
fn a_pipeline_that_never_ran_gets_one_answer() {
    let project = Project::new(&["orders"]);
    let asked: [&[&str]; 6] = [
        &["status", "orders"],
        &["list", "runs", "orders"],
        &["show", "state", "orders"],
        &["show", "run", "00000000-0000-0000-0000-000000000000"],
        &["list", "repairs", "orders"],
        &["reset", "state", "orders", "--stream", "pokemon", "--plan"],
    ];
    // Without the destination folder, and with one that holds no pointer.
    for folder in [false, true] {
        if folder {
            std::fs::create_dir_all(project.0.join("data")).unwrap();
        }
        for arguments in asked {
            let (code, said) = project.run(arguments);
            assert_eq!(code, Some(2), "{arguments:?}: {said}");
            assert!(said.contains(NEVER_RAN), "{arguments:?}: {said}");
            assert!(said.contains(RUN_IT), "{arguments:?}: {said}");
        }
    }
}

#[test]
fn show_run_asks_for_the_option_and_explains_a_wrong_id() {
    let project = Project::new(&["orders", "users"]);
    let (code, said) = project.run(&["show", "run", "00000000-0000-0000-0000-000000000000"]);
    assert_eq!(code, Some(2), "{said}");
    assert!(
        said.contains(
            "`clyote show run` needs a pipeline: name it with `--pipeline NAME`, by name or by file. \
             There are several: orders, users."
        ),
        "{said}"
    );
    assert!(!said.contains("clyote show run orders"), "{said}");

    // `-s` names the pipeline, as for every command; the hidden option is what one command passes
    // to another.
    for option in ["-s", "--select", "--pipeline"] {
        let (code, said) = project.run(&["show", "run", "latest", option, "orders"]);
        assert_eq!(code, Some(2), "{said}");
        assert!(
            said.contains(
                "CLY-STATUS-RUN-ID-INVALID: `latest` is not a run ID. `clyote list runs pipeline orders` \
                 lists them."
            ),
            "{said}"
        );
    }

    let (code, said) = project.run(&["show", "run", "latest", "-s", "orders.extract"]);
    assert_eq!(code, Some(64), "{said}");
    assert!(said.contains("works on a whole pipeline"), "{said}");

    // A command whose position is a stage asks for the option too.
    let (code, said) = project.run(&["remove", "stage", "clean", "--plan"]);
    assert_eq!(code, Some(64), "{said}");
    assert!(said.contains("name it with `--pipeline NAME`"), "{said}");
}

#[test]
fn the_former_option_takes_a_name() {
    let project = Project::new(&["orders", "users"]);
    for arguments in [
        &["run", "--pipeline", "orders", "--plan"][..],
        &["validate", "--pipeline", "orders"],
    ] {
        let (code, said) = project.run(arguments);
        assert_eq!(code, Some(0), "{arguments:?}: {said}");
    }
}
