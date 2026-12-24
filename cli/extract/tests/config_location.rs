//! With a config location, a name is looked up there only: a Pipeline of that name in the
//! configuration directory is never taken, by any command.
#![cfg(feature = "http")]

use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

/// The longest one command may take: a `serve` that took the wrong Pipeline would not end.
const WAIT: Duration = Duration::from_secs(60);

/// What only the Pipeline of the configuration directory holds, so that a command that read it
/// shows it.
const HOME_ONLY: &str = "only_the_home_folder";

/// A config location that holds `customers`, a configuration directory that holds `orders`, and a
/// folder to run in that holds nothing.
struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "clyote-config-location-{label}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        for folder in [
            "location/pipelines/customers",
            "config-root/config/pipelines",
            "work",
        ] {
            std::fs::create_dir_all(root.join(folder)).expect("a folder");
        }
        std::fs::write(
            root.join("location/pipelines/customers/pipeline.yaml"),
            "api_version: clyote/v1\nkind: pipeline\nid: customers\n",
        )
        .expect("write the pipeline of the location");
        std::fs::write(
            root.join("config-root/config/pipelines/orders.yaml"),
            format!("api_version: clyote/v1\nkind: pipeline\nid: orders\n{HOME_ONLY}: 1\n"),
        )
        .expect("write the pipeline of the configuration directory");
        Self { root }
    }

    fn run(&self, args: &[&str]) -> Output {
        let mut child = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(args)
            .current_dir(self.root.join("work"))
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .env("HOME", &self.root)
            .env("CLYOTE_CONFIG_DIR", self.root.join("config-root"))
            .env("CLYOTE_CONFIG_LOCATION", self.root.join("location"))
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("CLYOTE_CONFIG_SNAPSHOT")
            .env_remove("CLYOTE_CONTROL_BUCKET")
            .spawn()
            .expect("clyote starts");
        let started = Instant::now();
        while child
            .try_wait()
            .expect("the state of the command")
            .is_none()
        {
            if started.elapsed() > WAIT {
                let _ = child.kill();
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        child.wait_with_output().expect("the command ends")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn said(output: &Output) -> String {
    format!(
        "{}{}{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

/// Every command that takes a Pipeline, without the Pipeline.
const COMMANDS: [&[&str]; 17] = [
    &["run"],
    &["run", "--stage", "clean"],
    &["serve"],
    &["serve", "--rules", "rules.json"],
    &["check"],
    &["sample"],
    &["sample", "--stage", "clean"],
    &["status"],
    &["export", "--jsonl"],
    &["repair", "--stream", "items", "--plan"],
    &["validate"],
    &["list", "streams"],
    &["list", "runs"],
    &["list", "repairs"],
    &["show", "state"],
    &["show", "run", "0190f000-0000-7000-8000-000000000000"],
    &["reset", "state", "--stream", "items", "--plan"],
];

/// The commands that take the Pipeline by position only.
const BY_POSITION: [&[&str]; 3] = [
    &["validate", "pipeline"],
    &["validate"],
    &["show", "pipeline"],
];

#[test]
fn a_name_the_location_does_not_hold_is_refused_by_every_command() {
    let fixture = Fixture::new("name");
    let former = COMMANDS.map(|command| [command, &["--pipeline", "orders"]].concat());
    let position = BY_POSITION.map(|command| [command, &["orders"]].concat());
    for args in former.iter().chain(&position) {
        let output = fixture.run(args);
        let said = said(&output);
        assert_eq!(output.status.code(), Some(64), "{args:?}: {said}");
        assert!(
            said.contains("no pipeline named `orders`"),
            "{args:?}: {said}"
        );
        assert!(!said.contains(HOME_ONLY), "{args:?}: {said}");
    }
}

/// `orders.yaml` is a file of the folder one is in, which holds none: the file of that name in
/// the configuration directory is not taken for it.
#[test]
fn a_file_that_is_not_there_is_not_taken_from_the_configuration_directory() {
    let fixture = Fixture::new("file");
    let former = COMMANDS.map(|command| [command, &["--pipeline", "orders.yaml"]].concat());
    let position = BY_POSITION.map(|command| [command, &["orders.yaml"]].concat());
    for args in former.iter().chain(&position) {
        let output = fixture.run(args);
        let said = said(&output);
        assert!(!output.status.success(), "{args:?}: {said}");
        assert!(!said.contains(HOME_ONLY), "{args:?}: {said}");
        assert!(!said.contains("config-root"), "{args:?}: {said}");
    }
}
