//! `clyote list updates` and the daily line, through the shipped binary. Every answer is from a server of
//! this machine: `CLYOTE_SOURCES_URL` and, in a debug build, `CLYOTE_TEST_RELEASE_URL` name it, and
//! `CLYOTE_TEST_STDERR_TERMINAL` stands for the terminal of a person.

#[path = "../../extract/tests/support/registry.rs"]
pub(crate) mod registry;

use std::path::PathBuf;
use std::process::{Command, Output};

/// The version of this build.
const OWN: &str = env!("CARGO_PKG_VERSION");

/// A scratch folder with a project, a home, a cache and the server, removed on drop.
struct Machine {
    folder: PathBuf,
    server: registry::Registry,
}

impl Machine {
    /// A project whose one Pipeline names `pokeapi` at a version older than the published one, and
    /// a server that says `newest` is the newest release.
    fn new(name: &str, newest: &str) -> Self {
        let folder =
            std::env::temp_dir().join(format!("clyote-update-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(folder.join("project/pipelines/poke")).unwrap();
        std::fs::write(
            folder.join("project/pipelines/poke/pipeline.yaml"),
            "api_version: clyote/v1\nkind: pipeline\nid: poke\nsource:\n  manifest: official:pokeapi@0.0.9\ndestination:\n  manifest: local\n",
        )
        .unwrap();
        let server = registry::published();
        server.release(newest);
        Self { folder, server }
    }

    fn command(&self, arguments: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote"));
        command
            .args(arguments)
            .current_dir(self.folder.join("project"))
            .env("HOME", self.folder.join("home"))
            .env("XDG_CACHE_HOME", self.folder.join("cache"))
            .env("CLYOTE_CONFIG_DIR", self.folder.join("config"))
            .env(registry::VARIABLE, self.server.url())
            .env("CLYOTE_TEST_RELEASE_URL", self.server.release_url());
        for name in [
            "CI",
            "CLYOTE_CONFIG_LOCATION",
            "CLYOTE_NO_UPDATE_CHECK",
            "CLYOTE_QUIET",
            "CLYOTE_TRANSFORM_QUIET",
            "CLYOTE_ENRICH_QUIET",
            "CLYOTE_LOG_FORMAT",
            "CLYOTE_TEST_STDERR_TERMINAL",
        ] {
            command.env_remove(name);
        }
        command
    }

    fn run(&self, arguments: &[&str]) -> Output {
        self.command(arguments).output().expect("clyote runs")
    }

    /// `arguments` run as a person at a terminal would.
    fn at_a_terminal(&self, arguments: &[&str]) -> Output {
        self.command(arguments)
            .env("CLYOTE_TEST_STDERR_TERMINAL", "1")
            .output()
            .expect("clyote runs")
    }
}

impl Drop for Machine {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.folder);
    }
}

fn out(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn err(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

#[test]
fn update_says_what_is_newer_and_changes_nothing() {
    let machine = Machine::new("command", "999.0.0");
    let pipeline = machine.folder.join("project/pipelines/poke/pipeline.yaml");
    let before = std::fs::read(&pipeline).unwrap();

    let output = machine.run(&["update"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}{}",
        out(&output),
        err(&output)
    );
    let text = out(&output);
    assert!(
        text.starts_with(&format!("Clyote 999.0.0 is out (this is {OWN}).\n")),
        "{text}"
    );
    assert!(
        text.ends_with(
            "  poke: official:pokeapi@0.0.9, newer: 0.1.0\n    write `manifest: official:pokeapi@0.1.0` in pipelines/poke/pipeline.yaml\n\n`clyote list updates` only looks: nothing was changed.\n"
        ),
        "{text}"
    );
    let mut requests = machine.server.requests();
    requests.sort();
    assert_eq!(requests, ["/releases/latest", "/sources/index.json"]);
    assert_eq!(std::fs::read(&pipeline).unwrap(), before);
    let project: Vec<_> = std::fs::read_dir(machine.folder.join("project"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(project, ["pipelines"]);

    let output = machine.run(&["update", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{}", err(&output));
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["changed"], false);
    assert_eq!(report["program"]["newest"], "999.0.0");
    assert_eq!(
        report["sources"][0]["write"],
        "manifest: official:pokeapi@0.1.0"
    );
}

#[test]
fn update_fails_when_the_newest_release_cannot_be_read() {
    let machine = Machine::new("unread", "999.0.0");
    machine
        .server
        .put(registry::RELEASE_PATH, 403, "rate limit");
    let output = machine.run(&["update"]);
    assert_eq!(output.status.code(), Some(1), "{}", out(&output));
    assert!(
        out(&output).starts_with("The newest release could not be read: the server answered 403."),
        "{}",
        out(&output)
    );
}

#[test]
fn a_command_at_a_terminal_ends_with_one_line_a_day() {
    let machine = Machine::new("line", "999.0.0");
    let quiet = machine
        .command(&["list", "destinations"])
        .env("CLYOTE_NO_UPDATE_CHECK", "1")
        .output()
        .unwrap();
    assert_eq!(machine.server.requests(), Vec::<String>::new());

    let output = machine.at_a_terminal(&["list", "destinations"]);
    assert_eq!(output.status.code(), quiet.status.code());
    assert_eq!(out(&output), out(&quiet), "standard output is not touched");
    let line = format!(
        "Clyote 999.0.0 is out (this is {OWN}) and 1 source of this project has a newer version: clyote list updates\n"
    );
    assert_eq!(err(&output), format!("{}{line}", err(&quiet)));
    assert_eq!(machine.server.requests().len(), 2);

    let again = machine.at_a_terminal(&["list", "destinations"]);
    assert_eq!(err(&again), err(&quiet));
    assert_eq!(machine.server.requests().len(), 2);
}

#[test]
fn a_command_that_fails_keeps_its_exit_code() {
    let machine = Machine::new("failing", "999.0.0");
    let arguments = ["validate", "pipeline", "nothing-here"];
    let quiet = machine.run(&arguments);
    let output = machine.at_a_terminal(&arguments);
    assert_ne!(output.status.code(), Some(0));
    assert_eq!(output.status.code(), quiet.status.code());
    assert_eq!(out(&output), out(&quiet));
    assert!(
        err(&output).ends_with(": clyote list updates\n"),
        "{}",
        err(&output)
    );
}

#[test]
fn no_line_and_no_request_for_a_program() {
    let machine = Machine::new("silent", "999.0.0");
    let silent = |output: Output, why: &str| {
        assert!(
            !err(&output).contains("clyote list updates"),
            "{why}: {}",
            err(&output)
        );
        assert_eq!(machine.server.requests(), Vec::<String>::new(), "{why}");
    };
    silent(machine.run(&["list", "destinations"]), "no terminal");
    silent(
        machine.at_a_terminal(&["list", "destinations", "--json"]),
        "--json",
    );
    silent(
        machine
            .command(&["list", "destinations"])
            .env("CLYOTE_TEST_STDERR_TERMINAL", "1")
            .env("CI", "true")
            .output()
            .unwrap(),
        "CI",
    );
    silent(
        machine.at_a_terminal(&["completions", "bash"]),
        "completions",
    );
    std::fs::write(
        machine.folder.join("project/settings.yaml"),
        "api_version: clyote/v1\nkind: settings\nupdate_check: false\n",
    )
    .unwrap();
    silent(
        machine.at_a_terminal(&["list", "destinations"]),
        "update_check: false",
    );
}
