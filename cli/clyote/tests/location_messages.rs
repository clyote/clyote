//! What a command says of a config location it was given: a place is named, and an address that can
//! hold a credential is not.

use std::path::PathBuf;
use std::process::{Command, Stdio};

/// The one word of a secret that every address here holds in a form of its own.
const SECRET: &str = "SECRETPW";

/// An empty folder to run in, which is the home too, removed on drop.
struct Folder(PathBuf);

impl Folder {
    fn new(label: &str) -> Self {
        let folder =
            std::env::temp_dir().join(format!("clyote-messages-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&folder);
        std::fs::create_dir_all(folder.join("work")).expect("a folder");
        std::fs::create_dir_all(folder.join("no-programs")).expect("a folder");
        Self(folder)
    }

    /// Runs the command, which is refused, and returns all it printed.
    fn refused(&self, words: &[&str]) -> String {
        let mut command = Command::new(env!("CARGO_BIN_EXE_clyote"));
        command
            .args(words)
            .current_dir(self.0.join("work"))
            .stdin(Stdio::null());
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("CLYOTE_") {
                command.env_remove(name);
            }
        }
        // No program of this computer is found, so what is installed here changes no message.
        let output = command
            .env("HOME", &self.0)
            .env("PATH", self.0.join("no-programs"))
            .output()
            .expect("clyote runs");
        let said =
            [output.stdout, output.stderr].map(|text| String::from_utf8_lossy(&text).into_owned());
        let said = said.concat();
        assert!(!output.status.success(), "{words:?}: {said}");
        said
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_corrected_command_has_a_placeholder_where_a_credential_can_be() {
    let folder = Folder::new("corrected");
    for (typed, corrected) in [
        (
            "pipeline validate orders --config-location=postgres://me:SECRETPW@db.example/x",
            "clyote validate pipeline orders --config-location=LOCATION`",
        ),
        (
            "pipeline validate orders --config-location postgres://me:SECRETPW@db.example/x --json",
            "clyote validate pipeline orders --config-location LOCATION --json`",
        ),
        (
            "source sample ./api.yaml --source-value token=SECRETPW",
            "clyote run source ./api.yaml --source-value token=VALUE --sample`",
        ),
        (
            "source create api --from https://me:SECRETPW@api.example/openapi.yaml",
            "clyote create source api --from ADDRESS`",
        ),
        (
            "source create api --from me:SECRETPW@api.example/openapi.yaml",
            "clyote create source api --from ADDRESS`",
        ),
        (
            "source create api --from api.example/openapi.yaml?token=SECRETPW",
            "clyote create source api --from ADDRESS`",
        ),
        (
            "pipeline validate orders --config-location=..",
            "clyote validate pipeline orders --config-location=..`",
        ),
    ] {
        let said = folder.refused(&typed.split(' ').collect::<Vec<_>>());
        assert!(said.contains(corrected), "{typed}: {said}");
        assert!(!said.contains(SECRET), "{typed}: {said}");
    }
}

/// The names of a run of several are said before and after each, also those that are no name.
#[test]
fn a_run_of_several_does_not_repeat_an_address_given_as_a_name() {
    let folder = Folder::new("several");
    std::fs::write(folder.0.join("work/orders.yaml"), "kind: pipeline\n").expect("a file");
    for typed in [
        "https://me:SECRETPW@db.example/",
        "me:SECRETPW@db.example/x",
        "db.example/x?token=SECRETPW",
    ] {
        let said = folder.refused(&["run", "pipeline", "./orders.yaml", typed]);
        assert!(
            said.contains("`./orders.yaml` did not succeed: ADDRESS."),
            "{typed}: {said}"
        );
        assert!(!said.contains(SECRET), "{typed}: {said}");

        let said = folder.refused(&["run", "pipeline", typed, "./orders.yaml"]);
        assert!(
            said.contains("Running pipeline `ADDRESS` (1 of 2)."),
            "{typed}: {said}"
        );
        assert!(
            said.contains("`ADDRESS` did not succeed: ./orders.yaml."),
            "{typed}: {said}"
        );
        assert!(!said.contains(SECRET), "{typed}: {said}");

        let said = folder.refused(&["run", "pipeline", "./orders.yaml", typed, "--json"]);
        assert!(
            said.contains(r#"{"pipeline":"ADDRESS","status":"not_run"}"#),
            "{typed}: {said}"
        );
        assert!(!said.contains(SECRET), "{typed}: {said}");
    }
}

#[test]
fn a_name_that_no_pipeline_has_is_not_repeated_when_it_can_be_an_address() {
    let folder = Folder::new("unknown");
    let said = folder.refused(&["run", "pipeline", "me:SECRETPW@db.example"]);
    assert!(said.contains("no pipeline named `ADDRESS`"), "{said}");
    assert!(!said.contains(SECRET), "{said}");
    let said = folder.refused(&["run", "pipeline", "odrers"]);
    assert!(said.contains("no pipeline named `odrers`"), "{said}");
}

#[test]
fn a_location_that_is_no_folder_is_named_when_it_can_be_a_path() {
    let folder = Folder::new("folder");
    let said = folder.refused(&["list", "pipelines", "--config-location", "../shpo/config"]);
    assert!(
        said.contains("the config location ../shpo/config is not a folder."),
        "{said}"
    );
    let typed = "me:SECRETPW@db.example/x";
    let said = folder.refused(&["list", "pipelines", "--config-location", typed]);
    assert!(
        said.contains("the config location is not a folder: an address starts with gs://"),
        "{said}"
    );
    assert!(!said.contains(SECRET), "{said}");
    let said = folder.refused(&["list", "config-versions", "--config-location", typed]);
    assert!(said.contains("which keeps no versions"), "{said}");
    assert!(!said.contains(SECRET), "{said}");
}

#[test]
fn a_bucket_address_with_an_escaped_parameter_is_refused_without_being_named() {
    let folder = Folder::new("bucket");
    let typed = "s3://bucket/x%3FX-Amz-Signature=SECRETPW";
    let said = folder.refused(&["list", "pipelines", "--config-location", typed]);
    assert!(said.contains("CLY-CONFIG-LOCATION-INVALID"), "{said}");
    assert!(!said.contains(SECRET), "{said}");
}

/// The client is not on this machine, so the command prints the entry to add.
#[cfg(feature = "mcp")]
#[test]
fn the_entry_of_an_agent_client_holds_no_credential() {
    let folder = Folder::new("entry");
    let entry = |option: &str, location: &str| {
        folder.refused(&[
            "mcp",
            "install",
            "cursor",
            "--project",
            "--plan",
            option,
            location,
        ])
    };
    for option in ["--config-location", "--publish-to"] {
        for (location, why) in [
            (
                "postgres://db.example/x?username=me&password_secret=SECRETPW",
                "password_secret=env:VARIABLE",
            ),
            (
                "s3://bucket/x%3FX-Amz-Signature=SECRETPW",
                "credentials come from the environment",
            ),
            ("me:SECRETPW@db.example/x", "an address starts with gs://"),
        ] {
            let said = entry(option, location);
            assert!(said.contains(why), "{option} {location}: {said}");
            assert!(!said.contains(SECRET), "{option} {location}: {said}");
            assert!(!said.contains("mcpServers"), "{option} {location}: {said}");
        }
    }
    for location in [
        "postgres://db.example/x?username=me&password_secret=env:CONFIG_PASSWORD",
        "gs://bucket/shop",
        "shop",
    ] {
        let said = entry("--config-location", location);
        assert!(said.contains("mcpServers"), "{location}: {said}");
        assert!(said.contains(location), "{location}: {said}");
    }
}
