//! Runs the commands of the README's quickstart as they are written, on the default build.
//!
//! The quickstart is the one `sh` block under `## Quickstart`. This test runs what comes before
//! step 2, the first that sends a request, in a scratch directory with `sh -e`, and then validates
//! the pipeline by its name. The binary this test was built with is on `PATH` as `clyote`. The
//! line of `## Install` that builds from source is checked against the default features of the
//! `clyote` package. The later steps send requests to `api.github.com`, so the test runs none of
//! them. Step 1 downloads the `github` manifest, here from a server of this machine
//! (`support/registry.rs`). The ignored test runs every step, without a token, against the
//! published registry and `api.github.com`:
//!
//! ```sh
//! CLYOTE_LIVE_QUICKSTART=1 cargo test --locked -p clyote-extract --test readme_default_quickstart -- --ignored
//! ```
#![cfg(all(unix, feature = "http", feature = "localfs"))]
#[path = "support/registry.rs"]
mod registry;

use std::fs;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn readme() -> String {
    fs::read_to_string(repository_root().join("README.md")).unwrap()
}

/// The text of the first fenced block opened with ` ```<language> ` after `heading`.
fn block_after<'a>(readme: &'a str, heading: &str, language: &str) -> &'a str {
    let section = &readme[readme
        .find(heading)
        .unwrap_or_else(|| panic!("README.md has no {heading:?}"))..];
    let fence = format!("```{language}\n");
    let start = section
        .find(&fence)
        .unwrap_or_else(|| panic!("no {language} block after {heading:?}"))
        + fence.len();
    let end = section[start..].find("\n```").expect("the block is closed");
    &section[start..start + end + 1]
}

/// The comment that opens the first step that sends a request.
const FIRST_NETWORK_STEP: &str = "\n# 2. ";

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "clyote-readme-default-quickstart-{}",
            uuid::Uuid::new_v4()
        ));
        fs::create_dir_all(root.join("bin")).unwrap();
        symlink(
            env!("CARGO_BIN_EXE_clyote-extract"),
            root.join("bin/clyote"),
        )
        .unwrap();
        Self(root)
    }

    /// Runs `script`; `sources` is the registry step 1 downloads from, the published one when
    /// absent.
    fn run(&self, script: &str, sources: Option<&str>) -> Output {
        let path = self.0.join("quickstart.sh");
        fs::write(&path, script).unwrap();
        let search = format!(
            "{}:{}",
            self.0.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        let mut command = Command::new("sh");
        if let Some(sources) = sources {
            command.env(registry::VARIABLE, sources);
        }
        command
            .arg("-e")
            .arg(&path)
            .current_dir(&self.0)
            .env("PATH", search)
            .output()
            .unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn succeeded(output: &Output) -> String {
    assert!(
        output.status.success(),
        "the quickstart failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn quickstart() -> String {
    block_after(&readme(), "\n## Quickstart\n", "sh").to_owned()
}

#[test]
fn the_source_build_line_names_the_default_build() {
    let readme = readme();
    let install = &readme[readme.find("\n## Install\n").expect("an Install section")
        ..readme
            .find("\n## Quickstart\n")
            .expect("a Quickstart section")];
    let build = install
        .split('`')
        .find(|code| code.starts_with("cargo install "))
        .unwrap_or_else(|| panic!("no `cargo install` line:\n{install}"));
    assert!(build.ends_with(" clyote"), "{build}");
    // The line names no feature flag, so the build is the one `default` names.
    assert!(
        !build
            .split_whitespace()
            .any(|word| word.starts_with("-F") || word.contains("features")),
        "{build}"
    );
    let manifest = fs::read_to_string(repository_root().join("cli/clyote/Cargo.toml")).unwrap();
    let default = manifest
        .split_once("\ndefault = [")
        .and_then(|(_, rest)| rest.split_once(']'))
        .map(|(list, _)| list)
        .expect("the clyote package has a default feature list");
    for feature in ["http", "localfs"] {
        assert!(default.contains(&format!("\"{feature}\"")), "{default}");
    }
}

#[test]
fn the_quickstart_block_has_the_commands_the_tests_run() {
    let script = quickstart();
    let commands: Vec<&str> = script
        .lines()
        .filter(|line| line.starts_with("clyote "))
        .map(|line| line.split_whitespace().nth(1).unwrap())
        .collect();
    assert_eq!(commands, ["create", "sample", "run"]);
    let network = script
        .find(FIRST_NETWORK_STEP)
        .expect("step 2 opens the commands that send requests");
    assert!(script.find("clyote create").unwrap() < network);
    assert!(network < script.find("clyote sample").unwrap());
}

#[test]
fn the_quickstart_works_as_written_up_to_the_first_request() {
    let scratch = Scratch::new();
    let script = quickstart();
    let offline = &script[..script.find(FIRST_NETWORK_STEP).unwrap()];
    // The pipeline that step 1 wrote is named by position, offline.
    let stdout = succeeded(&scratch.run(
        &format!("{offline}\nclyote validate pipeline github-issues\n"),
        Some(registry::url()),
    ));
    assert!(stdout.contains("1 stream selected."), "{stdout}");
    let bundle = scratch.0.join("target/quickstart");
    for document in [
        "manifests/official/github/0.1.0/manifest.yaml",
        "pipelines/github-issues/pipeline.yaml",
    ] {
        assert!(bundle.join(document).is_file(), "{document}");
    }
    assert!(
        !bundle.join("data").exists() && !bundle.join("control").exists(),
        "create and validate write no data"
    );
}

#[test]
#[ignore = "sends requests to api.github.com; set CLYOTE_LIVE_QUICKSTART=1 and pass --ignored"]
fn the_whole_quickstart_works_as_written_against_github() {
    if std::env::var("CLYOTE_LIVE_QUICKSTART").as_deref() != Ok("1") {
        eprintln!("CLYOTE_LIVE_QUICKSTART is not 1: no request sent");
        return;
    }
    let scratch = Scratch::new();
    let stdout = succeeded(&scratch.run(&quickstart(), None));
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("Sample, not all the data: ")),
        "{stdout}"
    );
    assert!(
        stdout.contains("The destination of the Pipeline was not written to."),
        "{stdout}"
    );
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("Run ") && line.ends_with(": succeeded")),
        "{stdout}"
    );
    // The repository gains issues and records, so the count is not pinned.
    assert!(
        stdout.lines().any(|line| {
            line.starts_with("Stream issues: ") && !line.starts_with("Stream issues: 0 ")
        }),
        "{stdout}"
    );
    // Where the README says the rows are.
    assert!(
        scratch
            .0
            .join("target/quickstart/data/raw/github/issues")
            .is_dir()
    );
}
