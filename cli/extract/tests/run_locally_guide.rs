//! Runs the commands and checks the documents of `docs/operations/run-locally.md` (the local
//! directory sections) as they are written, on the default build, offline.
//!
//! The guide teaches one project, `target/local-guide`, with one Pipeline, `github-issues`, that has
//! a `local` destination block, and then a `transform` stage added to it. The test runs the `sh` blocks
//! that need no network in a scratch directory with `sh -e`, and checks that each YAML and SQL block
//! the guide shows is the file the command wrote. The blocks that send requests (`clyote run`) or
//! need another executable (`clyote-transform run`, `clyote export`, which `cli/ops/tests/run_locally_guide.rs`
//! runs) are not run here, and the ignored test runs the one that contacts `api.github.com`:
//!
//! ```sh
//! CLYOTE_LIVE_GITHUB=1 cargo test --locked -p clyote-extract --test run_locally_guide -- --ignored
//! ```
#![cfg(all(unix, feature = "http", feature = "localfs"))]
#[path = "support/registry.rs"]
mod registry;

use std::collections::BTreeSet;
use std::fs;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const BUNDLE: &str = "target/local-guide";
const NAME: &str = "github-issues";
const PIPELINE: &str = "pipelines/github-issues/pipeline.yaml";

const DESTINATION: &str = "\n## The destination block\n";
const RAW: &str = "\n## Raw: Clyote writes a directory\n";
const EXPORT: &str = "\n## Export committed data\n";
const DERIVED: &str =
    "\n## Derived: a transform stage reads that directory and writes more tables\n";

fn repository_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn guide() -> String {
    fs::read_to_string(repository_root().join("docs/operations/run-locally.md")).unwrap()
}

/// The text of the section that `heading` opens, up to the next second-level heading.
fn section<'a>(guide: &'a str, heading: &str) -> &'a str {
    let start = guide
        .find(heading)
        .unwrap_or_else(|| panic!("the guide has no {heading:?}"))
        + 1;
    let rest = &guide[start..];
    let end = rest[heading.len() - 1..]
        .find("\n## ")
        .map_or(rest.len(), |at| at + heading.len() - 1);
    &rest[..end]
}

/// The fenced blocks of `language` in `section`, each ending with a newline.
fn blocks<'a>(section: &'a str, language: &str) -> Vec<&'a str> {
    let fence = format!("\n```{language}\n");
    let mut found = Vec::new();
    let mut rest = section;
    while let Some(at) = rest.find(&fence) {
        let body = &rest[at + fence.len()..];
        let end = body.find("\n```").expect("the block is closed");
        found.push(&body[..=end]);
        rest = &body[end..];
    }
    found
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root =
            std::env::temp_dir().join(format!("clyote-run-locally-guide-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(root.join("bin")).unwrap();
        symlink(
            env!("CARGO_BIN_EXE_clyote-extract"),
            root.join("bin/clyote"),
        )
        .unwrap();
        Self(root)
    }

    fn bundle(&self) -> PathBuf {
        self.0.join(BUNDLE)
    }

    /// Runs `script` with `sh -e` in `directory`, with `clyote` on the `PATH` and no companion tool.
    fn run_in(&self, directory: &Path, script: &str) -> Output {
        // No `clyote-transform` is installed for this test: the check of a new stage is skipped.
        self.run_with(
            directory,
            script,
            Path::new("/nonexistent/clyote-transform"),
        )
    }

    /// A stand-in for the transform stage that accepts its check. The executable of this test
    /// holds no transform stage, and `validate` refuses a stage it cannot check.
    fn accepting_transform(&self) -> PathBuf {
        let path = self.0.join("accepting-transform.sh");
        fs::write(
            &path,
            format!(
                "#!/bin/sh\ncase \"$1\" in\n  --version) printf '{{\"product\":\"{}\",\"version\":\"{}\"}}\\n' ;;\n  validate) exit 0 ;;\n  *) exit 64 ;;\nesac\n",
                clyote_core::product::command::TRANSFORM,
                env!("CARGO_PKG_VERSION")
            ),
        )
        .unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        path
    }

    fn run_with(&self, directory: &Path, script: &str, transform: &Path) -> Output {
        let path = self.0.join("guide.sh");
        fs::write(&path, script).unwrap();
        let search = format!(
            "{}:{}",
            self.0.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        Command::new("sh")
            .arg("-e")
            .arg(&path)
            .current_dir(directory)
            .env("PATH", search)
            .env("CLYOTE_TRANSFORM_BIN", transform)
            // `create pipeline --source github` downloads the manifest: from a server of this
            // machine, so the guide runs offline.
            .env(registry::VARIABLE, registry::url())
            .output()
            .unwrap()
    }

    fn document(&self, name: &str) -> String {
        fs::read_to_string(self.bundle().join(name))
            .unwrap_or_else(|error| panic!("{name} was not written: {error}"))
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
        "the guide failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// The commands of a block: the lines that start with `program`.
fn commands<'a>(block: &'a str, program: &str) -> Vec<&'a str> {
    block
        .lines()
        .filter(|line| line.starts_with(&format!("{program} ")))
        .collect()
}

#[test]
fn the_guide_teaches_only_the_documents_the_loader_accepts() {
    let guide = guide();
    for retired in [
        "kind: destination",
        "kind: source",
        "kind: clyote-view",
        "raw-destination.yaml",
        "raw-source.yaml",
        "derived-source.yaml",
        "derived-destination.yaml",
        "derived-origin.yaml",
    ] {
        assert!(
            !guide.contains(retired),
            "the guide shows the retired form: {retired}"
        );
    }
}

#[test]
fn every_command_of_the_local_sections_names_the_one_pipeline() {
    let guide = guide();
    let mut seen = 0;
    for heading in [DESTINATION, RAW, EXPORT, DERIVED] {
        for block in blocks(section(&guide, heading), "sh") {
            for command in commands(block, "clyote") {
                if command.starts_with("clyote create pipeline") {
                    continue;
                }
                seen += 1;
                // The Pipeline by name, alone or with one of its parts after a dot.
                assert!(
                    command.split_whitespace().any(|word| word
                        .strip_prefix(NAME)
                        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))),
                    "{command}"
                );
            }
        }
    }
    assert!(seen >= 6, "{seen} commands found");
}

#[test]
fn the_destination_block_commands_work_as_written_and_write_the_document_shown() {
    let guide = guide();
    let section = section(&guide, DESTINATION);
    let script = blocks(section, "sh")[0];
    assert_eq!(
        commands(script, "clyote")
            .iter()
            .map(|line| line.split_whitespace().nth(1).unwrap())
            .collect::<Vec<_>>(),
        ["create", "validate"]
    );
    let scratch = Scratch::new();
    let stdout = succeeded(&scratch.run_in(&scratch.0, script));
    assert!(stdout.contains("1 stream selected."), "{stdout}");
    assert_eq!(scratch.document(PIPELINE), blocks(section, "yaml")[0]);
    assert!(
        scratch
            .bundle()
            .join("manifests/official/github/0.1.0/manifest.yaml")
            .is_file()
    );
    assert!(
        !scratch.bundle().join("control").exists() && !scratch.bundle().join("data").exists(),
        "validate writes nothing"
    );
}

#[test]
fn the_path_codes_of_the_table_are_the_codes_validate_gives() {
    let guide = guide();
    let section = section(&guide, DESTINATION);
    let table_codes: BTreeSet<String> = section
        .lines()
        .filter(|line| line.starts_with("| `CLY-"))
        .map(|line| line.split('`').nth(1).unwrap().to_owned())
        .collect();
    assert_eq!(table_codes.len(), 2, "{table_codes:?}");

    let scratch = Scratch::new();
    succeed_with_the_first_block(&scratch, section);
    let original = scratch.document(PIPELINE);
    let mut given = BTreeSet::new();
    let relative = original.replace(
        "      format: parquet\n",
        "      format: parquet\n      path: ../raw\n",
    );
    assert_ne!(relative, original);
    // The document as written has no `path`; the second one is refused for the `path` it has.
    for changed in [original, relative] {
        let path = scratch.bundle().join(PIPELINE);
        fs::write(&path, changed).unwrap();
        // A relative `CLYOTE_CONFIG_DIR` names no root to derive a missing `path` from.
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(["--json", "validate", "--pipeline"])
            .arg(&path)
            .current_dir(scratch.bundle())
            .env("CLYOTE_CONFIG_DIR", "relative")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let text = format!(
            "{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        given.extend(codes_in(&text));
    }
    assert_eq!(given, table_codes);
}

fn succeed_with_the_first_block(scratch: &Scratch, section: &str) {
    succeeded(&scratch.run_in(&scratch.0, blocks(section, "sh")[0]));
}

/// Every `CLY-` code in the JSON lines of `text`.
fn codes_in(text: &str) -> BTreeSet<String> {
    fn walk(value: &serde_json::Value, found: &mut BTreeSet<String>) {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(code) = map.get("code").and_then(|code| code.as_str())
                    && code.starts_with("CLY-")
                {
                    found.insert(code.to_owned());
                }
                map.values().for_each(|value| walk(value, found));
            }
            serde_json::Value::Array(items) => items.iter().for_each(|value| walk(value, found)),
            _ => {}
        }
    }
    let mut found = BTreeSet::new();
    for line in text.lines() {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(line) {
            walk(&value, &mut found);
        }
    }
    if found.is_empty()
        && let Ok(value) = serde_json::from_str::<serde_json::Value>(text)
    {
        walk(&value, &mut found);
    }
    found
}

#[test]
fn the_stage_commands_work_as_written_and_write_the_documents_shown() {
    let guide = guide();
    let scratch = Scratch::new();
    succeed_with_the_first_block(&scratch, section(&guide, DESTINATION));

    let derived = section(&guide, DERIVED);
    let add = blocks(derived, "sh")[0];
    assert_eq!(
        commands(add, "clyote"),
        [format!("clyote create stage --pipeline {NAME} --kind transform").as_str()]
    );
    succeeded(&scratch.run_in(&scratch.bundle(), add));

    let stage = blocks(derived, "yaml")[0];
    let pipeline = scratch.document(PIPELINE);
    assert!(
        pipeline.contains(stage),
        "the stage the guide shows is not in the file:\n{pipeline}"
    );
    assert_eq!(
        scratch.document("pipelines/github-issues/sql/github_issues_transform.sql"),
        blocks(derived, "sql")[0]
    );

    // The whole Pipeline, stage included, validates offline.
    let stdout = succeeded(&scratch.run_with(
        &scratch.bundle(),
        &format!("clyote validate pipeline {PIPELINE}\n"),
        &scratch.accepting_transform(),
    ));
    assert!(stdout.contains("1 stream selected."), "{stdout}");

    // The command that runs the stage is the last block of the section, and it names the
    // stage and its Pipeline.
    let run = blocks(derived, "sh")[1];
    assert_eq!(
        commands(run, "clyote"),
        [format!(
            "clyote run pipeline {NAME}.transform --idempotency-key github-issues-transform-1"
        )
        .as_str()]
    );
}

#[test]
fn the_raw_run_is_the_one_command_that_sends_requests() {
    let guide = guide();
    let raw = blocks(section(&guide, RAW), "sh");
    assert_eq!(raw.len(), 1);
    assert_eq!(
        commands(raw[0], "clyote"),
        [format!("clyote run pipeline {NAME} --idempotency-key github-issues-1").as_str()]
    );
}

#[test]
#[ignore = "sends requests to api.github.com; set CLYOTE_LIVE_GITHUB=1 and pass --ignored"]
fn the_raw_run_commits_to_the_directory_the_guide_names() {
    if std::env::var("CLYOTE_LIVE_GITHUB").as_deref() != Ok("1") {
        eprintln!("CLYOTE_LIVE_GITHUB is not 1: no request sent");
        return;
    }
    let guide = guide();
    let scratch = Scratch::new();
    succeed_with_the_first_block(&scratch, section(&guide, DESTINATION));
    let run = blocks(section(&guide, RAW), "sh")[0];
    let stdout = succeeded(&scratch.run_in(&scratch.bundle(), run));
    assert!(
        stdout
            .lines()
            .any(|line| line.starts_with("Run ") && line.ends_with(": succeeded")),
        "{stdout}"
    );
    for folder in ["_clyote/control/github-issues", "data/raw/github/issues"] {
        assert!(scratch.bundle().join(folder).is_dir(), "{folder}");
    }
}
