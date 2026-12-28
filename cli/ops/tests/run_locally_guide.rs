#![cfg(all(unix, feature = "local"))]
//! The `clyote export` commands of `docs/operations/run-locally.md` against the Pipeline the
//! guide shows, offline.
//!
//! The guide writes its Pipeline with `clyote create pipeline`; this test writes the YAML the
//! guide shows and the GitHub manifest, then runs each `clyote export` line of the guide's
//! export section in that bundle. No run has committed anything, so every line must exit 1 with
//! `pipeline_not_found`, which the guide states: the document loads, the flags exist, and
//! nothing is written. The commit itself is covered by `export_local.rs`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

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
    let skip = heading.len() - 1;
    let end = rest[skip..]
        .find("\n## ")
        .map_or(rest.len(), |at| at + skip);
    &rest[..end]
}

/// The first fenced block of `language` in `section`, ending with a newline.
fn first_block<'a>(section: &'a str, language: &str) -> &'a str {
    let fence = format!("\n```{language}\n");
    let start = section
        .find(&fence)
        .unwrap_or_else(|| panic!("no {language} block"))
        + fence.len();
    let end = section[start..].find("\n```").expect("the block is closed");
    &section[start..=start + end]
}

#[test]
fn the_export_commands_of_the_guide_run_against_the_pipeline_it_shows() {
    let guide = guide();
    let pipeline = first_block(section(&guide, "\n## The destination block\n"), "yaml");
    let export = first_block(section(&guide, "\n## Export committed data\n"), "sh");
    let lines: Vec<&str> = export
        .lines()
        .filter(|line| line.starts_with("clyote export "))
        .collect();
    assert_eq!(lines.len(), 2, "{export}");

    let bundle = std::env::temp_dir().canonicalize().unwrap().join(format!(
        "clyote-ops-run-locally-guide-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&bundle);
    fs::create_dir_all(bundle.join("pipelines/github-issues")).unwrap();
    // The guide names `official:github@0.1.0`: the manifest and the record a download keeps.
    let published = bundle.join("manifests/official/github/0.1.0");
    fs::create_dir_all(&published).unwrap();
    let manifest = fs::read(
        repository_root().join("core/core/tests/fixtures/github/manifests/github/manifest.yaml"),
    )
    .unwrap();
    fs::write(published.join("manifest.yaml"), &manifest).unwrap();
    let record = serde_json::json!({"schema_version": 1, "sources": {"github": {"versions": [{
        "version": "0.1.0",
        "files": [{
            "path": "github/0.1.0/manifest.yaml",
            "sha256": clyote_core::digest::sha256_hex(&manifest),
        }],
    }]}}});
    fs::write(published.join("registry.json"), record.to_string()).unwrap();
    fs::write(
        bundle.join("pipelines/github-issues/pipeline.yaml"),
        pipeline,
    )
    .unwrap();

    for line in lines {
        // `clyote export NAME` finds the Pipeline of that name and hands its file to the ops command as
        // `--pipeline`.
        let mut arguments: Vec<&str> = line.split_whitespace().skip(1).collect();
        // The kind is for `clyote`: the ops command takes the file alone.
        assert_eq!(arguments.remove(1), "pipeline", "{line}");
        assert_eq!(arguments[1], "github-issues", "{line}");
        arguments[1] = "pipelines/github-issues/pipeline.yaml";
        arguments.insert(1, "--pipeline");
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
            .args(&arguments)
            .current_dir(&bundle)
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(1), "{line}\n{stderr}");
        assert!(output.stdout.is_empty(), "{line}");
        assert!(stderr.contains("pipeline_not_found"), "{line}\n{stderr}");
    }
    assert!(!bundle.join("exported").exists());
    assert!(!bundle.join("control").exists() && !bundle.join("data").exists());
    let _ = fs::remove_dir_all(&bundle);
}
