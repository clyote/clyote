//! Facts the public pages state about the binary, checked against what the code and the checked-in
//! files say. The scan reads text only.

use std::fs;
use std::path::{Path, PathBuf};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn read(path: &str) -> String {
    fs::read_to_string(root().join(path)).unwrap_or_else(|error| panic!("{path}: {error}"))
}

/// The README and every page under `docs/`, without the dated records of decisions and design.
fn public_pages() -> Vec<(String, String)> {
    let mut pages = vec![("README.md".to_owned(), read("README.md"))];
    let mut pending = vec!["docs".to_owned()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(root().join(&directory)).expect("docs directory") {
            let entry = entry.expect("docs entry");
            let path = format!("{directory}/{}", entry.file_name().to_string_lossy());
            if entry.file_type().expect("file type").is_dir() {
                if path != "docs/decisions" && path != "docs/architecture" {
                    pending.push(path);
                }
            } else if path.ends_with(".md") {
                let text = read(&path);
                pages.push((path, text));
            }
        }
    }
    pages
}

#[test]
fn no_page_names_a_secret_syntax_or_a_history_the_binary_does_not_have() {
    for (path, text) in public_pages() {
        for absent in [
            // Secret Manager references are `projects/...`; no `sm:` prefix is read.
            "`sm:",
            // No deployment or earlier release of this kind was ever published.
            "Orbital Herbarium",
            "For the Herbarium example",
            "already published under `<prefix>/raw/",
        ] {
            assert!(!text.contains(absent), "{path} says {absent:?}");
        }
    }
}

#[test]
fn a_source_the_binary_does_not_embed_is_fetched_from_the_registry() {
    let index: serde_json::Value =
        serde_json::from_str(&read("sources/index.json")).expect("source index");
    let embedded = read("sources/image-manifest-allowlist.sha256");
    let list = read("docs/reference/sources/README.md");
    for id in index["sources"].as_object().expect("sources").keys() {
        let page = format!("docs/reference/sources/{id}.md");
        // `api` is the reference example of the type, and its page is the page of the type.
        if id == "api"
            || embedded.contains(&format!("sources/{id}/"))
            || !root().join(&page).exists()
        {
            continue;
        }
        let fetch = format!("clyote create manifest {id} --from-registry");
        assert!(read(&page).contains(&fetch), "{page} must say {fetch:?}");
        assert!(list.contains(&fetch), "the source list must say {fetch:?}");
    }
}

#[test]
fn the_command_reference_names_every_experimental_command() {
    let reference = read("docs/reference/cli.md");
    let sentence = reference
        .lines()
        .find(|line| line.contains("`query`") && line.ends_with("are experimental."))
        .expect("the sentence that lists the experimental commands");
    for golden in [
        "cli/extract/tests/fixtures/help/clyote-help.golden.json",
        "cli/mcp/tests/fixtures/help/clyote-mcp-help.golden.json",
    ] {
        let help: serde_json::Value = serde_json::from_str(&read(golden)).expect("help golden");
        let binary = help["binary"].as_str().expect("binary");
        for command in help["commands"].as_array().expect("commands") {
            let words: Vec<&str> = command["path"]
                .as_array()
                .expect("command path")
                .iter()
                .map(|word| word.as_str().expect("a word of the path"))
                .collect();
            if clyote_runtime::help::is_experimental(binary, &words) {
                let name = binary
                    .split(' ')
                    .skip(1)
                    .chain(words.iter().copied())
                    .collect::<Vec<_>>()
                    .join(" ");
                assert!(
                    sentence.contains(&format!("`{name}`")),
                    "the list does not name `{name}`: {sentence}"
                );
            }
        }
    }
    let repair = reference
        .lines()
        .find(|line| line.starts_with("| `clyote repair <file>.<name> --from "))
        .expect("the repair row");
    assert!(repair.contains("[--dedup <value>]"), "{repair}");
    assert!(repair.contains("Without `--dedup`"), "{repair}");
    // `source_conformance.rs` replays what was recorded, in the Gate.
    assert!(!reference.contains("have not been run"));
}

#[test]
fn the_mcp_page_names_every_effect_of_a_write() {
    let catalog = read("cli/mcp/src/tools/catalog.rs");
    let page = read("docs/operations/mcp.md");
    let row = page
        .lines()
        .find(|line| line.starts_with("| `effect` |"))
        .expect("the row of the audit effect");
    let effects: Vec<&str> = catalog
        .split("Class::Writes(\"")
        .skip(1)
        .filter_map(|rest| rest.split('"').next())
        .collect();
    assert!(!effects.is_empty());
    for effect in effects {
        assert!(row.contains(&format!("`{effect}`")), "{effect}: {row}");
    }
    assert!(page.contains("It does not close these five paths."));
}

#[test]
fn the_stage_pages_describe_what_a_stage_writes() {
    let transform = read("docs/operations/transform.md");
    let section = transform
        .split("\n## Running one stage\n")
        .nth(1)
        .and_then(|rest| rest.split("\n## ").next())
        .expect("the section on one stage");
    assert!(section.contains("`status` and `stages`"), "{section}");
    assert!(!section.contains("`manifest`,"), "{section}");
    let enrich = read("docs/operations/enrich.md");
    // `approve` writes the backfill of a stage that reads a view or files source.
    assert!(enrich.contains("a Pipeline beside this one, described below"));
    assert!(!enrich.contains("three files, described below"));
}

#[cfg(feature = "gcs")]
#[test]
fn the_iceberg_page_states_the_reserved_field_ids() {
    let page = read("docs/compatibility/iceberg-destination.md");
    for column in [
        "_clyote_raw_id",
        "_clyote_generation_id",
        "_clyote_extracted_at",
        "_clyote_metadata_json",
        "_clyote_record_json",
        "_clyote_loaded_at",
    ] {
        let id = clyote_formats::iceberg::reserved_field_id(column).expect("a reserved column");
        let words = page.split_whitespace().collect::<Vec<_>>().join(" ");
        assert!(
            words.contains(&format!("`{column}` {id}")),
            "the page must give {column} the field ID {id}"
        );
    }
}
