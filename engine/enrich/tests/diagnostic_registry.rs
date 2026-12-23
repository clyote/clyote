//! The `ENR-*` diagnostic registry: one row per code in `registry/diagnostics.tsv`. The guard keeps
//! the rows in step with the source of the engine and of the CLI, both ways.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use clyote_enrich::diagnostics::{lookup, registry};

const HEADER: &str = "code\tfamily\tcrate\tsummary\taction";
const MAX_TEXT_CHARS: usize = 160;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn source_files(dir: &Path, found: &mut Vec<PathBuf>) {
    let entries = std::fs::read_dir(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display()));
    for entry in entries {
        let path = entry.unwrap().path();
        if path.is_dir() {
            source_files(&path, found);
        } else if path.extension().is_some_and(|e| e == "rs") {
            found.push(path);
        }
    }
}

/// The `ENR-` codes the non-test source spells in string literals.
fn codes_in_source() -> BTreeSet<String> {
    let mut files = Vec::new();
    source_files(&root().join("engine/enrich/src"), &mut files);
    source_files(&root().join("cli/enrich/src"), &mut files);
    let shared = shared_codes();
    let mut codes = BTreeSet::new();
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        // Everything before an inline test module.
        let production = text.split("#[cfg(test)]").next().unwrap();
        for piece in production.split("\"ENR-").skip(1) {
            codes.insert(code_at(piece));
        }
        // A code the core names by a constant is emitted where the constant is used.
        for (name, code) in &shared {
            if production.contains(name.as_str()) {
                codes.insert(code.clone());
            }
        }
    }
    codes
}

/// The `ENR-` code that starts `piece`, the text after `"ENR-`.
fn code_at(piece: &str) -> String {
    let end = piece
        .find(|c: char| !(c.is_ascii_uppercase() || c.is_ascii_digit() || c == '-'))
        .unwrap_or(piece.len());
    format!("ENR-{}", &piece[..end])
}

/// The `ENR-` codes the core declares as constants, by the constant's name.
fn shared_codes() -> Vec<(String, String)> {
    let path = root().join("core/core/src/execution/error.rs");
    let text = std::fs::read_to_string(&path).unwrap();
    text.lines()
        .filter_map(|line| line.strip_prefix("pub const "))
        .filter_map(|line| {
            let (name, value) = line.split_once(": &str = \"ENR-")?;
            Some((name.to_owned(), code_at(value)))
        })
        .collect()
}

#[test]
fn the_file_is_well_formed_and_sorted() {
    let text =
        std::fs::read_to_string(root().join("engine/enrich/registry/diagnostics.tsv")).unwrap();
    assert!(
        text.lines().any(|line| line == HEADER),
        "the header row is missing"
    );
    let mut previous = String::new();
    for entry in registry() {
        assert!(
            entry.code > previous,
            "{} is not in sorted order",
            entry.code
        );
        previous = entry.code.clone();
        let family = entry.code.split('-').nth(1).unwrap().to_lowercase();
        assert_eq!(entry.family, family, "{}", entry.code);
        assert!(
            matches!(
                entry.krate.as_str(),
                "clyote-enrich-engine" | "clyote-enrich-cli"
            ),
            "{}: crate {}",
            entry.code,
            entry.krate
        );
        for text in [&entry.summary, &entry.action] {
            assert!(!text.trim().is_empty(), "{} has an empty text", entry.code);
            assert!(
                text.chars().count() <= MAX_TEXT_CHARS,
                "{} text is too long",
                entry.code
            );
        }
    }
}

#[test]
fn every_code_in_the_source_is_registered_and_every_row_is_used() {
    let used = codes_in_source();
    let registered: BTreeSet<String> = registry().iter().map(|e| e.code.clone()).collect();
    let unregistered: Vec<_> = used.difference(&registered).collect();
    assert!(
        unregistered.is_empty(),
        "register these codes: {unregistered:?}"
    );
    let stale: Vec<_> = registered.difference(&used).collect();
    assert!(stale.is_empty(), "no source emits these codes: {stale:?}");
    assert!(lookup("ENR-UNKNOWN-KEY").is_some());
}
