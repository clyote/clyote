//! Where this workspace starts a process. A service downloads no published source, and says so to
//! every child: `companion_command` (`core/runtime/src/companion.rs`) sets the variable, and each
//! command of a companion or of this executable is built with it. A new place that starts a
//! process is listed here, after it is checked to go through that function or to set the variable.

use std::path::{Path, PathBuf};

/// The files of `cli`, `core` and `adapters` that build a process command themselves.
const PLACES: &[(&str, &str)] = &[
    (
        "adapters/duckdb/src/source.rs",
        "a unit test that runs itself",
    ),
    (
        "cli/extract/src/commands/publish.rs",
        "validates what is published, with downloads off",
    ),
    ("cli/mcp/src/child.rs", "unit tests"),
    (
        "cli/mcp/src/install.rs",
        "runs the command of an AI client, which loads no Pipeline",
    ),
    ("core/core/src/serve_auth.rs", "a unit test"),
    (
        "core/runtime/src/companion.rs",
        "`companion_command`, which tells a service's child to download nothing",
    ),
    (
        "core/runtime/src/companion/forward.rs",
        "hands the whole process to a sibling executable, before any service starts",
    ),
];

fn sources(folder: &Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(folder) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            sources(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            found.push(path);
        }
    }
}

/// Whether `text` builds a command of the standard library; `clap` has a `Command` too.
fn starts_a_process(text: &str) -> bool {
    text.contains("process")
        && text.lines().any(|line| {
            line.contains("Command::new(")
                && !line.contains("clap::")
                && !line.contains("Command::new(\"clyote")
        })
}

#[test]
fn every_place_that_starts_a_process_is_listed() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("cli/extract lives two levels below the workspace root");
    let mut files = Vec::new();
    for group in ["cli", "core", "adapters"] {
        for member in std::fs::read_dir(root.join(group)).unwrap().flatten() {
            sources(&member.path().join("src"), &mut files);
        }
    }
    let mut found: Vec<String> = files
        .iter()
        .filter(|path| starts_a_process(&std::fs::read_to_string(path).unwrap()))
        .map(|path| {
            path.strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/")
        })
        .collect();
    found.sort();
    let listed: Vec<&str> = PLACES.iter().map(|(file, _)| *file).collect();
    assert_eq!(found, listed);
}
