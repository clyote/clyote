//! A sample is taught only as `clyote run source NAME --sample` and `clyote run pipeline NAME
//! --sample`. `clyote sample` is still taken, and no text of the program says so: this reads the
//! sources, the registries and what ships beside them. The documents have their own check.

use std::fs;
use std::path::{Path, PathBuf};

const ROOTS: &[&str] = &[
    "cli",
    "core",
    "engine",
    "adapters",
    "providers",
    "destinations",
    "sources",
    "schemas",
    "install.sh",
];

/// Where the former forms are named on purpose: what rewrites them into the ones of today.
const NAMES_THE_FORMER_FORMS: &str = "core/runtime/src/grammar.rs";

/// The ways a text writes the command. `remove sample` and the noun are none of them.
const FORMS: &[&str] = &[
    "clyote sample",
    "{CLI} sample",
    "{cli} sample",
    "`sample source",
    "`sample pipeline",
    "`sample manifest",
    "`sample PIPELINE",
    "`sample --",
];

#[test]
fn no_text_of_the_program_teaches_the_sample_command() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut files = Vec::new();
    for root in ROOTS {
        collect(&workspace.join(root), &mut files);
    }
    assert!(files.len() > 100, "read only {} files", files.len());
    let mut taught = Vec::new();
    for file in files {
        let path = file.strip_prefix(&workspace).unwrap_or(&file).to_owned();
        if path == Path::new(NAMES_THE_FORMER_FORMS) {
            continue;
        }
        let Ok(text) = fs::read_to_string(&file) else {
            continue;
        };
        for (number, line) in text.lines().enumerate() {
            if FORMS.iter().any(|form| line.contains(form)) {
                taught.push(format!(
                    "{}:{}: {}",
                    path.display(),
                    number + 1,
                    line.trim()
                ));
            }
        }
    }
    assert!(
        taught.is_empty(),
        "write `run source|pipeline NAME --sample`:\n{}",
        taught.join("\n")
    );
}

/// The files of the program under `path`: no test, no build output, and of the Markdown only what
/// the MCP server gives an agent.
fn collect(path: &Path, files: &mut Vec<PathBuf>) {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    if path.is_dir() {
        if matches!(name, "tests" | "target" | "docs") {
            return;
        }
        let entries = fs::read_dir(path).expect("a readable directory");
        for entry in entries {
            collect(&entry.expect("a readable entry").path(), files);
        }
    } else if !name.ends_with(".md") || name == "SKILL.md" {
        files.push(path.to_owned());
    }
}
