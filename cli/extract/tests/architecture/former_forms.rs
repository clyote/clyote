//! A command is taught in one form. The former forms are still taken, and no text of the program
//! says one: this reads the sources, the registries and what ships beside them. The documents
//! have their own check.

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

/// The former forms as a text writes them, each with the one of today.
const FORMS: &[(&str, &str)] = &[
    ("clyote sample", "run source|pipeline NAME --sample"),
    ("{CLI} sample", "run source|pipeline NAME --sample"),
    ("{cli} sample", "run source|pipeline NAME --sample"),
    ("`sample source", "run source NAME --sample"),
    ("`sample pipeline", "run pipeline NAME --sample"),
    ("`sample manifest", "run source NAME --sample"),
    ("`sample PIPELINE", "run pipeline PIPELINE --sample"),
    ("`sample --", "run pipeline --sample"),
    ("clyote infer", "detect schema source"),
    ("{CLI} infer", "detect schema source"),
    ("`infer schema", "detect schema source"),
    ("serve --serve-project", "serve project FILE"),
    ("clyote update", "list updates"),
    ("{CLI} update", "list updates"),
    ("ops history audit", "ops audit history"),
    ("ops history index", "ops index history"),
    ("`history audit", "audit history"),
    ("`history index", "index history"),
    (
        "ops attachments",
        "ops list attachments, ops copy attachments",
    ),
    ("`attachments inventory", "list attachments"),
    ("`attachments sync", "copy attachments"),
    ("ops iceberg", "ops expire snapshots"),
    ("ops flat-parts", "ops publish files"),
    ("enrich eval ", "enrich evaluate"),
    ("enrich eval`", "enrich evaluate"),
    ("enrich ledger", "enrich release budget"),
    ("`ledger release", "release budget"),
    ("enrich taxonomy propose", "enrich propose taxonomy"),
    ("enrich taxonomy approve", "enrich approve taxonomy"),
    ("enrich taxonomy drift", "enrich detect drift"),
    ("`taxonomy propose", "propose taxonomy"),
    ("`taxonomy approve", "approve taxonomy"),
    ("`taxonomy drift", "detect drift"),
    (
        "`--from-openapi",
        "--from for a new source, --source for a new pipeline",
    ),
    (
        "--from-openapi FILE",
        "--from for a new source, --source for a new pipeline",
    ),
    ("--show N", "--limit N"),
    ("`--max-pages", "--pages"),
    ("`--max-rows", "--max-records"),
    ("`--mode ", "--sync-mode"),
    ("`--mode`", "--sync-mode"),
];

#[test]
fn no_text_of_the_program_teaches_a_former_form() {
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
            if let Some((form, today)) = FORMS.iter().find(|(form, _)| line.contains(form)) {
                taught.push(format!(
                    "{}:{}: `{form}` is {today}: {}",
                    path.display(),
                    number + 1,
                    line.trim()
                ));
            }
        }
    }
    assert!(
        taught.is_empty(),
        "write the form of today:\n{}",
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
