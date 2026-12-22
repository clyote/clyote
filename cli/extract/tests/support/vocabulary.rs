//! The vocabulary rule of `docs/reference/glossary.md`, as code. The `vocabulary` test of each
//! command-line crate includes this file by path: a test can run only the binary of its own
//! package, so `clyote-extract` (the extract-and-load commands of `clyote`), `clyote-transform`,
//! `clyote enrich`, `clyote ops` and `clyote mcp` each check their own help with the one list below.
//!
//! The list holds the terms of the glossary's "Do not use" column that a program can tell apart
//! from ordinary English. Words that are also everyday words (`project`, `configuration`, `spec`,
//! `checkpoint`, `execution`) are left to review, and so are names the commands still carry
//! (`--pipeline-id`, `clyote destination spec`).

use std::path::Path;
use std::process::Command;

/// A banned term and the term the glossary gives instead. Matching ignores case and needs a
/// word boundary on both sides, so `lowers` does not match `lower-case` or `followers`.
pub const BANNED: &[(&str, &str)] = &[
    (
        "native",
        "leave it out; a type that ships in the binary is built-in",
    ),
    ("source manifest", "manifest"),
    ("declarative manifest", "manifest"),
    ("run manifest", "run record"),
    ("project manifest", "pipeline"),
    ("destination manifest", "destination"),
    (
        "destination configuration",
        "destination, or Destination document",
    ),
    ("adapter", "type"),
    ("adapters", "types"),
    ("connector", "type"),
    ("connectors", "types"),
    ("family", "type"),
    ("families", "types"),
    ("stream descriptor", "stream"),
    ("source mode", "sync mode"),
    ("destination sync mode", "write mode"),
    ("cursor state", "state"),
    ("cursor checkpoint", "state"),
    ("invocation", "run"),
    ("invocations", "runs"),
    ("connection specification", "config schema"),
    (
        "secret reference",
        "secret (a secret is always given by reference)",
    ),
    ("secret references", "secrets"),
    ("secret_references", "secrets"),
    ("manifest_policy", "nothing: the field is removed"),
    ("config_id", "id"),
    ("overlay", "import"),
    ("overlays", "import"),
    ("adaptation", "import"),
    ("adaptations", "import"),
    ("legacy", "nothing: there is one form"),
    ("lowers", "import, or nothing: it is an internal step"),
    ("lowered", "import, or nothing: it is an internal step"),
    ("lowering", "import, or nothing: it is an internal step"),
];

/// The one product name the rule restricts, lower-cased. It is written in two pieces so that a
/// search of the repository for the name finds only a real use of it.
pub const RESTRICTED_NAME: &str = concat!("air", "byte");

fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Whether `term` occurs in `line` as a whole word. Both are lower-case.
fn contains_term(line: &str, term: &str) -> bool {
    let bytes = line.as_bytes();
    let mut from = 0;
    while let Some(found) = line[from..].find(term) {
        let start = from + found;
        let end = start + term.len();
        let before = start == 0 || !is_word_byte(bytes[start - 1]);
        let after = end == bytes.len() || !is_word_byte(bytes[end]);
        if before && after {
            return true;
        }
        from = start + 1;
    }
    false
}

/// One line per use of a banned term in `text`: `<name>:<line>: "<term>" (use: <instead>): <text>`.
pub fn banned_terms(name: &str, text: &str) -> Vec<String> {
    let mut found = Vec::new();
    for (number, line) in text.lines().enumerate() {
        let lower = line.to_lowercase();
        for (term, instead) in BANNED {
            if contains_term(&lower, term) {
                found.push(format!(
                    "{name}:{}: \"{term}\" (use: {instead}): {}",
                    number + 1,
                    line.trim()
                ));
            }
        }
    }
    found
}

/// One line per line of `text` that names the restricted product and that `allowed` does not
/// accept. The product is not named anywhere in the tool.
pub fn restricted_name(name: &str, text: &str, allowed: impl Fn(&str) -> bool) -> Vec<String> {
    text.lines()
        .enumerate()
        .filter(|(_, line)| line.to_lowercase().contains(RESTRICTED_NAME) && !allowed(line))
        .map(|(number, line)| {
            format!(
                "{name}:{}: names the restricted product: {}",
                number + 1,
                line.trim()
            )
        })
        .collect()
}

/// The words of extract and load that hand the process to another executable: `<word> --help` prints
/// that executable's help, so this walk does not enter them.
const FORWARDING_WORDS: [&str; 4] = ["transform", "enrich", "ops", "mcp"];
/// The executables that list those words: the product binary and the extractor alone.
const FORWARDERS: [&str; 2] = ["clyote", "clyote-extract"];

/// The help of `binary` and of every subcommand below it: `(command line, help text)`.
pub fn help_pages(binary: &Path) -> Vec<(String, String)> {
    let name = binary
        .file_stem()
        .and_then(|stem| stem.to_str())
        .expect("binary name")
        .to_owned();
    let mut pages = Vec::new();
    let mut pending = vec![Vec::<String>::new()];
    while let Some(path) = pending.pop() {
        let output = Command::new(binary)
            .args(&path)
            .arg("--help")
            .output()
            .expect("the binary runs");
        assert!(
            output.status.success(),
            "{name} {} --help failed",
            path.join(" ")
        );
        let text = String::from_utf8(output.stdout).expect("help is UTF-8");
        for subcommand in subcommands(&text) {
            // `clyote-transform --help` is the help of another executable, which its own vocabulary
            // test reads; the line that lists the word in `clyote --help` is checked here.
            if FORWARDERS.contains(&name.as_str())
                && path.is_empty()
                && FORWARDING_WORDS.contains(&subcommand.as_str())
            {
                continue;
            }
            let mut child = path.clone();
            child.push(subcommand);
            pending.push(child);
        }
        let mut line = vec![name.clone()];
        line.extend(path);
        pages.push((line.join(" "), text));
    }
    pages.sort();
    pages
}

/// The headings a help page lists commands under: clap's, and the groups of `clyote --help`.
const COMMAND_HEADINGS: &[&str] = &[
    "Commands:",
    "Start:",
    "Check:",
    "Run:",
    "Look:",
    "Operate:",
    "Agents:",
    "More:",
];

/// The subcommand names a help page lists.
fn subcommands(help: &str) -> Vec<String> {
    let mut listing = false;
    let mut names = Vec::new();
    for line in help.lines() {
        if !line.starts_with("  ") {
            listing = COMMAND_HEADINGS.contains(&line);
        } else if listing
            && let Some(name) = line.split_whitespace().next()
            && name != "help"
        {
            names.push(name.to_owned());
        }
    }
    names
}

/// Every violation in the help of `binary`. The restricted name may not appear.
pub fn help_violations(binary: &Path) -> Vec<String> {
    let pages = help_pages(binary);
    assert!(!pages.is_empty());
    let mut found = Vec::new();
    for (command, text) in &pages {
        let name = format!("`{command} --help`");
        found.extend(banned_terms(&name, text));
        found.extend(restricted_name(&name, text, |_| false));
    }
    found
}

/// Fails with every violation, one per line.
pub fn assert_none(what: &str, violations: &[String]) {
    assert!(
        violations.is_empty(),
        "{what} uses terms the glossary (docs/reference/glossary.md) does not allow:\n{}",
        violations.join("\n")
    );
}
