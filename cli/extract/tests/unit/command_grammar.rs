//! The grammar of the `clyote` command, proven on the tree a person sees: a verb first, one verb per
//! action, no synonym, no vendor name, one meaning per option, one visible way to name the pipeline,
//! and an answer for each old name.
//!
//! The tree of `clyote` comes from the parser. The commands another surface runs come from that
//! surface's golden `help --json`, filtered as `help` filters them.
use std::collections::{BTreeMap, BTreeSet};

use clap::CommandFactory;
use serde_json::Value;

use crate::{COMMAND_ANNOTATIONS, Cli};

/// The first word of every command.
const VERBS: &[&str] = &[
    "create",
    "remove",
    "list",
    "show",
    "detect",
    "infer",
    "validate",
    "check",
    "sample",
    "run",
    "serve",
    "status",
    "export",
    "query",
    "repair",
    "reset",
    "publish",
    "enrich",
    "ops",
    "mcp",
    "explain",
    "completions",
    "help",
];

/// Words that would say again what a verb says.
const SYNONYMS: &[&str] = &[
    "delete",
    "describe",
    "inspect",
    "add",
    "import",
    "prune",
    "gc",
    "pull",
    "uninstall",
    "discover",
    "dry-run",
];

/// Vendors, clouds and storage formats, which shared help does not name. A command may say its own
/// words.
const VENDORS: &[&str] = &[
    "Amazon",
    "Anthropic",
    "Avro",
    "AWS",
    "Azure",
    "BigQuery",
    "ClickHouse",
    "Claude",
    "Cloud Run",
    "Cloud Storage",
    "Databricks",
    "DuckDB",
    "GCP",
    "GCS",
    "Google",
    "Iceberg",
    "Kafka",
    "MySQL",
    "OpenAI",
    "ORC",
    "Parquet",
    "PostgreSQL",
    "Postgres",
    "Pub/Sub",
    "Redshift",
    "S3",
    "Snowflake",
    "SQL Server",
    "Vertex",
];

/// The options rule 6 names, and `--pipeline`: each takes the same kind of value everywhere.
const SHARED: &[&str] = &[
    "--pipeline",
    "--stream",
    "--stage",
    "--plan",
    "--yes",
    "--force",
    "--json",
    "--show",
];

/// Where one of them is written another way: `--stream NAME=PATH` declares a stream of a new
/// manifest.
const WRITTEN_APART: &[(&str, &str)] = &[("create manifest", "--stream")];

/// Commands whose second word is spelled like a verb and is in the grammar's table: one run, and
/// taking the server out of a client.
const THINGS: &[&str] = &["show run", "mcp remove"];

/// The commands whose position is not the pipeline, so `--pipeline` names it.
const NAMES_ANOTHER: &[&str] = &[
    "create stage",
    "remove stage",
    "show run",
    "detect pagination",
    "infer schema",
];

/// One command: its words, and what `help --json` says of it.
struct Entry {
    words: Vec<String>,
    about: String,
    arguments: Vec<Value>,
    /// The effect of the command, and what a flag of it raises the effect to.
    effects: Vec<String>,
}

impl Entry {
    fn path(&self) -> String {
        self.words.join(" ")
    }
}

fn entries(surface: Option<&str>, tree: &Value, listed: impl Fn(&[String]) -> bool) -> Vec<Entry> {
    tree["commands"]
        .as_array()
        .expect("commands")
        .iter()
        .filter_map(|command| {
            let path: Vec<String> = command["path"]
                .as_array()
                .expect("a path")
                .iter()
                .map(|word| word.as_str().expect("a word").to_owned())
                .collect();
            listed(&path).then(|| Entry {
                words: surface.map(str::to_owned).into_iter().chain(path).collect(),
                about: command["about"].as_str().unwrap_or_default().to_owned(),
                arguments: command["arguments"].as_array().cloned().unwrap_or_default(),
                effects: std::iter::once(&command["effect"])
                    .chain(
                        command["effect_flags"]
                            .as_object()
                            .into_iter()
                            .flat_map(serde_json::Map::values),
                    )
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
            })
        })
        .collect()
}

fn tree() -> Vec<Entry> {
    let built = clyote_runtime::help::build_tree(&Cli::command(), COMMAND_ANNOTATIONS)
        .unwrap_or_else(|errors| panic!("{}", errors.join("\n")));
    let built = serde_json::to_value(&built).expect("a tree serializes");
    let mut all = entries(None, &built, |_| true);
    // Every command each surface lists, so that one that says a command again is found.
    let surfaces = [
        (
            "ops",
            include_str!("../../../ops/tests/fixtures/help/clyote-ops-help.golden.json"),
        ),
        (
            "enrich",
            include_str!("../../../enrich/tests/fixtures/help/enrich-help.golden.json"),
        ),
        (
            "mcp",
            include_str!("../../../mcp/tests/fixtures/help/clyote-mcp-help.golden.json"),
        ),
    ];
    for (word, golden) in surfaces {
        let golden: Value = serde_json::from_str(golden).expect("a golden");
        // The surface itself is the command of `clyote` with its word.
        all.extend(entries(Some(word), &golden, |path| !path.is_empty()));
    }
    all
}

#[test]
fn every_command_starts_with_a_verb_of_the_grammar() {
    for entry in tree() {
        assert!(VERBS.contains(&entry.words[0].as_str()), "{}", entry.path());
    }
}

#[test]
fn no_command_says_a_verb_with_another_word() {
    let mut found = BTreeSet::new();
    for entry in tree() {
        if entry
            .words
            .iter()
            .any(|word| SYNONYMS.contains(&word.as_str()))
        {
            found.insert(entry.path());
        }
    }
    assert_eq!(found, BTreeSet::new());
}

#[test]
fn a_verb_is_in_one_place() {
    for entry in tree() {
        if THINGS.contains(&entry.path().as_str()) {
            continue;
        }
        for word in &entry.words[1..] {
            assert!(
                !VERBS.contains(&word.as_str()),
                "`{}` repeats the verb `{word}`",
                entry.path()
            );
        }
    }
}

/// Whether `text` says `name` as a word of its own.
fn names(text: &str, name: &str) -> bool {
    let joins = |character: Option<char>| character.is_some_and(char::is_alphanumeric);
    text.match_indices(name).any(|(at, _)| {
        !joins(text[..at].chars().next_back()) && !joins(text[at + name.len()..].chars().next())
    })
}

#[test]
fn shared_help_names_no_vendor_and_no_format() {
    let mut found = Vec::new();
    for entry in tree() {
        let texts = std::iter::once(entry.about.as_str()).chain(
            entry
                .arguments
                .iter()
                .filter_map(|argument| argument["help"].as_str()),
        );
        for text in texts {
            for vendor in VENDORS {
                let own = entry
                    .words
                    .iter()
                    .any(|word| word.eq_ignore_ascii_case(vendor));
                if !own && names(text, vendor) {
                    found.push(format!("`{}` names {vendor}: {text}", entry.path()));
                }
            }
        }
    }
    assert!(found.is_empty(), "{}", found.join("\n"));
}

#[test]
fn a_shared_option_has_one_meaning() {
    let mut kinds: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    for entry in tree() {
        for argument in &entry.arguments {
            let Some(long) = argument["long"].as_str() else {
                continue;
            };
            if !SHARED.contains(&long) || WRITTEN_APART.contains(&(entry.path().as_str(), long)) {
                continue;
            }
            let kind = argument["value_type"].as_str().unwrap_or_default();
            // A file and its name are one meaning.
            let kind = if long == "--pipeline" { "path" } else { kind };
            kinds
                .entry(long.to_owned())
                .or_default()
                .entry(kind.to_owned())
                .or_insert_with(|| entry.path());
        }
    }
    for (long, found) in kinds {
        assert_eq!(found.len(), 1, "{long}: {found:?}");
    }
}

#[test]
fn the_pipeline_is_named_by_position_and_one_way() {
    let mut another = BTreeSet::new();
    for entry in tree() {
        let path = entry.path();
        // The help says what the name is, wherever a command takes one.
        for argument in &entry.arguments {
            if argument["positional"] == "name" {
                assert!(
                    matches!(
                        argument["value_name"].as_str(),
                        Some("PIPELINE" | "MANIFEST" | "STAGE" | "DESTINATION")
                    ),
                    "`{path}`: {argument}"
                );
            }
        }
        let Some(option) = entry
            .arguments
            .iter()
            .find(|argument| argument["long"] == clyote_runtime::renamed::HIDDEN_OPTION)
        else {
            continue;
        };
        // Shown only where the name is something else; elsewhere it is the option of 0.2.0, left
        // out of the help, beside the position.
        if option["deprecated"] == true {
            // `validate` takes the kind as a word, so the Pipeline's position is after it.
            let path_of_position = if path == "validate" {
                "validate pipeline".to_owned()
            } else {
                path.clone()
            };
            assert!(
                tree()
                    .iter()
                    .filter(|known| known.path() == path_of_position)
                    .flat_map(|known| &known.arguments)
                    .any(|argument| argument["positional"] == "name"
                        && argument["value_name"] == "PIPELINE"),
                "`{path}` hides {option} and takes no position"
            );
        } else {
            another.insert(path);
        }
    }
    let expected: BTreeSet<String> = NAMES_ANOTHER
        .iter()
        .map(|path| (*path).to_owned())
        .collect();
    assert_eq!(another, expected, "these show `--pipeline`");
}

/// `-s` is taken wherever the position is the pipeline: the one selector.
#[test]
fn every_command_that_takes_a_pipeline_takes_select() {
    let mut missing = Vec::new();
    for entry in tree() {
        let position = entry.arguments.iter().any(|argument| {
            argument["positional"].is_string() && argument["value_name"] == "PIPELINE"
        });
        let select = entry
            .arguments
            .iter()
            .any(|argument| argument["long"] == "--select");
        // The position of `create pipeline` is the name of the new one.
        if position && !select && entry.path() != "create pipeline" {
            missing.push(entry.path());
        }
    }
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

#[test]
fn each_old_name_answers_with_a_command_that_exists() {
    let paths: BTreeSet<String> = tree().iter().map(Entry::path).collect();
    // A word that only groups others, such as `show`, is a command too.
    let exists = |words: &[&str]| {
        let path = words.join(" ");
        paths
            .iter()
            .any(|known| *known == path || known.starts_with(&format!("{path} ")))
    };
    for (old, new) in clyote_runtime::renamed::RENAMED {
        let words: Vec<&str> = new
            .split_whitespace()
            .take_while(|word| !word.starts_with('-'))
            .collect();
        assert!(
            exists(&words),
            "`{old}` answers `{new}`, which is no command"
        );
        assert!(
            !paths.contains(*old),
            "`{old}` is in the table and is still a command"
        );
    }
}

#[test]
fn plan_is_the_only_option_that_writes_nothing() {
    let tree = tree();
    for entry in &tree {
        for argument in &entry.arguments {
            assert!(
                !matches!(argument["long"].as_str(), Some("--dry-run" | "--apply")),
                "{}: {argument}",
                entry.path()
            );
        }
    }
    for (command, old, new) in clyote_runtime::renamed::RENAMED_OPTIONS {
        let entry = tree
            .iter()
            .find(|entry| entry.path() == *command)
            .unwrap_or_else(|| panic!("no command `{command}`"));
        let has = |long: &str| {
            entry
                .arguments
                .iter()
                .any(|argument| argument["long"].as_str() == Some(long))
        };
        assert!(has(new) && !has(old), "`{command} {old}`");
    }
}

/// The effects of a command that changes what is stored.
const CHANGES: &[&str] = &["writes_destination", "changes_state", "deletes"];

/// `run` and `serve` are what writes; `create` asks its own questions and overwrites nothing
/// without `--force`; `enrich` and `ops` alone only start the commands below them.
const NOT_ASKING: &[&str] = &["run", "serve", "enrich", "ops"];

/// Commands that change something and lack `--plan` or `--yes`: which, and why.
const WITHOUT: &[(&str, &[&str], &str)] = &[
    (
        "ops attachments sync",
        &["--plan", "--yes"],
        "copies the attachments of one pinned generation, as `run` copies rows: it deletes nothing",
    ),
    (
        "ops flat-parts",
        &["--plan"],
        "what it would copy, delete or merge is known only by doing it; --prune and --compact ask",
    ),
];

#[test]
fn a_command_that_changes_something_has_a_plan_and_asks() {
    let mut listed = BTreeSet::new();
    for entry in tree() {
        let path = entry.path();
        let changes = entry
            .effects
            .iter()
            .any(|effect| CHANGES.contains(&effect.as_str()));
        if !changes || NOT_ASKING.contains(&path.as_str()) || entry.words[0] == "create" {
            continue;
        }
        let missing: Vec<&str> = ["--plan", "--yes"]
            .into_iter()
            .filter(|long| {
                !entry
                    .arguments
                    .iter()
                    .any(|argument| argument["long"].as_str() == Some(long))
            })
            .collect();
        let allowed = WITHOUT.iter().find(|(command, ..)| *command == path);
        assert_eq!(
            missing,
            allowed.map_or(&[][..], |(_, without, _)| without),
            "`{path}`"
        );
        if let Some((command, _, why)) = allowed {
            assert!(!why.is_empty());
            listed.insert(*command);
        }
    }
    let all: BTreeSet<&str> = WITHOUT.iter().map(|(command, ..)| *command).collect();
    assert_eq!(
        listed, all,
        "an exception names no command that changes something"
    );
}
