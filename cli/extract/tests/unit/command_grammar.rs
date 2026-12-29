//! The grammar of the `clyote` command, proven on the tree a person sees: a verb first, one verb per
//! action, no synonym, no vendor name, one meaning per option, and one visible way to name the
//! pipeline.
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
    "validate",
    "check",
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

/// The verbs of the surfaces, written after the surface's word: `clyote ops VERB KIND NAME`.
const SURFACE_VERBS: &[(&str, &[&str])] = &[
    (
        "enrich",
        &["evaluate", "release", "propose", "approve", "detect"],
    ),
    ("mcp", &["install", "remove"]),
    (
        "ops",
        &[
            "list",
            "copy",
            "publish",
            "clean",
            "audit",
            "index",
            "expire",
            "repartition",
        ],
    ),
];

/// The commands that are one word. `help`, `explain` and `completions` take a word, a code and a
/// shell; `mcp` serves; `enrich` and `ops` start the commands below them; `validate` alone checks
/// everything.
const ALONE: &[&str] = &[
    "completions",
    "enrich",
    "explain",
    "help",
    "mcp",
    "ops",
    "validate",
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
    "--pages",
];

/// Where one of them is written another way: `--stream NAME=PATH` declares a stream of a new
/// manifest.
const WRITTEN_APART: &[(&str, &str)] = &[("create source", "--stream")];

/// The command whose second word is spelled like a verb and names a thing: one run.
const THINGS: &[&str] = &["show run"];

/// The commands whose position is not the pipeline, so only `--pipeline` or `-s` names it.
const NAMES_ANOTHER: &[&str] = &[
    "create stage",
    "remove stage",
    "show run",
    "detect pagination source",
    "detect schema source",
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

/// The words of a command from its verb on, and the verbs that verb is one of.
fn from_verb(words: &[String]) -> (&[String], &'static [&'static str]) {
    match SURFACE_VERBS
        .iter()
        .find(|(surface, _)| words.len() > 1 && words[0] == *surface)
    {
        Some((_, verbs)) => (&words[1..], verbs),
        None => (words, VERBS),
    }
}

#[test]
fn every_command_starts_with_a_verb_of_the_grammar() {
    for entry in tree() {
        let (words, verbs) = from_verb(&entry.words);
        assert!(verbs.contains(&words[0].as_str()), "{}", entry.path());
    }
}

#[test]
fn a_verb_is_followed_by_what_it_acts_on() {
    for entry in tree() {
        let (words, _) = from_verb(&entry.words);
        // `mcp install` and `mcp remove` name a client, which has a name of its own.
        if words.len() == 1 && entry.words[0] != "mcp" {
            assert!(ALONE.contains(&words[0].as_str()), "{}", entry.path());
        }
    }
}

/// `show destination NAME`, never `show NAME`.
#[test]
fn a_name_comes_after_its_kind() {
    for entry in tree() {
        for argument in &entry.arguments {
            if argument["positional"].is_string()
                && let Some(kind @ ("PIPELINE" | "SOURCE" | "STAGE" | "DESTINATION")) =
                    argument["value_name"].as_str()
            {
                assert_eq!(
                    entry.words.last(),
                    Some(&kind.to_lowercase()),
                    "{}",
                    entry.path()
                );
            }
        }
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
        for word in &from_verb(&entry.words).0[1..] {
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
        let takes = |long: &str| {
            entry
                .arguments
                .iter()
                .any(|argument| argument["long"] == long)
        };
        // Where the position names something else, the option is what names the pipeline.
        assert!(
            !takes("--pipeline") || NAMES_ANOTHER.contains(&path.as_str()),
            "`{path}` shows `--pipeline`"
        );
        // The help says what the name is, wherever a command takes one.
        for argument in &entry.arguments {
            if argument["positional"] == "name" {
                assert!(
                    matches!(
                        argument["value_name"].as_str(),
                        Some("PIPELINE" | "SOURCE" | "STAGE" | "DESTINATION")
                    ),
                    "`{path}`: {argument}"
                );
            }
        }
        if NAMES_ANOTHER.contains(&path.as_str()) && takes("--pipeline") {
            another.insert(path);
        }
    }
    let expected: BTreeSet<String> = NAMES_ANOTHER
        .iter()
        .map(|path| (*path).to_owned())
        .collect();
    assert_eq!(another, expected, "these take `--pipeline`");
}

/// The commands of `command` whose position is the pipeline and that do not take `-s`.
fn without_select(command: &clap::Command, path: &[String], missing: &mut Vec<String>) {
    let position = command.get_positionals().any(|argument| {
        argument.get_value_names().is_some_and(|names| {
            names
                .first()
                .is_some_and(|name| name.as_str() == "PIPELINE")
        })
    });
    let selects = command
        .get_arguments()
        .any(|argument| argument.get_long() == Some("select"));
    // The position of `create pipeline` is the name of the new one.
    if position && !selects && path != ["create", "pipeline"] {
        missing.push(path.join(" "));
    }
    for inner in command
        .get_subcommands()
        .filter(|inner| !inner.is_hide_set())
    {
        let mut path = path.to_vec();
        path.push(inner.get_name().to_owned());
        without_select(inner, &path, missing);
    }
}

/// `-s` is taken wherever the position is the pipeline, and no help shows it: the position is the
/// one way that is taught.
#[test]
fn select_is_taken_and_not_shown() {
    for entry in tree() {
        assert!(
            !entry
                .arguments
                .iter()
                .any(|argument| argument["long"] == "--select"),
            "{}",
            entry.path()
        );
    }
    let mut missing = Vec::new();
    without_select(&Cli::command(), &[], &mut missing);
    assert!(missing.is_empty(), "{}", missing.join("\n"));
}

/// The options that take two kinds of value, and why each stays.
const TWO_VALUES: &[(&str, &[&str], &str)] = &[
    (
        "--from",
        &["FROM", "SOURCE|FILE|URL"],
        "`create source` says what to write from, `repair` where the period starts",
    ),
    (
        "--out",
        &["DIR", "FILE"],
        "a file where one is written, a directory where many are",
    ),
    (
        "--records-path",
        &["FIELD[.FIELD]", "NAME=FIELD[.FIELD...]"],
        "a new source can have several streams, so it names which",
    ),
    (
        "--stream",
        &["NAME", "NAME=PATH", "NAME[:MODE]"],
        "a new source declares a stream with its path, a new pipeline with its sync mode",
    ),
    (
        "--to",
        &["LOCATION", "TO"],
        "`publish config` says where, `repair` where the period ends",
    ),
];

#[test]
fn an_option_takes_one_kind_of_value() {
    let mut found: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for entry in tree() {
        for argument in &entry.arguments {
            if let Some(long) = argument["long"].as_str() {
                let value = argument["value_name"].as_str().unwrap_or_default();
                found
                    .entry(long.to_owned())
                    .or_default()
                    .insert(value.to_owned());
            }
        }
    }
    found.retain(|_, values| values.len() > 1);
    let allowed: BTreeMap<String, BTreeSet<String>> = TWO_VALUES
        .iter()
        .map(|(long, values, why)| {
            assert!(!why.is_empty(), "{long}");
            let values = values.iter().map(|value| (*value).to_owned()).collect();
            ((*long).to_owned(), values)
        })
        .collect();
    assert_eq!(found, allowed);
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
}

/// The effects of a command that changes what is stored.
const CHANGES: &[&str] = &["writes_destination", "changes_state", "deletes"];

/// `run` and `serve` are what writes, whatever is named after them; `create` asks its own questions
/// and overwrites nothing without `--force`.
const WRITES_BY_NAME: &[&str] = &["run", "serve"];

/// `enrich` and `ops` alone only start the commands below them.
const NOT_ASKING: &[&str] = &["enrich", "ops"];

/// Commands that change something and lack `--plan` or `--yes`: which, and why.
const WITHOUT: &[(&str, &[&str], &str)] = &[
    (
        "ops copy attachments pipeline",
        &["--plan", "--yes"],
        "copies the attachments of one pinned generation, as `run` copies rows: it deletes nothing",
    ),
    (
        "ops publish files pipeline",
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
        if !changes
            || NOT_ASKING.contains(&path.as_str())
            || WRITES_BY_NAME.contains(&entry.words[0].as_str())
            || entry.words[0] == "create"
        {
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

#[test]
fn a_pipeline_named_serve_does_not_make_the_command_serve() {
    let args = |words: &[&str]| -> Vec<std::ffi::OsString> {
        words.iter().map(std::ffi::OsString::from).collect()
    };
    assert!(crate::is_serve(&args(&[
        "clyote", "serve", "pipeline", "orders"
    ])));
    assert!(crate::is_serve(&args(&[
        "clyote",
        "--log-level",
        "debug",
        "serve"
    ])));
    assert!(!crate::is_serve(&args(&[
        "clyote", "run", "pipeline", "serve", "orders"
    ])));
}
