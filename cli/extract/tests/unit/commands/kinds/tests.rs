use std::collections::BTreeSet;

use clap::{CommandFactory, Parser};
use serde_json::Value;

use super::{KINDS, TABLE, answer, asked, lines};

/// Every command of `clyote`, by its words, with its arguments as `help --json` describes them:
/// the parser's own, and those of `ops` and `enrich` from their goldens.
fn commands() -> Vec<(String, Vec<Value>)> {
    let tree = clyote_runtime::help::build_tree(&crate::Cli::command(), crate::COMMAND_ANNOTATIONS)
        .expect("the tree builds");
    let own = serde_json::to_value(&tree).unwrap();
    let cli = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let golden = |path: &str| -> Value {
        serde_json::from_slice(&std::fs::read(cli.join(path)).expect(path)).expect(path)
    };
    let surfaces = [
        ("", own),
        (
            "ops",
            golden("ops/tests/fixtures/help/clyote-ops-help.golden.json"),
        ),
        (
            "enrich",
            golden("enrich/tests/fixtures/help/enrich-help.golden.json"),
        ),
    ];
    let mut found = Vec::new();
    for (word, tree) in surfaces {
        for command in tree["commands"].as_array().expect("commands") {
            let path: Vec<&str> = command["path"]
                .as_array()
                .expect("path")
                .iter()
                .filter_map(Value::as_str)
                .collect();
            // What `clyote enrich` shares with the pipeline's commands is listed once.
            let own = [
                "evaluate", "release", "propose", "approve", "detect", "cache",
            ];
            if word == "enrich" && !own.contains(&path[0]) {
                continue;
            }
            let words = format!("{word} {}", path.join(" ")).trim().to_owned();
            let arguments = command["arguments"].as_array().cloned().unwrap_or_default();
            found.push((words, arguments));
        }
    }
    found
}

/// The kinds the command `words` works on: what its words or its arguments name.
fn kinds_of(words: &str, arguments: &[Value]) -> BTreeSet<&'static str> {
    let mut kinds = BTreeSet::new();
    let last = words.split(' ').next_back().unwrap_or_default();
    for &kind in KINDS {
        if last == kind || last.strip_suffix('s') == Some(kind) {
            kinds.insert(kind);
        }
    }
    for argument in arguments {
        let positional = argument["positional"].is_string();
        let named = match argument["long"].as_str() {
            Some("--pipeline") => Some("pipeline"),
            Some("--stage") => Some("stage"),
            Some("--destination") => Some("destination"),
            Some("--source") => Some("source"),
            _ => None,
        };
        let by_value = argument["value_name"]
            .as_str()
            .filter(|_| positional)
            .and_then(|name| {
                KINDS
                    .iter()
                    .copied()
                    .find(|kind| kind.to_uppercase() == name)
            });
        kinds.extend(named.or(by_value));
    }
    kinds
}

#[test]
fn every_command_that_takes_a_kind_is_listed_under_it() {
    let commands = commands();
    let mut missing = Vec::new();
    for (words, arguments) in &commands {
        for kind in kinds_of(words, arguments) {
            // A command that takes a word after it is listed with the word: `validate pipeline`.
            let listed = TABLE.iter().any(|entry| {
                entry.kind == kind
                    && (entry.command == words.as_str()
                        || entry.command.starts_with(&format!("{words} ")))
            });
            if !listed {
                missing.push(format!("{kind}: {words}"));
            }
        }
    }
    assert!(missing.is_empty(), "add to TABLE:\n{}", missing.join("\n"));
    let known: BTreeSet<&str> = commands.iter().map(|(words, _)| words.as_str()).collect();
    for entry in TABLE {
        assert!(KINDS.contains(&entry.kind), "{}", entry.kind);
        assert!(
            known.contains(entry.command),
            "no command `{}`",
            entry.command
        );
    }
}

#[test]
fn a_line_of_a_command_of_this_binary_is_read_by_its_parser() {
    for entry in TABLE {
        if entry.command.starts_with("ops ") || entry.command.starts_with("enrich ") {
            continue;
        }
        let words = std::iter::once("clyote")
            .chain(entry.command.split(' '))
            .chain(entry.arguments.split_whitespace())
            .map(|word| match word {
                "DATE" => "2026-01-01",
                "'SQL'" => "select 1",
                word => word,
            });
        let parsed = crate::Cli::try_parse_from(words);
        assert!(
            parsed.is_ok(),
            "{} {}: {}",
            entry.command,
            entry.arguments,
            parsed
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default()
        );
    }
}

#[test]
fn a_command_started_with_a_kind_is_answered_with_the_one_to_write() {
    let typed = |words: &str| -> Vec<String> { words.split(' ').map(str::to_owned).collect() };
    for (kind, words, command) in [
        ("pipeline", "run orders", "clyote run pipeline orders"),
        (
            "pipeline",
            "run orders --plan",
            "clyote run pipeline orders --plan",
        ),
        ("pipeline", "show orders", "clyote show pipeline orders"),
        (
            "pipeline",
            "validate orders",
            "clyote validate pipeline orders",
        ),
        ("pipeline", "remove orders", "clyote remove pipeline orders"),
        ("pipeline", "status orders", "clyote status pipeline orders"),
        (
            "pipeline",
            "reset state orders",
            "clyote reset state pipeline orders",
        ),
        (
            "manifest",
            "validate orders",
            "clyote validate source orders",
        ),
        ("source", "list", "clyote list sources"),
        (
            "manifest",
            "detect pagination orders",
            "clyote detect pagination source orders",
        ),
    ] {
        let (verb, _) = words.split_once(' ').unwrap_or((words, ""));
        assert_eq!(
            answer(kind, &typed(words)),
            format!("`{kind} {verb}` is no command. Write `{command}`."),
        );
    }
    assert_eq!(
        answer("pipeline", &[]),
        "`pipeline` is no command: `clyote help pipeline` lists what works on a pipeline."
    );
    for words in ["explode orders", "ops orders"] {
        let said = answer("pipeline", &typed(words));
        assert!(said.contains("`clyote help pipeline`"), "{said}");
    }
}

#[test]
fn help_of_a_kind_lists_lines_ready_to_copy() {
    assert_eq!(asked(&["pipeline".to_owned()]), Some("pipeline"));
    assert_eq!(asked(&["run".to_owned()]), None);
    assert_eq!(asked(&["pipeline".to_owned(), "create".to_owned()]), None);
    assert_eq!(asked(&["manifest".to_owned()]), Some("source"));
    let printed = lines("source", |_| true);
    assert_eq!(printed[0], "Commands that work on a source:");
    assert!(
        printed
            .iter()
            .any(|line| line.starts_with("  clyote validate source SOURCE ")
                && line.ends_with("# check it, offline")),
        "{printed:?}"
    );
    let without = lines("pipeline", |command| !command.starts_with("ops "));
    assert!(without.iter().all(|line| !line.contains("clyote ops ")));
}
