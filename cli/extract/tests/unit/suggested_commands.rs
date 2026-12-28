//! Every command the answer to a first try tells a person to type is one the parser takes.
use clap::Parser;
use clap::error::ErrorKind;
use clyote_runtime::suggest;

use crate::Cli;

/// The words of `line`, as a shell reads the quotes used here.
fn words(line: &str) -> Vec<String> {
    let mut words = Vec::new();
    let (mut word, mut quote, mut open) = (String::new(), None, false);
    for character in line.chars() {
        match quote {
            Some(end) if character == end => quote = None,
            None if character == '"' || character == '\'' => {
                (quote, open) = (Some(character), true)
            }
            None if character == ' ' => {
                if open {
                    words.push(std::mem::take(&mut word));
                    open = false;
                }
            }
            _ => {
                word.push(character);
                open = true;
            }
        }
    }
    if open {
        words.push(word);
    }
    words
}

#[test]
fn every_suggested_command_parses() {
    let texts = [
        suggest::source_steps("pokeapi", "pokeapi"),
        suggest::source_steps("shop", "official:shop@1.0.0"),
        suggest::sample_source("pokeapi"),
        suggest::show_source("pokeapi"),
        suggest::list_sources(),
        suggest::run_pipeline("orders", false),
        suggest::run_pipeline("orders", true),
        suggest::query("pipeline orders", "\"SELECT * FROM orders LIMIT 10\""),
        suggest::name_the_kind("pokeapi", "here"),
        suggest::help(),
    ];
    let commands: Vec<&str> = texts
        .iter()
        .flat_map(|text| text.lines())
        .filter_map(|line| line.find("clyote ").map(|at| line[at..].trim()))
        .collect();
    assert!(commands.len() >= texts.len(), "{commands:?}");
    for command in commands {
        if let Err(error) = Cli::try_parse_from(words(command)) {
            assert_eq!(error.kind(), ErrorKind::DisplayHelp, "{command}: {error}");
        }
    }
}

/// The commands that messages written elsewhere print.
#[test]
fn every_command_of_a_hint_parses() {
    for command in [
        "clyote create pipeline orders --source shop --destination local --force",
        "clyote list runs pipeline orders --limit 6",
        "clyote list runs pipeline",
        "clyote show run 0198c0de-0000-7000-8000-000000000000 --pipeline orders",
        "clyote query pipeline orders",
        "clyote list destinations",
        "clyote show destination local",
    ] {
        assert!(Cli::try_parse_from(words(command)).is_ok(), "{command}");
    }
}

#[test]
fn print_the_tree_for_the_golden() {
    let tree = clyote_runtime::help::build_tree(
        &<crate::Cli as clap::CommandFactory>::command(),
        crate::COMMAND_ANNOTATIONS,
    )
    .unwrap_or_else(|errors| panic!("{}", errors.join("\n")));
    panic!(
        "GOLDEN-extract>>>{}<<<GOLDEN-extract",
        serde_json::to_string(&tree).expect("a tree serializes")
    );
}
