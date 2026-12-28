//! The telemetry table of `clyote ops`: every visible command is covered once, by the wrapper, by
//! its own span, or by none, and the wrapper names the command it observes.
use std::ffi::OsString;

use clap::CommandFactory;
use clyote_runtime::telemetry::{
    CommandTelemetry, invoked_path, paths_where, telemetry_of, verify_table,
};

use crate::{COMMAND_ANNOTATIONS, COMMAND_TELEMETRY, Cli};

fn selected(words: &[&str]) -> Option<&'static CommandTelemetry> {
    let args: Vec<OsString> = words.iter().map(OsString::from).collect();
    telemetry_of(COMMAND_TELEMETRY, &invoked_path(Cli::command(), &args))
}

fn observed_as(operation: &'static str) -> CommandTelemetry {
    CommandTelemetry::Observed {
        operation,
        start_failure_class: "other",
    }
}

/// The commands `help` hides: `export` runs for `clyote export`, and `clyote` lists `completions`
/// and `help` once.
const HIDDEN: &[&str] = &["export", "completions", "help"];

#[test]
fn every_visible_command_has_exactly_one_telemetry_entry() {
    let visible: Vec<_> = COMMAND_TELEMETRY
        .iter()
        .filter(|(path, _)| !HIDDEN.contains(&path[0]))
        .copied()
        .collect();
    verify_table("clyote.ops", COMMAND_ANNOTATIONS, &visible)
        .unwrap_or_else(|errors| panic!("clyote ops telemetry drifted:\n{}", errors.join("\n")));
}

#[test]
fn the_commands_that_had_a_span_keep_it_and_three_are_newly_observed() {
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| *telemetry
            == CommandTelemetry::Own),
        [
            "clean pipeline",
            "export",
            "history audit pipeline",
            "history index pipeline",
            "iceberg pipeline",
            "repartition pipeline"
        ]
    );
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| *telemetry
            == CommandTelemetry::Skipped),
        ["completions", "help"]
    );
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| matches!(
            telemetry,
            CommandTelemetry::Observed { .. }
        )),
        [
            "attachments inventory pipeline",
            "attachments sync pipeline",
            "flat-parts pipeline"
        ]
    );
}

#[test]
fn the_wrapper_observes_the_command_clap_selects() {
    assert_eq!(
        selected(&[
            "clyote-ops",
            "--json",
            "attachments",
            "inventory",
            "pipeline",
            "--pipeline",
            "p.yaml",
            "--stream",
            "s",
            "--pointer-generation",
            "1",
            "--descriptor",
            "d.json",
            "--format",
            "parquet"
        ]),
        Some(&observed_as("clyote.ops.attachments.inventory"))
    );
    assert_eq!(
        selected(&[
            "clyote-ops",
            "flat-parts",
            "pipeline",
            "--pipeline",
            "p.yaml"
        ]),
        Some(&observed_as("clyote.ops.flat_parts"))
    );
    // The commands that had a span are left to it, so they are counted once.
    for words in [
        &["clyote-ops", "clean", "pipeline"][..],
        &[
            "clyote-ops",
            "history",
            "audit",
            "pipeline",
            "--pipeline",
            "p.yaml",
        ],
    ] {
        assert_eq!(selected(words), Some(&CommandTelemetry::Own), "{words:?}");
    }
    assert_eq!(selected(&["clyote-ops", "no-such-command"]), None);
}

#[test]
fn an_observed_command_does_not_open_a_span_of_its_own() {
    // The wrapper counts the command once; a second span or count in the command would double it.
    for (name, text) in [
        (
            "attachments",
            include_str!("../../src/commands/attachments.rs"),
        ),
        (
            "flat_parts",
            include_str!("../../src/commands/flat_parts.rs"),
        ),
    ] {
        assert!(
            !text.contains("telemetry::command") && !text.contains("Operation::start"),
            "{name} opens a span beside the wrapper"
        );
    }
    // The commands that had a span keep it, in the dispatch.
    let main = include_str!("../../src/lib.rs");
    for operation in [
        "clyote.ops.export",
        "clyote.ops.clean",
        "clyote.ops.history",
        "clyote.ops.iceberg",
        "clyote.ops.repartition",
    ] {
        assert!(
            main.contains(&format!("telemetry::command(\"{operation}\"")),
            "{operation}"
        );
    }
}

/// The grammar of `clyote` is proven on the golden of this surface, so the golden lists the
/// commands the parser shows, whatever the features of the build.
#[test]
fn the_golden_lists_the_commands_the_parser_shows() {
    let tree = clyote_runtime::help::verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
        .unwrap_or_else(|errors| panic!("{}", errors.join("\n")));
    let golden: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/help/clyote-ops-help.golden.json"))
            .expect("the golden parses");
    let listed: Vec<Vec<String>> = golden["commands"]
        .as_array()
        .expect("commands")
        .iter()
        .map(|command| serde_json::from_value(command["path"].clone()).expect("a path"))
        .collect();
    let shown: Vec<Vec<String>> = tree
        .commands
        .into_iter()
        .map(|command| command.path)
        .collect();
    assert_eq!(shown, listed);
}

#[test]
fn print_the_tree_for_the_golden() {
    let tree = clyote_runtime::help::build_tree(
        &<Cli as clap::CommandFactory>::command(),
        COMMAND_ANNOTATIONS,
    )
    .unwrap_or_else(|errors| panic!("{}", errors.join("\n")));
    panic!(
        "GOLDEN-ops>>>{}<<<GOLDEN-ops",
        serde_json::to_string(&tree).expect("a tree serializes")
    );
}
