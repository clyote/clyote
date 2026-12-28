//! The telemetry table of `clyote enrich`: every visible command is covered once, by the wrapper,
//! by its own span, or by none, and the wrapper names the command it observes.
use std::ffi::OsString;

use clap::CommandFactory;
use clyote_runtime::telemetry::{
    CommandTelemetry, invoked_path, paths_where, telemetry_of, verify_table,
};

use super::{COMMAND_ANNOTATIONS, COMMAND_TELEMETRY, Cli, INTERNAL};

fn selected(words: &[&str]) -> Option<&'static CommandTelemetry> {
    let args: Vec<OsString> = words.iter().map(OsString::from).collect();
    telemetry_of(COMMAND_TELEMETRY, &invoked_path(Cli::command(), &args))
}

fn observed_as(operation: &'static str, start_failure_class: &'static str) -> CommandTelemetry {
    CommandTelemetry::Observed {
        operation,
        start_failure_class,
    }
}

#[test]
fn every_visible_command_has_exactly_one_telemetry_entry() {
    let visible: Vec<_> = COMMAND_TELEMETRY
        .iter()
        .filter(|(path, _)| !INTERNAL.contains(&path[0]))
        .copied()
        .collect();
    verify_table("clyote.enrich", COMMAND_ANNOTATIONS, &visible)
        .unwrap_or_else(|errors| panic!("clyote enrich telemetry drifted:\n{}", errors.join("\n")));
}

#[test]
fn only_run_plan_and_eval_keep_their_own_span_and_two_commands_only_print() {
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| *telemetry
            == CommandTelemetry::Own),
        ["eval pipeline", "plan", "run"]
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
            "describe",
            "ledger release",
            "status",
            "taxonomy approve pipeline",
            "taxonomy drift pipeline",
            "taxonomy propose pipeline",
            "validate"
        ]
    );
}

#[test]
fn the_wrapper_observes_the_command_clap_selects() {
    assert_eq!(
        selected(&[
            "clyote-enrich",
            "--json",
            "validate",
            "--pipeline",
            "p.yaml"
        ]),
        Some(&observed_as("clyote.enrich.validate", "validation"))
    );
    assert_eq!(
        selected(&["clyote-enrich", "status", "--pipeline", "p.yaml"]),
        Some(&observed_as("clyote.enrich.status", "other"))
    );
    assert_eq!(
        selected(&["clyote-enrich", "ledger", "release", "--entry", "e1"]),
        Some(&observed_as("clyote.enrich.ledger.release", "other"))
    );
    assert_eq!(
        selected(&["clyote-enrich", "taxonomy", "drift", "pipeline"]),
        Some(&observed_as("clyote.enrich.taxonomy.drift", "other"))
    );
    assert_eq!(
        selected(&[
            "clyote-enrich",
            "taxonomy",
            "approve",
            "pipeline",
            "--draft",
            "d.yaml",
            "--by",
            "me"
        ]),
        Some(&observed_as("clyote.enrich.taxonomy.approve", "other"))
    );
    assert_eq!(
        selected(&["clyote-enrich", "eval", "pipeline", "--help"]),
        None,
        "help output is not a command"
    );
    assert_eq!(
        selected(&["clyote-enrich", "plan", "--pipeline", "p.yaml"]),
        Some(&CommandTelemetry::Own)
    );
    assert_eq!(selected(&["clyote-enrich", "no-such-command"]), None);
}

#[test]
fn an_observed_command_does_not_open_a_span_of_its_own() {
    // The wrapper counts the command once; a second span or count in the command would double it.
    for (name, text) in [
        ("status", include_str!("../../src/status.rs")),
        ("validate", include_str!("../../src/validate.rs")),
        ("describe", include_str!("../../src/describe.rs")),
        ("cache_prune", include_str!("../../src/cache_prune.rs")),
        ("ledger", include_str!("../../src/ledger.rs")),
        ("taxonomy", include_str!("../../src/taxonomy.rs")),
    ] {
        assert!(
            !text.contains("telemetry::command") && !text.contains("Operation::start"),
            "{name} opens a span beside the wrapper"
        );
    }
    // `run`, `plan` and `eval` keep theirs, in the dispatch.
    let main = include_str!("../../src/app.rs");
    for operation in [
        "clyote.enrich.run",
        "clyote.enrich.plan",
        "clyote.enrich.eval",
        "clyote.enrich.cache.prune",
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
        serde_json::from_str(include_str!("../fixtures/help/enrich-help.golden.json"))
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
        "GOLDEN-enrich>>>{}<<<GOLDEN-enrich",
        serde_json::to_string(&tree).expect("a tree serializes")
    );
}
