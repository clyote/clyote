//! The telemetry table of `clyote`: every visible command is covered once, by the wrapper, by its
//! own telemetry, or by none, and the wrapper names the command it observes.
use std::ffi::OsString;

use clyote_runtime::result::START_FAILURE_CLASSES;

use crate::{COMMAND_ANNOTATIONS, COMMAND_TELEMETRY, CommandTelemetry, invoked_path, telemetry_of};

fn args(words: &[&str]) -> Vec<OsString> {
    words.iter().map(OsString::from).collect()
}

fn leaves(wanted: impl Fn(&CommandTelemetry) -> bool) -> Vec<String> {
    let mut found: Vec<String> = COMMAND_TELEMETRY
        .iter()
        .filter(|(_, telemetry)| wanted(telemetry))
        .map(|(path, _)| path.join(" "))
        .collect();
    found.sort();
    found
}

#[test]
fn every_visible_command_has_exactly_one_telemetry_entry() {
    let mut annotated: Vec<String> = COMMAND_ANNOTATIONS
        .iter()
        .map(|annotation| annotation.path.join(" "))
        .collect();
    annotated.sort();
    // `sample` is taken and not listed, and tells what it told before.
    let mut covered: Vec<String> = COMMAND_TELEMETRY
        .iter()
        .filter(|(path, _)| path.first() != Some(&"sample"))
        .map(|(path, _)| path.join(" "))
        .collect();
    covered.sort();
    assert_eq!(covered, annotated);
}

#[test]
fn an_observed_command_is_named_by_its_path_with_a_closed_class() {
    for (path, telemetry) in COMMAND_TELEMETRY {
        if let CommandTelemetry::Observed {
            operation,
            start_failure_class,
        } = telemetry
        {
            // `source` was `manifest`, and an operation keeps the name it had: `validate` had
            // one for each kind.
            let expected = match path {
                ["validate", "source"] => "clyote.validate.manifest".to_owned(),
                ["validate", kind] => format!("clyote.validate.{kind}"),
                _ => clyote_runtime::telemetry::operation_name("clyote", path)
                    .replace(".source", ".manifest"),
            };
            assert_eq!(*operation, expected);
            assert!(
                START_FAILURE_CLASSES.contains(start_failure_class),
                "{operation}: {start_failure_class}"
            );
        }
    }
}

#[test]
fn only_the_commands_with_their_own_telemetry_or_none_are_left_out() {
    assert_eq!(
        leaves(|telemetry| *telemetry == CommandTelemetry::Own),
        [
            "run pipeline",
            "run source",
            "serve pipeline",
            "serve project"
        ]
    );
    assert_eq!(
        leaves(|telemetry| *telemetry == CommandTelemetry::Skipped),
        [
            "completions",
            "enrich",
            "explain",
            "export pipeline",
            "export source",
            "help",
            "mcp",
            "ops",
            "query pipeline",
            "query source"
        ]
    );
    // Every other visible leaf is observed: all but the four own and the ten skipped (those
    // that hand the process to another surface, which does its own telemetry, among them). The
    // two commands of the hidden `sample` are observed too.
    let observed = leaves(|telemetry| matches!(telemetry, CommandTelemetry::Observed { .. }));
    assert_eq!(observed.len(), COMMAND_ANNOTATIONS.len() + 2 - 14);
}

#[test]
fn a_command_with_its_own_telemetry_is_not_started_a_second_time() {
    // `repair` used to start the process telemetry and a span of its own; the wrapper does both
    // now, so a second start would count every repair twice.
    let repair = include_str!("../../src/commands/repair.rs");
    assert!(!repair.contains("ProcessTelemetry"));
    assert!(!repair.contains("telemetry::command"));
    // `create manifest --from-registry` keeps its own, and the wrapper leaves it out.
    let source = include_str!("../../src/commands/source.rs");
    assert!(source.contains("ProcessTelemetry::from_environment"));
    // No other command module starts the providers.
    for (name, text) in [
        ("inspect", include_str!("../../src/commands/inspect.rs")),
        ("status", include_str!("../../src/commands/status.rs")),
        (
            "state_show",
            include_str!("../../src/commands/state_show.rs"),
        ),
        ("validate", include_str!("../../src/commands/validate.rs")),
        ("discover", include_str!("../../src/commands/discover.rs")),
        ("read", include_str!("../../src/commands/read.rs")),
    ] {
        assert!(
            !text.contains("ProcessTelemetry") && !text.contains("telemetry::command"),
            "{name} starts its own telemetry beside the wrapper"
        );
    }
}

#[test]
fn the_invoked_command_is_the_one_clap_selects() {
    let path = |words: &[&str]| invoked_path(&args(words));
    assert_eq!(path(&["clyote", "validate"]), ["validate"]);
    assert_eq!(
        path(&["clyote", "--json", "validate", "--pipeline", "p.yaml"]),
        ["validate"]
    );
    assert_eq!(
        path(&[
            "clyote",
            "show",
            "state",
            "pipeline",
            "--pipeline",
            "p.yaml"
        ]),
        ["show", "state", "pipeline"]
    );
    assert_eq!(
        path(&["clyote", "list", "repairs", "pipeline"]),
        ["list", "repairs", "pipeline"]
    );
    assert!(path(&["clyote", "no-such-command"]).is_empty());

    let named = |words: &[&str]| telemetry_of(&invoked_path(&args(words)));
    assert_eq!(
        named(&["clyote", "validate"]),
        Some(&CommandTelemetry::Observed {
            operation: "clyote.validate",
            start_failure_class: "validation",
        })
    );
    assert_eq!(
        named(&[
            "clyote",
            "show",
            "state",
            "pipeline",
            "--pipeline",
            "p.yaml"
        ]),
        Some(&CommandTelemetry::Observed {
            operation: "clyote.show.state",
            start_failure_class: "other",
        })
    );
    // An old name is no command at all.
    assert_eq!(named(&["clyote", "history", "--anything"]), None);
}
