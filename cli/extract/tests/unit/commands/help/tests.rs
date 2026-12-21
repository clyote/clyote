use clap::CommandFactory;
use clyote_runtime::help::{top_level_subcommands, verify_tree};

use crate::{COMMAND_ANNOTATIONS, Cli};

#[test]
fn u12_t19_clap_tree_and_json_tree_have_no_drift() {
    let cmd = Cli::command();
    let tree = verify_tree(&cmd, COMMAND_ANNOTATIONS).unwrap_or_else(|errors| {
        panic!("help tree drifted from Clap parser:\n{}", errors.join("\n"))
    });

    assert_eq!(tree.binary, "clyote");
    assert_eq!(tree.schema_version, 1);

    // Every visible top-level subcommand is present in completions, and hidden stubs are absent.
    let completions = top_level_subcommands(&cmd);
    assert!(completions.contains(&"destination".to_owned()));
    assert!(completions.contains(&"inspect".to_owned()));
    assert!(completions.contains(&"help".to_owned()));
    for hidden in ["history", "gc", "repartition", "attachments"] {
        assert!(!completions.iter().any(|name| name == hidden));
    }
    // The four commands that start the executable of the same release beside `clyote` are listed.
    for forwarded in ["transform", "enrich", "ops", "mcp"] {
        assert!(
            completions.iter().any(|name| name == forwarded),
            "{forwarded}"
        );
    }
}

#[test]
fn u12_t19_missing_annotation_fails_drift_check() {
    let cmd = Cli::command();
    let err = verify_tree(&cmd, &COMMAND_ANNOTATIONS[..COMMAND_ANNOTATIONS.len() - 1])
        .expect_err("omitting an annotation must fail the drift check");
    assert!(
        err.iter()
            .any(|msg| msg.contains("missing annotation for command `help`")),
        "{err:?}"
    );
}

#[test]
fn every_visible_command_has_one_group_and_a_line_of_at_most_80_columns() {
    let command = crate::Cli::command();
    let grouped: Vec<&str> = crate::HELP_GROUPS
        .iter()
        .flat_map(|(_, names)| names.iter().copied())
        .collect();
    let mut sorted = grouped.clone();
    sorted.sort_unstable();
    let mut visible: Vec<&str> = command
        .get_subcommands()
        .filter(|sub| !sub.is_hide_set())
        .map(clap::Command::get_name)
        .collect();
    visible.sort_unstable();
    assert_eq!(sorted, visible);

    let printed = command.clone().render_help().to_string();
    for name in grouped {
        let line = printed
            .lines()
            .find(|line| line.split_whitespace().next() == Some(name))
            .unwrap_or_else(|| panic!("{name} is not listed:\n{printed}"));
        assert!(line.chars().count() <= 80, "{line}");
    }
}
