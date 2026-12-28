use std::ffi::{OsStr, OsString};
use std::path::Path;

use super::{Chosen, one_pipeline, other_arguments, tables_for_step};

fn left(typed: &[&str]) -> Vec<String> {
    other_arguments(typed.iter().map(OsString::from))
        .into_iter()
        .map(|word| word.into_string().unwrap())
        .collect()
}

#[test]
fn each_child_gets_the_options_and_not_the_selection() {
    assert_eq!(left(&["run", "-s", "a", "b"]), ["run"]);
    assert_eq!(
        left(&["run", "-s", "a.transform", "--json", "-s", "b", "--plan"]),
        ["run", "--json", "--plan"]
    );
    assert_eq!(
        left(&[
            "--log-level",
            "debug",
            "run",
            "--select=a",
            "--max-runs",
            "3"
        ]),
        ["--log-level", "debug", "run", "--max-runs", "3"]
    );
    assert_eq!(
        left(&["run", "--all", "--yes", "--json"]),
        ["run", "--json"]
    );
}

/// Each pipeline runs in a child, and the line about a newer version is the parent's alone.
#[test]
fn a_child_of_a_run_of_several_is_told_to_say_no_update_line() {
    let chosen = Chosen {
        name: "a".to_owned(),
        path: "pipelines/a.yaml".into(),
        parts: Vec::new(),
    };
    let command = one_pipeline(Path::new("/opt/clyote"), &[OsString::from("run")], &chosen);
    let silent = command
        .get_envs()
        .find(|(name, _)| *name == OsStr::new("CLYOTE_NO_UPDATE_CHECK"));
    assert_eq!(
        silent,
        Some((OsStr::new("CLYOTE_NO_UPDATE_CHECK"), Some(OsStr::new("1"))))
    );
    let words: Vec<&OsStr> = command.get_args().collect();
    assert_eq!(words, ["run", "-s", "a"]);
}

#[test]
fn a_word_that_names_tables_is_answered_with_the_step() {
    let document = serde_json::json!({"transform": {"orders-clean": {}}});
    let said = |word, sample| tables_for_step("orders", &document, word, sample);
    assert_eq!(
        said("transformed.orders_clean", false).as_deref(),
        Some(
            "`transformed` names tables; the step is `transform`: clyote run pipeline orders.transform"
        )
    );
    assert_eq!(
        said("raw", true).as_deref(),
        Some(
            "`raw` names tables; the step is `extract`: clyote run pipeline orders.extract --sample"
        )
    );
    assert_eq!(
        said("enriched", false).as_deref(),
        Some("`enriched` names tables, and pipeline orders has no enrich stage.")
    );
    assert_eq!(said("species", false), None);
}
