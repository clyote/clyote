use std::ffi::OsString;

use super::{RENAMED, find, find_option};

fn args(words: &[&str]) -> Vec<OsString> {
    std::iter::once("clyote")
        .chain(words.iter().copied())
        .map(OsString::from)
        .collect()
}

#[test]
fn an_old_name_is_found_past_global_options_and_help() {
    for line in [
        &["pipeline", "create", "orders"][..],
        &["--json", "pipeline", "create"],
        &["--log-level", "debug", "pipeline", "create"],
        &["help", "pipeline", "create"],
    ] {
        assert_eq!(
            find(&args(line)),
            Some(("pipeline create", "create pipeline")),
            "{line:?}"
        );
    }
}

#[test]
fn the_longest_old_name_wins() {
    assert_eq!(
        find(&args(&["source", "pull", "pokeapi"])),
        Some(("source pull", "create manifest --from-registry"))
    );
    assert_eq!(find(&args(&["source"])), Some(("source", "list manifests")));
}

#[test]
fn a_command_of_this_release_is_not_an_old_name() {
    for (_, new) in RENAMED {
        let words: Vec<&str> = new.split_whitespace().collect();
        assert_eq!(find(&args(&words)), None, "{new}");
    }
    assert_eq!(find(&args(&["check", "read"])), None);
    assert_eq!(find(&args(&["run", "--pipeline", "state"])), None);
}

#[test]
fn an_old_option_is_answered_with_its_new_name() {
    let renamed = Some((
        "ops migrate --dry-run".to_owned(),
        "ops migrate --plan".to_owned(),
    ));
    for line in [
        &["ops", "migrate", "--pipeline", "p.yaml", "--dry-run"][..],
        &["--json", "ops", "migrate", "--dry-run"],
    ] {
        assert_eq!(find_option(&args(line)), renamed, "{line:?}");
    }
    assert_eq!(find_option(&args(&["ops", "migrate", "--plan"])), None);
    assert_eq!(find_option(&args(&["check", "--dry-run"])), None);
}

#[test]
fn the_option_that_applied_a_collection_is_answered_with_collect() {
    let line = ["ops", "history", "index", "orders", "--collect", "--apply"];
    assert_eq!(
        find_option(&args(&line)),
        Some((
            "ops history index --apply".to_owned(),
            "ops history index --collect".to_owned(),
        ))
    );
}

#[test]
fn help_of_a_kind_is_no_old_name() {
    for kind in super::KINDS {
        assert_eq!(find(&args(&["help", kind])), None, "{kind}");
        assert_eq!(find(&args(&["--json", "help", kind])), None, "{kind}");
    }
    assert_eq!(
        find(&args(&["destination"])),
        Some(("destination", "list destinations"))
    );
}
