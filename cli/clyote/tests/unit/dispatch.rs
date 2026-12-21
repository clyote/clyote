//! The choice of a command surface from the arguments, without running one.
use std::ffi::OsString;

use super::{LINKED, OWN, Route, route};
use clyote_runtime::companion::forward::FORWARDED;

fn args(words: &[&str]) -> Vec<OsString> {
    words.iter().map(OsString::from).collect()
}

fn routed(words: &[&str], held: &[&str], overridden: &[&str]) -> Route {
    route(
        args(words),
        |word| held.contains(&word),
        |tool| overridden.contains(&tool.bin_env),
    )
}

const ALL: [&str; 4] = ["transform", "enrich", "ops", "mcp"];

#[test]
fn the_name_the_program_runs_under_selects_a_surface() {
    for (word, tool) in FORWARDED {
        let program = format!(
            "/usr/local/bin/{}{}",
            tool.name,
            std::env::consts::EXE_SUFFIX
        );
        // Held or not, and whatever the variables say: the name asks for that surface.
        for held in [&ALL[..], &[]] {
            assert_eq!(
                routed(&[&program, "--version"], held, &[tool.bin_env]),
                Route::Surface(word, args(&[&program, "--version"])),
                "{program}"
            );
        }
    }
    for program in [
        "clyote",
        "/opt/clyote-extract",
        "clyote-opsx",
        "my-clyote-ops",
        "",
    ] {
        assert_eq!(
            routed(&[program, "run"], &ALL, &[]),
            Route::Extract(args(&[program, "run"])),
            "{program}"
        );
    }
}

#[test]
fn a_word_runs_the_surface_this_build_holds_with_the_word_taken_out() {
    for (word, _) in FORWARDED {
        assert_eq!(
            routed(&["clyote", word, "--json", word], &ALL, &[]),
            Route::Surface(word, args(&["clyote", "--json", word])),
            "{word}"
        );
    }
}

#[test]
fn a_word_left_out_or_overridden_goes_to_extract_and_load_unchanged() {
    for (word, tool) in FORWARDED {
        let line = ["clyote", word, "help"];
        assert_eq!(
            routed(&line, &[], &[]),
            Route::Extract(args(&line)),
            "{word}"
        );
        assert_eq!(
            routed(&line, &ALL, &[tool.bin_env]),
            Route::Extract(args(&line)),
            "{word}"
        );
    }
}

#[test]
fn only_the_first_argument_is_a_word() {
    for line in [
        &["clyote"][..],
        &["clyote", "--json", "ops"],
        &["clyote", "help", "ops"],
        &["clyote", "run"],
    ] {
        assert_eq!(
            routed(line, &ALL, &[]),
            Route::Extract(args(line)),
            "{line:?}"
        );
    }
    assert_eq!(routed(&[], &ALL, &[]), Route::Extract(Vec::new()));
}

#[test]
fn the_surfaces_declared_as_held_are_the_linked_ones_and_clyote() {
    let linked: Vec<&str> = LINKED.iter().map(|(word, _)| *word).collect();
    let held: Vec<&str> = FORWARDED
        .iter()
        .filter(|(_, tool)| OWN.contains(&tool.name))
        .map(|&(word, _)| word)
        .collect();
    assert_eq!(linked, held);
    assert_eq!(OWN.first(), Some(&"clyote"));
    assert_eq!(OWN.len(), linked.len() + 1);
    for (word, feature) in [
        ("transform", cfg!(feature = "transform")),
        ("enrich", cfg!(feature = "enrich")),
        ("ops", cfg!(feature = "ops")),
        ("mcp", cfg!(feature = "mcp")),
    ] {
        assert_eq!(linked.contains(&word), feature, "{word}");
    }
}
