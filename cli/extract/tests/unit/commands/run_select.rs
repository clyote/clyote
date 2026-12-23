use std::ffi::OsString;

use super::other_arguments;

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
