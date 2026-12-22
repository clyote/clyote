//! Integration tests for `clyote transform help`, `help <path>`, `help --json`, golden snapshot,
//! and usage refusals naming the help path.
use std::process::{Command, Output};

use serde_json::Value;

fn transform(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_clyote-transform"))
        .args(args)
        .output()
        .expect("clyote transform binary runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr(output: &Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

#[test]
fn u14_t24_transform_help_text_and_refusals() {
    let via_help = transform(&["help"]);
    assert_eq!(via_help.status.code(), Some(0), "{}", stderr(&via_help));
    let via_flag = transform(&["--help"]);
    assert_eq!(via_flag.status.code(), Some(0));
    assert_eq!(stdout(&via_help), stdout(&via_flag));

    // What runs a stage is the child of a verb of `clyote`: help names none of them.
    for child in ["run", "develop", "sample", "validate", "describe"] {
        let refused = transform(&["help", child]);
        assert_eq!(refused.status.code(), Some(64), "{child}");
    }

    let missing_arg = transform(&["develop"]);
    assert_eq!(missing_arg.status.code(), Some(64));

    let json_err = transform(&["--json", "develop"]);
    assert_eq!(json_err.status.code(), Some(64));
    let parsed: Value = serde_json::from_str(&stderr(&json_err)).expect("JSON error");
    assert!(parsed["help"].is_array(), "{parsed}");

    let bash = transform(&["completions", "bash"]);
    assert_eq!(bash.status.code(), Some(0));
    let bash_out = stdout(&bash);
    for top in ["completions", "help"] {
        assert!(
            bash_out.contains(top),
            "completions missing `{top}`: {bash_out}"
        );
    }
}

#[test]
fn u14_t25_transform_golden_help_json() {
    let output = transform(&["help", "--json"]);
    assert_eq!(output.status.code(), Some(0), "{}", stderr(&output));
    let actual: Value = serde_json::from_str(&stdout(&output)).expect("valid JSON");
    assert_eq!(actual["schema_version"], 1);
    assert_eq!(actual["binary"], "clyote transform");
    assert_eq!(actual["version"], env!("CARGO_PKG_VERSION"));

    let expected: Value =
        serde_json::from_str(include_str!("fixtures/help/transform-help.golden.json"))
            .expect("golden help JSON parses");
    assert_eq!(actual, expected);
}
