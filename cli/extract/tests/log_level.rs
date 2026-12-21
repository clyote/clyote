//! `--log-level` and `CLYOTE_LOG_LEVEL`: an invalid level stops the binary before any other effect,
//! with `CLY-LOG-LEVEL-INVALID` on stderr and exit code `2`.

use std::process::{Command, Output};

fn clyote() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_clyote-extract"));
    command.env_remove("CLYOTE_LOG_LEVEL");
    command
}

fn assert_refused(output: &Output) {
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty(), "no output before the refusal");
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).trim(),
        "CLY-LOG-LEVEL-INVALID"
    );
}

#[test]
fn an_invalid_flag_is_refused_before_any_effect() {
    let output = clyote()
        .args(["--log-level", "loud", "validate"])
        .output()
        .unwrap();
    assert_refused(&output);
}

#[test]
fn an_invalid_variable_is_refused_before_any_effect() {
    let output = clyote()
        .env("CLYOTE_LOG_LEVEL", "loud")
        .arg("validate")
        .output()
        .unwrap();
    assert_refused(&output);
}
