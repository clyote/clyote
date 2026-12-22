//! Process-level coverage of the shared command-line exit contract.
use std::process::Command;

#[test]
fn help_succeeds_and_invalid_arguments_are_usage_errors() {
    for (args, expected) in [(&["--help"][..], 0), (&["--definitely-invalid"][..], 64)] {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(expected), "{args:?}");
        if expected == 0 {
            assert!(!output.stdout.is_empty());
        } else {
            assert!(!output.stderr.is_empty());
        }
    }
}

#[test]
fn invalid_log_level_exits_with_not_started_and_writes_to_stderr() {
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
        .args(["--log-level", "invalid", "--json", "clean", "--help"])
        .output()
        .unwrap();
    // --help short-circuits in clap; test with a real subcommand invocation
    let _ = output;

    let output = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
        .args(["--log-level", "invalid", "--json", "clean"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty(), "stdout must stay empty on error");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("CLY-LOG-LEVEL-INVALID"),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn completions_and_quiet_flag_work() {
    for shell in ["bash", "zsh", "fish"] {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
            .args(["--quiet", "completions", shell])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(0), "shell={shell}");
        assert!(!output.stdout.is_empty(), "shell={shell}");
    }
    let bad = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
        .args(["completions", "powershell"])
        .output()
        .unwrap();
    assert_eq!(bad.status.code(), Some(64));
}
