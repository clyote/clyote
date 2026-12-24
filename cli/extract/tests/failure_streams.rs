//! The two streams on failure. A failing command exits with the code of its row, writes the
//! diagnostic with its code on stderr, and leaves stdout empty or holding the one `--json` document:
//! a wrapper that reads only stdout never receives a diagnostic record in place of data, and one that
//! reads only stderr always finds the code. `exit_code_matrix.rs` pins the bytes of each row; this
//! table pins the rule across the main commands and fails for a command that breaks it.
//! Rows assume the default features (`http` and `gcs`) and stop before any network or cloud call.
#![cfg(all(feature = "http", feature = "gcs"))]

use std::process::{Command, Stdio};

struct Row {
    args: &'static [&'static str],
    exit: i32,
    /// The code the diagnostic on stderr names.
    code: &'static str,
}

const ROWS: &[Row] = &[
    Row {
        args: &["validate"],
        exit: 2,
        code: "CLY-VALIDATE-BUNDLE-EMPTY",
    },
    Row {
        args: &["validate", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "CLY-FILE-READ",
    },
    Row {
        args: &["sample", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "CLY-FILE-READ",
    },
    Row {
        args: &["check", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "CLY-FILE-READ",
    },
    Row {
        args: &["list", "streams", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "CLY-FILE-READ",
    },
    Row {
        args: &["sample", "--all", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "CLY-FILE-READ",
    },
    Row {
        args: &["run"],
        exit: 2,
        code: "CLY-CLI-PIPELINE-REQUIRED",
    },
    Row {
        args: &["check", "--only=destination", "--pipeline", "missing.yaml"],
        exit: 2,
        code: "CLY-FILE-READ",
    },
    Row {
        args: &["show", "run", "r", "--pipeline", "c.yaml"],
        exit: 2,
        code: "CLY-STATUS-RUN-ID-INVALID",
    },
    Row {
        args: &["reset", "state", "--pipeline", "c.yaml", "--stream", "s"],
        exit: 64,
        code: "CLY-STATE-RESET-CONFIRMATION-REQUIRED",
    },
];

fn run(args: &[&str]) -> (Option<i32>, String, String) {
    let dir = std::env::temp_dir().join(format!("clyote-failure-streams-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(args)
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run clyote");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn a_failing_command_names_its_code_on_stderr_and_keeps_stdout_for_the_json_document() {
    let mut violations = Vec::new();
    for row in ROWS {
        for json in [false, true] {
            let mut args = row.args.to_vec();
            if json {
                args.push("--json");
            }
            let (exit, stdout, stderr) = run(&args);
            if exit != Some(row.exit) {
                violations.push(format!("{args:?}: exit {exit:?}, want {}", row.exit));
            }
            if !stderr.contains(row.code) {
                violations.push(format!("{args:?}: stderr lacks {}: {stderr:?}", row.code));
            }
            if !json && !stdout.is_empty() {
                violations.push(format!(
                    "{args:?}: stdout is not empty without --json: {stdout:?}"
                ));
            }
            if json && !stdout.trim().is_empty() {
                let documents = stdout
                    .lines()
                    .filter(|line| !line.trim().is_empty())
                    .count();
                if documents != 1
                    || serde_json::from_str::<serde_json::Value>(stdout.trim()).is_err()
                {
                    violations.push(format!(
                        "{args:?}: stdout is not one JSON document: {stdout:?}"
                    ));
                }
            }
        }
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

/// Both sides of `check` load the Pipeline: what stops the load is said once.
#[test]
fn check_says_once_why_a_pipeline_does_not_load() {
    let dir = std::env::temp_dir().join(format!("clyote-check-once-{}", std::process::id()));
    let folder = dir.join("pipelines/once");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join("pipeline.yaml"),
        "api_version: clyote/v1\nkind: pipeline\nid: once\nextract:\n  source:\n    manifest: nosuch\n  destination:\n    manifest: local\n    config:\n      format: parquet\n      path: data\n  streams:\n    - name: nosuch\n      sync_mode: full_refresh\n  output:\n    write_mode: overwrite\n",
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
        .args(["check", "-s", "pipelines/once/pipeline.yaml"])
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .current_dir(&dir)
        .stdin(Stdio::null())
        .output()
        .expect("run clyote");
    std::fs::remove_dir_all(&dir).unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert_eq!(
        stderr.matches("CLY-MANIFEST-NOT-FOUND [").count(),
        1,
        "{stderr}"
    );
}
