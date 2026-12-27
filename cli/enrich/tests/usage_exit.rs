//! Process-level coverage of the shared command-line exit contract.
use std::process::Command;

#[test]
fn help_succeeds_and_invalid_arguments_are_usage_errors() {
    for (args, expected) in [(&["--help"][..], 0), (&["--definitely-invalid"][..], 64)] {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-enrich"))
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
fn machine_version_reports_product_and_release() {
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-enrich"))
        .args(["--version", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        serde_json::json!({"product": "clyote enrich", "version": env!("CARGO_PKG_VERSION")})
    );
}

#[test]
fn a_run_asked_to_work_in_what_is_not_a_sample_does_not_start() {
    let output = Command::new(env!("CARGO_BIN_EXE_clyote-enrich"))
        .args(["run", "--pipeline", "pipeline.yaml"])
        .args(["--sample-folder", "not-a-sample"])
        .env_remove("CLYOTE_PIPELINE_CONFIG_SHA256")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    let said = String::from_utf8_lossy(&output.stderr);
    assert!(said.contains("CLY-SAMPLE-UNSAFE"), "{said}");
}
