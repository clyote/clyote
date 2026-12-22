//! The disabled GCS feature rejects maintenance before opening files or clients.
#![cfg(not(feature = "gcs"))]

use std::process::Command;

#[test]
fn repartition_refuses_before_plan_io_without_gcs() {
    let path = std::env::temp_dir().join(format!("clyote-feature-off-{}", std::process::id()));
    assert!(!path.exists());
    for action in [&["--plan", "--out"][..], &["--from-plan"][..]] {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-ops"))
            .arg("repartition")
            .args(action)
            .arg(&path)
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["code"], "CLY-COMMAND-NOT-COMPILED");
        assert!(!path.exists());
    }
}
