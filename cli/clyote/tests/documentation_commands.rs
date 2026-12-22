//! Every `clyote ...` command and option that the documentation writes exists in this executable
//! (`dev/scripts/check-doc-commands.py`, which takes any `clyote` binary as its argument).
//! The documentation describes the executable that holds every surface, so only that build is asked.

#![cfg(all(
    feature = "transform",
    feature = "enrich",
    feature = "ops",
    feature = "mcp"
))]

use std::process::Command;

#[test]
fn every_command_the_documentation_names_exists() {
    let output = Command::new("python3")
        .arg("dev/scripts/check-doc-commands.py")
        .arg(env!("CARGO_BIN_EXE_clyote"))
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .output()
        .expect("python3 runs");
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
