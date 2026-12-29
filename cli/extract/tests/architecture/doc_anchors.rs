//! Every link from one of our documents to a section of another finds it:
//! `dev/scripts/check-doc-anchors.py` reads the files, and names each link that does not.

use std::path::Path;
use std::process::Command;

#[test]
fn every_link_to_a_section_of_our_documents_finds_it() {
    let output = Command::new("python3")
        .arg("dev/scripts/check-doc-anchors.py")
        .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
        .output()
        .expect("python3 runs");
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
