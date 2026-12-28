//! No tracked text teaches a command in a former form: `dev/scripts/check-command-forms.py` reads
//! the files, and names each line that does.

use std::path::Path;
use std::process::Command;

#[test]
fn no_tracked_text_teaches_a_former_command_form() {
    let output = Command::new("python3")
        .arg("dev/scripts/check-command-forms.py")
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
