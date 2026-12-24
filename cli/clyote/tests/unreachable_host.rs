//! A host that does not answer is named, with the kind of the failure, by `sample`, `check`,
//! `run` and `detect pagination`, and nothing else of the address is printed.

use std::path::Path;
use std::process::{Command, Stdio};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

#[test]
fn an_unreachable_host_is_named_and_the_path_and_query_are_not() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("unreachable-host-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let write = |relative: &str, text: &str| {
        let path = dir.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    };
    write(
        "manifests/down/manifest.yaml",
        "api_version: clyote/v1
kind: manifest
id: down
version: 0.1.0
base_url: https://nothing-here.invalid/private-path/
check: {stream_names: [items]}
streams:
  - name: items
    path: items
    records_path: []
    schema: {type: object, properties: {id: {type: integer}}}
",
    );
    // No wait budget: the first retry is refused, and the test does not wait.
    write(
        "pipelines/down/pipeline.yaml",
        "api_version: clyote/v1
kind: pipeline
id: down
source:
  manifest: down
destination:
  manifest: local
  config:
    path: data
    format: jsonl
output:
  write_mode: append
limits:
  max_retry_delay_seconds: 0
streams:
  - name: items
    sync_mode: full_refresh
",
    );
    for args in [
        &["sample", "down"][..],
        &["check", "down"],
        &["run", "down"],
        &["detect", "pagination", "down"],
    ] {
        let output = Command::new(BINARY)
            .args(args)
            .current_dir(&dir)
            .stdin(Stdio::null())
            .output()
            .expect("the command runs");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(!output.status.success(), "{args:?}: {text}");
        assert!(
            text.contains("Nothing answers at nothing-here.invalid: the name was not found."),
            "{args:?}: {text}"
        );
        assert!(!text.contains("private-path"), "{args:?}: {text}");
        assert!(
            !text.contains("Raise limits.max_retry_delay_seconds"),
            "{args:?}: {text}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
