//! `ops history index --remove` over a pipeline an ordinary run committed: every command after it
//! still reads the pipeline. In 0.3.0 and 0.3.1 it lowered the pointer past what the run had
//! written, and none did.

use std::path::Path;
use std::process::{Command, Stdio};

const BINARY: &str = env!("CARGO_BIN_EXE_clyote");

#[test]
fn a_pipeline_whose_run_index_is_removed_is_still_read_and_run() {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("history-index-remove-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let write = |relative: &str, text: &str| {
        let path = dir.join(relative);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("directory");
        std::fs::write(path, text).expect("write");
    };
    write("in/first.csv", "id,name\n1,ada\n2,grace\n");
    let dir = dir.canonicalize().expect("the bundle");
    write(
        "manifests/users/manifest.yaml",
        &format!(
            "api_version: clyote/v1
kind: files
format: csv
streams:
  - name: users
    path: file://{}/in/
    columns:
      - {{name: id, type: integer}}
      - {{name: name, type: string}}
",
            dir.display()
        ),
    );
    write(
        "pipelines/users/pipeline.yaml",
        "api_version: clyote/v1
kind: pipeline
id: users
source:
  manifest: users
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  write_mode: append
streams:
  - name: users
    sync_mode: full_refresh
",
    );
    let succeeds = |args: &[&str]| {
        let output = Command::new(BINARY)
            .args(args)
            .current_dir(&dir)
            .env("HOME", &dir)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove(clyote_core::product::env::CONFIG_DIR)
            .stdin(Stdio::null())
            .output()
            .expect("the binary starts");
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        assert_eq!(
            output.status.code(),
            Some(0),
            "{args:?}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stdout
    };
    succeeds(&["run", "users"]);
    let removed = succeeds(&["ops", "history", "index", "users", "--remove"]);
    assert!(removed.contains("no run index to remove"), "{removed}");
    succeeds(&["status", "users"]);
    write("in/second.csv", "id,name\n3,edsger\n");
    succeeds(&["run", "users"]);
    let exported = succeeds(&["export", "users", "--jsonl"]);
    assert!(exported.contains("edsger"), "{exported}");
    let built = succeeds(&["ops", "history", "index", "users"]);
    assert!(built.contains("no archive chain"), "{built}");
    let _ = std::fs::remove_dir_all(&dir);
}
