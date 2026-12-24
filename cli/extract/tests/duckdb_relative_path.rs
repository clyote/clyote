//! A relative DuckDB `path` follows the Pipeline's folder, for the destination and for the source,
//! whatever folder the command runs from. A database an earlier build made in the current folder is
//! named and not replaced by an empty one.
#![cfg(all(feature = "duckdb", feature = "files", feature = "localfs"))]

use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};

struct Bundle(PathBuf);

impl Bundle {
    fn new() -> Self {
        static MADE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let made = MADE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "clyote-duckdb-relative-{}-{made}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("elsewhere")).unwrap();
        let bundle = Self(dir.canonicalize().unwrap());
        bundle.write("in/first.csv", "id,name\n1,ada\n2,grace\n");
        bundle.write(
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
                bundle.0.display()
            ),
        );
        bundle.write(
            "pipelines/users/pipeline.yaml",
            "api_version: clyote/v1
kind: pipeline
id: users
source:
  manifest: users
destination:
  manifest: duckdb
  config:
    path: users.duckdb
streams:
  - name: users
    sync_mode: incremental
output:
  write_mode: append
",
        );
        bundle.write(
            "manifests/duckdb/manifest.yaml",
            "api_version: clyote/v1\nkind: duckdb\n",
        );
        bundle.write(
            "pipelines/back/pipeline.yaml",
            "api_version: clyote/v1
kind: pipeline
id: back
source:
  manifest: duckdb
  config:
    path: ../users/users.duckdb
destination:
  manifest: local
  config:
    path: data
    format: jsonl
streams:
  - name: clyote_users
    sync_mode: full_refresh
    columns: [id, name]
output:
  write_mode: overwrite
  schema:
    type: object
    properties:
      id: { type: integer }
      name: { type: string }
",
        );
        bundle
    }

    fn write(&self, relative: &str, text: &str) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn run(&self, folder: &Path, pipeline: &str) -> Output {
        self.command(folder, &["run"], pipeline)
    }

    fn command(&self, folder: &Path, words: &[&str], pipeline: &str) -> Output {
        Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(words)
            .arg(self.0.join(pipeline))
            .current_dir(folder)
            .env("HOME", &self.0)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove(clyote_core::product::env::CONFIG_DIR)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn exits(output: &Output, code: i32) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert_eq!(output.status.code(), Some(code), "{stderr}");
    stderr
}

#[test]
fn a_relative_database_follows_the_pipelines_folder() {
    let bundle = Bundle::new();
    let root = bundle.0.clone();
    let elsewhere = root.join("elsewhere");
    let own = root.join("pipelines/users/users.duckdb");
    exits(&bundle.run(&elsewhere, "pipelines/users/pipeline.yaml"), 0);
    assert!(own.is_file());
    assert!(!elsewhere.join("users.duckdb").exists());
    exits(&bundle.run(&root, "pipelines/users/pipeline.yaml"), 0);
    assert!(!root.join("users.duckdb").exists());
    // The DuckDB source reads the same file from any folder.
    exits(&bundle.run(&elsewhere, "pipelines/back/pipeline.yaml"), 0);
    exits(&bundle.run(&root, "pipelines/back/pipeline.yaml"), 0);

    // As an earlier build left it: the database in the current folder, none beside the Pipeline.
    let left = root.join("users.duckdb");
    std::fs::rename(&own, &left).unwrap();
    // A command that only inspects may be the first one after an update: it says the same.
    for words in [
        &["run"][..],
        &["status"],
        &["list", "runs"],
        &["show", "state"],
    ] {
        let output = bundle.command(&root, words, "pipelines/users/pipeline.yaml");
        let stderr = exits(&output, 2);
        assert!(
            stderr.contains("CLY-DUCKDB-PATH-ELSEWHERE"),
            "{words:?}: {stderr}"
        );
        for place in [&own, &left] {
            assert!(
                stderr.contains(&place.display().to_string()),
                "{words:?}: {stderr}"
            );
        }
    }
    assert!(!own.exists(), "nothing was made beside the Pipeline");
    // Moved, it goes on where it was.
    std::fs::rename(&left, &own).unwrap();
    exits(&bundle.run(&root, "pipelines/users/pipeline.yaml"), 0);
}

/// `clyote run users 2>&1 | head -1`: the reader takes one line and leaves. The run goes on to its
/// end, and the next one finds no lease held.
#[test]
fn a_reader_that_leaves_standard_error_does_not_stop_a_run() {
    let bundle = Bundle::new();
    let root = bundle.0.clone();
    for _ in 0..2 {
        let mut child = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .arg("run")
            .arg(root.join("pipelines/users/pipeline.yaml"))
            .current_dir(&root)
            .env("HOME", &root)
            .env_remove("XDG_CONFIG_HOME")
            .env_remove(clyote_core::product::env::CONFIG_DIR)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        drop(child.stderr.take());
        assert_eq!(child.wait().unwrap().code(), Some(0));
    }
    assert!(root.join("pipelines/users/users.duckdb").is_file());
}

#[test]
fn a_source_names_the_database_file_or_the_table_that_is_not_there() {
    let bundle = Bundle::new();
    let root = bundle.0.clone();
    let back = std::fs::read_to_string(root.join("pipelines/back/pipeline.yaml")).unwrap();
    // Before any run of `users` there is no database file at all.
    let stderr = exits(&bundle.run(&root, "pipelines/back/pipeline.yaml"), 3);
    assert!(stderr.contains("CLY-DUCKDB-SOURCE-FILE"), "{stderr}");
    assert!(stderr.contains("users.duckdb is not there"), "{stderr}");
    exits(&bundle.run(&root, "pipelines/users/pipeline.yaml"), 0);
    bundle.write(
        "pipelines/back/pipeline.yaml",
        &back.replace("name: clyote_users", "name: clyote_nothing"),
    );
    let output = bundle.run(&root, "pipelines/back/pipeline.yaml");
    assert!(!output.status.success());
    let said = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(said.contains("CLY-DUCKDB-SOURCE-TABLE-MISSING"), "{said}");
    assert!(!said.contains("CLY-SOURCE-HTTP"), "{said}");
}
