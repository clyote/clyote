use std::path::{Path, PathBuf};

use super::{Answer, Console, held_in, kept_bundle};

/// A folder of one test, removed with it.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("clyote-kept-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn write(&self, relative: &str, contents: &str) -> PathBuf {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn the_sample_of_a_bucket_pipeline_keeps_the_files_its_readers_load() {
    let scratch = Scratch::new("bundle");
    // As the objects of a bundle are brought to this machine.
    let pipeline = scratch.write("copy/_clyote/config/pipelines/orders.yaml", "as written\n");
    scratch.write(
        "copy/_clyote/config/manifests/inbox/manifest.yaml",
        "manifest\n",
    );
    scratch.write("copy/_clyote/config/product.lock", "lock\n");
    let folder = scratch.0.join("sample");
    let address = "gs://configs/_clyote/config/pipelines/orders.yaml";

    let (held, beside) = kept_bundle(&pipeline, address, &folder).unwrap();

    assert_eq!(held, folder.join("project/pipelines/orders.yaml"));
    assert_eq!(held, held_in(&folder, address));
    assert_eq!(
        beside,
        [
            (
                folder.join("project/manifests/inbox/manifest.yaml"),
                b"manifest\n".to_vec()
            ),
            (folder.join("project/product.lock"), b"lock\n".to_vec()),
        ]
    );
}

#[test]
fn a_bucket_address_says_where_its_sample_holds_the_pipeline() {
    let folder = Path::new("/sample");
    assert_eq!(
        held_in(folder, "s3://bucket/a/pipelines/orders/pipeline.yaml"),
        Path::new("/sample/project/pipelines/orders/pipeline.yaml")
    );
    // The nearest `pipelines` folder is the one of the bundle.
    assert_eq!(
        held_in(folder, "az://bucket/pipelines/x/../pipelines/orders.yaml"),
        Path::new("/sample/project/pipelines/orders.yaml")
    );
}

/// What `run --sample` keeps of a bucket Pipeline is read with nothing of the copy left.
#[cfg(all(feature = "files", feature = "localfs"))]
#[test]
fn the_kept_pipeline_of_a_bucket_loads_after_its_copy_is_gone() {
    use clyote_runtime::samples::{self as area, Key, Place, Record};

    let scratch = Scratch::new("loads");
    let written = "api_version: clyote/v1
kind: pipeline
id: orders
source:
  manifest: inbox
destination:
  manifest: local
  config:
    path: /nowhere
    format: parquet
streams:
  - name: orders
output:
  write_mode: append
  schema:
    type: object
    properties:
      id: {type: integer}
";
    let pipeline = scratch.write("copy/_clyote/config/pipelines/orders.yaml", written);
    scratch.write(
        "copy/_clyote/config/manifests/inbox/manifest.yaml",
        &format!(
            "api_version: clyote/v1\nkind: files\nformat: jsonl\nstreams:\n  - name: orders\n    path: file://{}/\n",
            scratch.0.join("inbox").display()
        ),
    );
    let address = "gs://configs/_clyote/config/pipelines/orders.yaml";
    let place = Place {
        root: scratch.0.join(".clyote/samples"),
        keep_days: 7,
    };
    let key = Key::Config {
        location: address.to_owned(),
        id: "orders".to_owned(),
    };
    let writing = area::begin(&place, &key).unwrap();
    let folder = writing.folder().to_path_buf();
    let document = clyote_core::parse_config_yaml(written.as_bytes()).unwrap();
    let derived = super::derive::derive(&document, &writing.store(), false).unwrap();
    let bytes = serde_json::to_vec(&derived.document).unwrap();
    let (held, beside) = kept_bundle(&pipeline, address, &folder).unwrap();
    writing.write_documents(&held, &bytes, &beside).unwrap();
    let record = Record {
        read_at: chrono::Utc::now(),
        ..Record::default()
    };
    writing.finish(record).unwrap();
    std::fs::remove_dir_all(scratch.0.join("copy")).unwrap();

    let _opened = area::open(&folder, Some(&held)).unwrap();
    crate::commands::load_selected_pipeline(Some(&held)).unwrap();
}

/// The diagnostics of a run are text with line breaks of its own: held, they stay between the
/// lines they were said between.
#[test]
fn what_a_run_says_is_held_in_its_order() {
    let mut answer = Answer {
        held: false,
        errors_held: true,
        lines: Vec::new(),
        errors: String::new(),
    };
    answer.err("configuration_invalid");
    answer.err_raw("CLY-ONE at /source\n  what to do\n");
    answer.err("the end");
    assert_eq!(
        answer.errors,
        "configuration_invalid\nCLY-ONE at /source\n  what to do\nthe end\n"
    );
}
