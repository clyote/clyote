use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        let serial = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("clyote-remove-{}-{serial}", std::process::id()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
        path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const PLAIN: &str = "kind: pipeline\nid: orders\nsource:\n  manifest: shop\n";

fn with_stages() -> String {
    format!(
        "{PLAIN}transform:\n  # first\n  one:\n    inputs: [{{stream: orders}}]\n\n  two:\n    inputs: [{{stream: orders}}]\n# the end\n"
    )
}

#[test]
fn a_stage_leaves_with_its_lines_and_nothing_else() {
    assert_eq!(
        remove_stage(&with_stages(), "transform", "one").unwrap(),
        format!(
            "{PLAIN}transform:\n  # first\n\n  two:\n    inputs: [{{stream: orders}}]\n# the end\n"
        )
    );
    assert_eq!(
        remove_stage(&with_stages(), "transform", "two").unwrap(),
        format!(
            "{PLAIN}transform:\n  # first\n  one:\n    inputs: [{{stream: orders}}]\n\n# the end\n"
        )
    );
}

#[test]
fn the_only_stage_takes_its_key_with_it() {
    let text = format!("{PLAIN}enrich:\n  label:\n    input:\n      stream: orders\n");
    assert_eq!(remove_stage(&text, "enrich", "label").unwrap(), PLAIN);
}

/// The note names the store a stage wrote to, which removing the stage forgets.
#[test]
fn a_stage_with_a_destination_says_where_its_tables_stay() {
    let folder = TestDir::new();
    let text = format!(
        "{PLAIN}transform:\n  one:\n    inputs: [{{stream: orders}}]\n    destination:\n      manifest: gcs\n      config:\n        bucket: derived-bucket\n    output:\n      prefix: derived\n  two:\n    inputs: [{{stream: orders}}]\n"
    );
    let path = folder.write("pipeline.yaml", &text);
    let note = |id: &str| plan_stage(&path, id).unwrap().notes;
    assert_eq!(
        note("one"),
        ["Tables the stage wrote to gcs derived-bucket under derived are untouched."]
    );
    assert_eq!(
        note("two"),
        ["Tables the stage wrote at the destination are untouched."]
    );
}

#[test]
fn a_stage_written_in_flow_style_is_left_to_the_person() {
    let text = format!("{PLAIN}transform: {{one: {{}}}}\n");
    assert_eq!(remove_stage(&text, "transform", "one"), None);
    let text = format!("{PLAIN}transform:\n  one: {{inputs: []}}\n");
    assert_eq!(remove_stage(&text, "transform", "one"), None);
}

#[test]
fn a_manifest_in_use_stays_and_an_unused_one_takes_its_pin() {
    let dir = TestDir::new();
    let manifest = dir.write("manifests/shop/manifest.yaml", "kind: manifest\n");
    let notes = dir.write("manifests/shop/NOTES.md", "mine\n");
    let pipeline = dir.write("pipelines/orders/pipeline.yaml", PLAIN);
    dir.write(
        "product.lock",
        "{\"manifests\":{\"manifests/shop/manifest.yaml\":\"abc\"}}",
    );

    let Refusal(message) = plan_manifest(&dir.0, "shop").unwrap_err();
    assert!(message.contains("used by: orders"), "{message}");

    std::fs::remove_file(pipeline).unwrap();
    let removal = plan_manifest(&dir.0, "shop").unwrap();
    assert_eq!(removal.delete, vec![manifest.clone()]);
    assert_eq!(removal.kept, vec![notes.clone()]);
    carry_out(&removal).unwrap();
    assert!(!manifest.exists() && notes.exists());
    let lock = std::fs::read_to_string(dir.0.join("product.lock")).unwrap();
    assert!(!lock.contains("shop"), "{lock}");
}

#[test]
fn a_pipeline_leaves_alone_and_keeps_the_files_beside_it() {
    let dir = TestDir::new();
    let pipeline = dir.write("pipelines/orders/pipeline.yaml", PLAIN);
    let sql = dir.write("pipelines/orders/sql/one.sql", "SELECT 1\n");
    let reader = dir.write(
        "pipelines/report/pipeline.yaml",
        "kind: pipeline\nid: report\nsource:\n  manifest: shop\ntransform:\n  sum:\n    inputs: [{pipeline: orders, stream: orders}]\n",
    );
    let target = pipeline.to_str().unwrap().to_owned();

    let Refusal(message) = plan_pipeline(&dir.0, &target).unwrap_err();
    assert!(message.contains("stage sum of"), "{message}");

    std::fs::remove_file(reader).unwrap();
    let removal = plan_pipeline(&dir.0, &target).unwrap();
    assert_eq!(removal.delete, vec![pipeline.clone()]);
    carry_out(&removal).unwrap();
    assert!(!pipeline.exists() && sql.exists());
}

#[test]
fn a_stage_another_stage_reads_stays() {
    let dir = TestDir::new();
    let pipeline = dir.write(
        "pipelines/orders/pipeline.yaml",
        &format!(
            "{PLAIN}transform:\n  one:\n    inputs: [{{stream: orders}}]\nenrich:\n  label:\n    input: {{pipeline: one--orders, stream: orders}}\n"
        ),
    );
    let Refusal(message) = plan_stage(&pipeline, "one").unwrap_err();
    assert!(message.contains("remove label first"), "{message}");
    let Refusal(message) = plan_stage(&pipeline, "none").unwrap_err();
    assert!(message.contains("Its stages: one, label."), "{message}");
}

#[test]
fn a_pipeline_beside_one_that_cannot_be_read_stays() {
    let dir = TestDir::new();
    let pipeline = dir.write("pipelines/orders/pipeline.yaml", PLAIN);
    dir.write("pipelines/broken/pipeline.yaml", "source: [\n");
    let Refusal(message) = plan_pipeline(&dir.0, pipeline.to_str().unwrap()).unwrap_err();
    assert!(message.contains("broken"), "{message}");
    assert!(message.contains("cannot be read"), "{message}");
}

#[test]
fn a_manifest_whose_lock_cannot_be_read_stays() {
    let dir = TestDir::new();
    dir.write("manifests/shop/manifest.yaml", "kind: manifest\n");
    dir.write("product.lock", "{not json");
    let Refusal(message) = plan_manifest(&dir.0, "shop").unwrap_err();
    assert!(message.contains("product.lock"), "{message}");
}

/// The pin goes after the files: a removal that stops midway leaves it, and a download of the
/// manifest is still held to it.
#[test]
fn a_removal_that_stops_midway_keeps_the_pin() {
    let dir = TestDir::new();
    let manifest = dir.write("manifests/shop/manifest.yaml", "kind: manifest\n");
    let pinned = "{\"manifests\":{\"manifests/shop/manifest.yaml\":\"abc\"}}";
    dir.write("product.lock", pinned);
    let removal = plan_manifest(&dir.0, "shop").unwrap();
    std::fs::remove_file(manifest).unwrap();
    carry_out(&removal).unwrap_err();
    let lock = std::fs::read_to_string(dir.0.join("product.lock")).unwrap();
    assert_eq!(lock, pinned);
}

#[cfg(unix)]
#[test]
fn a_linked_pipeline_stays_a_link() {
    let dir = TestDir::new();
    let real = dir.write("shared/orders.yaml", &with_stages());
    let link = dir.0.join("pipeline.yaml");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let removal = plan_stage(&link, "two").unwrap();
    carry_out(&removal).unwrap();
    assert!(std::fs::symlink_metadata(&link).unwrap().is_symlink());
    assert!(!std::fs::read_to_string(&real).unwrap().contains("two:"));
}

#[test]
fn a_pipeline_written_as_one_file_reads_and_is_removed_like_one_in_a_folder() {
    let folder = TestDir::new();
    let orders = folder.write("pipelines/orders.yaml", PLAIN);
    let report = folder.write(
        "pipelines/report.yaml",
        "kind: pipeline\nid: report\nsource:\n  manifest: shop\ntransform:\n  sum:\n    inputs:\n      - pipeline: orders\n        table: orders\n",
    );
    folder.write("pipelines/notes.yaml", "note: nothing\n");
    folder.write("manifests/shop/manifest.yaml", "kind: manifest\nid: shop\n");

    let Err(refusal) = plan_pipeline(&folder.0, "orders") else {
        panic!("another pipeline reads it");
    };
    assert!(refusal.0.contains("reads orders"), "{}", refusal.0);
    let Err(refusal) = plan_manifest(&folder.0, "shop") else {
        panic!("two pipelines use it");
    };
    assert!(
        refusal.0.contains("is used by: orders, report."),
        "{}",
        refusal.0
    );

    std::fs::remove_file(report).unwrap();
    let Ok(removal) = plan_pipeline(&folder.0, "orders") else {
        panic!("nothing reads it now");
    };
    assert_eq!(removal.delete, [orders]);
    assert!(removal.folders.is_empty());
}

/// A project holding `official:shop@1.0.0`, with a file of the person beside it.
fn published(dir: &TestDir) -> Vec<PathBuf> {
    let folder = "manifests/official/shop/1.0.0";
    let files = [
        dir.write(&format!("{folder}/manifest.yaml"), "kind: manifest\n"),
        dir.write(&format!("{folder}/schedule.pb"), "a schema"),
        dir.write(
            &format!("{folder}/registry.json"),
            r#"{"schema_version":1,"sources":{"shop":{"versions":[{"version":"1.0.0","files":[
                {"path":"shop/1.0.0/manifest.yaml","sha256":"a"},
                {"path":"shop/1.0.0/schedule.pb","sha256":"b"}]}]}}}"#,
        ),
    ];
    dir.write(
        "product.lock",
        r#"{"manifests":{"official:shop@1.0.0":"a","manifests/mine/manifest.yaml":"c"},
            "files":{"official:shop@1.0.0":{"manifest.yaml":"a","schedule.pb":"b"}}}"#,
    );
    files.to_vec()
}

const OFFICIAL: &str = "kind: pipeline\nid: orders\nsource:\n  manifest: official:shop@1.0.0\n";

fn note_of(dir: &TestDir) -> Option<String> {
    let target = dir.0.join("pipelines/orders/pipeline.yaml");
    let removal = plan_pipeline(&dir.0, target.to_str().unwrap()).unwrap();
    removal
        .notes
        .into_iter()
        .find(|note| note.starts_with("The manifest "))
}

#[test]
fn a_published_version_in_use_stays_and_an_unused_one_goes_whole_with_its_pins() {
    let dir = TestDir::new();
    let files = published(&dir);
    let pipeline = dir.write("pipelines/orders/pipeline.yaml", OFFICIAL);

    // The command `remove pipeline` names is the one that works once the pipeline is gone.
    let note = note_of(&dir).expect("nothing else uses it");
    let command = format!(
        "`clyote remove manifest official:shop@1.0.0 --dir {}`",
        dir.0.display()
    );
    assert!(note.contains(&command), "{note}");

    let Refusal(message) = plan_manifest(&dir.0, "official:shop@1.0.0").unwrap_err();
    assert!(message.contains("used by: orders"), "{message}");
    let Refusal(message) = plan_manifest(&dir.0, "shop").unwrap_err();
    assert!(
        message.contains("`clyote remove manifest official:shop@1.0.0` removes it."),
        "{message}"
    );
    let Refusal(message) = plan_manifest(&dir.0, "official:shop").unwrap_err();
    assert!(message.contains("official:shop@1.0.0"), "{message}");

    std::fs::remove_file(pipeline).unwrap();
    let removal = plan_manifest(&dir.0, "official:shop@1.0.0").unwrap();
    assert_eq!(removal.delete.len(), files.len(), "{:?}", removal.delete);
    carry_out(&removal).unwrap();
    assert!(!dir.0.join("manifests/official").exists());
    let lock: Value =
        serde_json::from_slice(&std::fs::read(dir.0.join("product.lock")).unwrap()).unwrap();
    assert_eq!(
        lock,
        json!({"manifests": {"manifests/mine/manifest.yaml": "c"}, "files": {}})
    );
}

#[test]
fn a_manifest_another_pipeline_uses_is_named_with_no_command() {
    let dir = TestDir::new();
    published(&dir);
    dir.write("pipelines/orders/pipeline.yaml", OFFICIAL);
    dir.write(
        "pipelines/again/pipeline.yaml",
        &OFFICIAL.replace("id: orders", "id: again"),
    );
    assert_eq!(note_of(&dir), None);

    // A source type that ships has no file to remove.
    dir.write("pipelines/orders/pipeline.yaml", PLAIN);
    assert_eq!(note_of(&dir), None);
}

#[test]
fn a_renamed_copy_takes_the_files_its_record_names() {
    let dir = TestDir::new();
    dir.write("manifests/mine/manifest.yaml", "kind: manifest\n");
    let schema = dir.write("manifests/mine/schedule.pb", "a schema");
    let notes = dir.write("manifests/mine/NOTES.md", "mine\n");
    dir.write(
        "manifests/mine/registry.json",
        r#"{"schema_version":1,"sources":{"mine":{"versions":[],
            "copied_from":"official:shop@1.0.0",
            "copied_files":["manifest.yaml","schedule.pb","../product.lock"]}}}"#,
    );
    let removal = plan_manifest(&dir.0, "mine").unwrap();
    assert!(removal.delete.contains(&schema), "{:?}", removal.delete);
    assert_eq!(removal.delete.len(), 3, "{:?}", removal.delete);
    assert_eq!(removal.kept, vec![notes]);
}
