use std::path::{Path, PathBuf};

use clyote_runtime::pipeline_arg::Places;
use clyote_runtime::result::Collect;

use super::{PruneArgs, prune_in};

/// A project made from the example: its manifests and files, and one enrich pipeline that writes
/// to a local directory that does not exist yet.
struct Project(PathBuf);

impl Project {
    fn new(name: &str) -> Self {
        fn copy(from: &Path, to: &Path) {
            std::fs::create_dir_all(to).expect("create the copy");
            for entry in std::fs::read_dir(from).expect("read the example") {
                let entry = entry.expect("entry");
                let target = to.join(entry.file_name());
                if entry.file_type().expect("type").is_dir() {
                    copy(&entry.path(), &target);
                } else {
                    std::fs::copy(entry.path(), &target).expect("copy a file");
                }
            }
        }
        let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("examples/herbarium-memos");
        let root =
            std::env::temp_dir().join(format!("clyote-enrich-prune-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        copy(&example, &root);
        for entry in std::fs::read_dir(root.join("pipelines")).expect("read pipelines") {
            let path = entry.expect("entry").path();
            if !path.ends_with("herbarium-memos-enriched.yaml") {
                std::fs::remove_file(path).expect("remove a pipeline");
            }
        }
        let project = Self(root);
        let text = project.example_pipeline("derived");
        std::fs::write(project.first(), text).expect("write the pipeline");
        project
    }

    /// The example's pipeline with the local destination `directory` of the project.
    fn example_pipeline(&self, directory: &str) -> String {
        let example = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("examples/herbarium-memos/pipelines/herbarium-memos-enriched.yaml");
        let text = std::fs::read_to_string(example).expect("read the pipeline");
        let object_store = "    manifest: gcs\n    config:\n      bucket: example-derived-bucket\n      format: parquet\n";
        assert!(
            text.contains(object_store),
            "the example's destination changed"
        );
        let local = format!(
            "    manifest: local\n    config:\n      path: {}\n      format: parquet\n",
            self.0.join(directory).display()
        );
        text.replace(object_store, &local)
    }

    fn first(&self) -> PathBuf {
        self.0.join("pipelines/herbarium-memos-enriched.yaml")
    }

    fn second(&self, text: &str) -> PathBuf {
        let path = self.0.join("pipelines/second.yaml");
        std::fs::write(&path, text).expect("write the pipeline");
        path
    }

    fn prune(&self, pipelines: Vec<PathBuf>) -> (u8, String, String) {
        let args = PruneArgs {
            pipelines,
            retention_days: 30,
            ..PruneArgs::default()
        };
        let places = Places {
            project: self.0.join("nowhere"),
            config: self.0.join("nowhere"),
        };
        let mut console = Collect::default();
        let code = prune_in(&args, &places, &mut console);
        (code, console.stdout, console.stderr)
    }

    fn listing(&self) -> Vec<PathBuf> {
        fn walk(directory: &Path, found: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(directory).expect("read") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    walk(&path, found);
                }
                found.push(path);
            }
        }
        let mut found = Vec::new();
        walk(&self.0, &mut found);
        found.sort();
        found
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_pipeline_that_shares_the_destination_must_be_named() {
    let project = Project::new("shared");
    let second = project.second(&project.example_pipeline("derived"));

    let (code, stdout, stderr) = project.prune(vec![project.first()]);
    assert_eq!(code, 2, "{stdout}{stderr}");
    assert!(stderr.contains("second.yaml"), "{stderr}");
    assert!(stderr.contains("Add --keep "), "{stderr}");

    let (code, stdout, stderr) = project.prune(vec![project.first(), second]);
    assert_eq!(code, 0, "{stdout}{stderr}");
    assert!(
        stdout.contains("Entries stay only for: herbarium-memos-enriched, second."),
        "{stdout}"
    );
    assert!(stdout.contains("would be paid for again"), "{stdout}");
}

#[test]
fn a_chat_completions_stage_on_the_destination_is_read_offline_like_any_other() {
    let project = Project::new("chat");
    let text = project.example_pipeline("derived");
    let source = &text[..text.find("enrich:\n").expect("the enrich block")];
    let second = project.second(&format!(
        "{source}enrich:
  memo-kinds:
    input: {{stream: survey_memos}}
    output:
      prefix: enrich/
    model:
      provider: chat_completions
      endpoint: http://127.0.0.1:8000/v1
      name: local-model
    budget: {{max_tokens: 1000}}
    outputs:
      memo_kinds:
        primary_key: [memo_id]
        operations:
          kind:
            kind: classification
            from: input.text
            taxonomy: {{name: memo-kinds, version: 1}}
            labels: [{{id: animal, description: An animal.}}, {{id: plant, description: A plant.}}]
            on_version_change: new_items_only
        schema:
          type: object
          required: [memo_id, kind_taxonomy_version, _clyote_enrich_status]
          properties:
            memo_id: {{type: string}}
            kind: {{type: [string, \"null\"]}}
            kind_taxonomy_version: {{type: [string, \"null\"]}}
            _clyote_enrich_status: {{type: string}}
"
    ));

    let (code, stdout, stderr) = project.prune(vec![project.first()]);
    assert_eq!(code, 2, "{stdout}{stderr}");
    assert!(stderr.contains("second.yaml"), "{stderr}");
    assert!(stderr.contains("Add --keep "), "{stderr}");

    let (code, stdout, stderr) = project.prune(vec![project.first(), second]);
    assert_eq!(code, 0, "{stdout}{stderr}");
}

#[test]
fn a_pipeline_of_another_destination_is_left_out() {
    let project = Project::new("apart");
    project.second(&project.example_pipeline("elsewhere"));
    let (code, stdout, stderr) = project.prune(vec![project.first()]);
    assert_eq!(code, 0, "{stdout}{stderr}");
}

#[test]
fn a_pipeline_that_cannot_be_read_stops_the_prune() {
    let project = Project::new("unreadable");
    project.second("enrich: [\n");
    let (code, _, stderr) = project.prune(vec![project.first()]);
    assert_eq!(code, 2, "{stderr}");
    assert!(stderr.contains("cannot be read"), "{stderr}");
}

#[test]
fn a_plan_writes_nothing() {
    let project = Project::new("plan");
    let before = project.listing();
    let (code, stdout, stderr) = project.prune(vec![project.first()]);
    assert_eq!(code, 0, "{stdout}{stderr}");
    assert!(stdout.contains("0 field entries"), "{stdout}");
    assert_eq!(project.listing(), before);

    std::fs::create_dir_all(project.0.join("derived")).expect("create the destination");
    let before = project.listing();
    let (code, stdout, stderr) = project.prune(vec![project.first()]);
    assert_eq!(code, 0, "{stdout}{stderr}");
    assert_eq!(project.listing(), before);
}

#[test]
fn the_store_a_stage_names_for_itself_is_one_of_the_pipelines() {
    let project = Project::new("stage-store");
    // A second stage of the first pipeline, which keeps its results in a directory of its own, under
    // the prefix the example's stage writes to: the cache is below it.
    let stage = format!(
        "enrich:
  memo-kinds:
    input: {{stream: survey_memos}}
    output: {{prefix: enrich/}}
    destination:
      manifest: local
      config: {{path: {}, format: parquet}}
    model:
      provider: chat_completions
      endpoint: http://127.0.0.1:8000/v1
      name: local-model
    budget: {{max_tokens: 1000}}
    outputs:
      memo_kinds:
        primary_key: [memo_id]
        operations:
          kind:
            kind: classification
            from: input.text
            taxonomy: {{name: memo-kinds, version: 1}}
            labels: [{{id: animal, description: An animal.}}, {{id: plant, description: A plant.}}]
            on_version_change: new_items_only
        schema:
          type: object
          required: [memo_id, kind_taxonomy_version, _clyote_enrich_status]
          properties:
            memo_id: {{type: string}}
            kind: {{type: [string, \"null\"]}}
            kind_taxonomy_version: {{type: [string, \"null\"]}}
            _clyote_enrich_status: {{type: string}}
",
        project.0.join("kinds-store").display()
    );
    let text = project.example_pipeline("derived");
    std::fs::write(project.first(), text.replacen("enrich:\n", &stage, 1))
        .expect("write the pipeline");
    // Another pipeline of that directory shares the second stage's cache, not the extraction's.
    let second = project.second(&project.example_pipeline("kinds-store"));

    let (code, stdout, stderr) = project.prune(vec![project.first()]);
    assert_eq!(code, 2, "{stdout}{stderr}");
    assert!(stderr.contains("second.yaml"), "{stderr}");

    let (code, stdout, stderr) = project.prune(vec![project.first(), second]);
    assert_eq!(code, 0, "{stdout}{stderr}");
}
