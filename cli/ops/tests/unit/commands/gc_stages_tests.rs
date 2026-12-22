use super::{removes_files, stages_left};

#[test]
fn a_collection_names_the_stage_destinations_it_does_not_reach() {
    let dir = std::env::temp_dir().join(format!("clyote-ops-gc-stages-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pipeline = dir.join("pipeline.yaml");
    let write = |stages: &str| {
        std::fs::write(
            &pipeline,
            format!("api_version: clyote/v1\nkind: pipeline\nid: orders\ntransform:\n{stages}"),
        )
        .unwrap();
    };
    write("  one: {}\n");
    assert_eq!(stages_left(Some(&pipeline)), None);
    write(
        "  one:\n    destination: {manifest: local, config: {path: derived}}\n  two: {}\n  three:\n    destination: {manifest: gcs, config: {bucket: derived-bucket}}\n    output: {prefix: daily}\n",
    );
    let line = stages_left(Some(&pipeline)).expect("two stages name their own");
    for stage in [
        "one (local derived)",
        "three (gcs derived-bucket under daily)",
    ] {
        assert!(line.contains(stage), "{line}");
    }
    assert!(!line.contains("two"), "{line}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_pipeline_with_a_stage_or_without_a_document_keeps_its_files() {
    let dir = std::env::temp_dir().join(format!("clyote-ops-gc-files-kept-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pipeline = dir.join("pipeline.yaml");
    let head = "api_version: clyote/v1\nkind: pipeline\nid: orders\n";
    std::fs::write(&pipeline, head).unwrap();
    assert!(removes_files(Some(&pipeline)));
    for stages in ["transform:\n  one: {}\n", "enrich:\n  one: {}\n"] {
        std::fs::write(&pipeline, format!("{head}{stages}")).unwrap();
        assert!(!removes_files(Some(&pipeline)), "{stages}");
    }
    assert!(!removes_files(Some(&dir.join("absent.yaml"))));
    assert!(!removes_files(None));
    let _ = std::fs::remove_dir_all(&dir);
}
