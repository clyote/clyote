use super::*;

/// The held documents belong to the process, and one test hands all of them over.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

fn folder(name: &str) -> PathBuf {
    let folder =
        std::env::temp_dir().join(format!("clyote-candidate-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

#[test]
fn a_held_document_is_read_at_its_path_and_no_file_is_written() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
    let folder = folder("held");
    let path = folder.join("manifests/tickets/manifest.yaml");

    let held_documents = hold([(path.clone(), b"id: tickets\n".to_vec())]);

    assert_eq!(read(&path).unwrap(), b"id: tickets\n");
    assert!(holds_below(&folder.join("manifests")));
    assert!(!holds_below(&folder.join("pipelines")));
    assert!(!folder.join("manifests").exists());

    drop(held_documents);

    assert_eq!(held(&path), None);
    assert!(read(&path).is_err());
    std::fs::remove_dir(&folder).unwrap();
}

#[test]
fn held_documents_reach_another_process_through_its_input() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
    let folder = folder("input");
    let path = folder.join("pipeline.yaml");
    let first = hold([(path.clone(), b"id: a\n".to_vec())]);
    let input = to_input().unwrap().expect("a document is held");
    drop(first);
    assert_eq!(held(&path), None);

    let _received = receive(input.as_slice()).unwrap();

    assert_eq!(held(&path).as_deref(), Some(b"id: a\n".as_slice()));
    std::fs::remove_dir(&folder).unwrap();
}

#[test]
fn a_manifest_held_in_a_folder_that_does_not_exist_loads() {
    let _alone = ONE_AT_A_TIME.lock().unwrap_or_else(PoisonError::into_inner);
    let folder = folder("manifest");
    let path = folder.join("manifests/example/manifest.yaml");
    let manifest = "api_version: clyote/v1\nkind: manifest\nid: example\nversion: 1.0.0\nbase_url: https://api.example.invalid\nconfig_schema: {type: object, additionalProperties: false, properties: {}}\nstreams:\n  - name: items\n    path: /items\n    records_path: [items]\n    schema: {type: object}\n";
    let _held = hold([(path.clone(), manifest.as_bytes().to_vec())]);

    let loaded = crate::load_source_execution(
        &path,
        serde_json::json!({"id": "example", "streams": [], "config": {}, "secrets": {}}),
    );

    assert!(loaded.is_ok(), "{:?}", loaded.err());
    assert!(!folder.join("manifests").exists());
    std::fs::remove_dir(&folder).unwrap();
}
