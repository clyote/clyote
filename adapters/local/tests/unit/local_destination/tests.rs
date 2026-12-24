use super::*;

fn document() -> Value {
    json!({"type": "local", "path": "/var/lib/clyote/raw", "prefix": "surveys",
        "format": "parquet", "write_mode": "append", "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}})
}

fn codes(document: &Value) -> Vec<(&'static str, String)> {
    LocalDestinationContract
        .validate(document, &[])
        .into_iter()
        .map(|error| (error.code, error.path))
        .collect()
}

#[test]
fn a_valid_document_validates_and_loads_with_the_directory_as_its_namespace() {
    assert!(
        LocalDestinationContract
            .validate(&document(), &[])
            .is_empty()
    );
    let plan = LocalDestinationContract
        .load(&document())
        .unwrap()
        .object_configuration()
        .unwrap();
    assert_eq!(plan.config.bucket, "/var/lib/clyote/raw");
    assert_eq!(plan.config.prefix, "surveys");
    assert_eq!(
        LocalDestinationContract.object_uri("/var/lib/clyote/raw", "calls/part.parquet"),
        Some("file:///var/lib/clyote/raw/calls/part.parquet".into())
    );
}

#[test]
fn a_missing_path_is_refused_with_its_own_code() {
    let mut missing = document();
    missing.as_object_mut().unwrap().remove("path");
    assert_eq!(
        codes(&missing),
        [("CLY-DESTINATION-PATH-REQUIRED", "/path".to_owned())]
    );
    let mut empty = document();
    empty["path"] = json!("  ");
    assert_eq!(
        codes(&empty),
        [("CLY-DESTINATION-PATH-REQUIRED", "/path".to_owned())]
    );
    let mut not_text = document();
    not_text["path"] = json!(7);
    assert_eq!(codes(&not_text)[0].0, "CLY-DESTINATION-PATH-REQUIRED");
}

#[test]
fn a_relative_path_is_refused_with_its_own_code() {
    for path in ["data/raw", "./raw", "../raw", "~/raw", "file:///tmp/x"] {
        let mut relative = document();
        relative["path"] = json!(path);
        assert_eq!(
            codes(&relative),
            [("CLY-DESTINATION-PATH-RELATIVE", "/path".to_owned())],
            "{path}"
        );
    }
}

#[test]
fn an_absolute_path_written_two_ways_is_refused() {
    for path in ["/a/../b", "/a/./b", "/a//b", "/a/", "/", "/a\\b", "/a\nb"] {
        let mut invalid = document();
        invalid["path"] = json!(path);
        assert_eq!(
            codes(&invalid),
            [("CLY-DESTINATION-PATH-INVALID", "/path".to_owned())],
            "{path:?}"
        );
        assert!(!LocalDestinationContract.valid_data_storage(path));
    }
}

#[test]
fn the_gcs_and_iceberg_fields_are_not_local_fields() {
    let allowed = LocalDestinationContract.allowed_fields();
    assert!(allowed.contains(&"path") && allowed.contains(&"format"));
    for field in ["bucket", "table", "iceberg", "events"] {
        assert!(!allowed.contains(&field), "{field}");
    }
}

#[test]
fn the_specification_takes_a_path_it_does_not_require_and_no_bucket() {
    let spec = LocalDestinationContract.specification().unwrap();
    let schema = &spec["connection_specification"];
    assert_eq!(
        schema["required"],
        json!(["type", "format", "write_mode", "schema"])
    );
    assert!(schema["properties"].get("bucket").is_none());
    assert!(schema["properties"].get("iceberg").is_none());
    assert_eq!(schema["properties"]["path"]["type"], "string");
    assert_eq!(schema["properties"]["type"]["const"], "local");
    let validator = jsonschema::validator_for(schema).unwrap();
    assert!(validator.is_valid(&document()));
    let mut bucket = document();
    bucket.as_object_mut().unwrap().remove("path");
    bucket["bucket"] = json!("example-bucket");
    assert!(!validator.is_valid(&bucket));
}

#[test]
fn registration_is_idempotent_and_the_manifest_uri_is_a_file_uri() {
    register_local().unwrap();
    register_local().unwrap();
    assert_eq!(
        clyote_core::destinations::object_uri("local", "/data/raw", "runs/c/r.json"),
        Some("file:///data/raw/runs/c/r.json".into())
    );
    assert_eq!(
        local_run_manifest_uri("/data/raw", "conn", "run-1"),
        format!(
            "file:///data/raw/{}",
            clyote_core::commit::run_manifest_path("conn", "run-1")
        )
    );
}

#[test]
fn a_relative_path_is_bound_to_the_document_and_parent_traversal_is_refused() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("src")
        .canonicalize()
        .unwrap();
    let path = directory.join("destination.yaml");
    let mut resolved = json!({"type": "local", "path": "data/raw"});
    LocalDestinationContract
        .resolve_document(&path, &mut resolved)
        .unwrap();
    assert_eq!(
        resolved["path"],
        directory.join("data/raw").to_str().unwrap()
    );
    for invalid in [
        "../data",
        "data/../other",
        "./../data",
        "data//other",
        "~/data",
    ] {
        let mut document = json!({"type": "local", "path": invalid});
        assert!(
            LocalDestinationContract
                .resolve_document(&path, &mut document)
                .is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn a_destination_without_a_path_keeps_control_and_data_in_the_project() {
    let project = std::env::temp_dir().join(format!("clyote-local-root-{}", std::process::id()));
    let document = project.join("pipelines/orders/pipeline.yaml");
    std::fs::create_dir_all(document.parent().unwrap()).unwrap();
    // `CLYOTE_CONFIG_DIR` wins over the project, when the test's environment sets it.
    let root = clyote_core::home::Folders::of_process()
        .local_root(&document)
        .unwrap();
    let mut destination = json!({"type": "local", "format": "parquet"});
    LocalDestinationContract.default_settings("orders", Some(&document), &mut destination);
    assert_eq!(
        destination["path"],
        root.join("control/orders").to_str().unwrap()
    );
    assert_eq!(destination["data_root"], root.to_str().unwrap());
    assert_eq!(destination["layout"], "flat_parts");
    // A project has its own stores: no folder is kept in one, unless the variable shares them.
    assert_eq!(
        destination.get("shared_root").is_some(),
        std::env::var_os("CLYOTE_CONFIG_DIR").is_some()
    );
    assert!(LocalDestinationContract.files_in_data_folders(&destination));
    // With the fields the Pipeline gives, what was derived validates as a written path does.
    destination["write_mode"] = json!("append");
    destination["schema"] = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
    assert_eq!(codes(&destination), []);
    let mut staging = json!({"type": "local", "format": "parquet", "layout": "staging"});
    LocalDestinationContract.default_settings("orders", Some(&document), &mut staging);
    assert_eq!(staging["layout"], "staging");
    // A written path means what it did before: nothing is added.
    let mut written = json!({"type": "local", "path": "data"});
    LocalDestinationContract.default_settings("orders", Some(&document), &mut written);
    assert_eq!(written, json!({"type": "local", "path": "data"}));
    assert!(!LocalDestinationContract.files_in_data_folders(&written));
    std::fs::remove_dir_all(project).unwrap();
}

#[test]
fn a_store_outside_a_project_is_kept_for_the_folder_of_its_first_pipeline() {
    let base = std::env::temp_dir().join(format!("clyote-shared-store-{}", std::process::id()));
    let (first, second) = (base.join("a"), base.join("b"));
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();

    // A document in no `pipelines/` folder shares its root with every other one.
    let mut outside = json!({"type": "local", "format": "parquet"});
    LocalDestinationContract.default_settings(
        "orders",
        Some(&first.join("orders.yaml")),
        &mut outside,
    );
    assert_eq!(
        outside["document_folder"],
        std::fs::canonicalize(&first).unwrap().to_str().unwrap()
    );

    let store = base.join("control/orders");
    let written_in = |folder: &Path| {
        json!({"type": "local", "path": store, "data_root": base, "document_folder": folder,
            "shared_root": true})
    };
    let resolve = |folder: &Path| {
        LocalDestinationContract
            .resolve_document(&folder.join("orders.yaml"), &mut written_in(folder))
            .map_err(|errors| errors[0].code)
    };
    // Loading keeps nothing: the first run does.
    assert_eq!(resolve(&second), Ok(()));
    assert!(!store.exists());
    assert_eq!(claim_store(&written_in(&first)), Ok(()));
    assert_eq!(claim_store(&written_in(&first)), Ok(()));
    assert_eq!(resolve(&first), Ok(()));
    assert_eq!(resolve(&second), Err("CLY-DESTINATION-STORE-SHARED"));
    assert_eq!(
        claim_store(&written_in(&second)),
        Err("CLY-DESTINATION-STORE-SHARED")
    );
    // A written path has its own store and nothing to keep.
    assert_eq!(claim_store(&document()), Ok(()));
    std::fs::remove_dir_all(base).unwrap();
}

#[test]
fn a_run_that_left_the_former_store_behind_says_so() {
    use clyote_core::commit::CommitControlPort as _;
    let folder = std::env::temp_dir().join(format!("clyote-former-store-{}", std::process::id()));
    let store = folder.join("control/orders");
    let destination =
        json!({"type": "local", "path": store, "data_root": folder, "document_folder": folder});
    let holds_state = |directory: &Path| {
        crate::LocalObjectStore::new(directory.to_path_buf())
            .unwrap()
            .compare_and_swap(
                &clyote_core::commit::pointer_path("orders"),
                None,
                b"{}".to_vec(),
                std::time::Duration::from_secs(5),
            )
            .unwrap();
    };
    std::fs::create_dir_all(&folder).unwrap();
    assert_eq!(former_store_warning(&destination, "orders"), None);
    holds_state(&folder.join("data/raw"));
    let line = former_store_warning(&destination, "orders").unwrap();
    assert!(line.contains("`path: data/raw`"), "{line}");
    assert_eq!(former_store_warning(&destination, "customers"), None);
    // Once the new store holds the Pipeline, there is nothing to say.
    holds_state(&store);
    assert_eq!(former_store_warning(&destination, "orders"), None);
    assert_eq!(former_store_warning(&document(), "orders"), None);
    std::fs::remove_dir_all(folder).unwrap();
}

#[test]
fn a_data_root_that_is_not_the_stores_is_refused() {
    let mut chosen = document();
    chosen["data_root"] = json!("/srv/elsewhere");
    assert_eq!(
        codes(&chosen),
        [("CLY-DESTINATION-PATH-INVALID", "/data_root".to_owned())]
    );
    let mut layout = document();
    layout["layout"] = json!("tables");
    assert_eq!(
        codes(&layout),
        [("CLY-DESTINATION-LAYOUT-INVALID", "/layout".to_owned())]
    );
}
