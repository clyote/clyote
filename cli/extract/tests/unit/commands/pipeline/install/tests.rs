use super::*;

#[test]
fn a_gitignore_only_gains_the_lines_it_lacks() {
    let wanted = [".state/".to_owned(), "pipelines/*/data/".to_owned()];
    assert_eq!(with_lines(b"", &wanted), b".state/\npipelines/*/data/\n");
    assert_eq!(
        with_lines(b"target/\n.state/", &wanted),
        b"target/\n.state/\npipelines/*/data/\n"
    );
    assert_eq!(
        with_lines(b"a\r\n", &wanted),
        b"a\r\n.state/\r\npipelines/*/data/\r\n"
    );
    let complete = b"pipelines/*/data/\n.state/\n";
    assert_eq!(with_lines(complete, &wanted), complete);
}

#[test]
fn a_database_of_any_name_or_folder_has_its_ignore_lines() {
    let root = Path::new("/project");
    for (path, pattern) in [
        ("warehouse.db", "pipelines/shop/warehouse.db"),
        ("db/shop.duckdb", "pipelines/shop/db/shop.duckdb"),
        ("./out/x.ddb", "pipelines/shop/out/x.ddb"),
        ("shop", "pipelines/shop/shop"),
        // A folder whose name starts with `~` is not the home directory.
        ("~data/shop.duckdb", "pipelines/shop/~data/shop.duckdb"),
        ("../../ware[1].db", "/ware\\[1].db"),
        ("/project/x.db", "/x.db"),
    ] {
        assert_eq!(
            database_ignores(root, "shop", path),
            ["", ".wal", ".tmp/"].map(|end| format!("{pattern}{end}")),
            "{path}"
        );
    }
    // Covered by the lines of every project, or outside it.
    for path in [
        "local.duckdb",
        "data/shop.db",
        "/elsewhere/x.db",
        "../../../x.db",
        "~/x.db",
    ] {
        assert!(database_ignores(root, "shop", path).is_empty(), "{path}");
    }
}

#[test]
fn only_a_missing_folder_and_one_that_holds_git_alone_are_new() {
    let root = std::env::temp_dir().join(format!("install-unit-{}", uuid::Uuid::new_v4()));
    assert!(!has_files_of_its_own(&root));
    std::fs::create_dir_all(&root).unwrap();
    assert!(!has_files_of_its_own(&root));
    std::fs::create_dir_all(root.join(".git")).unwrap();
    assert!(!has_files_of_its_own(&root));
    std::fs::write(root.join("README.md"), "mine").unwrap();
    assert!(has_files_of_its_own(&root));
    std::fs::remove_dir_all(&root).unwrap();
}

/// `--dir NAME`, without `./`: the folder above `NAME` is the empty path.
#[test]
fn a_new_folder_of_one_part_is_written() {
    let root = PathBuf::from(format!("install-unit-{}", uuid::Uuid::new_v4()));
    let files = Files::from([(
        PathBuf::from("pipelines/p/pipeline.yaml"),
        b"id: p".to_vec(),
    )]);
    let written = publish(&root, &files);
    let found = std::fs::read(root.join("pipelines/p/pipeline.yaml"));
    let _ = std::fs::remove_dir_all(&root);
    assert_eq!(written, Ok(()));
    assert_eq!(found.unwrap(), b"id: p");
}

#[test]
fn only_a_lower_version_of_the_same_documents_is_upgraded() {
    let lock = |api: &str, version: &str| serde_json::json!({"api_version": api, "clyote_version": version});
    let now = lock("clyote/v1", "0.1.10");
    for earlier in ["0.1.9", "0.1.1", "0.0.2", "0.1.10-rc.1"] {
        assert!(
            from_an_earlier_release(&lock("clyote/v1", earlier), &now),
            "{earlier}"
        );
    }
    for other in [
        lock("clyote/v1", "0.1.10"),
        lock("clyote/v1", "0.1.11"),
        lock("clyote/v1", "1.0.0"),
        lock("clyote/v1", "next"),
        lock("clyote/v2", "0.1.1"),
        serde_json::json!({}),
    ] {
        assert!(!from_an_earlier_release(&other, &now), "{other}");
    }
}

#[test]
fn an_upgrade_replaces_the_schemas_and_no_other_file_of_the_project() {
    let root = std::env::temp_dir().join(format!("install-unit-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(root.join("schemas")).unwrap();
    std::fs::write(root.join("schemas/a.schema.json"), "old").unwrap();
    std::fs::write(root.join("mine.yaml"), "mine").unwrap();
    let schema = Files::from([(PathBuf::from("schemas/a.schema.json"), b"new".to_vec())]);
    assert!(preflight(&root, &schema, &[], false, false).is_err());
    assert_eq!(preflight(&root, &schema, &[], false, true), Ok(()));
    let other = Files::from([(PathBuf::from("mine.yaml"), b"new".to_vec())]);
    assert!(preflight(&root, &other, &[], false, true).is_err());
    std::fs::remove_dir_all(&root).unwrap();
}

#[cfg(feature = "http")]
#[test]
fn a_published_version_goes_in_whole_and_out_when_the_rest_fails() {
    let root = std::env::temp_dir().join(format!("install-version-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&root).unwrap();
    let version = Path::new("manifests/official/items/0.1.0");
    let files: Files = [
        (version.join("manifest.yaml"), "m"),
        (version.join("registry.json"), "r"),
        (PathBuf::from("pipelines/p/pipeline.yaml"), "p"),
    ]
    .into_iter()
    .map(|(path, text)| (path, text.as_bytes().to_vec()))
    .collect();
    // `pipelines` is a file, so the rest cannot be written.
    std::fs::write(root.join("pipelines"), "mine").unwrap();
    publish_with_version(&root, &files, Some(version)).unwrap_err();
    assert!(!root.join("manifests").exists());

    std::fs::remove_file(root.join("pipelines")).unwrap();
    publish_with_version(&root, &files, Some(version)).unwrap();
    for (path, bytes) in &files {
        assert_eq!(&std::fs::read(root.join(path)).unwrap(), bytes, "{path:?}");
    }
    assert_eq!(std::fs::read_dir(root.join(version)).unwrap().count(), 2);
    std::fs::remove_dir_all(&root).unwrap();
}
