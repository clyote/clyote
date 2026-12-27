use std::path::PathBuf;

use clyote_core::candidate;
use clyote_runtime::samples::Key;

use super::{key_of, name_of, version_of};

/// A project with one manifest of its own, removed when dropped.
struct Project(PathBuf);

impl Project {
    fn new(name: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("clyote-source-keys-{}-{name}", std::process::id()));
        std::fs::create_dir_all(root.join("manifests/orders")).unwrap();
        std::fs::write(
            root.join("manifests/orders/manifest.yaml"),
            "kind: manifest\n",
        )
        .unwrap();
        std::fs::write(root.join("api.yaml"), "openapi: 3.0.0\n").unwrap();
        Self(root)
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_source_is_kept_under_what_it_names_whatever_way_it_is_written() {
    let project = Project::new("keys");
    let key = |asked: &str| key_of(asked, &project.0);
    // A plain id the project holds is the project's file; the same id published is another.
    assert_eq!(
        key("orders"),
        Key::Manifest(candidate::resolved(&project.0.join("manifests/orders")))
    );
    assert_eq!(key("official:orders"), Key::Official("orders".to_owned()));
    assert_eq!(key("orders@1.2.3"), Key::Official("orders".to_owned()));
    assert_eq!(key("customers"), Key::Official("customers".to_owned()));
    assert_eq!(
        key("official:customers@0.1.0"),
        Key::Official("customers".to_owned())
    );
    // A source type is never a file of the project.
    assert_eq!(key("postgres"), Key::Official("postgres".to_owned()));
    let document = Key::Url(
        candidate::resolved(&project.0.join("api.yaml"))
            .to_string_lossy()
            .into_owned(),
    );
    assert_eq!(key("api.yaml"), document);
    assert_eq!(key("./api.yaml"), document);
    // Another query is another list, with a sample of its own.
    let open = "https://api.example.com/v1/orders?status=open";
    assert_eq!(key(open), Key::Url(open.to_owned()));
    assert_ne!(
        key(open),
        key("https://api.example.com/v1/orders?status=closed")
    );
}

#[test]
fn the_pipeline_of_a_source_has_a_name_that_is_the_same_for_the_same_text() {
    for (asked, name) in [
        ("orders", "orders"),
        ("official:orders@1.2.3", "orders"),
        ("postgres", "postgres"),
        ("1password", "source-1password"),
        ("https://api.example.com/v1/orders?status=open", "orders"),
        ("https://api.example.com/openapi.json", "openapi"),
        ("./specs/Orders-API.yaml", "orders-api"),
        // A manifest drafted from an address may not take the id of a source type.
        ("https://api.example.com/v1/files", "source-files"),
        ("https://api.example.com/v1/2024", "source-2024"),
    ] {
        assert_eq!(name_of(asked), name, "{asked}");
        assert!(clyote_core::valid_document_id(name), "{name}");
    }
}

#[test]
fn a_version_is_named_by_an_id_and_not_by_a_path_with_an_at() {
    for asked in ["items@0.1.0", "official:items@0.1.0"] {
        assert_eq!(version_of(asked).as_deref(), Some("0.1.0"), "{asked}");
    }
    for asked in [
        "items",
        "./apis@v2/openapi.yaml",
        "apis@v2/openapi.yaml",
        "apis/items@0.1.0",
        "https://api.invalid/@v2/openapi.yaml",
    ] {
        assert_eq!(version_of(asked), None, "{asked}");
    }
}
