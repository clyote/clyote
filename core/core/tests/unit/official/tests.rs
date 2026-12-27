use super::*;
use std::path::Path;

fn official(id: &str, version: &str) -> Official {
    Official {
        id: id.to_owned(),
        version: version.to_owned(),
    }
}

#[test]
fn a_source_name_is_a_manifest_of_the_project_or_one_published_version() {
    assert_eq!(
        source_name("official:items@0.1.0"),
        SourceName::Official(official("items", "0.1.0"))
    );
    assert_eq!(
        source_name("items"),
        SourceName::Project("items".to_owned())
    );
    assert_eq!(
        source_name("official:items"),
        SourceName::Unversioned("items".to_owned())
    );
    for invalid in [
        "official:",
        "official:items@",
        "official:items@latest",
        "official:items@01.0.0",
        "official:../x@0.1.0",
        "items@0.1.0",
        "other:items@0.1.0",
    ] {
        assert_eq!(source_name(invalid), SourceName::Invalid, "{invalid}");
    }
    for text in ["items", "official:items", "official:items@0.1.0"] {
        assert_eq!(id_of(text), "items", "{text}");
    }
    assert_eq!(official("items", "0.1.0").key(), "official:items@0.1.0");
    assert_eq!(
        official("items", "0.1.0").manifest(),
        "manifests/official/items/0.1.0/manifest.yaml"
    );
}

#[test]
fn only_a_file_of_a_published_version_folder_is_one() {
    assert_eq!(
        of_file(Path::new("/p/manifests/official/items/0.1.0/manifest.yaml")),
        Some(official("items", "0.1.0"))
    );
    // A manifest of the project may be called `official`.
    for mine in [
        "/p/manifests/official/manifest.yaml",
        "/p/manifests/items/manifest.yaml",
        "/p/official/items/0.1.0/manifest.yaml",
    ] {
        assert_eq!(of_file(Path::new(mine)), None, "{mine}");
    }
}

/// A project holding `items` 0.1.0 with a second file, and the digests of its two files.
fn held_project() -> (std::path::PathBuf, Official, String, String) {
    let project = std::env::temp_dir().join(format!("clyote-lock-{}", uuid::Uuid::new_v4()));
    let version = official("items", "0.1.0");
    let folder = project.join(version.folder());
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("manifest.yaml"), "manifest").unwrap();
    std::fs::write(folder.join("items.pb"), "descriptor").unwrap();
    let manifest = crate::digest::sha256_hex("manifest");
    let descriptor = crate::digest::sha256_hex("descriptor");
    record_of(
        &project,
        &version,
        &[("manifest.yaml", &manifest), ("items.pb", &descriptor)],
    );
    (project, version, manifest, descriptor)
}

fn record_of(project: &Path, version: &Official, files: &[(&str, &str)]) {
    let files: Vec<serde_json::Value> = files
        .iter()
        .map(|(name, digest)| serde_json::json!({"path": format!("items/0.1.0/{name}"), "sha256": digest}))
        .collect();
    let record = serde_json::json!({"sources": {"items": {"versions": [
        {"version": version.version, "files": files},
    ]}}});
    std::fs::write(
        project.join(version.folder()).join(RECORD_FILE),
        record.to_string(),
    )
    .unwrap();
}

/// The lock keeps every file: a second file changed together with the record beside it is found,
/// and so is a record that drops it. A lock of the earlier form, which keeps the manifest alone,
/// still reads.
#[test]
fn product_lock_holds_every_file_of_a_version() {
    let (project, version, manifest, descriptor) = held_project();
    let lock = |files: bool| {
        let mut lock = serde_json::json!({"manifests": {version.key(): manifest}});
        if files {
            lock["files"][version.key()] =
                serde_json::json!({"manifest.yaml": manifest, "items.pb": descriptor});
        }
        std::fs::write(project.join(LOCK_FILE), lock.to_string()).unwrap();
    };
    lock(false);
    verify(&project, &version).unwrap();
    lock(true);
    verify(&project, &version).unwrap();

    std::fs::write(project.join(version.folder()).join("items.pb"), "other").unwrap();
    let other = crate::digest::sha256_hex("other");
    record_of(
        &project,
        &version,
        &[("manifest.yaml", &manifest), ("items.pb", &other)],
    );
    assert_eq!(verify(&project, &version).unwrap_err().code, EDITED);
    record_of(&project, &version, &[("manifest.yaml", &manifest)]);
    assert_eq!(verify(&project, &version).unwrap_err().code, EDITED);
    lock(false);
    verify(&project, &version).unwrap();
    let _ = std::fs::remove_dir_all(&project);
}

/// A project with no lock is a first use. A lock that is there and is not one stops whatever
/// reads it, in one sentence that names the file.
#[test]
fn a_lock_that_cannot_be_read_stops_and_a_missing_one_does_not() {
    let (project, version, manifest, _) = held_project();
    assert!(lock(&project).unwrap().is_none());
    verify(&project, &version).unwrap();

    let path = project.join(LOCK_FILE);
    let sentence = format!(
        "{} is there but cannot be read as a lock file: restore it from version control.",
        path.display()
    );
    let stops = |text: &str| {
        for refused in [
            verify(&project, &version),
            ensure(&project, &version),
            differs_from_lock(&project, &version, "manifest.yaml", &manifest).map(drop),
        ] {
            let refused = refused.unwrap_err();
            assert_eq!(
                (refused.code, refused.message),
                (LOCK_INVALID, sentence.as_str()),
                "{text}"
            );
        }
    };
    for text in [
        "",
        "{not json",
        "[]",
        "{}",
        r#"{"manifests":[]}"#,
        r#"{"manifests":{},"files":{"official:items@0.1.0":1}}"#,
    ] {
        std::fs::write(&path, text).unwrap();
        stops(text);
    }
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    stops("a folder");
    let _ = std::fs::remove_dir_all(&project);
}
