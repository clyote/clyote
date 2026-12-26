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
