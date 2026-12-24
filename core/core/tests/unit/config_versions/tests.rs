use super::*;

#[test]
fn a_version_holds_only_pipelines_manifests_and_settings() {
    for path in [
        "settings.yaml",
        "pipelines/orders/pipeline.yaml",
        "pipelines/orders/models/total.sql",
        "manifests/api/manifest.yaml",
    ] {
        assert!(is_version_path(path), "{path}");
    }
    for path in [
        ".env",
        "pipelines",
        "pipelines/",
        "pipelines//x",
        "pipelines/../x",
        "pipelines/orders/.env",
        "/pipelines/x",
        "control/pipelines/x",
        "data/x",
        "pipelines\\x",
        "other.yaml",
    ] {
        assert!(!is_version_path(path), "{path}");
    }
}

#[test]
fn the_digest_is_of_names_and_contents() {
    let files =
        |path: &str, content: &str| Files::from([(path.to_owned(), content.as_bytes().to_vec())]);
    let one = digest(&files("pipelines/a/pipeline.yaml", "x"));
    assert_eq!(one, digest(&files("pipelines/a/pipeline.yaml", "x")));
    assert_ne!(one, digest(&files("pipelines/b/pipeline.yaml", "x")));
    assert_ne!(one, digest(&files("pipelines/a/pipeline.yaml", "y")));
}
