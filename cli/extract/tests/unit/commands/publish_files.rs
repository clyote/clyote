use std::path::PathBuf;

use super::*;

/// A project folder that is removed when the test ends.
struct Project(PathBuf);

impl Project {
    fn new(files: &[(&str, &str)]) -> Self {
        let root = std::env::temp_dir().join(format!("clyote-publish-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root).unwrap();
        let project = Self(root);
        for (path, text) in files {
            project.write(path, text);
        }
        project
    }

    fn write(&self, path: &str, text: &str) {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn taken(found: &Collected) -> Vec<&str> {
    found.files.keys().map(String::as_str).collect()
}

#[test]
fn documents_and_the_files_they_name_are_taken_and_nothing_else() {
    let project = Project::new(&[
        ("manifests/orders.yaml", "a"),
        ("pipelines/orders/pipeline.yaml", "b"),
        ("pipelines/orders/clean.sql", "select 1"),
        ("pipelines/orders/prompt.md", "c"),
        ("settings.yaml", "d"),
        (".env", "PASSWORD=x"),
        ("pipelines/.env", "PASSWORD=x"),
        ("pipelines/data/orders/rows.json", "e"),
        ("pipelines/control/state.json", "f"),
        ("pipelines/orders/rows.parquet", "g"),
        ("pipelines/orders/record/index.json", "{}"),
        ("pipelines/orders/record/0001.request.json", "{}"),
        ("data/orders/rows.json", "h"),
        ("control/state.json", "i"),
        ("notes.md", "j"),
    ]);
    let found = collect(&project.0).unwrap();
    assert_eq!(
        taken(&found),
        [
            "manifests/orders.yaml",
            "pipelines/orders/clean.sql",
            "pipelines/orders/pipeline.yaml",
            "pipelines/orders/prompt.md",
            "settings.yaml",
        ]
    );
    let left: Vec<&str> = found
        .left_out
        .iter()
        .map(|(path, _)| path.as_str())
        .collect();
    assert_eq!(
        left,
        [
            "pipelines/.env",
            "pipelines/control/",
            "pipelines/data/",
            "pipelines/orders/record/",
            "pipelines/orders/rows.parquet",
        ]
    );
}

#[test]
fn a_pipeline_called_data_is_taken() {
    let project = Project::new(&[("pipelines/data/pipeline.yaml", "a")]);
    let found = collect(&project.0).unwrap();
    assert_eq!(taken(&found), ["pipelines/data/pipeline.yaml"]);
}

#[test]
fn a_key_stops_the_publication_by_name() {
    for (path, text) in [
        (
            "pipelines/account.json",
            "{\"type\": \"service_account\", \"private_key\": \"x\"}",
        ),
        ("pipelines/orders/server.key", "x"),
        (
            "manifests/certificate.pem",
            "-----BEGIN RSA PRIVATE KEY-----\n",
        ),
        ("pipelines/credentials.txt", "aws_secret_access_key = abc"),
    ] {
        let project = Project::new(&[("pipelines/orders.yaml", "a"), (path, text)]);
        let refusal = collect(&project.0).unwrap_err();
        assert!(refusal.starts_with(path), "{refusal}");
        assert!(!refusal.contains("abc"), "{refusal}");
    }
}

#[cfg(unix)]
#[test]
fn a_link_that_leaves_the_project_is_refused_and_one_inside_is_followed() {
    use std::os::unix::fs::symlink;
    let outside = Project::new(&[("secret.yaml", "x")]);
    let project = Project::new(&[("pipelines/orders.yaml", "a"), ("shared/query.sql", "q")]);
    symlink(
        project.0.join("shared/query.sql"),
        project.0.join("pipelines/query.sql"),
    )
    .unwrap();
    let found = collect(&project.0).unwrap();
    assert_eq!(found.files["pipelines/query.sql"], b"q");
    symlink(
        outside.0.join("secret.yaml"),
        project.0.join("pipelines/stolen.yaml"),
    )
    .unwrap();
    let refusal = collect(&project.0).unwrap_err();
    assert_eq!(
        refusal,
        "pipelines/stolen.yaml is a link that leaves the project."
    );
}

#[test]
fn a_settings_file_that_cannot_be_read_stops_the_publication() {
    let project = Project::new(&[
        ("pipelines/orders.yaml", "a"),
        ("settings.yaml/notes.md", "b"),
    ]);
    assert_eq!(
        collect(&project.0).unwrap_err(),
        "settings.yaml is not a file."
    );
}

#[test]
fn a_folder_without_a_project_is_refused() {
    let project = Project::new(&[("notes.md", "a")]);
    assert!(collect(&project.0).unwrap_err().contains("--dir"));
}

/// Every file of a published version is taken, whatever its extension, and `product.lock` with
/// it; a project with no published source publishes what an earlier release reads.
#[test]
fn a_published_version_is_taken_whole_and_with_the_lock() {
    let version = "manifests/official/items/0.1.0";
    let project = Project::new(&[
        ("pipelines/orders/pipeline.yaml", "a"),
        ("product.lock", r#"{"manifests":{}}"#),
    ]);
    assert_eq!(
        taken(&collect(&project.0).unwrap()),
        ["pipelines/orders/pipeline.yaml"]
    );
    for name in ["manifest.yaml", "registry.json", "items.pb", "items.table"] {
        project.write(&format!("{version}/{name}"), "b");
    }
    assert_eq!(
        taken(&collect(&project.0).unwrap()),
        [
            "manifests/official/items/0.1.0/items.pb",
            "manifests/official/items/0.1.0/items.table",
            "manifests/official/items/0.1.0/manifest.yaml",
            "manifests/official/items/0.1.0/registry.json",
            "pipelines/orders/pipeline.yaml",
            "product.lock",
        ]
    );
}
