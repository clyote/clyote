use super::{is_project, of_source, shown};
use std::path::{Path, PathBuf};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("clyote-project-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&root).unwrap();
        Self(root)
    }

    fn file(&self, path: &str) {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, "made up\n").unwrap();
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_project_holds_pipelines_or_a_manifest() {
    let other = Scratch::new();
    other.file("manifests/readme.txt");
    other.file("src/main.rs");
    assert!(!is_project(&other.0), "a folder of something else");

    for held in [
        "pipelines/orders.yaml",
        "manifests/shop/manifest.yaml",
        "manifests/official/github/0.1.0/manifest.yaml",
    ] {
        let project = Scratch::new();
        project.file(held);
        assert!(is_project(&project.0), "{held}");
    }
}

#[test]
fn a_name_that_is_no_id_reads_the_folder_given() {
    let here = PathBuf::from("somewhere");
    assert_eq!(of_source("./openapi.yaml", here.clone()), here);
}

#[test]
fn a_folder_outside_the_home_is_shown_whole() {
    let folder = Path::new("/nowhere/at-all/clyote");
    assert_eq!(shown(folder), "/nowhere/at-all/clyote");
}
