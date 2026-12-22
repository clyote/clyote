use std::path::{Path, PathBuf};

use super::{Places, Selection, select, shown_in};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let directory =
            std::env::temp_dir().join(format!("pipeline-arg-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        Self(directory)
    }

    fn write(&self, path: &str) -> PathBuf {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, "{}").unwrap();
        path
    }

    fn places(&self) -> Places {
        Places {
            project: self.0.join("project"),
            config: self.0.join("config-root"),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn the_only_pipeline_needs_no_argument() {
    let scratch = Scratch::new("only");
    assert_eq!(select(&scratch.places(), None), Selection::None);
    let path = scratch.write("project/pipelines/orders/pipeline.yaml");
    assert_eq!(
        select(&scratch.places(), None),
        Selection::Only {
            name: "orders".to_owned(),
            path
        }
    );
}

#[test]
fn a_name_is_looked_up_in_the_project_and_then_in_the_configuration_directory() {
    let scratch = Scratch::new("names");
    let project = scratch.write("project/pipelines/orders/pipeline.yaml");
    scratch.write("config-root/config/pipelines/orders/pipeline.yaml");
    let bundled = scratch.write("config-root/config/pipelines/users/pipeline.yaml");
    let flat = scratch.write("config-root/config/pipelines/items.yaml");
    scratch.write("config-root/config/pipelines/notes.txt");
    let places = scratch.places();
    for (name, path) in [("orders", project), ("users", bundled), ("items", flat)] {
        assert_eq!(
            select(&places, Some(name)),
            Selection::Named(path),
            "{name}"
        );
    }
    let names = ["items", "orders", "users"].map(str::to_owned).to_vec();
    assert_eq!(select(&places, None), Selection::Several(names.clone()));
    assert_eq!(
        select(&places, Some("ordres")),
        Selection::Unknown {
            name: "ordres".to_owned(),
            names
        }
    );
}

#[test]
fn a_file_is_used_as_written() {
    let scratch = Scratch::new("files");
    scratch.write("project/orders");
    let places = scratch.places();
    assert_eq!(
        select(&places, Some("orders")),
        Selection::Named(Path::new("./orders").to_path_buf())
    );
    for file in [
        "pipeline.yaml",
        "other.yml",
        "other.json",
        "a/b",
        "gs://bucket/x",
    ] {
        assert_eq!(
            select(&places, Some(file)),
            Selection::Named(Path::new(file).to_path_buf()),
            "{file}"
        );
    }
}

#[test]
fn a_hint_names_a_pipeline_by_its_name_when_that_finds_the_file() {
    let scratch = Scratch::new("shown");
    let named = scratch.write("project/pipelines/orders/pipeline.yaml");
    let other = scratch.write("elsewhere/pipeline.yaml");
    let places = scratch.places();

    assert_eq!(shown_in(&places, &named), "orders");
    assert_eq!(shown_in(&places, &other), other.display().to_string());
}
