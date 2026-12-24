use super::*;

struct Folders(PathBuf);

impl Folders {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "clyote-duckdb-folder-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("pipelines/orders")).unwrap();
        Self(root)
    }

    fn pipeline(&self) -> PathBuf {
        self.0.join("pipelines/orders")
    }

    fn bound(&self, path: &str) -> Result<Option<String>, &'static str> {
        from_folders(&self.pipeline(), &self.0, path)
    }

    fn expected(&self, relative: &str) -> Option<String> {
        self.pipeline().join(relative).to_str().map(str::to_owned)
    }
}

impl Drop for Folders {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_relative_path_is_read_from_the_pipelines_folder() {
    let folders = Folders::new("relative");
    assert_eq!(
        folders.bound("shop.duckdb"),
        Ok(folders.expected("shop.duckdb"))
    );
    assert_eq!(
        folders.bound("./data/shop.duckdb"),
        Ok(folders.expected("data/shop.duckdb"))
    );
    assert_eq!(
        folders.bound("../shop.duckdb"),
        Ok(folders.expected("../shop.duckdb"))
    );
    // What is not relative, and what the engine or the checks read their own way, stays.
    let absolute = folders.0.join("shop.duckdb");
    for path in [
        absolute.to_str().unwrap(),
        "~/shop.duckdb",
        ":memory:",
        "md:shop",
        "",
    ] {
        assert_eq!(folders.bound(path), Ok(None), "{path}");
    }
}

#[test]
fn a_database_left_in_the_current_folder_is_named_and_not_replaced() {
    let folders = Folders::new("left");
    std::fs::write(folders.0.join("shop.duckdb"), b"rows").unwrap();
    let message = folders.bound("shop.duckdb").unwrap_err();
    for place in [
        folders.pipeline().join("shop.duckdb"),
        folders.0.join("shop.duckdb"),
    ] {
        assert!(message.contains(&place.display().to_string()), "{message}");
    }
    assert!(message.contains("absolute path"), "{message}");
    // Once the Pipeline's folder has its own file, that one is meant.
    std::fs::write(folders.pipeline().join("shop.duckdb"), b"rows").unwrap();
    assert_eq!(
        folders.bound("shop.duckdb"),
        Ok(folders.expected("shop.duckdb"))
    );
}
