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
    // What is not relative, and what is refused anyway, stays.
    let absolute = folders.0.join("shop.duckdb");
    for path in [absolute.to_str().unwrap(), ":memory:", "md:shop", ""] {
        assert_eq!(folders.bound(path), Ok(None), "{path}");
    }
}

/// DuckDB writes `~/x` in the home directory. Every other look at the file, for `query`, `check`
/// or `status`, has to find it there, so the path is written out once for all of them.
#[test]
fn a_path_from_the_home_directory_is_written_out() {
    assert_eq!(in_home(Some("/srv/a"), "~/x.duckdb"), "/srv/a/x.duckdb");
    assert_eq!(in_home(Some("/srv/a"), "~"), "/srv/a");
    // Only `~` alone or before a separator is the home directory.
    for name in ["~x.duckdb", "~bob/x.duckdb"] {
        assert_eq!(in_home(Some("/srv/a"), name), name);
    }
    assert_eq!(in_home(Some("/srv/a"), "data/~x"), "data/~x");
    assert_eq!(in_home(None, "~/x.duckdb"), "~/x.duckdb");
    assert_eq!(in_home(Some(""), "~/x.duckdb"), "~/x.duckdb");

    let folders = Folders::new("home");
    // Bound to the Pipeline's folder, so that DuckDB is not given a path it would expand.
    assert_eq!(
        folders.bound("~x.duckdb"),
        Ok(folders.expected("~x.duckdb"))
    );
    let written = from_home("~/shop.duckdb").into_owned();
    assert!(!written.starts_with('~'), "{written}");
    assert_eq!(folders.bound("~/shop.duckdb"), Ok(Some(written.clone())));
    let destination = serde_json::json!({
        "type": "duckdb", "path": "~/shop.duckdb", "schema": {"type": "object"}
    });
    assert_eq!(
        crate::DestinationConfig::parse(&destination).unwrap().path,
        written
    );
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
