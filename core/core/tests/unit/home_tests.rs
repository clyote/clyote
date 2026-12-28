use super::*;

fn folders(config_dir: Option<&Path>, home: Option<&Path>, xdg: Option<&Path>) -> Folders {
    let value = |path: Option<&Path>| path.map(|path| path.as_os_str().to_owned());
    Folders {
        config_dir: value(config_dir),
        home: value(home),
        xdg_config_home: value(xdg),
    }
}

/// An empty folder of one test that stands for a home folder.
fn home(label: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("clyote-home-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[test]
fn the_root_is_the_folder_under_home_and_nothing_is_created() {
    let home = home("new");
    assert_eq!(
        folders(None, Some(&home), None).config_root(),
        home.join(".clyote")
    );
    assert!(!home.join(".clyote").exists());
    assert_eq!(
        folders(None, Some(&home), None).local_root(&home.join("orders/pipeline.yaml")),
        Some(home.join(".clyote"))
    );
    assert!(folders(None, Some(&home), None).shares_local_root(&home.join(".clyote")));
    assert!(!folders(None, Some(&home), None).shares_local_root(&home.join("project")));
}

#[test]
fn the_named_folder_wins_and_holds_the_data_too() {
    let home = home("named");
    let named = home.join("elsewhere");
    let folders = folders(Some(&named), Some(&home), None);
    assert_eq!(folders.config_root(), named);
    assert_eq!(
        folders.local_root(&home.join("project/pipelines/orders/pipeline.yaml")),
        Some(named.clone())
    );
    assert_eq!(
        folders.boundary_of(&named.join("data/orders")),
        Some(named.clone())
    );
    assert_eq!(folders.boundary_of(&home.join(".clyote/data")), None);
}

#[test]
fn without_a_home_folder_the_xdg_rule_stands() {
    let none = folders(None, None, None);
    assert_eq!(none.config_root(), PathBuf::from(".config/clyote"));
    assert_eq!(
        none.local_root(Path::new("/srv/orders/pipeline.yaml")),
        None
    );
    let xdg = folders(None, None, Some(Path::new("/srv/xdg")));
    assert_eq!(xdg.config_root(), PathBuf::from("/srv/xdg/clyote"));
    assert_eq!(xdg.local_root(Path::new("/srv/orders/pipeline.yaml")), None);
}

#[test]
fn the_env_file_of_a_bundle_is_that_of_its_configuration_folder() {
    let home = home("env");
    let new = home.join(".clyote");
    let found = folders(None, Some(&home), None);
    assert_eq!(found.env_folder_of(&new.join("config")), Some(new.clone()));
    assert_eq!(found.env_folder_of(&home.join("project")), None);
    // A server masks a `.env` under `~/.config` too.
    assert_eq!(found.env_folders(), [new, home.join(".config/clyote")]);

    let named = home.join("elsewhere");
    let found = folders(Some(&named), Some(&home), None);
    assert_eq!(
        found.env_folder_of(&named.join("config")),
        Some(named.clone())
    );
    assert_eq!(found.env_folders(), [named]);
}

#[test]
fn a_folder_that_is_not_absolute_holds_no_data() {
    assert_eq!(
        folders(Some(Path::new("here")), None, None)
            .local_root(Path::new("/srv/pipelines/orders/pipeline.yaml")),
        None
    );
}

#[test]
fn a_project_keeps_its_data_above_its_pipelines_folder() {
    let home = home("project");
    let folders = folders(None, Some(&home), None);
    let project = std::fs::canonicalize(&home).unwrap().join("shop");
    std::fs::create_dir_all(project.join("pipelines/orders")).unwrap();
    for document in [
        project.join("pipelines/orders/pipeline.yaml"),
        project.join("pipelines/orders.yaml"),
        // Not written yet, as `create pipeline` checks it.
        project.join("pipelines/customers/pipeline.yaml"),
    ] {
        assert_eq!(
            folders.local_root(&document),
            Some(project.clone()),
            "{}",
            document.display()
        );
    }
    std::fs::create_dir_all(project.join("config/pipelines/orders")).unwrap();
    assert_eq!(
        folders.local_root(&project.join("config/pipelines/orders/pipeline.yaml")),
        Some(project.clone())
    );
    assert_eq!(
        folders.local_root(&project.join("orders/pipeline.yaml")),
        Some(home.join(".clyote"))
    );
}

/// A link to `pipelines/` does not take the records with it: they stay in the project that holds
/// the link, where its `settings.yaml` is read, and two projects that link one folder share none.
#[cfg(unix)]
#[test]
fn a_linked_pipelines_folder_keeps_its_data_in_the_project_that_holds_the_link() {
    let home = home("linked");
    let folders = folders(None, Some(&home), None);
    let root = std::fs::canonicalize(&home).unwrap();
    // The folder linked has a name of its own.
    let shared = root.join("team/shared");
    std::fs::create_dir_all(shared.join("orders")).unwrap();
    for name in ["shop", "depot"] {
        let project = root.join(name);
        std::fs::create_dir_all(&project).unwrap();
        std::os::unix::fs::symlink(&shared, project.join("pipelines")).unwrap();
        let document = project.join("pipelines/orders/pipeline.yaml");
        assert_eq!(folders.local_root(&document), Some(project.clone()));
        assert_eq!(
            crate::settings::file_of(&document),
            Some(project.join("settings.yaml"))
        );
    }
    // A link to a project spells the same folder as the project.
    std::os::unix::fs::symlink(root.join("shop"), root.join("alias")).unwrap();
    assert_eq!(
        folders.local_root(&root.join("alias/pipelines/orders/pipeline.yaml")),
        Some(root.join("shop"))
    );
    // As does a link to the `config/` of a bundle.
    std::fs::create_dir_all(root.join("app/config/pipelines")).unwrap();
    std::os::unix::fs::symlink(root.join("app/config"), root.join("named")).unwrap();
    for document in [
        "named/pipelines/orders.yaml",
        "app/config/pipelines/orders.yaml",
    ] {
        assert_eq!(
            folders.local_root(&root.join(document)),
            Some(root.join("app")),
            "{document}"
        );
    }
}

#[test]
fn a_person_reads_a_path_under_the_home_folder_from_the_tilde() {
    let home = Some(std::ffi::OsStr::new("/home/x"));
    let read = |path: &str| below_home(Path::new(path), home);
    assert_eq!(read("/home/x/.clyote/config"), "~/.clyote/config");
    assert_eq!(read("/home/x/data/raw/shop/"), "~/data/raw/shop/");
    assert_eq!(read("/home/xavier/data"), "/home/xavier/data");
    assert_eq!(read("data/raw"), "data/raw");
    assert_eq!(read("gs://bucket/data/"), "gs://bucket/data/");
    for none in [None, Some(""), Some("/")] {
        assert_eq!(
            below_home(Path::new("/srv/data"), none.map(std::ffi::OsStr::new)),
            "/srv/data"
        );
    }
}
