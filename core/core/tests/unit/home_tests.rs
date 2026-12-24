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
    let found = folders(None, Some(&home), None).config_root();
    assert_eq!(found.path, home.join(".clyote"));
    assert_eq!(found.notice(), None);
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
    std::fs::create_dir_all(home.join(".config/clyote/config")).unwrap();
    let named = home.join("elsewhere");
    let folders = folders(Some(&named), Some(&home), None);
    assert_eq!(folders.config_root().path, named);
    assert_eq!(folders.config_root().notice(), None);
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
fn the_former_folder_is_read_until_the_new_one_has_a_bundle() {
    let home = home("former");
    let former = home.join(".config/clyote");
    std::fs::create_dir_all(former.join("config")).unwrap();
    let folders = folders(None, Some(&home), None);

    let found = folders.config_root();
    assert_eq!(found.path, former);
    let notice = found.notice().expect("a line that says so");
    assert!(!notice.contains('\n'), "{notice}");
    assert!(
        notice.contains(&format!(
            "mv {} {}",
            former.display(),
            home.join(".clyote").display()
        )),
        "{notice}"
    );
    // Data is written under the new folder, which must not hide the former bundle.
    std::fs::create_dir_all(home.join(".clyote/data")).unwrap();
    let found = folders.config_root();
    assert_eq!(found.path, former);
    assert!(
        found.notice().unwrap().contains(&format!(
            "mv {}/config {}/",
            former.display(),
            home.join(".clyote").display()
        )),
        "{found:?}"
    );

    std::fs::create_dir_all(home.join(".clyote/config")).unwrap();
    assert_eq!(folders.config_root().path, home.join(".clyote"));
    // Nothing was moved.
    assert!(former.join("config").is_dir());
}

#[test]
fn the_former_folder_under_xdg_is_the_one_read() {
    let home = home("xdg");
    let xdg = home.join("xdg");
    std::fs::create_dir_all(xdg.join("clyote/config")).unwrap();
    let found = folders(None, Some(&home), Some(&xdg)).config_root();
    assert_eq!(found.path, xdg.join("clyote"));
    assert!(found.notice().is_some());
}

#[test]
fn without_a_home_folder_the_former_rule_stands() {
    let none = folders(None, None, None);
    assert_eq!(none.config_root().path, PathBuf::from(".config/clyote"));
    assert_eq!(
        none.local_root(Path::new("/srv/orders/pipeline.yaml")),
        None
    );
    let xdg = folders(None, None, Some(Path::new("/srv/xdg")));
    assert_eq!(xdg.config_root().path, PathBuf::from("/srv/xdg/clyote"));
    assert_eq!(xdg.local_root(Path::new("/srv/orders/pipeline.yaml")), None);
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

#[test]
fn the_move_takes_the_env_file_and_replaces_none() {
    let home = home("move-env");
    let former = home.join(".config/clyote");
    std::fs::create_dir_all(former.join("config")).unwrap();
    std::fs::write(former.join(".env"), "KEY=made-up\n").unwrap();
    std::fs::create_dir_all(home.join(".clyote/data")).unwrap();
    let folders = folders(None, Some(&home), None);

    let found = folders.config_root();
    let expected = format!(
        "mv {former}/config {former}/.env {}/",
        home.join(".clyote").display(),
        former = former.display()
    );
    assert!(found.notice().unwrap().ends_with(&expected), "{found:?}");
    assert_eq!(folders.env_root().path, former);
    // The line about the folder moves the file: no second line.
    assert_eq!(folders.env_notice(), None);

    std::fs::write(home.join(".clyote/.env"), "KEY=other\n").unwrap();
    let found = folders.config_root();
    assert!(!found.notice().unwrap().contains(".env"), "{found:?}");
    assert_eq!(folders.env_root().path, home.join(".clyote"));
}

#[test]
fn the_former_env_file_is_read_while_the_new_folder_has_none() {
    let home = home("former-env");
    let former = home.join(".config/clyote");
    let new = home.join(".clyote");
    std::fs::create_dir_all(&former).unwrap();
    std::fs::write(former.join(".env"), "KEY=made-up\n").unwrap();
    std::fs::create_dir_all(new.join("config")).unwrap();
    let folders = folders(None, Some(&home), None);

    // The bundle has moved and the file has not.
    assert_eq!(folders.config_root().path, new);
    assert_eq!(
        folders.env_folder_of(&new.join("config")),
        Some(former.clone())
    );
    let notice = folders.env_notice().expect("a line that says so");
    assert!(!notice.contains('\n'), "{notice}");
    assert!(
        notice.ends_with(&format!("mv {}/.env {}/", former.display(), new.display())),
        "{notice}"
    );

    std::fs::write(new.join(".env"), "KEY=other\n").unwrap();
    assert_eq!(
        folders.env_folder_of(&new.join("config")),
        Some(new.clone())
    );
    assert_eq!(folders.env_notice(), None);
    // Named by its path, the former bundle keeps its own file.
    assert_eq!(
        folders.env_folder_of(&former.join("config")),
        Some(former.clone())
    );
    assert_eq!(folders.env_folder_of(&home.join("project")), None);
}

#[test]
fn a_named_folder_reads_its_own_env_file_and_no_other() {
    let home = home("named-env");
    let former = home.join(".config/clyote");
    std::fs::create_dir_all(&former).unwrap();
    std::fs::write(former.join(".env"), "KEY=made-up\n").unwrap();
    let named = home.join("elsewhere");
    let folders = folders(Some(&named), Some(&home), None);
    assert_eq!(folders.env_root().path, named);
    assert_eq!(folders.env_notice(), None);
    assert_eq!(
        folders.env_folder_of(&named.join("config")),
        Some(named.clone())
    );
    assert_eq!(folders.env_folder_of(&former.join("config")), None);
    assert!(!folders.env_folders().contains(&former));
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
