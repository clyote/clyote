use std::path::{Path, PathBuf};

use crate::source_names::Known;

use super::{
    Places, Selection, is_project, looked_in, name_to_file, never_ran, project_above,
    required_message, run_elsewhere, select, shell_word, shown_in, unknown_message,
};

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
        self.write_text(path, "{}")
    }

    fn write_text(&self, path: &str, text: &str) -> PathBuf {
        let path = self.0.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, text).unwrap();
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
    // With no name, one place: the project, and the configuration directory only without one.
    assert_eq!(
        select(&places, None),
        Selection::Only {
            name: "orders".to_owned(),
            path: scratch.0.join("project/pipelines/orders/pipeline.yaml")
        }
    );
    assert_eq!(
        select(&places, Some("ordres")),
        Selection::Unknown {
            name: "ordres".to_owned(),
            names
        }
    );
}

#[test]
fn a_pipeline_written_as_one_file_has_a_name_in_a_project() {
    let scratch = Scratch::new("flat");
    let places = scratch.places();
    let pipeline = "kind: pipeline\n";
    let orders = scratch.write_text("project/pipelines/orders.yaml", pipeline);
    scratch.write_text("project/pipelines/orders.yml", pipeline);
    let users = scratch.write_text("project/pipelines/users.json", r#"{"kind": "pipeline"}"#);
    // One that does not parse is a Pipeline still, so that `validate` says why.
    let broken = scratch.write_text(
        "project/pipelines/broken.yaml",
        "kind: pipeline # the one\nid: \"open\n",
    );
    // None of these is a Pipeline, so none has a name.
    scratch.write_text("project/pipelines/values.yaml", "kind: manifest\n");
    scratch.write_text("project/pipelines/notes.yaml", "note: nothing\n");
    scratch.write_text("project/pipelines/readme.txt", pipeline);
    scratch.write_text("project/pipelines/.draft.yaml", pipeline);
    assert_eq!(
        places.pipelines().into_iter().collect::<Vec<_>>(),
        [
            ("broken".to_owned(), broken),
            ("orders".to_owned(), orders),
            ("users".to_owned(), users),
        ]
    );
    // The folder of a name wins over its file.
    let folder = scratch.write_text("project/pipelines/orders/pipeline.yaml", pipeline);
    assert_eq!(
        select(&places, Some("orders")),
        Selection::Named(folder.clone())
    );
    assert_eq!(shown_in(&places, &folder), "orders");
}

#[test]
fn a_file_is_used_as_written() {
    let scratch = Scratch::new("files");
    scratch.write("project/orders");
    let places = scratch.places();
    // The project here is above the folder the test runs in: its file is named through it.
    assert_eq!(
        select(&places, Some("orders")),
        Selection::Named(places.project.join("orders"))
    );
    // A file of the current folder is this one.
    assert_eq!(
        select(&places, Some("Cargo.toml")),
        Selection::Named(Path::new("./Cargo.toml").to_path_buf())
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

#[test]
fn manifests_are_listed_and_a_missing_name_says_which_pipelines_there_are() {
    let scratch = Scratch::new("kinds");
    let places = scratch.places();
    assert!(places.manifests().is_empty());
    assert_eq!(required_message(&places), "Name the pipeline.");
    let manifest = scratch.write("project/manifests/orders/manifest.yaml");
    scratch.write("config-root/config/manifests/orders/manifest.yaml");
    let bundled = scratch.write("config-root/config/manifests/users/manifest.yaml");
    assert_eq!(
        places.manifests().into_iter().collect::<Vec<_>>(),
        [
            ("orders".to_owned(), manifest),
            ("users".to_owned(), bundled)
        ]
    );
    scratch.write("project/pipelines/orders/pipeline.yaml");
    assert_eq!(required_message(&places), "Name the pipeline.");
    scratch.write("project/pipelines/users/pipeline.yaml");
    assert_eq!(
        required_message(&places),
        "Name the pipeline: there are several (orders, users)."
    );
    // A list past the length of a diagnostic gives the count and the command.
    for number in 0..20 {
        scratch.write(&format!(
            "project/pipelines/pipeline-{number:02}/pipeline.yaml"
        ));
    }
    assert_eq!(
        required_message(&places),
        "Name the pipeline: there are 22, as `clyote list pipelines` shows."
    );
}

#[test]
fn a_name_given_to_the_pipeline_option_becomes_its_file() {
    let scratch = Scratch::new("option");
    let path = scratch.write("project/pipelines/orders/pipeline.yaml");
    let places = scratch.places();
    let mut given = PathBuf::from("orders");
    name_to_file(&places, &mut given);
    assert_eq!(given, path);
    for kept in [
        "ordres",
        "gs://bucket/pipeline.yaml",
        "pipelines/orders.yaml",
    ] {
        let mut given = PathBuf::from(kept);
        name_to_file(&places, &mut given);
        assert_eq!(given, PathBuf::from(kept));
    }
}

#[test]
fn a_pipeline_that_never_ran_has_one_sentence() {
    assert_eq!(
        never_ran("orders", None, None),
        "nothing is committed yet for pipeline orders: no run has written to its destination. \
         Run `clyote run orders` first."
    );
    assert_eq!(
        never_ran("orders", Some("gs://bucket/_clyote/"), None),
        "nothing is committed yet for pipeline orders: no run has written to \
         gs://bucket/_clyote/. Run `clyote run orders` first, or check the destination in the \
         Pipeline."
    );
    assert_eq!(shell_word("a b"), "'a b'");
    assert_eq!(shell_word("it's"), "'it'\\''s'");
}

// A scheduler starts a command in another folder: the message of a name it does not find there
// says which folder was searched.
#[test]
fn a_name_not_found_says_which_folders_were_searched() {
    let said = looked_in();
    let searched = std::env::current_dir().unwrap().join("pipelines");
    assert!(said.contains(&searched.display().to_string()), "{said}");
    assert!(
        said.contains("or in the configuration directory ("),
        "{said}"
    );
    assert!(run_elsewhere().starts_with("Run the command in the project's folder"));
}

#[test]
fn a_name_that_is_a_source_is_answered_with_the_commands_for_the_source() {
    let steps = "Try it:\n  clyote run --source pokeapi --sample\nOr load it:\n  \
                 clyote create pipeline pokeapi --source pokeapi --destination local\n  \
                 clyote run pokeapi";
    assert_eq!(
        unknown_message("pokeapi", &[], Some(Known::Source)),
        format!("no pipeline named `pokeapi`.\n`pokeapi` is a source.\n{steps}")
    );
    let names = ["orders".to_owned()];
    assert_eq!(
        unknown_message("pokeapi", &names, Some(Known::Source)),
        format!(
            "no pipeline named `pokeapi`. Pipelines found: orders.\n`pokeapi` is a source.\n{steps}"
        )
    );
    // With no list of sources to read, nothing is claimed.
    assert_eq!(
        unknown_message("pokeapi", &names, Some(Known::Unsure)),
        format!(
            "no pipeline named `pokeapi`. Pipelines found: orders.\nIf `pokeapi` is a source:\n{steps}"
        )
    );
    for none in [None, Some(Known::Not)] {
        assert_eq!(
            unknown_message("pokeapi", &names, none),
            "no pipeline named `pokeapi`. Pipelines found: orders."
        );
    }
}

#[test]
fn a_project_is_found_from_a_folder_below_it_and_never_in_the_home_folder_above() {
    let root = std::env::temp_dir().join(format!("clyote-above-{}", std::process::id()));
    let project = root.join("home/work");
    let below = project.join("pipelines/orders/sql");
    std::fs::create_dir_all(&below).unwrap();
    std::fs::write(
        project.join("pipelines/orders/pipeline.yaml"),
        "kind: pipeline\n",
    )
    .unwrap();
    let home = root.join("home");
    assert_eq!(project_above(&below, Some(&home)), Some(project.clone()));
    // The home folder is one only to a command run in it, and an empty `pipelines/` is none.
    std::fs::create_dir_all(home.join("pipelines/x")).unwrap();
    std::fs::write(home.join("pipelines/x/pipeline.yaml"), "kind: pipeline\n").unwrap();
    let elsewhere = home.join("elsewhere/deep");
    std::fs::create_dir_all(&elsewhere).unwrap();
    std::fs::create_dir_all(home.join("elsewhere/pipelines")).unwrap();
    assert_eq!(project_above(&elsewhere, Some(&home)), None);
    std::fs::remove_dir_all(&root).unwrap();
}

/// A folder anybody may write into is no project found from below: somebody else may have put
/// the Pipeline there.
#[cfg(unix)]
#[test]
fn a_folder_anybody_may_write_to_is_no_project_above() {
    use std::os::unix::fs::PermissionsExt;
    let scratch = Scratch::new("open-to-all");
    let project = scratch.0.join("project");
    scratch.write("project/pipelines/x/pipeline.yaml");
    let below = project.join("work/deep");
    std::fs::create_dir_all(&below).unwrap();
    assert_eq!(project_above(&below, None), Some(project.clone()));
    let mode = |bits| std::fs::set_permissions(&project, std::fs::Permissions::from_mode(bits));
    mode(0o777).unwrap();
    assert_eq!(project_above(&below, None), None);
    mode(0o755).unwrap();
}

#[test]
fn a_project_holds_pipelines_or_a_manifest() {
    let root = std::env::temp_dir().join(format!("clyote-is-project-{}", std::process::id()));
    let file = |folder: &str, path: &str| {
        let path = root.join(folder).join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let version = clyote_core::product::document::API_VERSION;
        std::fs::write(path, format!("api_version: {version}\n")).unwrap();
    };
    file("other", "manifests/readme.txt");
    file("other", "src/main.rs");
    assert!(
        !is_project(&root.join("other")),
        "a folder of something else"
    );
    for (folder, held) in [
        ("a", "pipelines/orders.yaml"),
        ("b", "manifests/shop/manifest.yaml"),
        ("c", "manifests/official/github/0.1.0/manifest.yaml"),
    ] {
        file(folder, held);
        assert!(is_project(&root.join(folder)), "{held}");
    }
    // An empty `manifests/` makes no project, for `create manifest` as for `create pipeline`.
    std::fs::create_dir_all(root.join("empty/manifests")).unwrap();
    assert!(!is_project(&root.join("empty")), "an empty manifests/");
    // The `manifests/` folder of another program says nothing.
    let other = root.join("theirs/manifests/app");
    std::fs::create_dir_all(&other).unwrap();
    std::fs::write(other.join("manifest.yaml"), "api_version: apps/v1\n").unwrap();
    assert!(!is_project(&root.join("theirs")), "another program's");
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn with_no_project_the_only_pipeline_is_the_one_of_the_configuration_directory() {
    let scratch = Scratch::new("one-place");
    let path = scratch.write("config-root/config/pipelines/users/pipeline.yaml");
    assert_eq!(
        select(&scratch.places(), None),
        Selection::Only {
            name: "users".to_owned(),
            path
        }
    );
    // A project with no Pipeline has none, whatever the configuration directory holds.
    std::fs::create_dir_all(scratch.0.join("project/pipelines")).unwrap();
    assert_eq!(select(&scratch.places(), None), Selection::None);
}

#[test]
fn a_pipeline_at_the_top_of_the_configuration_directory_is_still_found() {
    let scratch = Scratch::new("older");
    let text = "kind: pipeline\n";
    let older = scratch.write_text("config-root/pipelines/orders/pipeline.yaml", text);
    let places = scratch.places();
    assert_eq!(
        select(&places, Some("orders")),
        Selection::Named(older.clone())
    );
    // The folder of one's own is no project, though it now looks like one.
    let inside = Places {
        project: scratch.0.join("config-root"),
        config: scratch.0.join("config-root"),
    };
    let newer = scratch.write_text("config-root/config/pipelines/users/pipeline.yaml", text);
    assert_eq!(
        inside.one().pipelines().into_values().collect::<Vec<_>>(),
        [older, newer]
    );
    // One of the same name in `config/` comes first.
    let same = scratch.write_text("config-root/config/pipelines/orders/pipeline.yaml", text);
    assert_eq!(select(&places, Some("orders")), Selection::Named(same));
}
