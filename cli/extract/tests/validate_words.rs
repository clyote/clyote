//! `clyote validate` with the word that says what is checked, and without it: everything in the
//! bundle. A project is made as a person makes it, with `create pipeline`.
#![cfg(all(feature = "http", feature = "localfs", feature = "gcs"))]

use std::path::PathBuf;
use std::process::Command;

use serde_json::Value;

struct Project(PathBuf);

struct Said {
    code: Option<i32>,
    stdout: String,
    stderr: String,
}

impl Said {
    fn all(&self) -> String {
        format!(
            "exit {:?}\nstdout:\n{}\nstderr:\n{}",
            self.code, self.stdout, self.stderr
        )
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.stdout).unwrap_or_else(|error| panic!("{error}: {}", self.all()))
    }
}

impl Project {
    fn empty() -> Self {
        let path = std::env::temp_dir().join(format!(
            "clyote-validate-words-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path.canonicalize().unwrap())
    }

    fn run(&self, arguments: &[&str]) -> Said {
        let output = Command::new(env!("CARGO_BIN_EXE_clyote-extract"))
            .args(arguments)
            .current_dir(&self.0)
            .env("CLYOTE_CONFIG_DIR", self.0.join("config-root"))
            .output()
            .expect("clyote starts");
        Said {
            code: output.status.code(),
            stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        }
    }

    /// A Pipeline `name` from the shipped manifest `pokeapi`, into a local directory.
    fn pipeline(&self, name: &str) {
        let path = format!("path={}", self.0.join("data").display());
        let made = self.run(&[
            "create",
            "pipeline",
            name,
            "--source",
            "pokeapi",
            "--destination",
            "local",
            "--destination-value",
            &path,
            "--destination-value",
            "format=parquet",
            "--yes",
        ]);
        assert_eq!(made.code, Some(0), "{}", made.all());
    }

    /// The manifest `id`, a copy of the one the first Pipeline brought.
    fn manifest(&self, id: &str) {
        let text = std::fs::read_to_string(self.0.join("manifests/pokeapi/manifest.yaml")).unwrap();
        assert!(text.contains("\nid: pokeapi\n"), "{text}");
        let folder = self.0.join("manifests").join(id);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(
            folder.join("manifest.yaml"),
            text.replace("\nid: pokeapi\n", &format!("\nid: {id}\n")),
        )
        .unwrap();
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

#[test]
fn one_pipeline_and_its_manifest_are_one_document() {
    let project = Project::empty();
    project.pipeline("orders");

    let alone = project.run(&["validate"]);
    let named = project.run(&["validate", "pipeline", "orders"]);
    assert_eq!(alone.code, Some(0), "{}", alone.all());
    assert_eq!(named.code, Some(0), "{}", named.all());
    assert_eq!(alone.stdout, named.stdout);
    assert!(alone.stdout.starts_with("Pipeline orders is valid."));
    assert!(alone.stderr.contains("Using pipeline `orders`"));

    let alone = project.run(&["validate", "--json"]);
    let named = project.run(&["validate", "pipeline", "orders", "--json"]);
    assert_eq!(alone.stdout, named.stdout);
    assert!(
        alone.json()["pipeline_sha256"].is_string(),
        "{}",
        alone.all()
    );

    // The manifest by its word, by name or file; with no name, the only one.
    for arguments in [
        &["validate", "manifest", "pokeapi"][..],
        &["validate", "manifest"],
        &["validate", "manifest", "manifests/pokeapi/manifest.yaml"],
    ] {
        let checked = project.run(arguments);
        assert_eq!(checked.code, Some(0), "{}", checked.all());
        assert!(
            checked.stdout.starts_with("Manifest pokeapi is valid ("),
            "{}",
            checked.all()
        );
    }
}

#[test]
fn everything_in_the_bundle_is_one_line_each() {
    let project = Project::empty();
    project.pipeline("orders");
    project.pipeline("users");
    project.manifest("customers");

    let all = project.run(&["validate"]);
    assert_eq!(all.code, Some(0), "{}", all.all());
    let lines: Vec<&str> = all.stdout.lines().collect();
    assert_eq!(lines.len(), 4, "{}", all.all());
    assert!(
        lines[0].starts_with("Pipeline orders is valid."),
        "{}",
        all.all()
    );
    assert!(
        lines[1].starts_with("Pipeline users is valid."),
        "{}",
        all.all()
    );
    assert!(
        lines[2].starts_with("Manifest customers is valid ("),
        "{}",
        all.all()
    );
    assert!(
        lines[3].starts_with("Manifest pokeapi is valid ("),
        "{}",
        all.all()
    );

    let all = project.run(&["validate", "--json"]);
    let listed = all.json();
    let described: Vec<(&str, &str, bool)> = listed
        .as_array()
        .expect("a list")
        .iter()
        .map(|entry| {
            (
                entry["kind"].as_str().unwrap(),
                entry["name"].as_str().unwrap(),
                entry["valid"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        described,
        [
            ("pipeline", "orders", true),
            ("pipeline", "users", true),
            ("manifest", "customers", true),
            ("manifest", "pokeapi", true),
        ]
    );
    assert!(listed[0]["report"]["pipeline_sha256"].is_string());

    // One that is refused makes the whole refused, and the others are still checked.
    project.write(
        "manifests/broken/manifest.yaml",
        "kind: manifest\nid: broken\n",
    );
    project.write("pipelines/bad/pipeline.yaml", "kind: pipeline\nid: bad\n");
    let all = project.run(&["validate"]);
    assert_eq!(all.code, Some(2), "{}", all.all());
    assert!(
        all.stdout.contains("Pipeline bad is not valid."),
        "{}",
        all.all()
    );
    assert!(
        all.stdout.contains("Manifest broken is not valid."),
        "{}",
        all.all()
    );
    assert!(
        all.stdout.contains("Pipeline orders is valid."),
        "{}",
        all.all()
    );
    assert!(all.stderr.contains("CLY-"), "{}", all.all());

    let all = project.run(&["validate", "--json"]);
    assert_eq!(all.code, Some(2), "{}", all.all());
    let listed = all.json();
    let refused: Vec<&str> = listed
        .as_array()
        .expect("a list")
        .iter()
        .filter(|entry| entry["valid"] == false)
        .map(|entry| {
            assert!(entry["diagnostics"][0]["code"].is_string(), "{entry}");
            entry["name"].as_str().unwrap()
        })
        .collect();
    assert_eq!(refused, ["bad", "broken"]);
}

#[test]
fn a_stage_is_of_one_pipeline() {
    let project = Project::empty();
    project.pipeline("orders");
    project.pipeline("users");

    let several = project.run(&["validate", "--stage", "clean"]);
    assert_eq!(several.code, Some(2), "{}", several.all());
    assert!(
        several
            .stderr
            .contains("Name the pipeline: there are several (orders, users)."),
        "{}",
        several.all()
    );
    let unknown = project.run(&["validate", "pipeline", "orders", "--stage", "clean"]);
    assert_eq!(unknown.code, Some(2), "{}", unknown.all());
    for arguments in [
        &["validate", "manifest", "pokeapi", "--stage", "clean"][..],
        &["validate", "--stage", "clean", "manifest", "pokeapi"],
    ] {
        let refused = project.run(arguments);
        assert_eq!(refused.code, Some(64), "{}", refused.all());
    }
}

#[test]
fn an_empty_folder_says_what_to_create() {
    let project = Project::empty();
    let empty = project.run(&["validate"]);
    assert_eq!(empty.code, Some(2), "{}", empty.all());
    assert!(empty.stdout.is_empty(), "{}", empty.all());
    for part in [
        "CLY-VALIDATE-BUNDLE-EMPTY",
        "clyote create pipeline",
        "clyote create manifest",
    ] {
        assert!(empty.stderr.contains(part), "{}", empty.all());
    }
}

#[test]
fn a_name_of_the_other_kind_gives_the_command_that_checks_it() {
    let project = Project::empty();
    project.pipeline("orders");
    project.manifest("customers");

    let unknown = project.run(&["validate", "pipeline", "customers"]);
    assert_eq!(unknown.code, Some(64), "{}", unknown.all());
    assert!(
        unknown.stderr.contains(
            "no pipeline named `customers`. Pipelines found: orders. Manifests found: customers, \
             pokeapi. There is a manifest of that name: `clyote validate manifest customers`."
        ),
        "{}",
        unknown.all()
    );
    // The former form says the same.
    let former = project.run(&["validate", "customers"]);
    assert_eq!(former.code, Some(64), "{}", former.all());
    assert!(
        former
            .stderr
            .contains("`clyote validate manifest customers`"),
        "{}",
        former.all()
    );

    let unknown = project.run(&["validate", "manifest", "orders"]);
    assert_eq!(unknown.code, Some(64), "{}", unknown.all());
    assert!(
        unknown.stderr.contains("`clyote validate pipeline orders`"),
        "{}",
        unknown.all()
    );

    let neither = project.run(&["validate", "manifest", "nothing"]);
    assert_eq!(neither.code, Some(64), "{}", neither.all());
    assert!(
        neither.stderr.contains(
            "no manifest named `nothing`. Manifests found: customers, pokeapi. Pipelines found: \
             orders."
        ),
        "{}",
        neither.all()
    );

    let project_word = project.run(&["validate", "project", "orders"]);
    assert_eq!(project_word.code, Some(64), "{}", project_word.all());
    assert!(
        project_word
            .stderr
            .contains("`clyote validate pipeline orders`"),
        "{}",
        project_word.all()
    );

    // A file of another kind says its kind and the command.
    let file = project.run(&["validate", "pipeline", "manifests/pokeapi/manifest.yaml"]);
    assert_eq!(file.code, Some(2), "{}", file.all());
    assert!(
        file.stderr
            .contains("`clyote validate manifest manifests/pokeapi/manifest.yaml`"),
        "{}",
        file.all()
    );
}

#[test]
fn a_pipeline_named_like_a_word_is_named_after_the_word() {
    let project = Project::empty();
    for name in ["pipeline", "manifest", "project"] {
        project.pipeline(name);
        let checked = project.run(&["validate", "pipeline", name]);
        assert_eq!(checked.code, Some(0), "{}", checked.all());
        assert!(
            checked
                .stdout
                .starts_with(&format!("Pipeline {name} is valid.")),
            "{}",
            checked.all()
        );
    }
    // The word alone is the word, not the name.
    let manifest = project.run(&["validate", "manifest"]);
    assert!(
        manifest.stdout.starts_with("Manifest pokeapi is valid ("),
        "{}",
        manifest.all()
    );
    let several = project.run(&["validate", "pipeline"]);
    assert_eq!(several.code, Some(2), "{}", several.all());
    let file = project.run(&["validate", "project"]);
    assert_eq!(file.code, Some(64), "{}", file.all());
}

#[test]
fn the_form_without_the_word_runs_and_says_the_new_one_once() {
    let project = Project::empty();
    project.pipeline("orders");

    let former = project.run(&["validate", "orders"]);
    assert_eq!(former.code, Some(0), "{}", former.all());
    assert!(former.stdout.starts_with("Pipeline orders is valid."));
    assert_eq!(
        former
            .stderr
            .matches("`clyote validate orders` is now `clyote validate pipeline orders`")
            .count(),
        1,
        "{}",
        former.all()
    );
    assert!(!former.stdout.contains("is now"), "{}", former.all());

    let file = project.run(&["validate", "manifests/pokeapi/manifest.yaml", "--json"]);
    assert_eq!(file.code, Some(0), "{}", file.all());
    assert_eq!(file.json()["kind"], "manifest");
    assert!(
        file.stderr
            .contains("`clyote validate manifest manifests/pokeapi/manifest.yaml`"),
        "{}",
        file.all()
    );

    // A refusal with `--json` stays the one document on standard error.
    project.write("broken.yaml", "kind: manifest\nid: broken\n");
    let refused = project.run(&["validate", "broken.yaml", "--json"]);
    assert_eq!(refused.code, Some(2), "{}", refused.all());
    let diagnostics: Value = serde_json::from_str(&refused.stderr)
        .unwrap_or_else(|error| panic!("{error}: {}", refused.all()));
    assert!(diagnostics[0]["code"].is_string(), "{diagnostics}");
}
