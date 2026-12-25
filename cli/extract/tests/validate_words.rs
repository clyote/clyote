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
    assert_eq!(several.code, Some(64), "{}", several.all());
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

/// Neither of two options that name the pipeline is left out in silence.
#[test]
fn the_former_pipeline_option_beside_a_selection_is_refused() {
    let project = Project::empty();
    project.pipeline("orders");
    project.pipeline("users");
    for arguments in [
        &["validate", "--pipeline", "orders", "-s", "users"][..],
        &["validate", "-s", "users", "--pipeline", "orders", "--json"],
    ] {
        let refused = project.run(arguments);
        assert_eq!(refused.code, Some(64), "{}", refused.all());
        assert!(refused.stdout.is_empty(), "{}", refused.all());
        assert!(
            refused.stderr.contains("both name the pipeline: give one."),
            "{}",
            refused.all()
        );
    }
}

/// With several and none named, `validate pipeline` and `validate manifest` answer alike, and a
/// shipped manifest is not answered with the pipelines of the bundle.
#[test]
fn several_and_none_named_is_a_usage_error_for_both_words() {
    let project = Project::empty();
    project.pipeline("orders");
    project.pipeline("users");
    project.manifest("catalog");
    for arguments in [
        &["validate", "pipeline"][..],
        &["validate", "pipeline", "--json"],
        &["validate", "manifest"],
    ] {
        let refused = project.run(arguments);
        assert_eq!(refused.code, Some(64), "{arguments:?}: {}", refused.all());
        assert!(refused.stdout.is_empty(), "{}", refused.all());
        assert!(refused.stderr.contains("orders") || arguments[1] == "manifest");
        assert!(
            !refused.stderr.contains("In the pipeline file"),
            "{}",
            refused.all()
        );
    }
    let shipped = project.run(&["validate", "manifest", "github"]);
    assert_eq!(shipped.code, Some(64), "{}", shipped.all());
    assert!(
        !shipped.stderr.contains("Pipelines found"),
        "{}",
        shipped.all()
    );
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
    assert_eq!(several.code, Some(64), "{}", several.all());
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

/// What `create pipeline` is given beside the source, for each source type it writes with no
/// network. `None` for a type this list does not know, which fails the test.
fn values_of(source: &str) -> Option<&'static [&'static str]> {
    Some(match source {
        "pokeapi" | "files" => &[],
        "github" => &[
            "--source-value",
            "owner=example",
            "--source-value",
            r#"repositories=["example"]"#,
        ],
        "sheets" => &["--source-value", "spreadsheet=stand-in-spreadsheet-id"],
        "google-ads" => &[
            "--source-value",
            "customer_id=1234567890",
            "--source-value",
            "start_date=2026-01-01",
            "--source-secret",
            "service_account_key=env:EXAMPLE_SECRET",
        ],
        "google-analytics" => &[
            "--source-value",
            "property_id=123456789",
            "--source-value",
            "start_date=2026-01-01",
            "--source-secret",
            "service_account_key=env:EXAMPLE_SECRET",
        ],
        "hubspot" => &["--source-secret", "access_token=env:EXAMPLE_SECRET"],
        "jira" => &[
            "--source-value",
            "site=example.atlassian.net",
            "--source-value",
            "email=reader@example.com",
            "--source-secret",
            "api_token=env:EXAMPLE_SECRET",
        ],
        "meta-ads" => &[
            "--source-value",
            "account_id=1234567890",
            "--source-value",
            "start_date=2026-01-01",
            "--source-secret",
            "access_token=env:EXAMPLE_SECRET",
        ],
        "notion" => &["--source-secret", "token=env:EXAMPLE_SECRET"],
        "salesforce" => &[
            "--source-value",
            "my_domain=example",
            "--source-value",
            "client_id=example-client",
            "--source-secret",
            "client_secret=env:EXAMPLE_SECRET",
        ],
        "shopify" => &[
            "--source-value",
            "shop=example-shop",
            "--source-value",
            "client_id=example-client",
            "--source-secret",
            "client_secret=env:EXAMPLE_SECRET",
        ],
        "slack" => &["--source-secret", "bot_token=env:EXAMPLE_SECRET"],
        "stripe" => &["--source-secret", "api_key=env:EXAMPLE_SECRET"],
        "zendesk" => &[
            "--source-value",
            "subdomain=example",
            "--source-value",
            "client_id=example-client",
            "--source-secret",
            "client_secret=env:EXAMPLE_SECRET",
        ],
        "bigquery" => &[
            "--source-value",
            "project=example-project",
            "--source-value",
            "dataset=example",
            "--stream",
            "orders",
        ],
        "duckdb" => &["--source-value", "path=source.duckdb", "--stream", "orders"],
        "mssql" | "mysql" | "postgres" => &[
            "--source-value",
            "host=db.example.test",
            "--source-value",
            "database=app",
            "--source-value",
            "username=reader",
            "--source-secret",
            "password=env:EXAMPLE_SECRET",
            "--stream",
            "orders",
        ],
        _ => return None,
    })
}

/// The source types of the build, as `list manifests` gives them.
fn shipped_sources() -> Vec<String> {
    let listed = Project::empty().run(&["list", "manifests", "--json"]);
    assert_eq!(listed.code, Some(0), "{}", listed.all());
    listed.json()["sources"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|source| source["origin"] == "shipped")
        .map(|source| source["id"].as_str().unwrap().to_owned())
        .collect()
}

/// The project `create pipeline` writes for `source`, into a local directory, and what it said.
fn created_for(source: &str) -> (Project, Said) {
    let project = Project::empty();
    let values =
        values_of(source).unwrap_or_else(|| panic!("give `values_of` the source type {source}"));
    let mut arguments = vec![
        "create",
        "pipeline",
        "orders",
        "--source",
        source,
        "--destination",
        "local",
        "--destination-value",
        "path=data",
        "--destination-value",
        "format=parquet",
        "--yes",
    ];
    arguments.extend_from_slice(values);
    let made = project.run(&arguments);
    assert_eq!(made.code, Some(0), "{source}: {}", made.all());
    (project, made)
}

#[test]
fn what_create_pipeline_writes_is_valid_alone_and_by_its_manifest() {
    let sources = shipped_sources();
    assert!(
        sources.iter().any(|source| source == "pokeapi"),
        "{sources:?}"
    );
    for source in &sources {
        let (project, made) = created_for(source);
        // Only a manifest of files or of a spreadsheet holds streams to replace.
        assert_eq!(
            made.all()
                .contains("are an example: replace them with yours"),
            matches!(source.as_str(), "files" | "sheets"),
            "{source}: {}",
            made.all()
        );
        for arguments in [
            vec!["validate"],
            vec!["validate", "manifest", source],
            vec!["show", "manifest", source],
        ] {
            let said = project.run(&arguments);
            assert_eq!(said.code, Some(0), "{source} {arguments:?}: {}", said.all());
        }
        let manifest = format!("manifests/{source}/manifest.yaml");
        let report = project.run(&["validate", "manifest", &manifest, "--json"]);
        assert_eq!(report.code, Some(0), "{source}: {}", report.all());
        assert_eq!(report.json()["kind"], "manifest", "{}", report.all());
        assert_eq!(report.json()["id"], source.as_str(), "{}", report.all());
        assert_eq!(report.json()["valid"], true, "{}", report.all());
    }
}

/// `show manifest` of a source type's manifest gives the modes the type takes and the schema the
/// stream declares, which for `files` is `columns`, as `list streams` does.
#[cfg(feature = "files")]
#[test]
fn show_manifest_gives_a_files_stream_its_modes_and_its_schema() {
    let project = Project::empty();
    project.write(
        "manifests/drop/manifest.yaml",
        "api_version: clyote/v1\nkind: files\nformat: csv\nstreams:\n  - name: orders\n    path: file:///data/orders/\n    columns:\n      - name: order_id\n        type: integer\n",
    );

    let shown = project.run(&["show", "manifest", "drop", "--json"]);

    assert_eq!(shown.code, Some(0), "{}", shown.all());
    let stream = &shown.json()["streams"][0];
    assert_eq!(
        stream["sync_modes"],
        serde_json::json!(["full_refresh", "incremental"]),
        "{}",
        shown.all()
    );
    assert_eq!(stream["schema_declared"], true, "{}", shown.all());
}

#[test]
fn a_broken_manifest_of_a_source_type_is_refused_at_its_field() {
    let sources = shipped_sources();
    // The type, a change of its manifest and the field the refusal points at.
    for (source, from, to, field) in [
        ("files", "format: parquet", "format: tsv", "/format"),
        (
            "sheets",
            "      - customer\n",
            "      - order_id\n",
            "/sheets/0",
        ),
        (
            "postgres",
            "kind: postgres\n",
            "kind: postgres\nstreams:\n  - name: orders\n    primary_key: [id]\n",
            "/streams/0",
        ),
        (
            "mysql",
            "kind: mysql\n",
            "kind: mysql\nstreams:\n  - name: orders\n    cursor_field: 7\n",
            "/streams/0",
        ),
        (
            "mssql",
            "kind: mssql\n",
            "kind: mssql\nstreams: []\n",
            "/streams",
        ),
        (
            "duckdb",
            "kind: duckdb\n",
            "kind: duckdb\nstreams: []\n",
            "/streams",
        ),
        (
            "bigquery",
            "kind: bigquery\n",
            "kind: bigquery\nstreams: []\n",
            "/streams",
        ),
    ] {
        if !sources.iter().any(|known| known == source) {
            continue;
        }
        let (project, _) = created_for(source);
        let manifest = format!("manifests/{source}/manifest.yaml");
        let text = std::fs::read_to_string(project.0.join(&manifest)).unwrap();
        assert!(text.contains(from), "{source}: {text}");
        project.write(&manifest, &text.replacen(from, to, 1));
        let refused = project.run(&["validate", "manifest", source, "--json"]);
        assert_eq!(refused.code, Some(2), "{source}: {}", refused.all());
        let diagnostics: Value = serde_json::from_str(&refused.stderr)
            .unwrap_or_else(|error| panic!("{error}: {}", refused.all()));
        let path = diagnostics[0]["path"].as_str().unwrap();
        assert!(path.starts_with(field), "{source}: {diagnostics}");
    }
}

#[test]
fn a_manifest_of_a_type_the_build_lacks_is_refused_as_not_compiled() {
    if cfg!(feature = "postgres") {
        return;
    }
    let project = Project::empty();
    project.write(
        "manifests/postgres/manifest.yaml",
        "api_version: clyote/v1\nkind: postgres\n",
    );
    let refused = project.run(&["validate", "manifest", "postgres"]);
    assert_eq!(refused.code, Some(2), "{}", refused.all());
    assert!(
        refused.stderr.contains("CLY-TYPE-NOT-COMPILED")
            && refused.stderr.contains("Cargo feature `postgres`"),
        "{}",
        refused.all()
    );
}
