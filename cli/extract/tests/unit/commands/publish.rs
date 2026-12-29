use super::*;

fn files(entries: &[(&str, &str)]) -> Files {
    entries
        .iter()
        .map(|(path, text)| ((*path).to_owned(), text.as_bytes().to_vec()))
        .collect()
}

#[test]
fn the_difference_of_two_versions_names_each_file_once() {
    let found = changes(
        &files(&[
            ("pipelines/customers.yaml", "a"),
            ("pipelines/orders.yaml", "a"),
            ("pipelines/old.yaml", "a"),
        ]),
        &files(&[
            ("pipelines/customers.yaml", "a"),
            ("pipelines/orders.yaml", "b"),
            ("settings.yaml", "c"),
        ]),
    );
    assert_eq!(
        found,
        Changes {
            added: vec!["settings.yaml".to_owned()],
            changed: vec!["pipelines/orders.yaml".to_owned()],
            removed: vec!["pipelines/old.yaml".to_owned()],
        }
    );
}

#[test]
fn a_person_reads_the_files_taken_and_left_out() {
    let report = Report {
        location: "s3://bucket".to_owned(),
        status: "planned",
        digest: "0123456789abcdef".to_owned(),
        files: vec![
            "pipelines/orders.yaml".to_owned(),
            "settings.yaml".to_owned(),
        ],
        changes: Changes {
            added: vec!["settings.yaml".to_owned()],
            changed: Vec::new(),
            removed: vec!["pipelines/old.yaml".to_owned()],
        },
        left_out: vec![("pipelines/data/".to_owned(), "data or state")],
        ..Report::default()
    };
    assert_eq!(
        report.lines(),
        [
            "Files (2):",
            "  pipelines/orders.yaml",
            "  settings.yaml  (added)",
            "Removed (1):",
            "  pipelines/old.yaml",
            "Left out (1):",
            "  pipelines/data/: data or state",
        ]
    );
    assert_eq!(
        report.ending(),
        ["Nothing was written to s3://bucket (--plan): nothing is published there yet."]
    );
    let json = report.to_json();
    assert_eq!(json["compared_with"], Value::Null);
    assert_eq!(json["status"], "planned");
    assert_eq!(json["left_out"][0]["path"], "pipelines/data/");
}

#[test]
fn a_plan_says_what_it_compared_with_and_a_publication_what_to_run_next() {
    let mut report = Report {
        location: "s3://bucket".to_owned(),
        status: "planned",
        compared_with: Some(3),
        next: next_command("s3://bucket", None),
        digest: "0123456789abcdef".to_owned(),
        ..Report::default()
    };
    assert_eq!(
        report.ending(),
        ["Nothing was written to s3://bucket (--plan), compared with version 3."]
    );
    assert_eq!(report.to_json()["compared_with"], 3);
    report.status = "published";
    report.version = Some(4);
    assert_eq!(
        report.ending(),
        [
            "Version 4 (digest 0123456789ab) is now current at s3://bucket.",
            "Next: clyote run pipeline <name> --config-location=s3://bucket",
        ]
    );
    // The variable says it already.
    assert_eq!(
        next_command("s3://bucket", Some("s3://bucket")),
        "clyote run pipeline <name>"
    );
    assert_eq!(
        next_command(
            "postgres://db/warehouse?username=a&password_secret=env:P",
            None
        ),
        "clyote run pipeline <name> --config-location='postgres://db/warehouse?username=a&password_secret=env:P'"
    );
}

#[test]
fn a_missing_location_names_only_the_options_of_the_command() {
    assert_eq!(
        no_location("--config-location").message,
        "no config location: give --config-location, or set CLYOTE_CONFIG_LOCATION."
    );
}

#[test]
#[cfg(feature = "localfs")]
fn a_pipeline_that_writes_to_this_machine_is_named() {
    crate::register_destinations().unwrap();
    let notes = local_destinations(&files(&[(
        "pipelines/orders.yaml",
        "version: 1\ndestination:\n  manifest: local\n  config:\n    path: out\n",
    )]));
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert!(
        notes[0].starts_with("pipelines/orders.yaml uses `"),
        "{}",
        notes[0]
    );
}

#[test]
fn a_project_of_manifests_with_wrong_settings_is_not_published() {
    let project = |more: &str| {
        files(&[
            ("manifests/orders/manifest.yaml", "kind: manifest\n"),
            (
                "settings.yaml",
                &format!("api_version: clyote/v1\nkind: settings\n{more}"),
            ),
        ])
    };
    let good = Scratch::with(&project("")).unwrap();
    assert!(wrong_settings(&good.0).is_none());
    let wrong = Scratch::with(&project("unknown: 1\n")).unwrap();
    let failure = wrong_settings(&wrong.0).unwrap();
    assert_eq!(failure.0[0].path, "/unknown");
}

/// A published file changed by hand stops the publication: what a run reads is the published one.
#[test]
fn a_changed_file_of_a_published_version_is_not_published() {
    let folder = std::env::temp_dir().join(format!("clyote-publish-{}", uuid::Uuid::new_v4()));
    let write = |relative: &str, text: &str| {
        let path = folder.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    let manifest = "id: items\n";
    write(
        "pipelines/p/pipeline.yaml",
        "kind: pipeline\nsource:\n  manifest: official:items@0.1.0\n",
    );
    write("manifests/official/items/0.1.0/manifest.yaml", manifest);
    write(
        "manifests/official/items/0.1.0/registry.json",
        &serde_json::json!({"schema_version": 1, "sources": {"items": {"versions": [{
            "version": "0.1.0",
            "files": [{
                "path": "items/0.1.0/manifest.yaml",
                "sha256": clyote_core::digest::sha256_hex(manifest.as_bytes()),
            }],
        }]}}})
        .to_string(),
    );
    assert!(bring_sources(&folder).is_ok());
    write("manifests/official/items/0.1.0/manifest.yaml", "id: mine\n");
    assert_eq!(
        bring_sources(&folder).unwrap_err().code,
        "CLY-SOURCE-OFFICIAL-EDITED"
    );
    let _ = std::fs::remove_dir_all(&folder);
}

#[test]
fn the_first_version_with_a_published_source_says_who_to_update_first() {
    let plain = files(&[("pipelines/orders.yaml", "a")]);
    let published = files(&[
        ("pipelines/orders.yaml", "a"),
        ("manifests/official/pokeapi/0.1.0/manifest.yaml", "b"),
    ]);
    assert_eq!(
        first_published_source(&published, Some((3, &plain))).as_deref(),
        Some(
            "this is the first version here with a published source. A release before 0.1.2 refuses the whole version, every pipeline of it: update everything that reads this location first. `publish config --version 3` goes back."
        )
    );
    // Nothing was published before: there is no version to go back to.
    let said = first_published_source(&published, None).expect("a first version");
    assert!(said.ends_with("reads this location first."), "{said}");
    assert_eq!(
        first_published_source(&published, Some((4, &published))),
        None
    );
    assert_eq!(first_published_source(&plain, Some((3, &published))), None);
}

/// `--plan` writes nothing: a version the project lacks goes into a copy, and the plan lists it.
#[test]
fn a_plan_brings_a_missing_version_into_a_copy() {
    let folder = std::env::temp_dir().join(format!("clyote-publish-{}", uuid::Uuid::new_v4()));
    let pipeline = folder.join("pipelines/p/pipeline.yaml");
    std::fs::create_dir_all(pipeline.parent().unwrap()).unwrap();
    std::fs::write(
        &pipeline,
        "kind: pipeline\nsource:\n  manifest: official:items@0.1.0\n",
    )
    .unwrap();

    let lacking = lacking_sources(&folder).unwrap();
    assert_eq!(lacking.len(), 1);
    let collected = files::collect(&folder).unwrap();
    let manifest = "id: items\n";
    let brought = with_sources(&folder, &collected.files, &lacking, |copy, official| {
        let version = copy.join(official.folder());
        std::fs::create_dir_all(&version).unwrap();
        std::fs::write(version.join("manifest.yaml"), manifest).unwrap();
        let record = serde_json::json!({"schema_version": 1, "sources": {"items": {"versions": [{
            "version": "0.1.0",
            "files": [{
                "path": "items/0.1.0/manifest.yaml",
                "sha256": clyote_core::digest::sha256_hex(manifest.as_bytes()),
            }],
        }]}}});
        std::fs::write(version.join("registry.json"), record.to_string()).unwrap();
        Ok(())
    });
    let Ok(files) = brought else {
        panic!("the copy is collected");
    };
    assert!(files.contains_key("manifests/official/items/0.1.0/manifest.yaml"));
    assert!(
        !folder.join("manifests").exists(),
        "the project is not written"
    );
    assert!(!folder.join("product.lock").exists());
    let _ = std::fs::remove_dir_all(&folder);
}
