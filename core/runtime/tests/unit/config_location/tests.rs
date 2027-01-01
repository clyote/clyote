use clyote_core::config_versions::{Files, Version};

use super::*;

fn publication(files: &[(&str, &str)]) -> Publication {
    let files: Files = files
        .iter()
        .map(|(path, text)| ((*path).to_owned(), text.as_bytes().to_vec()))
        .collect();
    Publication {
        version: Version {
            number: 7,
            published_at: "2026-12-24T00:00:00Z".to_owned(),
            digest: digest(&files),
            current: true,
        },
        files,
    }
}

fn server() -> Location {
    Location::parse("postgres://db.internal/clyote").unwrap()
}

#[test]
fn a_version_becomes_a_private_read_only_folder_that_names_it() {
    let publication = publication(&[("pipelines/orders.yaml", "version: 1\n")]);
    let loaded = snapshot(&server(), &publication).unwrap();
    let file = loaded.root.join("pipelines/orders.yaml");
    assert_eq!(std::fs::read(&file).unwrap(), b"version: 1\n");
    let marker: Value =
        serde_json::from_slice(&std::fs::read(loaded.root.join(MARKER)).unwrap()).unwrap();
    let stamp = Stamp::from_json(&marker).unwrap();
    assert_eq!(stamp.version, 7);
    assert_eq!(stamp.digest, publication.version.digest);
    assert_eq!(stamp.location, "postgres://db.internal:5432/clyote");
    assert_eq!(Some(stamp), loaded.stamp);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&file), 0o400);
        assert_eq!(mode(&loaded.root), 0o700);
    }
    std::fs::remove_dir_all(loaded.root).unwrap();
}

#[test]
fn the_settings_of_a_version_are_read_beside_its_pipelines() {
    let publication = publication(&[
        ("pipelines/orders.yaml", "version: 1\n"),
        (
            "settings.yaml",
            "api_version: clyote/v1\nkind: settings\nnotify:\n  - url: env:ORDERS_HOOK\n    on:\n      - failure\n",
        ),
    ]);
    let loaded = snapshot(&server(), &publication).unwrap();
    let pipeline = loaded.root.join("pipelines/orders.yaml");
    let settings = clyote_core::settings::of_pipeline(&pipeline).unwrap();
    assert!(settings.is_some_and(|settings| settings.notify().is_some()));
    std::fs::remove_dir_all(loaded.root).unwrap();
}

#[test]
fn files_that_are_not_the_ones_of_the_digest_are_refused() {
    let mut publication = publication(&[("pipelines/orders.yaml", "version: 1\n")]);
    publication
        .files
        .insert("pipelines/customers.yaml".to_owned(), b"x".to_vec());
    let Err(refusal) = snapshot(&server(), &publication) else {
        panic!("a version that is not whole was accepted");
    };
    assert_eq!(refusal.code, DAMAGED);
}

#[test]
fn a_folder_location_is_a_folder_of_a_project() {
    let root = std::env::temp_dir().join(format!("clyote-location-{}", uuid::Uuid::new_v4()));
    assert_eq!(folder_at(&root).err().unwrap().code, LOCATION_INVALID);
    std::fs::create_dir(&root).unwrap();
    let empty = folder_at(&root).err().unwrap();
    assert!(empty.message.contains("pipelines/"), "{}", empty.message);
    std::fs::create_dir(root.join("pipelines")).unwrap();
    let loaded = folder_at(&root).unwrap();
    assert!(loaded.stamp.is_none() && !loaded.owned);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn each_answer_of_a_store_has_its_code() {
    let at = server();
    for (error, code) in [
        (StoreError::NotPublished, NOT_PUBLISHED),
        (StoreError::NoSuchVersion(3), NOT_PUBLISHED),
        (StoreError::Moved { current: 4 }, VERSION_MOVED),
        (
            StoreError::Unavailable("no answer".to_owned()),
            STORE_UNAVAILABLE,
        ),
        (StoreError::Unknown("lost".to_owned()), OUTCOME_UNKNOWN),
        (StoreError::Damaged("a file is missing"), DAMAGED),
    ] {
        assert_eq!(refusal_of(&error, &at).code, code, "{error:?}");
    }
    let moved = refusal_of(&StoreError::Moved { current: 4 }, &at);
    assert!(
        moved.message.starts_with("version 4 of "),
        "{}",
        moved.message
    );
}

#[test]
fn a_document_without_a_local_destination_passes() {
    let document = json!({
        "destination": {"manifest": "nothing-registered"},
        "outputs": [{"name": "orders"}],
    });
    assert_eq!(local_destination(&document), None);
}

#[test]
fn a_suggested_command_repeats_the_location_as_one_word_of_a_shell() {
    assert_eq!(option_of(None), "");
    assert_eq!(option_of(Some("../shop")), " --config-location=../shop");
    assert_eq!(
        option_of(Some("postgres://db.internal/clyote?username=reader")),
        " --config-location='postgres://db.internal/clyote?username=reader'"
    );
    assert_eq!(
        option_of(Some("../my shop")),
        " --config-location='../my shop'"
    );
}

/// What a child is given in the variable of the option: `None` when nothing was said of it, and
/// `Some(None)` when it is taken away.
fn option_given(location: Option<String>) -> Option<Option<String>> {
    let mut command = Command::new("clyote");
    pass_option(location, &mut command);
    command
        .get_envs()
        .find(|(name, _)| *name == env::CONFIG_LOCATION_OPTION)
        .map(|(_, value)| value.map(|value| value.to_str().unwrap().to_owned()))
}

#[test]
fn only_an_address_without_a_credential_is_repeated_and_passed_on() {
    let plain = || Some("gs://bucket/shop".to_owned());
    let secret = || Some("postgres://me:hunter2@db/clyote".to_owned());
    for (flag, variable, passed, repeated) in [
        (None, None, None, None),
        (plain(), None, None, plain()),
        (plain(), Some("gs://other".to_owned()), None, plain()),
        // The next command has the variable too.
        (plain(), plain(), None, None),
        (None, plain(), None, None),
        (None, None, plain(), plain()),
        (secret(), None, None, None),
        (None, None, secret(), None),
        (secret(), None, plain(), None),
        (plain(), None, secret(), plain()),
    ] {
        let said = repeatable(flag.clone(), variable.as_deref(), passed.clone());
        assert_eq!(said, repeated, "{flag:?} {variable:?} {passed:?}");
        assert_eq!(option_given(said), Some(repeated));
    }
}

#[test]
fn a_store_error_names_no_address_that_can_hold_a_credential() {
    let error = StoreError::Unavailable("no answer".to_owned());
    for (text, said) in [
        ("gs://bucket/shop", "gs://bucket/shop: no answer"),
        (
            "s3://AKIAIOSFODNN7EXAMPLE/hunter2",
            "the config location: no answer",
        ),
        (
            "s3://bucket/a&sig=hunter2",
            "the config location: no answer",
        ),
        (
            "postgres://db/x%3Fpassword%3Dhunter2",
            "the config location: no answer",
        ),
    ] {
        let at = Location::parse(text).unwrap();
        assert_eq!(refusal_of(&error, &at).message, said);
    }
}

#[test]
fn a_wrong_path_is_named_and_an_address_without_its_scheme_is_not() {
    for path in [
        "../shpo",
        "/srv/my shop/config",
        "C:\\shop",
        "~/shop",
        "$SHOP/config",
    ] {
        let said = no_folder(Path::new(path)).message;
        assert_eq!(said, format!("the config location {path} is not a folder."));
    }
    for text in [
        "me:hunter2@db/x",
        "bucket/x?sig=hunter2",
        "AccountName=a;AccountKey=hunter2",
        "postgres%3A%2F%2Fme%3Ahunter2%40db",
    ] {
        let said = no_folder(Path::new(text)).message;
        assert!(said.ends_with("s3://, az:// or postgres://."), "{said}");
        assert!(!said.contains("hunter2"), "{said}");
        assert_eq!(
            Location::parse(text).unwrap().to_string(),
            "the config location"
        );
    }
}
