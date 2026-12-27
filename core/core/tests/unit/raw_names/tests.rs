use super::*;
use serde_json::json;

#[test]
fn names_are_one_safe_segment_that_never_reads_as_clyotes_own() {
    for name in ["herbarium", "surveys", "a.b-c_d", "0x", &"a".repeat(128)] {
        assert!(valid_raw_segment(name), "{name}");
    }
    for name in [
        "",
        "_clyote",
        "_files",
        ".",
        "..",
        "a/b",
        "a b",
        "é",
        "-x",
        ".x",
        &"a".repeat(129),
    ] {
        assert!(!valid_raw_segment(name), "{name}");
    }
}

#[test]
fn a_raw_folder_belongs_to_the_first_pipeline_and_stream_that_claim_it() {
    let mut store = crate::commit::store_contract::MemoryObjectStore::default();
    let t = std::time::Duration::from_secs(1);
    let names = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(key, name)| ((*key).to_owned(), (*name).to_owned()))
            .collect::<BTreeMap<_, _>>()
    };
    let first = names(&[("[null,\"survey_details_query\"]", "surveys")]);
    claim_raw_folders(&mut store, "herbarium-surveys", "herbarium", &first, t).unwrap();
    // The same pipeline and stream claim it again on every run.
    claim_raw_folders(&mut store, "herbarium-surveys", "herbarium", &first, t).unwrap();
    // Another pipeline, or another stream of the same pipeline, is refused.
    let refused = claim_raw_folders(&mut store, "herbarium-dimensions", "herbarium", &first, t);
    assert_eq!(
        refused,
        Err(RawFolderClaim::Owned {
            folder: "herbarium/surveys".into(),
            owner_pipeline: "herbarium-surveys".into(),
            owner_stream: "[null,\"survey_details_query\"]".into(),
        })
    );
    assert!(
        refused
            .unwrap_err()
            .to_string()
            .starts_with("raw_folder_owned")
    );
    let other_stream = names(&[("[null,\"users\"]", "surveys")]);
    assert!(
        claim_raw_folders(
            &mut store,
            "herbarium-surveys",
            "herbarium",
            &other_stream,
            t
        )
        .is_err()
    );
    // Another folder under the same raw path is free.
    let users = names(&[("[null,\"users\"]", "users")]);
    claim_raw_folders(&mut store, "herbarium-dimensions", "herbarium", &users, t).unwrap();
}

#[test]
fn defaults_keep_the_pipeline_and_the_stream_names() {
    assert_eq!(raw_path_of(&json!({}), "conn"), "conn");
    assert_eq!(
        raw_path_of(&json!({"raw_path": "herbarium"}), "conn"),
        "herbarium"
    );
    let pipeline = json!({"streams": [
        {"name": "survey_details_query", "raw_name": "surveys"},
        {"name": "users"}
    ]});
    assert_eq!(
        raw_name_of(
            stream_entry(&pipeline, None, "survey_details_query"),
            None,
            "survey_details_query"
        ),
        "surveys"
    );
    assert_eq!(
        raw_name_of(stream_entry(&pipeline, None, "users"), None, "users"),
        "users"
    );
    assert_eq!(
        default_raw_name(Some("sales"), "orders v2"),
        "sales.orders%20v2"
    );
}

#[test]
fn a_usual_name_is_its_own_folder() {
    for name in [
        "orders",
        "customers-2024",
        "crm.contacts",
        "order%20lines",
        "_private",
        "-x",
        &"a".repeat(128),
    ] {
        assert_eq!(folder_name(name), name);
    }
}

#[test]
fn a_name_never_leaves_its_folder_or_takes_a_reserved_one() {
    for (name, folder) in [
        ("", "~"),
        (".", "~2E"),
        ("..", "~2E~2E"),
        ("../orders", "~2E.~2Forders"),
        ("a/b", "a~2Fb"),
        ("a\\b", "a~5Cb"),
        ("a b", "a~20b"),
        ("a~2Fb", "a~7E2Fb"),
        ("orders.", "orders~2E"),
        (".orders", "~2Eorders"),
        ("_files", "~5Ffiles"),
        ("_FILES", "~5FFILES"),
        ("con", "~63on"),
        ("NUL.txt", "~4EUL.txt"),
        ("com1", "~63om1"),
        ("LPT9", "~4CPT9"),
        ("console", "console"),
        ("com10", "com10"),
        ("é", "~C3~A9"),
    ] {
        assert_eq!(folder_name(name), folder, "{name}");
    }
}

#[test]
fn a_long_name_is_cut_and_stays_its_own() {
    let long = "a".repeat(500);
    let other = format!("{long}b");
    let folder = folder_name(&long);
    assert_eq!(folder.len(), MAX_FOLDER_NAME_BYTES);
    assert!(
        folder.starts_with("aaaa") && folder.contains("~~"),
        "{folder}"
    );
    assert_ne!(folder, folder_name(&other));
    // The cut never splits an escape, and the longest escapes still fit.
    let slashes = folder_name(&"/".repeat(100));
    assert!(slashes.len() <= MAX_FOLDER_NAME_BYTES, "{slashes}");
    let kept = slashes.split("~~").next().unwrap().len();
    assert!(kept.is_multiple_of(3), "{slashes}");
}

#[test]
fn the_data_folder_is_the_alias_or_the_source_without_publisher_and_version() {
    for (document, folder) in [
        (
            json!({"source": {"manifest": "official:stripe@0.1.0"}}),
            Some("stripe"),
        ),
        (
            json!({"source": {"manifest": "items-api"}}),
            Some("items-api"),
        ),
        (
            json!({"extract": {"source": {"manifest": "official:stripe@0.2.0", "alias": "stripe_eu"}}}),
            Some("stripe_eu"),
        ),
        (json!({"source": {"manifest": "a/b"}}), None),
        (json!({"id": "orders"}), None),
    ] {
        assert_eq!(data_folder_of(&document).as_deref(), folder, "{document}");
    }
}
