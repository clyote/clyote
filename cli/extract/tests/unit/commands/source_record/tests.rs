use super::*;
use serde_json::json;

const GITHUB: &[u8] = include_bytes!(
    "../../../../../../core/core/tests/fixtures/github/manifests/github/manifest.yaml"
);
const POKEAPI: &[u8] = include_bytes!(
    "../../../../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"
);
const LATER: &[u8] = b"api_version: clyote/v1\nkind: manifest\nid: github\nversion: 0.9.0\n";

fn record_of(id: &str, manifest: &[u8], reason: Option<&str>) -> Vec<u8> {
    let mut source = json!({"versions": [{
        "version": "0.1.0",
        "min_clyote": "0.1.0",
        "date": "2026-12-26",
        "files": [{"path": format!("{id}/0.1.0/manifest.yaml"), "sha256": sha256_hex(manifest)}],
    }]});
    if let Some(reason) = reason {
        source["stability"] = json!("experimental");
        source["experimental_reason"] = json!(reason);
    }
    serde_json::to_vec(&json!({"schema_version": 1, "sources": {id: source}})).unwrap()
}

/// A manifest folder holding `record`, removed when the test ends.
struct Folder(std::path::PathBuf);

impl Folder {
    fn new(record: &[u8]) -> Self {
        let path = std::env::temp_dir().join(format!("clyote-record-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&path).unwrap();
        std::fs::write(path.join(RECORD_FILE), record).unwrap();
        Self(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn the_earlier_releases_shipped_these_ids_and_these_were_experimental() {
    let index = earlier();
    let ids: Vec<&str> = index.ids().collect();
    let experimental = [
        "github",
        "google-ads",
        "google-analytics",
        "gtfs-realtime",
        "hubspot",
        "jira",
        "meta-ads",
        "notion",
        "salesforce",
        "shopify",
        "slack",
        "stripe",
        "zendesk",
    ];
    assert_eq!(ids.len(), experimental.len() + 2);
    for id in experimental {
        assert_eq!(index.stability(id), Some("experimental"), "{id}");
    }
    assert_eq!(index.stability("pokeapi"), Some("stable"));
    assert_eq!(index.stability("api"), Some("stable"));
}

#[test]
fn a_project_of_an_earlier_release_keeps_the_notice_without_a_record() {
    let record = of(None, "github");
    assert_eq!(stability(&record, "github", GITHUB), Some("experimental"));
    assert_eq!(
        experimental_notice(&record, "github", GITHUB).as_deref(),
        Some(
            "source github is experimental: it was run against the live service without a token only, never signed in."
        )
    );
    assert_eq!(stability(&record, "pokeapi", POKEAPI), Some("stable"));
    assert_eq!(experimental_notice(&record, "pokeapi", POKEAPI), None);
}

#[test]
fn the_record_beside_a_manifest_says_what_the_registry_said_of_it() {
    let folder = Folder::new(&record_of("artic", b"one", Some("nobody ran it.")));
    let record = of(Some(&folder.0), "artic");
    assert_eq!(stability(&record, "artic", b"one"), Some("experimental"));
    assert_eq!(
        experimental_notice(&record, "artic", b"one").as_deref(),
        Some("source artic is experimental: nobody ran it.")
    );
    // Another manifest under the id is the project's own.
    assert_eq!(stability(&record, "artic", b"two"), None);
}

#[test]
fn a_record_that_is_not_readable_or_of_another_id_counts_as_none() {
    for bytes in [
        b"not json".to_vec(),
        record_of("artic", b"one", Some("nobody ran it.")),
    ] {
        let folder = Folder::new(&bytes);
        let record = of(Some(&folder.0), "github");
        assert_eq!(stability(&record, "github", GITHUB), Some("experimental"));
    }
}

#[test]
fn a_later_version_of_an_experimental_id_keeps_the_word_and_a_stable_one_does_not() {
    let record = of(None, "github");
    assert_eq!(stability(&record, "github", LATER), Some("experimental"));
    assert!(experimental_notice(&record, "github", LATER).is_some());
    let later = String::from_utf8_lossy(LATER).replace("github", "pokeapi");
    assert_eq!(stability(&record, "pokeapi", later.as_bytes()), None);
}
