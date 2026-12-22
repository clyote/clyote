//! The manifest `detect` and `infer` made is checked before it is written, from memory.
// The check loads a Pipeline with an `api` source.
#![cfg(feature = "http")]
use super::*;
use serde_json::json;

const MANIFEST: &str = "api_version: clyote/v1\nkind: manifest\nid: example\nversion: 1.0.0\nbase_url: https://api.example.invalid\nconfig_schema: {type: object, additionalProperties: false, properties: {}}\nstreams:\n  - name: items\n    path: /items\n    records_path: [items]\n    schema: {type: object}\n";

#[test]
fn the_new_text_is_checked_in_place_of_the_file_and_nothing_is_written() {
    let folder =
        std::env::temp_dir().join(format!("clyote-held-manifest-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&folder).unwrap();
    let path = folder.join("manifest.yaml");
    std::fs::write(&path, MANIFEST).unwrap();
    let selected = json!({
        "id": "example",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        "config": {},
        "secrets": {},
    });

    let accepted = validate_manifest_offline(&path, MANIFEST, &selected);
    let refused =
        validate_manifest_offline(&path, "api_version: clyote/v1\nkind: manifest\n", &selected);

    assert_eq!(accepted, Ok(()));
    let refused = refused.expect_err("the new text is what is checked");
    assert!(refused.starts_with("CLY-MANIFEST-INVALID"), "{refused}");
    assert_eq!(std::fs::read_to_string(&path).unwrap(), MANIFEST);
    assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 1);
    std::fs::remove_dir_all(&folder).unwrap();
}
