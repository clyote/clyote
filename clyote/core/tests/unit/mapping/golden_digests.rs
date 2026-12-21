use super::*;
use serde_json::json;

#[test]
fn identity_matches_the_recorded_literal_for_a_plain_schema() {
    let schema = json!({"type":"record","name":"golden","fields":[{"name":"id","type":"long"}]});
    assert_eq!(
        identity(&schema).unwrap(),
        "e04593fdb80eea4fd84026298350f0bbb2a54d697bfda869da6e66d884b0144b"
    );
}

#[test]
fn identity_matches_the_recorded_literal_for_a_mapping_policy_schema() {
    let schema = json!({
        "mapping_policy": MAPPING_POLICY,
        "type": "object",
        "properties": {"name": {"type": "string"}}
    });
    assert_eq!(
        identity(&schema).unwrap(),
        "4c36cf755630655a6ef2f31a3d3c7d8fb7a80039c7c015e5ee9eaf3599b651e1"
    );
}
