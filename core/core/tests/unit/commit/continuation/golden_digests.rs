use super::*;

fn golden_identity(maintenance: Option<&str>) -> ContinuationIdentity {
    ContinuationIdentity {
        pipeline_id: "conn".into(),
        stream: "items".into(),
        source_semantic_sha256: "b".repeat(64),
        pipeline_semantic_sha256: "d".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        write_mode: WriteMode::Append,
        output: OutputIdentity {
            schema: "schema-digest".into(),
            format: "avro".into(),
        },
        maintenance_sha256: maintenance.map(str::to_owned),
        protect_sha256: None,
    }
}

#[test]
fn continuation_key_matches_the_recorded_literal() {
    assert_eq!(
        golden_identity(None).key().unwrap(),
        "9d91fed204966cfa1b7a8b152c9dae1fb1dc46a3f1c96bd54e30b3a2997c8d13"
    );
}

#[test]
fn continuation_key_with_maintenance_matches_the_recorded_literal() {
    assert_eq!(
        golden_identity(Some(&"a".repeat(64))).key().unwrap(),
        "0a9a544615ee78c0db4b1505ad74bcc6fefbe19c1c4b718e896c57b0d9752aec"
    );
}

/// `protect` is part of the identity only where a stream has it, so an earlier generation keeps
/// its name, and pages staged without it or under another key are not found under it.
#[test]
fn protect_names_another_generation_and_its_absence_changes_nothing() {
    let none = golden_identity(None);
    assert!(
        !serde_json::to_string(&none)
            .unwrap()
            .contains("protect_sha256")
    );
    let under = |digit: char| ContinuationIdentity {
        protect_sha256: Some(digit.to_string().repeat(64)),
        ..golden_identity(None)
    };
    assert_ne!(under('a').key().unwrap(), none.key().unwrap());
    assert_ne!(under('a').key().unwrap(), under('b').key().unwrap());
    // The golden fixture's output identity is a name, so validity is asked of one with digests.
    let valid = |digit: char| ContinuationIdentity {
        output: OutputIdentity {
            schema: "0".repeat(64),
            format: "1".repeat(64),
        },
        ..under(digit)
    };
    assert!(valid('a').is_valid() && !valid('x').is_valid());
}
