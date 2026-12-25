use super::*;
use serde_json::json;

/// Registers the Secret Manager reference rules for this test process, as the binary does at
/// start. The registry is process-wide and idempotent; a pin is fail-closed without it.
pub(super) fn register_rules() {
    use clyote_core::secrets::{Segment, SlashPathSyntax, register_syntax};
    const SECRET_MANAGER: SlashPathSyntax = SlashPathSyntax::new(
        "secret-manager",
        &[
            Segment::Literal("projects"),
            Segment::Any,
            Segment::Literal("secrets"),
            Segment::Any,
            Segment::Literal("versions"),
            Segment::Any,
        ],
        Some(1),
    );
    register_syntax(std::sync::Arc::new(SECRET_MANAGER));
}

fn read(value: &serde_json::Value) -> Result<LocalSecrets, ExecutionError> {
    let path = std::env::temp_dir().join(format!("clyote-local-secrets-{}", uuid::Uuid::new_v4()));
    std::fs::write(&path, serde_json::to_vec(value).unwrap()).unwrap();
    let result = LocalSecrets::read(&path);
    std::fs::remove_file(path).unwrap();
    result
}

#[test]
fn local_references_resolve_alias_and_pinned_version_without_a_writer() {
    register_rules();
    let reference = "projects/local/secrets/token/versions/latest";
    let version = "projects/local/secrets/token/versions/3";
    let mut secrets = Secrets::new(Backend::Local(
        read(&json!({reference:{"version":version,"value":"fixture-only"}})).unwrap(),
    ));
    assert_eq!(
        secrets
            .access(reference, Duration::from_secs(1))
            .unwrap()
            .version,
        version
    );
    assert_eq!(
        secrets
            .access(version, Duration::from_secs(1))
            .unwrap()
            .value,
        "fixture-only"
    );
    assert!(secrets.writer().is_none());
    assert!(matches!(
        secrets.access("absent", Duration::from_secs(1)),
        Err(ExecutionError::Secret)
    ));
    assert!(matches!(
        secrets.access(reference, Duration::ZERO),
        Err(ExecutionError::Deadline)
    ));
}

#[test]
fn local_store_rejects_invalid_pins_conflicts_and_payload_bounds() {
    let key = "projects/local/secrets/token/versions/3";
    for entry in [
        json!({"version":"projects/local/secrets/other/versions/3","value":"fixture"}),
        json!({"version":key,"value":""}),
        json!({"version":key,"value":"x".repeat(65_537)}),
        json!({"version":"projects/local/secrets/token/versions/latest","value":"fixture"}),
    ] {
        assert!(read(&json!({key:entry})).is_err());
    }
    assert!(read(&json!({key:{"version":key,"value":"one"}, "projects/local/secrets/token/versions/latest":{"version":key,"value":"two"}})).is_err());
    let entries: serde_json::Map<String, serde_json::Value> = (0..257)
        .map(|n| {
            let key = format!("projects/local/secrets/token{n}/versions/1");
            (key.clone(), json!({"version":key,"value":"fixture"}))
        })
        .collect();
    assert!(read(&serde_json::Value::Object(entries)).is_err());
    assert!(read(&json!("x".repeat(1_048_577))).is_err());
}

#[cfg(not(feature = "secrets"))]
#[test]
fn unavailable_backend_is_read_only_and_returns_a_safe_error() {
    let mut secrets = Secrets::new(Backend::Unavailable);
    assert!(secrets.writer().is_none());
    let error = secrets
        .access("sensitive-resource", Duration::from_secs(1))
        .err()
        .unwrap();
    assert!(!error.to_string().contains("sensitive"));
    assert!(matches!(error, ExecutionError::Secret));
}

#[test]
fn local_store_rejects_duplicate_reference_and_entry_fields_from_raw_json() {
    let entry = r#"{"version":"projects/local/secrets/token/versions/1","value":"fixture"}"#;
    for raw in [
        format!(r#"{{"projects/local/secrets/token/versions/1":{entry},"projects/local/secrets/token/versions/1":{entry}}}"#),
        r#"{"projects/local/secrets/token/versions/1":{"version":"projects/local/secrets/token/versions/1","value":"one","value":"two"}}"#.into(),
        r#"{"projects/local/secrets/token/versions/1":{"version":"projects/local/secrets/token/versions/1","version":"projects/local/secrets/token/versions/2","value":"fixture"}}"#.into(),
    ] {
        let path = std::env::temp_dir().join(format!("clyote-duplicate-secrets-{}", uuid::Uuid::new_v4()));
        std::fs::write(&path, raw).unwrap();
        assert!(matches!(LocalSecrets::read(&path), Err(ExecutionError::Secret)));
        std::fs::remove_file(path).unwrap();
    }
}

/// A build without `aws-secrets` has no AWS route: an AWS Secrets Manager reference reaches no
/// backend, and no AWS call is made to resolve it.
#[cfg(not(feature = "aws-secrets"))]
#[test]
fn aws_secret_references_have_no_route_without_the_aws_secrets_feature() {
    let mut secrets = Secrets::new(Backend::Local(read(&json!({})).unwrap()));
    let reference = "awssm:eu-west-1/x#0123456789abcdef0123456789abcdef";
    assert!(matches!(
        secrets.access(reference, Duration::from_secs(1)),
        Err(ExecutionError::Secret)
    ));
}

#[test]
fn environment_references_route_before_the_local_file() {
    let mut secrets = Secrets::new(Backend::Local(read(&json!({})).unwrap()));
    let value = secrets
        .access("env:PATH", Duration::from_secs(1))
        .expect("PATH is set for every test process");
    assert_eq!(value.version, "env:PATH@1");
    assert!(matches!(
        secrets.access(
            "env:CLYOTE_ABSENT_VARIABLE_FOR_TESTS",
            Duration::from_secs(1)
        ),
        Err(ExecutionError::Secret)
    ));
}

/// Readiness asks whether a reference can be served, and never reads what it names.
#[test]
fn a_reference_check_answers_for_each_backend_without_a_value() {
    register_rules();
    register_secret_syntaxes();
    let timeout = Duration::from_secs(2);
    let held = "projects/local/secrets/token/versions/1";
    let mut secrets = Secrets::new(Backend::Local(
        read(&json!({held:{"version":held,"value":"fixture-only"}})).unwrap(),
    ));
    // A reference the file holds, and an environment variable that is set.
    assert!(secrets.check_reference(held, timeout).is_ok());
    assert!(secrets.check_reference("env:PATH", timeout).is_ok());
    // One the file lacks, a variable that is not set, a malformed one, and (in a build without
    // `aws-secrets`) an AWS reference.
    let mut refused_references = vec![
        "projects/local/secrets/other/versions/1",
        "env:CLYOTE_ABSENT_VARIABLE_FOR_TESTS",
        "env:1-bad",
        "",
    ];
    if cfg!(not(feature = "aws-secrets")) {
        refused_references.push("awssm:eu-west-1/x#0123456789abcdef0123456789abcdef");
    }
    for refused in refused_references {
        assert!(
            matches!(
                secrets.check_reference(refused, timeout),
                Err(ExecutionError::Secret)
            ),
            "{refused}"
        );
    }
    assert!(matches!(
        secrets.check_reference(held, Duration::ZERO),
        Err(ExecutionError::Deadline)
    ));
}

#[cfg(not(feature = "secrets"))]
#[test]
fn a_reference_check_with_no_backend_refuses_everything_but_the_environment() {
    register_rules();
    register_secret_syntaxes();
    let mut secrets = Secrets::new(Backend::Unavailable);
    let timeout = Duration::from_secs(2);
    assert!(secrets.check_reference("env:PATH", timeout).is_ok());
    assert!(matches!(
        secrets.check_reference("projects/p/secrets/s/versions/1", timeout),
        Err(ExecutionError::Secret)
    ));
}

/// A read that fails in a secret store is named: the reference and one of a closed list of causes.
#[test]
fn a_secret_that_a_store_cannot_give_is_named_with_its_cause() {
    let reference = "projects/made-up/secrets/orders-key/versions/latest";
    for class in SecretClass::ALL {
        let line = unread_words(reference, class);
        assert!(
            line.starts_with(&format!("The secret {reference} could not be read: ")),
            "{line}"
        );
    }
    assert!(unread_words(reference, SecretClass::NotFound).contains("no secret"));
    assert!(unread_words(reference, SecretClass::Denied).contains("denied"));
}

#[test]
fn a_list_of_references_holds_a_store_to_the_secrets_it_names() {
    register_rules();
    let listed = "projects/local/secrets/token/versions/latest";
    let other = "projects/local/secrets/other/versions/latest";
    let entries = json!({
        listed: {"version": "projects/42/secrets/token/versions/3", "value": "fixture-token"},
        other: {"version": "projects/local/secrets/other/versions/1", "value": "fixture-other"},
    });
    let mut secrets = Secrets::new(Backend::Local(read(&entries).unwrap()));
    // With no list, a document reads what it names.
    assert!(secrets.listed.is_none());
    assert!(secrets.access(other, Duration::from_secs(1)).is_ok());

    secrets.listed = Some(vec![listed.to_owned()]);
    assert!(secrets.access(listed, Duration::from_secs(1)).is_ok());
    assert!(
        secrets
            .check_reference(listed, Duration::from_secs(1))
            .is_ok()
    );
    assert!(matches!(
        secrets.access(other, Duration::from_secs(1)),
        Err(ExecutionError::Secret)
    ));
    assert!(matches!(
        secrets.failure_class(&ExecutionError::Secret),
        SecretClass::Denied
    ));
    assert!(matches!(
        secrets.check_reference(other, Duration::from_secs(1)),
        Err(ExecutionError::Secret)
    ));
    // The version a run goes on with names the project by number, as the store answered.
    assert!(
        secrets
            .access(
                "projects/42/secrets/token/versions/3",
                Duration::from_secs(1)
            )
            .is_ok()
    );
    // Another project's number is another secret.
    assert!(matches!(
        secrets.access(
            "projects/43/secrets/token/versions/3",
            Duration::from_secs(1)
        ),
        Err(ExecutionError::Secret)
    ));
    // `env:` references have their own rule.
    assert!(secrets.may_name("env:API_TOKEN"));
}

#[test]
fn a_listed_reference_covers_its_numbered_versions_and_no_other_secret() {
    register_rules();
    let listed = ["projects/local/secrets/token/versions/latest".to_owned()];
    assert!(reference_listed(&listed, &listed[0]));
    assert!(reference_listed(
        &listed,
        "projects/local/secrets/token/versions/7"
    ));
    for other in [
        "projects/local/secrets/token2/versions/7",
        "projects/elsewhere/secrets/token/versions/latest",
        "projects/9/secrets/token/versions/7",
    ] {
        assert!(!reference_listed(&listed, other), "{other}");
    }
    let numbered = ["projects/local/secrets/token/versions/3".to_owned()];
    for other in [
        "projects/local/secrets/token/versions/4",
        "projects/local/secrets/token/versions/latest",
    ] {
        assert!(!reference_listed(&numbered, other), "{other}");
    }
}

/// A password the operator gave the process is read beside the list, and a document that names it
/// is refused all the same.
#[test]
fn the_operators_own_password_is_read_beside_the_list() {
    register_rules();
    let listed = "projects/local/secrets/token/versions/latest";
    let ledger = "projects/local/secrets/ledger/versions/latest";
    let entries = json!({
        ledger: {"version": "projects/local/secrets/ledger/versions/1", "value": "fixture-ledger"},
    });
    let held = || {
        let mut secrets = Secrets::new(Backend::Local(read(&entries).unwrap()));
        secrets.listed = Some(vec![listed.to_owned()]);
        secrets
    };
    assert!(!held().may_name(ledger));
    assert!(matches!(
        held().access(ledger, Duration::from_secs(1)),
        Err(ExecutionError::Secret)
    ));
    assert!(
        held()
            .holding(ledger)
            .access(ledger, Duration::from_secs(1))
            .is_ok()
    );
    // With no list there is none to add to.
    let mut open = Secrets::new(Backend::Local(read(&entries).unwrap()));
    open.listed = None;
    assert!(open.holding(ledger).listed.is_none());
}
