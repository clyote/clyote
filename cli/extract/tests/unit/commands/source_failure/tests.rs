use super::*;
use clyote_core::execution::{SourceHttpAction, SourceHttpFailureCategory};

#[test]
fn source_error_json_preserves_safe_http_evidence() {
    let diagnostic = SourceHttpDiagnostic {
        status: Some(429),
        category: SourceHttpFailureCategory::TransientError,
        action: SourceHttpAction::RateLimited,
        attempts: 4,
        retry_exhausted: true,
        stop_reason: None,
        request_id: None,
        source_message: None,
    };
    let error = SourceOperationError::from(ExecutionError::SourceHttp(diagnostic.clone()));
    let value = error.json("error");
    assert_eq!(value["http_error"], serde_json::json!(diagnostic));
    assert!(value["error"].as_str().unwrap().contains("status=429"));
    assert!(value["error"].as_str().unwrap().contains("attempts=4"));
}

#[test]
fn preflight_and_runtime_classification_use_the_typed_cause() {
    let preflight = SourceOperationError::from("CLY-EXECUTION-secret-canary".to_owned());
    assert!(preflight.json("error").get("http_error").is_none());
    let runtime = SourceOperationError::from(ExecutionError::Deadline);
    assert_eq!(
        runtime.json("error"),
        serde_json::json!({"error":"CLY-EXECUTION-DEADLINE"})
    );
}

#[test]
fn loader_validation_retains_its_safe_http_cause() {
    let diagnostic = SourceHttpDiagnostic {
        status: Some(403),
        category: SourceHttpFailureCategory::ConfigError,
        action: SourceHttpAction::Fail,
        attempts: 1,
        retry_exhausted: false,
        stop_reason: None,
        request_id: None,
        source_message: None,
    };
    let mut failure = clyote_core::diagnostic(
        "CLY-MANIFEST-DYNAMIC-RESOLUTION-FAILED",
        "source",
        "/dynamic_streams",
        "HTTP dynamic stream resolution failed within the configured bounds.",
    );
    failure.http_error = Some(diagnostic.clone());
    let error = SourceOperationError::from(clyote_core::ValidationFailure(vec![failure]));
    assert_eq!(
        error.json("error")["http_error"],
        serde_json::json!(diagnostic)
    );
    assert!(
        error
            .to_string()
            .contains("CLY-MANIFEST-DYNAMIC-RESOLUTION-FAILED")
    );
    assert!(error.to_string().contains("status=403"));
}

#[test]
fn structured_json_separates_machine_code_from_human_message() {
    let diagnostic = SourceHttpDiagnostic {
        status: Some(429),
        category: SourceHttpFailureCategory::TransientError,
        action: SourceHttpAction::RateLimited,
        attempts: 4,
        retry_exhausted: true,
        stop_reason: None,
        request_id: None,
        source_message: None,
    };
    let error = SourceOperationError::from(ExecutionError::SourceHttp(diagnostic.clone()));
    let value = error.structured_json();
    assert_eq!(value["code"], "CLY-SOURCE-HTTP");
    let message = value["message"].as_str().unwrap();
    assert!(message.contains("status=429"));
    assert!(message.contains("attempts=4"));
    assert_eq!(value["http_error"], serde_json::json!(diagnostic));

    let deadline = SourceOperationError::from(ExecutionError::Deadline);
    // The registry action of the code is the `hint` of the object, as for every diagnostic of the
    // JSON forms; the code and the message stay what they were.
    let hint = clyote_core::diagnostic_registry::hint("CLY-EXECUTION-DEADLINE")
        .expect("the code has an action");
    assert!(!hint.is_empty());
    assert_eq!(
        deadline.structured_json(),
        serde_json::json!({
            "code": "CLY-EXECUTION-DEADLINE",
            "message": "CLY-EXECUTION-DEADLINE",
            "hint": hint,
        })
    );
}

#[test]
fn structured_json_code_of_a_failure_with_context_has_no_separator() {
    // A cause that carries context prints as `CODE: detail`. The code is the registry code, so
    // `clyote explain` and the registry hint find it; the detail stays in the message.
    let error = SourceOperationError::from("CLY-RUN-BUDGET: status=503 stop_reason=budget");
    let value = error.structured_json();
    assert_eq!(value["code"], "CLY-RUN-BUDGET");
    assert_eq!(
        value["message"],
        "CLY-RUN-BUDGET: status=503 stop_reason=budget"
    );
}
