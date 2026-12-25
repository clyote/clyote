use super::*;
use serde_json::json;

fn document() -> Value {
    json!({
        "container": "clyote-data",
        "account": "exampleacct",
        "secret": "env:AZURE_TEST_KEY"
    })
}

#[test]
fn container_names_follow_the_storage_rules() {
    assert!(valid_container_name("clyote-data"));
    assert!(valid_container_name("abc"));
    assert!(!valid_container_name("ab"));
    assert!(!valid_container_name("Clyote"));
    assert!(!valid_container_name("clyote--data"));
    assert!(!valid_container_name("-clyote"));
    assert!(!valid_container_name("clyote-"));
    assert!(!valid_container_name(&"a".repeat(64)));
}

#[test]
fn the_container_is_the_namespace_and_the_public_endpoint_is_https() {
    let config = AzureBlobConfig::parse(&document()).unwrap();
    assert_eq!(config.container(), "clyote-data");
    assert_eq!(config.secret_reference(), Some("env:AZURE_TEST_KEY"));
    assert_eq!(
        config.endpoint().unwrap().url(""),
        "https://exampleacct.blob.core.windows.net"
    );
}

#[test]
fn a_shared_key_destination_needs_its_secret_reference() {
    let mut document = document();
    document.as_object_mut().unwrap().remove("secret");
    let error = AzureBlobConfig::parse(&document).unwrap_err();
    assert_eq!(error.code, "CLY-SECRET-REFERENCE-REQUIRED");
    assert_eq!(error.path, "/secret");
}

#[test]
fn an_identity_takes_no_secret() {
    let mut document = document();
    document["auth"] = json!("workload_identity");
    let error = AzureBlobConfig::parse(&document).unwrap_err();
    assert_eq!(error.code, "CLY-DESTINATION-CONFIG-INVALID");
    assert_eq!(error.path, "/secret");
}

#[test]
fn client_id_applies_only_to_a_managed_identity() {
    let mut document = document();
    document["client_id"] = json!("00000000-0000-0000-0000-000000000000");
    let error = AzureBlobConfig::parse(&document).unwrap_err();
    assert_eq!(error.path, "/client_id");
    document["auth"] = json!("managed_identity");
    document.as_object_mut().unwrap().remove("secret");
    assert!(AzureBlobConfig::parse(&document).is_ok());
}

#[test]
fn plain_http_is_refused_unless_the_document_allows_loopback() {
    let mut document = document();
    document["account"] = json!("devacct");
    document["endpoint"] = json!("http://127.0.0.1:4577");
    assert_eq!(
        AzureBlobConfig::parse(&document).unwrap_err().path,
        "/endpoint"
    );
    document["allow_insecure_loopback"] = json!(true);
    let config = AzureBlobConfig::parse(&document).unwrap();
    assert_eq!(config.endpoint().unwrap().url(""), "http://127.0.0.1:4577");
}

#[test]
fn an_unknown_auth_name_is_refused() {
    let mut document = document();
    document["auth"] = json!("password");
    assert_eq!(AzureBlobConfig::parse(&document).unwrap_err().path, "/auth");
}

#[test]
fn an_invalid_account_is_refused_at_its_field() {
    let mut document = document();
    document["account"] = json!("Exampleacct");
    assert_eq!(
        AzureBlobConfig::parse(&document).unwrap_err().path,
        "/account"
    );
}

#[test]
fn the_login_of_this_machine_goes_to_no_host_of_the_documents_own() {
    let mut document = document();
    document.as_object_mut().unwrap().remove("secret");
    document["auth"] = json!("managed_identity");
    document["endpoint"] = json!("https://gateway.example");
    let config = AzureBlobConfig::parse(&document).unwrap();
    let error = config
        .build_client(None, clyote_http::current_egress_policy)
        .err()
        .unwrap();
    assert_eq!(error.code(), "CLY-EXECUTION-IDENTITY-HOST-REFUSED");
    let message = error.to_string();
    assert!(message.contains("gateway.example"), "{message}");
    assert!(message.contains("auth: sas"), "{message}");
}
