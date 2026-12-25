use super::*;

#[cfg(any(feature = "s3", feature = "azure"))]
fn environment(
    variables: &'static [(&'static str, &'static str)],
) -> impl Fn(&str) -> Option<String> {
    move |name| {
        variables
            .iter()
            .find(|(variable, _)| *variable == name)
            .map(|(_, value)| (*value).to_owned())
    }
}

#[test]
fn a_scheme_of_no_store_is_refused() {
    let refused = open_config_bucket("ftp", "example", 1024, Duration::from_secs(1));
    assert!(matches!(refused, Err(message) if message.contains("s3://")));
}

#[cfg(feature = "s3")]
#[test]
fn an_s3_endpoint_comes_from_the_aws_variables() {
    let none = environment(&[]);
    assert_eq!(
        s3_document("configs", &none),
        serde_json::json!({"bucket": "configs"})
    );
    let general = environment(&[("AWS_ENDPOINT_URL", "https://general.example.test")]);
    assert_eq!(
        s3_document("configs", &general)["endpoint"],
        "https://general.example.test"
    );
    let both = environment(&[
        ("AWS_ENDPOINT_URL", "https://general.example.test"),
        ("AWS_ENDPOINT_URL_S3", "https://s3.example.test"),
    ]);
    assert_eq!(
        s3_document("configs", &both)["endpoint"],
        "https://s3.example.test"
    );
    assert!(s3_client("configs", &both).is_ok());
    let loopback = environment(&[("AWS_ENDPOINT_URL_S3", "http://127.0.0.1:4566")]);
    assert!(s3_client("configs", &loopback).is_ok());
    // Plain http is for an address of this machine only.
    let remote = environment(&[("AWS_ENDPOINT_URL_S3", "http://s3.example.test")]);
    assert!(s3_client("configs", &remote).is_err());
    assert!(s3_client("Not-A-Bucket", &none).is_err());
}

#[cfg(feature = "azure")]
#[test]
fn an_azure_account_and_authorization_come_from_the_azure_variables() {
    let none = environment(&[]);
    assert!(matches!(
        azure_settings("configs", &none),
        Err(message) if message.contains("AZURE_STORAGE_ACCOUNT")
    ));

    let key = environment(&[
        ("AZURE_STORAGE_ACCOUNT", "devacct"),
        ("AZURE_STORAGE_KEY", "a2V5"),
        ("AZURE_STORAGE_SAS_TOKEN", "sv=1"),
    ]);
    let (document, secret) = azure_settings("configs", &key).unwrap();
    assert_eq!(document["auth"], "shared_key");
    assert_eq!(document["secret"], "env:AZURE_STORAGE_KEY");
    assert_eq!(secret.as_deref(), Some("a2V5"));
    // The document holds the reference, never the value.
    assert!(!document.to_string().contains("a2V5"), "{document}");
    assert!(clyote_azure_blob::AzureBlobConfig::parse(&document).is_ok());

    let sas = environment(&[
        ("AZURE_STORAGE_ACCOUNT", "devacct"),
        ("AZURE_STORAGE_SAS_TOKEN", "sv=1"),
    ]);
    let (document, secret) = azure_settings("configs", &sas).unwrap();
    assert_eq!(document["auth"], "sas");
    assert_eq!(secret.as_deref(), Some("sv=1"));

    let workload = environment(&[
        ("AZURE_STORAGE_ACCOUNT", "devacct"),
        ("AZURE_FEDERATED_TOKEN_FILE", "/var/run/token"),
        ("AZURE_CLIENT_ID", "client"),
    ]);
    let (document, secret) = azure_settings("configs", &workload).unwrap();
    assert_eq!(document["auth"], "workload_identity");
    assert!(secret.is_none());
    assert!(clyote_azure_blob::AzureBlobConfig::parse(&document).is_ok());

    let managed = environment(&[
        ("AZURE_STORAGE_ACCOUNT", "devacct"),
        ("AZURE_CLIENT_ID", "client"),
        (
            "AZURE_STORAGE_SERVICE_ENDPOINT",
            "http://127.0.0.1:4577/devacct",
        ),
    ]);
    let (document, _) = azure_settings("configs", &managed).unwrap();
    assert_eq!(document["auth"], "managed_identity");
    assert_eq!(document["client_id"], "client");
    // The client adds the account to the path of a custom endpoint itself.
    assert_eq!(document["endpoint"], "http://127.0.0.1:4577");
    assert!(clyote_azure_blob::AzureBlobConfig::parse(&document).is_ok());
}

#[cfg(feature = "azure")]
#[test]
fn an_az_address_of_another_azure_cloud_takes_no_account_in_the_path() {
    let government = environment(&[
        ("AZURE_STORAGE_ACCOUNT", "devacct"),
        (
            "AZURE_STORAGE_SERVICE_ENDPOINT",
            "https://devacct.blob.core.usgovcloudapi.net/",
        ),
    ]);
    let (document, _) = azure_settings("configs", &government).unwrap();
    let config = clyote_azure_blob::AzureBlobConfig::parse(&document).unwrap();
    assert_eq!(
        config.endpoint().unwrap().resource_path("configs", None),
        "/configs"
    );
}

#[cfg(feature = "azure")]
#[test]
fn an_azure_endpoint_is_reduced_to_its_origin() {
    for public in [
        "https://devacct.blob.core.windows.net",
        "https://devacct.blob.core.windows.net/",
    ] {
        assert_eq!(azure_endpoint(public, "devacct"), None);
    }
    assert_eq!(
        azure_endpoint("http://127.0.0.1:10000/devacct/", "devacct"),
        Some("http://127.0.0.1:10000")
    );
    assert_eq!(
        azure_endpoint("https://blobs.example.test", "devacct"),
        Some("https://blobs.example.test")
    );
    // A host that carries the account's name is not a path to drop.
    assert_eq!(
        azure_endpoint("https://devacct", "devacct"),
        Some("https://devacct")
    );
}
