//! The readers of a configuration bundle kept in a bucket: `gs://`, `s3://` and `az://`.
//!
//! Each reader is the client of the destination of the same store, so the credential chain, the
//! endpoint rules and the egress policy are the destination's. An address names a bucket and an
//! object and nothing else: the region, the endpoint, the storage account and the credentials come
//! from the provider's standard environment variables.

use std::time::Duration;

/// Reads the latest version of one object of the configuration bucket, bounded while it streams.
pub type ConfigReader = Box<dyn FnMut(&str) -> Result<Vec<u8>, &'static str>>;

/// What a [`ConfigReader`] says of an object that is not there.
pub const CONFIG_NOT_FOUND: &str = "configuration object was not found in bucket";

/// What a [`ConfigReader`] says of an object the store does not let it read. Only Amazon S3 is
/// told apart, which says so of a missing object too, to a role without `s3:ListBucket`.
pub const CONFIG_ACCESS_DENIED: &str =
    "access to the configuration object in the bucket was denied";

/// Opens the reader of one bucket for the scheme of its address: `gs`, `s3` or `az`. An object
/// larger than `max_bytes` is not read, and each read has `timeout`.
///
/// # Errors
/// A stable message: the build lacks the feature of the scheme (the message names it), the bucket
/// name or an environment variable is not usable, or the client cannot be built.
pub fn open_config_bucket(
    scheme: &str,
    bucket: &str,
    max_bytes: usize,
    timeout: Duration,
) -> Result<ConfigReader, &'static str> {
    // Unused in a build with no store.
    let _ = (bucket, max_bytes, timeout);
    match scheme {
        #[cfg(feature = "cloud-control")]
        "gs" => Ok(reader(
            clyote_gcs_client::GoogleStorageClient::default(),
            bucket,
            max_bytes,
            timeout,
        )),
        #[cfg(not(feature = "cloud-control"))]
        "gs" => Err("gs:// configuration needs a build with the gcp feature"),
        #[cfg(feature = "s3")]
        "s3" => Ok(reader(
            s3_client(bucket, &process_environment)?,
            bucket,
            max_bytes,
            timeout,
        )),
        #[cfg(not(feature = "s3"))]
        "s3" => Err("s3:// configuration needs a build with the s3 feature"),
        #[cfg(feature = "azure")]
        "az" => Ok(reader(
            azure_client(bucket, &process_environment)?,
            bucket,
            max_bytes,
            timeout,
        )),
        #[cfg(not(feature = "azure"))]
        "az" => Err("az:// configuration needs a build with the azure feature"),
        _ => Err("a configuration address starts with gs://, s3:// or az://"),
    }
}

/// The destination document of the bucket an `s3://` or `az://` address names: everything the
/// address does not say comes from the provider's standard variables, read through `environment`,
/// where an empty one must count as unset. A secret is a reference to its variable, never a value.
/// A tool that keeps records of its own at such an address opens its store with this document.
///
/// # Errors
/// A stable message: the build lacks the feature of the scheme, or the bucket name or a variable is
/// not usable.
pub fn bucket_address_document(
    scheme: &str,
    bucket: &str,
    environment: &dyn Fn(&str) -> Option<String>,
) -> Result<serde_json::Value, &'static str> {
    // Unused in a build with neither store.
    let _ = (bucket, environment);
    match scheme {
        #[cfg(feature = "s3")]
        "s3" => {
            let document = s3_document(bucket, environment);
            clyote_s3::S3DestinationConfig::parse(&document)
                .map_err(|diagnostic| diagnostic.message)?;
            Ok(document)
        }
        #[cfg(not(feature = "s3"))]
        "s3" => Err("an s3:// address needs a build with the s3 feature"),
        #[cfg(feature = "azure")]
        "az" => {
            let (document, _) = azure_settings(bucket, environment)?;
            clyote_azure_blob::AzureBlobConfig::parse(&document)
                .map_err(|diagnostic| diagnostic.message)?;
            Ok(document)
        }
        #[cfg(not(feature = "azure"))]
        "az" => Err("an az:// address needs a build with the azure feature"),
        _ => Err("this address starts with neither s3:// nor az://"),
    }
}

#[cfg(any(feature = "cloud-control", feature = "s3", feature = "azure"))]
fn reader<C>(mut client: C, bucket: &str, max_bytes: usize, timeout: Duration) -> ConfigReader
where
    C: clyote_object_store::StorageClient + 'static,
{
    let bucket = bucket.to_owned();
    Box::new(move |object| {
        client
            .read_latest_or_denied(&bucket, object, max_bytes, timeout)
            .map_err(|_| "cannot read configuration object from bucket")?
            .map_err(|_| CONFIG_ACCESS_DENIED)?
            .map(|object| object.bytes)
            .ok_or(CONFIG_NOT_FOUND)
    })
}

/// One environment variable; an empty one counts as unset.
#[cfg(any(feature = "s3", feature = "azure"))]
pub(crate) type Environment<'a> = &'a dyn Fn(&str) -> Option<String>;

#[cfg(any(feature = "s3", feature = "azure"))]
pub(crate) fn process_environment(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// The settings of an S3 bucket as the S3 destination's document: the region comes from
/// `AWS_REGION` or `AWS_DEFAULT_REGION`, which the parser reads itself, and a custom endpoint from
/// `AWS_ENDPOINT_URL_S3`, else `AWS_ENDPOINT_URL`.
#[cfg(feature = "s3")]
fn s3_document(bucket: &str, environment: Environment<'_>) -> serde_json::Value {
    let mut document = serde_json::json!({"bucket": bucket});
    if let Some(endpoint) =
        environment("AWS_ENDPOINT_URL_S3").or_else(|| environment("AWS_ENDPOINT_URL"))
    {
        document["endpoint"] = endpoint.into();
        // Lets plain http through for an address of this machine only; any other must be https.
        document["allow_insecure_loopback"] = true.into();
    }
    document
}

#[cfg(feature = "s3")]
pub(crate) fn s3_client(
    bucket: &str,
    environment: Environment<'_>,
) -> Result<clyote_s3::S3StorageClient, &'static str> {
    clyote_s3::S3DestinationConfig::parse(&s3_document(bucket, environment))
        .map_err(|diagnostic| diagnostic.message)?
        .build_client(bucket, clyote_http::current_egress_policy)
        .map_err(|_| "cannot create the client of the configuration bucket")
}

/// The endpoint the Azure destination's document takes for `AZURE_STORAGE_SERVICE_ENDPOINT`: the
/// origin alone, since the client adds the account to the path of a host that does not name it.
/// `None` is the account's public endpoint, which the client knows. A trailing `/<account>`, as
/// emulators print it, is dropped.
#[cfg(feature = "azure")]
fn azure_endpoint<'a>(endpoint: &'a str, account: &str) -> Option<&'a str> {
    let endpoint = endpoint.trim_end_matches('/');
    if endpoint
        .strip_prefix("https://")
        .and_then(|host| host.strip_prefix(account))
        == Some(".blob.core.windows.net")
    {
        return None;
    }
    let origin = endpoint
        .strip_suffix(account)
        .and_then(|rest| rest.strip_suffix('/'))
        .filter(|rest| {
            rest.split_once("://")
                .is_some_and(|(_, host)| !host.is_empty())
        });
    Some(origin.unwrap_or(endpoint))
}

/// The settings of a container as the Azure destination's document, and the value of the secret
/// its authorization takes. The account is `AZURE_STORAGE_ACCOUNT`, a custom endpoint
/// `AZURE_STORAGE_SERVICE_ENDPOINT`. The authorization is the first one the environment gives:
/// `AZURE_STORAGE_KEY`, `AZURE_STORAGE_SAS_TOKEN`, a workload identity
/// (`AZURE_FEDERATED_TOKEN_FILE`), else the managed identity (`AZURE_CLIENT_ID` picks one).
#[cfg(feature = "azure")]
fn azure_settings(
    container: &str,
    environment: Environment<'_>,
) -> Result<(serde_json::Value, Option<String>), &'static str> {
    let account = environment("AZURE_STORAGE_ACCOUNT").ok_or(
        "an az:// address needs AZURE_STORAGE_ACCOUNT, the storage account of the container",
    )?;
    let mut document = serde_json::json!({"container": container, "account": &account});
    let endpoint = environment("AZURE_STORAGE_SERVICE_ENDPOINT");
    if let Some(endpoint) = endpoint
        .as_deref()
        .and_then(|endpoint| azure_endpoint(endpoint, &account))
    {
        document["endpoint"] = endpoint.into();
        // Lets plain http through for an address of this machine only; any other must be https.
        document["allow_insecure_loopback"] = true.into();
    }
    for (variable, auth) in [
        ("AZURE_STORAGE_KEY", "shared_key"),
        ("AZURE_STORAGE_SAS_TOKEN", "sas"),
    ] {
        if let Some(secret) = environment(variable) {
            document["auth"] = auth.into();
            document["secret"] = format!("env:{variable}").into();
            return Ok((document, Some(secret)));
        }
    }
    if environment("AZURE_FEDERATED_TOKEN_FILE").is_some() {
        document["auth"] = "workload_identity".into();
    } else {
        document["auth"] = "managed_identity".into();
        if let Some(client_id) = environment("AZURE_CLIENT_ID") {
            document["client_id"] = client_id.into();
        }
    }
    Ok((document, None))
}

#[cfg(feature = "azure")]
pub(crate) fn azure_client(
    container: &str,
    environment: Environment<'_>,
) -> Result<clyote_azure_blob::AzureBlobClient, &'static str> {
    let (document, secret) = azure_settings(container, environment)?;
    clyote_azure_blob::AzureBlobConfig::parse(&document)
        .map_err(|diagnostic| diagnostic.message)?
        .build_client(secret.as_deref(), clyote_http::current_egress_policy)
        .map_err(|_| "cannot create the client of the configuration container")
}

#[cfg(test)]
#[path = "../tests/unit/config_objects.rs"]
mod tests;
