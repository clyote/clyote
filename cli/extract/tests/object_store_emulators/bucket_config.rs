//! A Pipeline and its source manifest read from `s3://` and `az://`: two incremental runs from the
//! address, the refusals of a wrong pin and of an object that is not there, and `clyote serve`
//! answering ready on the same address. The address carries the bucket and the object; the
//! endpoint and the credentials come from the provider's environment variables.
use super::*;
use clyote_gcs_client::StorageClient;

#[allow(dead_code)]
#[path = "../support/serve_port.rs"]
mod serve_port;

/// `GET path` on the service, as (status, body).
fn get(port: u16, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect to clyote serve");
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    let status = answer
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("an HTTP status");
    (status, answer)
}

/// `clyote run --pipeline <address>`, returning the exit code, the JSON result and stderr.
fn run_address(
    workspace: &Workspace,
    address: &str,
    key: &str,
    envs: &[(&str, &str)],
) -> (Option<i32>, Value, String) {
    let (output, result) = run_sync(
        workspace,
        &[
            "run",
            "--json",
            "--idempotency-key",
            key,
            "--pipeline",
            address,
        ],
        envs,
    );
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    (output.status.code(), result, stderr)
}

/// The battery of one scheme. `upload` writes one object of the configuration bucket named in
/// `bucket_address`, and `make_store` reads the destination.
fn configuration_battery<S, F>(
    label: &str,
    bucket_address: &str,
    destination_yaml: &str,
    envs: &[(&str, &str)],
    mut upload: impl FnMut(&str, Vec<u8>),
    mut make_store: F,
) where
    S: ProofStore + 'static,
    F: FnMut(&str) -> S,
{
    let row = |id: u64, name: &str, day: &str| json!({"id": id, "name": name, "updated_at": day});
    let source = LocalHttpSource::start(vec![row(1, "a", "2026-01-02"), row(2, "b", "2026-01-03")]);
    let workspace = Workspace::new(&format!("{label}-bundle"));
    write_manifest(&workspace, &source.authority);
    let id = format!("{label}-bundle");
    let prefix = format!("{label}-bundle");
    let pipeline = write_pipeline(
        &workspace,
        &id,
        &source.authority,
        destination_yaml,
        &prefix,
        "incremental",
        "append",
    );
    let pipeline_bytes = fs::read(&pipeline).unwrap();
    let pipeline_object = format!("_clyote/config/pipelines/{id}.yaml");
    upload(&pipeline_object, pipeline_bytes);
    upload(
        "_clyote/config/manifests/proof-items/manifest.yaml",
        fs::read(workspace.path().join("manifests/proof-items/manifest.yaml")).unwrap(),
    );
    // Only the bucket holds the documents from here on.
    fs::remove_dir_all(workspace.path().join("pipelines")).unwrap();
    fs::remove_dir_all(workspace.path().join("manifests")).unwrap();
    let address = format!("{bucket_address}/{pipeline_object}");

    let (code, result, stderr) = run_address(&workspace, &address, "bundle-1", envs);
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    source
        .state
        .rows
        .lock()
        .unwrap()
        .push(row(3, "c", "2026-01-04"));
    let (code, result, stderr) = run_address(&workspace, &address, "bundle-2", envs);
    assert_eq!(code, Some(0), "{result} {stderr}");
    let mut inspect = make_store(&prefix);
    let (_, rows) = read_committed_rows(&mut inspect, &id);
    let mut names = row_pairs(&rows);
    names.dedup();
    assert!(
        [1, 2, 3]
            .iter()
            .all(|id| names.iter().any(|row| row.0 == *id)),
        "{names:?}"
    );

    let wrong = "0".repeat(64);
    let mut pinned = envs.to_vec();
    pinned.push(("CLYOTE_PIPELINE_CONFIG_SHA256", wrong.as_str()));
    let (code, _, stderr) = run_address(&workspace, &address, "bundle-pin", &pinned);
    assert_ne!(code, Some(0), "{stderr}");
    assert!(stderr.contains("does not match"), "{stderr}");
    let absent = format!("{bucket_address}/_clyote/config/pipelines/absent.yaml");
    let (code, _, stderr) = run_address(&workspace, &absent, "bundle-absent", envs);
    assert_ne!(code, Some(0), "{stderr}");
    assert!(stderr.contains("was not found"), "{stderr}");

    let mut command = clyote_cmd(
        &workspace,
        &[
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            "0",
            "--pipeline",
            &address,
        ],
        envs,
    );
    command
        .env_remove("CLYOTE_SERVE_AUTH_TOKEN")
        .env_remove("CLYOTE_SERVE_AUTH_TOKEN_SHA256");
    let service = serve_port::Serve::start(command);
    let (status, body) = get(service.port(), "/readyz");
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("\"ready\":true"), "{body}");
}

#[cfg(feature = "s3")]
mod s3 {
    use super::*;
    use clyote_s3::S3StorageClient;

    #[test]
    #[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
    fn s3_bucket_configuration_proof() {
        if std::env::var("CLYOTE_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
            eprintln!("s3_bucket_configuration_proof: skipped, no floci AWS emulator");
            return;
        }
        let endpoint = std::env::var("FLOCI_AWS_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
        clyote_s3::register_s3().unwrap();
        let data = crate::s3_proof::create_bucket(&endpoint);
        let configs = crate::s3_proof::create_bucket(&endpoint);
        let dest = format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {data}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n"
        );
        let mut client = S3StorageClient::loopback(&endpoint).expect("loopback s3");
        configuration_battery(
            "s3",
            &format!("s3://{configs}"),
            &dest,
            &[
                ("AWS_ACCESS_KEY_ID", "test"),
                ("AWS_SECRET_ACCESS_KEY", "test"),
                ("AWS_REGION", "us-east-1"),
                ("AWS_ENDPOINT_URL_S3", &endpoint),
            ],
            |object, bytes| {
                client.put(&configs, object, bytes, TIMEOUT).unwrap();
            },
            |prefix| {
                ObjectStore::new(
                    data.clone(),
                    S3StorageClient::loopback(&endpoint).expect("loopback s3"),
                )
                .in_prefix(prefix)
            },
        );
    }
}

#[cfg(feature = "azure")]
mod azure {
    use super::*;
    use crate::azure_proof::{ACCOUNT, KEY_DEFAULT, KEY_ENV, create_container};
    use clyote_azure_blob::AzureBlobConfig;

    #[test]
    #[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
    fn azure_bucket_configuration_proof() {
        let Ok(base) = std::env::var("CLYOTE_TEST_FLOCI_AZ") else {
            eprintln!("azure_bucket_configuration_proof: skipped, no floci-az emulator");
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        clyote_azure_blob::register_azure_blob().unwrap();
        clyote_core::secrets::register_syntax(std::sync::Arc::new(clyote_core::secrets::EnvSyntax));
        let data = create_container(&base);
        let configs = create_container(&base);
        let dest = format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {data}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n"
        );
        let client_of = |container: &str| {
            let config = AzureBlobConfig::parse(&json!({
                "container": container,
                "account": ACCOUNT,
                "endpoint": &base,
                "allow_insecure_loopback": true,
                "auth": "shared_key",
                "secret": format!("env:{KEY_ENV}"),
            }))
            .expect("parse azure config");
            config
                .build_client(Some(&key), clyote_http::current_egress_policy)
                .expect("build azure client")
        };
        let mut client = client_of(&configs);
        // The variable as the emulator prints it, with the account at the end.
        let service = format!("{}/{ACCOUNT}", base.trim_end_matches('/'));
        configuration_battery(
            "az",
            &format!("az://{configs}"),
            &dest,
            &[
                (KEY_ENV, &key),
                ("AZURE_STORAGE_ACCOUNT", ACCOUNT),
                ("AZURE_STORAGE_KEY", &key),
                ("AZURE_STORAGE_SERVICE_ENDPOINT", &service),
            ],
            |object, bytes| {
                client.put(&configs, object, bytes, TIMEOUT).unwrap();
            },
            |prefix| ObjectStore::new(data.clone(), client_of(&data)).in_prefix(prefix),
        );
    }
}
