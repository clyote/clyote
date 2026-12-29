//! A Pipeline and its source manifest read from `s3://` and `az://`: two incremental runs from the
//! address, the refusals of a wrong pin and of an object that is not there, and `clyote serve`
//! answering ready on the same address. The address carries the bucket and the object; the
//! endpoint and the credentials come from the provider's environment variables.
//!
//! And a project published to a bucket with `publish config`, then run from a folder that holds
//! nothing, on `gs://`, `s3://` and `az://`.
use super::*;
#[cfg(any(feature = "s3", feature = "azure"))]
use clyote_gcs_client::StorageClient;

#[cfg(any(feature = "s3", feature = "azure"))]
#[path = "../support/serve_port.rs"]
mod serve_port;

#[cfg(any(feature = "s3", feature = "azure"))]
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

#[cfg(any(feature = "s3", feature = "azure"))]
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

#[cfg(any(feature = "s3", feature = "azure"))]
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

#[cfg(any(feature = "s3", feature = "azure"))]
/// A destination whose `control` block names a second bucket: the records go there, none is
/// written beside the data, the next run goes on from the cursor kept there, and a place that
/// holds nothing is refused while the data bucket holds the records.
fn control_elsewhere_battery<S: ProofStore, F: FnMut(&str, &str) -> S>(
    label: &str,
    plain: &str,
    with_control: &str,
    envs: &[(&str, &str)],
    data: (&str, &str),
    mut store_of: F,
) {
    let row = |id: u64, day: &str| json!({"id": id, "name": "a", "updated_at": day});
    let source = LocalHttpSource::start(vec![row(1, "2026-01-02"), row(2, "2026-01-03")]);
    let workspace = Workspace::new(&format!("{label}-control"));
    write_manifest(&workspace, &source.authority);
    let id = format!("{label}-control");
    let prefix = format!("{label}-control");
    // A prefix of its own for each Pipeline: two that read one source to one place would claim the
    // same folder of `data/`, and the second is refused.
    let write = |destination: &str, id: &str| {
        write_pipeline(
            &workspace,
            id,
            &source.authority,
            destination,
            id,
            "incremental",
            "append",
        )
    };
    let (data_name, records_name) = data;
    let run =
        |pipeline: &Path, key: &str| run_address(&workspace, pipeline.to_str().unwrap(), key, envs);

    let pipeline = write(with_control, &id);
    let (code, result, stderr) = run(&pipeline, "control-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    source.state.rows.lock().unwrap().push(row(3, "2026-01-04"));
    let (code, result, stderr) = run(&pipeline, "control-2");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert!(
        source
            .requests()
            .last()
            .is_some_and(|url| url.contains("updated_since=2026-01-0")
                && !url.contains("updated_since=2026-01-01")),
        "{:?}",
        source.requests()
    );
    let pointer = pointer_path(&id);
    let mut records = store_of(records_name, "");
    assert!(
        records.read(&pointer, TIMEOUT).unwrap().is_some(),
        "no pointer in {records_name}"
    );
    let mut beside = store_of(data_name, &prefix);
    for folder in ["pipelines/", "runs/", "commits/", "outcomes/"] {
        let listed = beside.list_objects(folder, 100, TIMEOUT).unwrap();
        assert!(listed.is_empty(), "{folder}: {listed:?}");
    }

    // The records of a Pipeline without the block stay beside its data; the block added later is
    // refused before the source is asked.
    let moved = format!("{label}-moved");
    let pipeline = write(plain, &moved);
    let (code, result, stderr) = run(&pipeline, "moved-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    let requests = source.requests().len();
    let pipeline = write(with_control, &moved);
    let (code, result, stderr) = run(&pipeline, "moved-2");
    assert_ne!(code, Some(0), "{result} {stderr}");
    assert!(
        format!("{result}{stderr}").contains("CLY-CONTROL-MOVED"),
        "{result} {stderr}"
    );
    assert_eq!(source.requests().len(), requests);
    assert!(
        store_of(records_name, "")
            .read(&pointer_path(&moved), TIMEOUT)
            .unwrap()
            .is_none()
    );
}

/// `clyote <args> --json` in `workspace`, which must succeed; its document.
fn answered(workspace: &Workspace, args: &[&str], envs: &[(&str, &str)]) -> Value {
    let args: Vec<&str> = args.iter().copied().chain(["--json"]).collect();
    let (output, document) = run_sync(workspace, &args, envs);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{args:?}: {document} {}",
        String::from_utf8_lossy(&output.stderr)
    );
    document
}

/// The publication of one scheme: a version is written once, a run reads the current one and
/// reports it, and an older one is made current again.
fn publication_battery(label: &str, location: &str, destination_yaml: &str, envs: &[(&str, &str)]) {
    let row = |id: u64, day: &str| json!({"id": id, "name": "a", "updated_at": day});
    let source = LocalHttpSource::start(vec![row(1, "2026-01-02"), row(2, "2026-01-03")]);
    let project = Workspace::new(&format!("{label}-project"));
    write_manifest(&project, &source.authority);
    let id = format!("{label}-published");
    let flat = write_pipeline(
        &project,
        &id,
        &source.authority,
        destination_yaml,
        &id,
        "incremental",
        "append",
    );
    // A name is looked up as `pipelines/<name>/pipeline.yaml`.
    let folder = project.path().join("pipelines").join(&id);
    fs::create_dir_all(&folder).unwrap();
    let pipeline = folder.join("pipeline.yaml");
    fs::rename(flat, &pipeline).unwrap();
    let to = format!("--to={location}");
    let at = format!("--config-location={location}");
    let publish = ["publish", "config", to.as_str(), "--yes"];

    let first = answered(&project, &publish, envs);
    assert_eq!(first["status"], "published", "{first}");
    assert_eq!(first["version"], 1, "{first}");
    let again = answered(&project, &publish, envs);
    assert_eq!(again["status"], "unchanged", "{again}");
    assert_eq!(again["version"], 1, "{again}");

    let elsewhere = Workspace::new(&format!("{label}-elsewhere"));
    let run = |key: &str| {
        answered(
            &elsewhere,
            &["run", &id, &at, "--idempotency-key", key],
            envs,
        )
    };
    let result = run("published-1");
    assert_eq!(result["status"], "succeeded", "{result}");
    assert_eq!(result["config"]["version"], 1, "{result}");
    assert_eq!(result["config"]["digest"], first["digest"], "{result}");

    let text = fs::read_to_string(&pipeline).unwrap();
    fs::write(&pipeline, text.replace("page_size: 50", "page_size: 40")).unwrap();
    let second = answered(&project, &publish, envs);
    assert_eq!(second["version"], 2, "{second}");
    let result = run("published-2");
    assert_eq!(result["config"]["version"], 2, "{result}");
    assert!(
        source
            .requests()
            .last()
            .is_some_and(|url| url.contains("limit=40")),
        "{:?}",
        source.requests()
    );

    let back = answered(
        &elsewhere,
        &["publish", "config", to.as_str(), "--version", "1", "--yes"],
        envs,
    );
    assert_eq!(back["status"], "published", "{back}");
    let listed = answered(&elsewhere, &["list", "config-versions", &at], envs);
    let current: Vec<(u64, bool)> = listed["versions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|version| {
            (
                version["version"].as_u64().unwrap(),
                version["current"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(current, [(1, true), (2, false)], "{listed}");
}

mod gcs {
    use super::*;

    #[test]
    #[ignore = "needs the floci-gcp emulator"]
    fn gcs_bucket_publication_proof() {
        if std::env::var_os("CLYOTE_TEST_FLOCI_GCP").is_none() {
            eprintln!("gcs_bucket_publication_proof: skipped, no floci-gcp emulator");
            return;
        }
        let endpoint = std::env::var("CLYOTE_FLOCI_GCP_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
        let data = crate::gcs_proof::create_bucket(&endpoint);
        let configs = crate::gcs_proof::create_bucket(&endpoint);
        publication_battery(
            "gcs",
            &format!("gs://{configs}/team"),
            &format!(
                "destination:\n  manifest: gcs\n  config:\n    bucket: {data}\n    format: parquet\n"
            ),
            &[("CLYOTE_GCS_LOOPBACK_ENDPOINT", &endpoint)],
        );
    }
}

#[cfg(feature = "s3")]
mod s3 {
    use super::*;
    use clyote_s3::S3StorageClient;

    #[test]
    #[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
    fn s3_control_elsewhere_proof() {
        if std::env::var("CLYOTE_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
            eprintln!("s3_control_elsewhere_proof: skipped, no floci AWS emulator");
            return;
        }
        let endpoint = std::env::var("FLOCI_AWS_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
        clyote_s3::register_s3().unwrap();
        let data = crate::s3_proof::create_bucket(&endpoint);
        let records = crate::s3_proof::create_bucket(&endpoint);
        let plain = format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {data}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n"
        );
        let with_control = format!(
            "{plain}    control:\n      type: s3\n      bucket: {records}\n      region: us-east-1\n      endpoint: {endpoint}\n      allow_insecure_loopback: true\n"
        );
        control_elsewhere_battery(
            "s3",
            &plain,
            &with_control,
            &[
                ("AWS_ACCESS_KEY_ID", "test"),
                ("AWS_SECRET_ACCESS_KEY", "test"),
                ("AWS_REGION", "us-east-1"),
            ],
            (&data, &records),
            |bucket, prefix| {
                let store = ObjectStore::new(
                    bucket.to_owned(),
                    S3StorageClient::loopback(&endpoint).expect("loopback s3"),
                );
                if prefix.is_empty() {
                    store
                } else {
                    store.in_prefix(prefix)
                }
            },
        );
    }

    #[test]
    #[ignore = "needs the floci AWS emulator (CLYOTE_TEST_FLOCI_AWS=1)"]
    fn s3_bucket_publication_proof() {
        if std::env::var("CLYOTE_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
            eprintln!("s3_bucket_publication_proof: skipped, no floci AWS emulator");
            return;
        }
        let endpoint = std::env::var("FLOCI_AWS_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
        let data = crate::s3_proof::create_bucket(&endpoint);
        let configs = crate::s3_proof::create_bucket(&endpoint);
        publication_battery(
            "s3",
            &format!("s3://{configs}/team"),
            &format!(
                "destination:\n  manifest: s3\n  config:\n    bucket: {data}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n"
            ),
            &[
                ("AWS_ACCESS_KEY_ID", "test"),
                ("AWS_SECRET_ACCESS_KEY", "test"),
                ("AWS_REGION", "us-east-1"),
                ("AWS_ENDPOINT_URL_S3", &endpoint),
            ],
        );
    }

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
    fn azure_control_elsewhere_proof() {
        let Ok(base) = std::env::var("CLYOTE_TEST_FLOCI_AZ") else {
            eprintln!("azure_control_elsewhere_proof: skipped, no floci-az emulator");
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        clyote_azure_blob::register_azure_blob().unwrap();
        clyote_core::secrets::register_syntax(std::sync::Arc::new(clyote_core::secrets::EnvSyntax));
        let data = create_container(&base);
        let records = create_container(&base);
        let plain = format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {data}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n"
        );
        let with_control = format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {data}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n    control:\n      type: azure_blob\n      account: {ACCOUNT}\n      container: {records}\n      endpoint: {base}\n      allow_insecure_loopback: true\n      auth: shared_key\n  secrets:\n    secret: env:{KEY_ENV}\n    control_secret: env:{KEY_ENV}\n"
        );
        control_elsewhere_battery(
            "azure",
            &plain,
            &with_control,
            &[(KEY_ENV, &key)],
            (&data, &records),
            |container, prefix| {
                let config = AzureBlobConfig::parse(&json!({
                    "container": container,
                    "account": ACCOUNT,
                    "endpoint": &base,
                    "allow_insecure_loopback": true,
                    "auth": "shared_key",
                    "secret": format!("env:{KEY_ENV}"),
                }))
                .expect("parse azure config");
                let store = ObjectStore::new(
                    container.to_owned(),
                    config
                        .build_client(Some(&key), clyote_http::current_egress_policy)
                        .expect("build azure client"),
                );
                if prefix.is_empty() {
                    store
                } else {
                    store.in_prefix(prefix)
                }
            },
        );
    }

    #[test]
    #[ignore = "needs the floci-az emulator (CLYOTE_TEST_FLOCI_AZ)"]
    fn azure_bucket_publication_proof() {
        let Ok(base) = std::env::var("CLYOTE_TEST_FLOCI_AZ") else {
            eprintln!("azure_bucket_publication_proof: skipped, no floci-az emulator");
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        let data = create_container(&base);
        let configs = create_container(&base);
        let service = format!("{}/{ACCOUNT}", base.trim_end_matches('/'));
        publication_battery(
            "az",
            &format!("az://{configs}/team"),
            &format!(
                "destination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {data}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n"
            ),
            &[
                (KEY_ENV, &key),
                ("AZURE_STORAGE_ACCOUNT", ACCOUNT),
                ("AZURE_STORAGE_KEY", &key),
                ("AZURE_STORAGE_SERVICE_ENDPOINT", &service),
            ],
        );
    }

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
