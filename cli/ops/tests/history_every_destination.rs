//! End-to-end tests of `clyote ops history audit` and `clyote ops history index` across every
//! destination type through the destination contract (`open_control`).
#![cfg(feature = "local")]

#[cfg(feature = "gcs")]
#[path = "../../extract/tests/audit_regression/fake_gcs.rs"]
mod fake_gcs;
#[path = "../../extract/tests/support/object_doubles.rs"]
mod object_doubles;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use clyote_core::commit::{
    CommitControlPort, CommitPointer, INLINE_TERMINAL_OUTCOMES_MAX, ObjectRef,
};
use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);
const PIPELINE_ID: &str = "ops-history-conn";
#[cfg(feature = "azure")]
const AZURE_KEY_ENV: &str = "CLYOTE_TEST_AZURE_OPS_HIST_KEY";
#[cfg(feature = "azure")]
const AZURE_KEY_VALUE: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "clyote-ops-hist-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_pipeline(workspace: &Workspace, destination_yaml: &str, output_yaml: &str) -> PathBuf {
    workspace.write(
        "manifests/pokeapi/manifest.yaml",
        include_str!("../../../core/core/tests/fixtures/pokeapi/manifests/pokeapi/manifest.yaml"),
    );
    workspace.write(
        "pipelines/pipeline.yaml",
        &format!(
            "api_version: clyote/v1\nkind: pipeline\nid: {PIPELINE_ID}\nsource:\n  manifest: pokeapi\n{destination_yaml}streams:\n  - name: pokemon\n    sync_mode: full_refresh\n{output_yaml}"
        ),
    )
}

fn seed_archived_pointer(store: &mut impl CommitControlPort) {
    let timeout = Duration::from_secs(10);
    // As the first run of a pipeline does: without the record the pointer below is not read.
    clyote_core::commit::require_current_contract(store, PIPELINE_ID, timeout).unwrap();
    let mut pointer = CommitPointer::empty();
    for index in 0..=INLINE_TERMINAL_OUTCOMES_MAX {
        pointer.terminal_outcomes.push(ObjectRef {
            path: format!("outcomes/{PIPELINE_ID}/run-{index}/attempt.json"),
            generation: 1,
            sha256: "a".repeat(64),
            bytes: 10,
            records: 0,
        });
    }
    clyote_core::commit::archive_overflow(store, PIPELINE_ID, &mut pointer, timeout).unwrap();
    pointer.run_index = None;
    pointer.schema_version = clyote_core::commit::POINTER_SCHEMA_VERSION_ARCHIVED;
    store
        .create_immutable(
            &clyote_core::commit::pointer_path(PIPELINE_ID),
            serde_json::to_vec(&pointer).unwrap(),
            timeout,
        )
        .unwrap();
}

fn run_ops(args: &[&str], envs: &[(&str, &str)]) -> (Output, Value) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_clyote-ops"));
    cmd.args(args)
        .env_remove("CLYOTE_CONTROL_BUCKET")
        .env_remove("CLYOTE_GCS_LOOPBACK_ENDPOINT");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let output = cmd.output().expect("run clyote ops");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let json = serde_json::from_str::<Value>(&stdout).unwrap_or_else(|_| {
        panic!("expected JSON stdout; got stdout={stdout:?} stderr={stderr:?}")
    });
    (output, json)
}

fn assert_audit_and_index(pipeline: &Path, envs: &[(&str, &str)]) {
    let conn = pipeline.to_str().unwrap();
    let (audit_out, audit_json) =
        run_ops(&["history", "audit", "--pipeline", conn, "--json"], envs);
    assert_eq!(audit_out.status.code(), Some(0), "audit: {audit_json}");
    assert_eq!(audit_json["segments_verified"], 1);

    let (index_out, index_json) =
        run_ops(&["history", "index", "--pipeline", conn, "--json"], envs);
    assert_eq!(index_out.status.code(), Some(0), "index: {index_json}");
    assert_eq!(index_json["status"], "indexed");
    assert_eq!(index_json["covers_through_sequence"], 1);
}

#[test]
fn history_audit_and_index_work_on_local_directory() {
    let workspace = Workspace::new("local");
    let dir = workspace.path().join("store");
    let mut store = clyote_local::LocalObjectStore::new(dir.clone()).unwrap();
    seed_archived_pointer(&mut store);

    let pipeline = write_pipeline(
        &workspace,
        &format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            dir.display()
        ),
        "output:\n  write_mode: overwrite\n",
    );
    assert_audit_and_index(&pipeline, &[]);
}

#[cfg(feature = "duckdb")]
#[test]
fn history_audit_and_index_work_on_duckdb_through_pipeline() {
    let workspace = Workspace::new("duckdb");
    let db = workspace.path().join("control.duckdb");
    {
        let mut store = clyote_duckdb::DuckDbControlStore::open(&db).unwrap();
        seed_archived_pointer(&mut store);
    }
    let pipeline = write_pipeline(
        &workspace,
        &format!(
            "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
            db.display()
        ),
        "output:\n  write_mode: overwrite\n",
    );
    assert_audit_and_index(&pipeline, &[]);
}

#[cfg(feature = "s3")]
#[test]
fn history_audit_and_index_work_on_s3() {
    let workspace = Workspace::new("s3");
    let fake = object_doubles::FakeS3::start();
    let bucket = "s3-history-bucket";
    let mut store = clyote_s3::ObjectStore::new(
        bucket.to_owned(),
        clyote_s3::S3StorageClient::loopback(fake.endpoint()).unwrap(),
    )
    .in_prefix("pokeapi/");
    seed_archived_pointer(&mut store);

    let pipeline = write_pipeline(
        &workspace,
        &format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {}\n    allow_insecure_loopback: true\n    format: parquet\n",
            fake.endpoint()
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
    );
    assert_audit_and_index(
        &pipeline,
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
    );
}

#[cfg(feature = "azure")]
#[test]
fn history_audit_and_index_work_on_azure_blob() {
    let workspace = Workspace::new("azure");
    let fake = object_doubles::FakeAzureBlob::start();
    let account = "devacct";
    let container = "az-history-container";
    let pipeline = write_pipeline(
        &workspace,
        &format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {account}\n    container: {container}\n    endpoint: {}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{AZURE_KEY_ENV}\n",
            fake.endpoint()
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
    );
    clyote_azure_blob::register_azure_blob().unwrap();
    clyote_core::secrets::register_syntax(std::sync::Arc::new(clyote_core::secrets::EnvSyntax));
    let loaded =
        clyote_core::load_pipeline(&pipeline, clyote_core::LoadScope::Selected, None).unwrap();
    struct FixedSecret(&'static str);
    impl clyote_core::execution::SecretPort for FixedSecret {
        fn access(
            &mut self,
            _: &str,
            _: Duration,
        ) -> Result<clyote_core::execution::SecretValue, clyote_core::execution::ExecutionError>
        {
            Ok(clyote_core::execution::SecretValue {
                value: self.0.to_owned(),
                version: "1".to_owned(),
            })
        }
    }
    let mut fixed = FixedSecret(AZURE_KEY_VALUE);
    let mut handle =
        clyote_core::destinations::open_control(clyote_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut fixed,
            configured_bucket: None,
            access: clyote_core::destinations::ControlAccess::ReadWrite,
        })
        .unwrap()
        .unwrap();
    seed_archived_pointer(&mut handle);
    assert_audit_and_index(&pipeline, &[(AZURE_KEY_ENV, AZURE_KEY_VALUE)]);
}

#[cfg(feature = "gcs")]
#[test]
fn history_audit_and_index_work_on_gcs() {
    let workspace = Workspace::new("gcs");
    let fake = fake_gcs::FakeGcs::start();
    let bucket = "gcs-history-bucket";
    let mut store = clyote_gcs::GcsObjectStore::new(
        bucket.to_owned(),
        clyote_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    )
    .in_prefix("pokeapi/");
    seed_archived_pointer(&mut store);

    let pipeline = write_pipeline(
        &workspace,
        &format!(
            "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\n"
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
    );
    assert_audit_and_index(
        &pipeline,
        &[("CLYOTE_GCS_LOOPBACK_ENDPOINT", &fake.endpoint())],
    );
}

#[cfg(feature = "bigquery")]
#[test]
fn history_audit_and_index_work_on_bigquery() {
    let workspace = Workspace::new("bigquery");
    let fake = fake_gcs::FakeGcs::start();
    let control_bucket = "bq-history-control";
    let mut store = clyote_gcs::GcsObjectStore::new(
        control_bucket.to_owned(),
        clyote_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    );
    seed_archived_pointer(&mut store);

    let pipeline = write_pipeline(
        &workspace,
        "destination:\n  manifest: bigquery\n  config:\n    project: demo-project\n    dataset: analytics\n    location: US\n",
        "output:\n  table_prefix: clyote\n  write_mode: overwrite\n",
    );
    assert_audit_and_index(
        &pipeline,
        &[
            ("CLYOTE_CONTROL_BUCKET", control_bucket),
            ("CLYOTE_GCS_LOOPBACK_ENDPOINT", &fake.endpoint()),
        ],
    );
}

#[cfg(feature = "databricks")]
#[test]
fn history_audit_and_index_work_on_databricks() {
    let workspace = Workspace::new("databricks");
    let fake = fake_gcs::FakeGcs::start();
    let control_bucket = "dbx-history-control";
    let mut store = clyote_gcs::GcsObjectStore::new(
        control_bucket.to_owned(),
        clyote_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    );
    seed_archived_pointer(&mut store);

    let pipeline = write_pipeline(
        &workspace,
        "destination:\n  manifest: databricks\n  config:\n    host: https://dbc-1234.cloud.databricks.com\n    warehouse_id: abcdef0123456789\n    catalog: main\n    target_schema: analytics\n    staging_bucket: dbx-staging-bucket\n    staging_prefix: stage\n  secrets:\n    pat_secret: env:DBX_TOKEN\n",
        "output:\n  table_prefix: clyote\n  write_mode: overwrite\n",
    );
    assert_audit_and_index(
        &pipeline,
        &[
            ("CLYOTE_CONTROL_BUCKET", control_bucket),
            ("CLYOTE_GCS_LOOPBACK_ENDPOINT", &fake.endpoint()),
        ],
    );
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable PostgreSQL container (CLYOTE_TEST_PG_PORT and CLYOTE_TEST_PG_PASSWORD)"]
fn history_audit_and_index_work_on_postgres() {
    let port = std::env::var("CLYOTE_TEST_PG_PORT").expect("CLYOTE_TEST_PG_PORT");
    let password = std::env::var("CLYOTE_TEST_PG_PASSWORD").expect("CLYOTE_TEST_PG_PASSWORD");
    let workspace = Workspace::new("live-postgres");
    let schema = format!("ops_hist_pg_{}", std::process::id());
    let pipeline = write_pipeline(
        &workspace,
        &format!(
            "destination:\n  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: postgres\n    username: postgres\n    ssl_mode: disable\n    target_schema: {schema}\n  secrets:\n    password_secret: env:CLYOTE_TEST_PG_PASSWORD\n"
        ),
        "output:\n  table_prefix: clyote\n  write_mode: overwrite\n",
    );
    let _ = clyote_postgres::destination::register_destination();
    clyote_core::secrets::register_syntax(std::sync::Arc::new(clyote_core::secrets::EnvSyntax));
    let loaded =
        clyote_core::load_pipeline(&pipeline, clyote_core::LoadScope::Selected, None).unwrap();
    let mut env_secrets = clyote_runtime::composition::LazySecrets::default();
    let mut store =
        clyote_core::destinations::open_control(clyote_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut env_secrets,
            configured_bucket: None,
            access: clyote_core::destinations::ControlAccess::CreateOrWrite,
        })
        .unwrap()
        .unwrap();
    seed_archived_pointer(&mut store);
    assert_audit_and_index(&pipeline, &[("CLYOTE_TEST_PG_PASSWORD", password.as_str())]);
}

#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable MySQL container (CLYOTE_TEST_MYSQL_PORT and CLYOTE_TEST_MYSQL_PASSWORD)"]
fn history_audit_and_index_work_on_mysql() {
    let port = std::env::var("CLYOTE_TEST_MYSQL_PORT").expect("CLYOTE_TEST_MYSQL_PORT");
    let password = std::env::var("CLYOTE_TEST_MYSQL_PASSWORD").expect("CLYOTE_TEST_MYSQL_PASSWORD");
    let database =
        std::env::var("CLYOTE_TEST_MYSQL_DATABASE").unwrap_or_else(|_| "clyote_test".into());
    let workspace = Workspace::new("live-mysql");
    let pipeline = write_pipeline(
        &workspace,
        &format!(
            "destination:\n  manifest: mysql\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: {database}\n    username: root\n    ssl_mode: disable\n  secrets:\n    password_secret: env:CLYOTE_TEST_MYSQL_PASSWORD\n"
        ),
        "output:\n  table_prefix: clyote\n  write_mode: overwrite\n",
    );
    let _ = clyote_mysql::register();
    clyote_core::secrets::register_syntax(std::sync::Arc::new(clyote_core::secrets::EnvSyntax));
    let loaded =
        clyote_core::load_pipeline(&pipeline, clyote_core::LoadScope::Selected, None).unwrap();
    let mut env_secrets = clyote_runtime::composition::LazySecrets::default();
    let mut store =
        clyote_core::destinations::open_control(clyote_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut env_secrets,
            configured_bucket: None,
            access: clyote_core::destinations::ControlAccess::CreateOrWrite,
        })
        .unwrap()
        .unwrap();
    seed_archived_pointer(&mut store);
    assert_audit_and_index(
        &pipeline,
        &[("CLYOTE_TEST_MYSQL_PASSWORD", password.as_str())],
    );
}

#[cfg(feature = "mssql")]
#[test]
#[ignore = "needs a disposable SQL Server container (CLYOTE_TEST_MSSQL_PORT and CLYOTE_TEST_MSSQL_PASSWORD)"]
fn history_audit_and_index_work_on_mssql() {
    let port = std::env::var("CLYOTE_TEST_MSSQL_PORT").expect("CLYOTE_TEST_MSSQL_PORT");
    let password = std::env::var("CLYOTE_TEST_MSSQL_PASSWORD").expect("CLYOTE_TEST_MSSQL_PASSWORD");
    let workspace = Workspace::new("live-mssql");
    let schema = format!("ops_hist_mssql_{}", std::process::id());
    let pipeline = write_pipeline(
        &workspace,
        &format!(
            "destination:\n  manifest: mssql\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: master\n    username: sa\n    ssl_mode: disable\n    target_schema: {schema}\n  secrets:\n    password_secret: env:CLYOTE_TEST_MSSQL_PASSWORD\n"
        ),
        "output:\n  table_prefix: clyote\n  write_mode: overwrite\n",
    );
    let _ = clyote_mssql::register();
    clyote_core::secrets::register_syntax(std::sync::Arc::new(clyote_core::secrets::EnvSyntax));
    let loaded =
        clyote_core::load_pipeline(&pipeline, clyote_core::LoadScope::Selected, None).unwrap();
    let mut env_secrets = clyote_runtime::composition::LazySecrets::default();
    let mut store =
        clyote_core::destinations::open_control(clyote_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut env_secrets,
            configured_bucket: None,
            access: clyote_core::destinations::ControlAccess::CreateOrWrite,
        })
        .unwrap()
        .unwrap();
    seed_archived_pointer(&mut store);
    assert_audit_and_index(
        &pipeline,
        &[("CLYOTE_TEST_MSSQL_PASSWORD", password.as_str())],
    );
}
