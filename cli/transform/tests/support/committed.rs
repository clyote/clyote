//! Commits rows into a destination the way a run does, for the tests that read them back: the
//! stores are the ones the destination's runtime opens, so records and objects lie where a run puts
//! them, and only the answer of the source is made up. Shared with the tests of `clyote ops`.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, Utc};
use clyote_core::commit::{self, LeasePolicy, TerminalStatus};
use clyote_core::destinations::{StoreAccess, StoreRequest};
use clyote_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, NeverCancelled,
    SecretBackend, SecretValue,
};
use clyote_formats::{BatchLimits, ConfiguredRecordSink};
use serde_json::{Value, json};

const MAX_BYTES: usize = 2 * 1024 * 1024;

/// The stream every Pipeline written here reads.
pub const ORDERS: &str = "orders";

/// Writes the bundle of a Pipeline `orders` over an HTTP source, whose `destination:` block is
/// `destination`, as YAML ending in a newline, and whose `output` also holds `output`. Returns the
/// path of the Pipeline.
pub fn write_orders(bundle: &Path, destination: &str, output: &str) -> PathBuf {
    let manifest = bundle.join("manifests/orders-api");
    let pipelines = bundle.join("pipelines/orders");
    std::fs::create_dir_all(&manifest).expect("create the manifest directory");
    std::fs::create_dir_all(&pipelines).expect("create the pipeline directory");
    std::fs::write(
        manifest.join("manifest.yaml"),
        "api_version: clyote/v1\nkind: manifest\nid: orders-api\nversion: 0.1.0\nbase_url: https://api.example.test/\nauth:\n  type: none\nstreams:\n  - name: orders\n    path: orders\n    method: GET\n    records_path: [items]\n    pagination:\n      type: none\n    schema:\n      type: object\n      properties:\n        id: {type: integer}\n        label: {type: string}\n      required: [id, label]\n",
    )
    .expect("write the manifest");
    let pipeline = pipelines.join("pipeline.yaml");
    std::fs::write(
        &pipeline,
        format!(
            "api_version: clyote/v1\nkind: pipeline\nid: orders\nsource:\n  manifest: orders-api\n{destination}streams:\n  - name: {ORDERS}\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n{output}"
        ),
    )
    .expect("write the pipeline");
    pipeline
}

/// The rows the tests commit and read back, more than one object of them.
pub fn orders() -> Vec<Value> {
    (1..=5)
        .map(|id| json!({"id": id, "label": format!("order {id}")}))
        .collect()
}

/// The `id` and `label` of each row, without the columns the writer adds.
pub fn projected(rows: &[Value]) -> Vec<(i64, String)> {
    rows.iter()
        .map(|row| {
            (
                row["id"].as_i64().expect("an id"),
                row["label"].as_str().expect("a label").to_owned(),
            )
        })
        .collect()
}

/// A secret store that answers every reference with one value, or with none.
pub struct FixedSecret(pub Option<String>);

impl SecretBackend for FixedSecret {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        self.0
            .clone()
            .map(|value| SecretValue {
                value,
                version: "1".to_owned(),
            })
            .ok_or(ExecutionError::Secret)
    }
}

struct Answer(Vec<u8>);

impl HttpPort for Answer {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Ok(HttpResponse {
            status: 200,
            headers: BTreeMap::new(),
            body: self.0.clone(),
        })
    }
}

struct FixedTime;

impl Clock for FixedTime {
    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000, 0).expect("a time")
    }

    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }

    fn sleep(&mut self, _: Duration) {}
}

/// Commits `rows` into the destination of the Pipeline at `pipeline`, two rows to an object.
/// `secret` answers the references of the destination block. The client of an S3 destination takes
/// its keys from the environment of the test process, as a run does.
pub fn commit_rows(pipeline: &Path, run: &str, rows: &[Value], secret: Option<&str>) {
    clyote_destinations::register().expect("destination registration");
    let loaded = clyote_core::load_pipeline(pipeline, clyote_core::LoadScope::All, None)
        .unwrap_or_else(|failure| panic!("the Pipeline does not load: {failure:?}"));
    let destination = loaded.plan.destination().expect("a destination");
    let runtime = clyote_core::destinations::runtime(&loaded.destination_type).expect("a runtime");
    let secrets = || -> Result<Box<dyn SecretBackend>, &'static str> {
        Ok(Box::new(FixedSecret(secret.map(str::to_owned))))
    };
    let open = || {
        runtime
            .open_store(StoreRequest {
                destination_bytes: &loaded.destination_bytes,
                bucket: &destination.bucket,
                prefix: &destination.prefix,
                access: StoreAccess::Create,
                secrets: &secrets,
            })
            .expect("open the destination")
            .expect("a store")
    };
    let mut control = open();
    let objects = open();
    let run_id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, run.as_bytes()).to_string();
    let body = serde_json::to_vec(&json!({"items": rows})).expect("rows serialize");
    let limits = Limits {
        requests: 16,
        pages: 16,
        records: 100,
        response_bytes: MAX_BYTES,
        total_bytes: MAX_BYTES,
        retries: 0,
        ..Limits::default()
    };
    let (manifest, _) = commit::run_object_with_ports(
        &loaded,
        &run_id,
        "attempt-1",
        "test-worker",
        &limits,
        |output| {
            ConfiguredRecordSink::new(
                objects,
                output,
                loaded.pipeline_id.clone(),
                run_id.clone(),
                "attempt-1".to_owned(),
                BatchLimits {
                    records: 2,
                    bytes: MAX_BYTES,
                    upload_timeout: Duration::from_secs(20),
                },
            )
        },
        &mut control,
        &mut Answer(body),
        &mut FixedSecret(None),
        &mut FixedTime,
        &NeverCancelled,
        LeasePolicy::new(
            Duration::from_secs(90),
            Duration::from_secs(10),
            Duration::from_secs(2),
            Duration::from_secs(60),
            Duration::from_secs(10),
        )
        .expect("a lease policy"),
    )
    .expect("the run starts");
    assert_eq!(manifest.status, TerminalStatus::Succeeded, "{manifest:?}");
}
