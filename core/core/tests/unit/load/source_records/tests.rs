//! A whole Pipeline, loaded to a destination with no place for the records of a source.

use std::path::Path;
use std::sync::{Arc, Once};

use serde_json::{Value, json};

use crate::Diagnostic;
use crate::commit::SourceSyncMode;
use crate::destinations::{
    self, DestinationContract, DestinationRegistration, LoadedDestination,
    ObjectDestinationContract,
};
use crate::execution::{ExecutionError, ExecutionOutcome};
use crate::sources::{
    RecordShape, SelectedSourceStream, SourceAdapter, SourceDocumentPlan, SourceRunContext,
    SourceStreamDefinition,
};

const WITH_RECORDS: &str = "source-records-kept";
const WITHOUT_RECORDS: &str = "source-records-not-kept";
const KEEPS: &str = "source-records-family";
const KEEPS_NONE: &str = "source-records-free-family";
const CODE: &str = "CLY-SOURCE-DESTINATION-INCOMPATIBLE";

/// An object destination in everything but the records of a source.
struct NoRecords;

impl DestinationContract for NoRecords {
    fn keeps_source_records(&self) -> bool {
        false
    }

    fn storage_requirements(&self) -> destinations::StorageRequirements {
        ObjectDestinationContract::new(WITHOUT_RECORDS).storage_requirements()
    }

    fn valid_data_storage(&self, namespace: &str) -> bool {
        ObjectDestinationContract::new(WITHOUT_RECORDS).valid_data_storage(namespace)
    }

    fn object_uri(&self, namespace: &str, path: &str) -> Option<String> {
        ObjectDestinationContract::new(WITHOUT_RECORDS).object_uri(namespace, path)
    }

    fn capabilities(
        &self,
        operation: destinations::DestinationOperation,
    ) -> Option<destinations::OperationCapabilities> {
        Some(destinations::object_capabilities(operation))
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        destinations::OBJECT_DESTINATION_FIELDS
    }

    fn validate(
        &self,
        value: &Value,
        streams: &[destinations::StreamSelection],
    ) -> Vec<Diagnostic> {
        ObjectDestinationContract::new(WITHOUT_RECORDS).validate(value, streams)
    }

    fn load(&self, value: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        ObjectDestinationContract::new(WITHOUT_RECORDS).load(value)
    }
}

/// A family of two streams that says whether it keeps records of its own.
struct Family {
    source_type: &'static str,
    needs_records: bool,
}

impl SourceAdapter for Family {
    fn source_type(&self) -> &'static str {
        self.source_type
    }

    fn document_kind(&self) -> &'static str {
        self.source_type
    }

    fn record_shape(&self) -> RecordShape {
        RecordShape::Document
    }

    fn needs_source_records(&self) -> bool {
        self.needs_records
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object", "additionalProperties": false, "properties": {}
            }
        }))
    }

    fn compile_source_document(
        &self,
        _source: &Value,
        _pipeline: &Value,
    ) -> Result<SourceDocumentPlan, Diagnostic> {
        Ok(SourceDocumentPlan {
            streams: ["first", "second"]
                .map(|name| SourceStreamDefinition {
                    name: name.to_owned(),
                    namespace: None,
                    json_schema: None,
                    supported_sync_modes: vec![SourceSyncMode::FullRefresh],
                    primary_key: vec![vec!["id".to_owned()]],
                    cursor_field: None,
                    cursor_kind: None,
                    partitioned_cursor_state: false,
                })
                .into(),
            selected_streams: [0, 1]
                .map(|source_index| SelectedSourceStream {
                    source_index,
                    sync_mode: SourceSyncMode::FullRefresh,
                })
                .into(),
            adapter_plan: json!({}),
        })
    }

    fn execute(&self, _context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        Ok(ExecutionOutcome::new())
    }
}

fn register() {
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        let contracts: [(&'static str, Arc<dyn DestinationContract>); 2] = [
            (
                WITH_RECORDS,
                Arc::new(ObjectDestinationContract::new(WITH_RECORDS)),
            ),
            (WITHOUT_RECORDS, Arc::new(NoRecords)),
        ];
        for (destination_type, contract) in contracts {
            destinations::register(DestinationRegistration {
                destination_type,
                contract,
                flags: Default::default(),
                terminal_records: None,
            })
            .expect("the test destination registers");
        }
        for (source_type, needs_records) in [(KEEPS, true), (KEEPS_NONE, false)] {
            crate::sources::register(Arc::new(Family {
                source_type,
                needs_records,
            }))
            .expect("the test family registers");
        }
    });
}

fn pipeline(manifest: &str, destination: &str, streams: &[&str]) -> Value {
    json!({
        "api_version": "clyote/v1", "kind": "pipeline", "id": "source-records",
        "source": {"manifest": manifest},
        "destination": {
            "manifest": destination,
            "config": {"bucket": "example-bucket", "format": "parquet"}
        },
        "streams": streams
            .iter()
            .map(|name| json!({"name": name, "sync_mode": "full_refresh"}))
            .collect::<Vec<_>>(),
        "output": {
            "prefix": "out", "write_mode": "append",
            "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
        }
    })
}

fn found<T>(
    loaded: Result<T, crate::ValidationFailure>,
) -> Vec<(&'static str, &'static str, String)> {
    loaded
        .err()
        .into_iter()
        .flat_map(|failure| failure.0)
        .map(|error| (error.code, error.document, error.path))
        .collect()
}

fn family(source_type: &str, destination: &str) -> Vec<(&'static str, &'static str, String)> {
    register();
    found(super::super::load_pipeline_with_family(
        &serde_json::to_vec(&pipeline(source_type, destination, &["first", "second"])).unwrap(),
        Path::new("pipeline.json"),
        &serde_json::to_vec(&json!({
            "api_version": "clyote/v1", "kind": "source", "id": "records", "type": source_type
        }))
        .unwrap(),
        Path::new("family.json"),
        source_type,
    ))
}

#[test]
fn a_family_that_keeps_records_is_refused_for_each_stream() {
    assert_eq!(
        family(KEEPS, WITHOUT_RECORDS),
        [
            (CODE, "pipeline", "/streams/0".to_owned()),
            (CODE, "pipeline", "/streams/1".to_owned())
        ]
    );
    assert_eq!(family(KEEPS, WITH_RECORDS), []);
    assert_eq!(family(KEEPS_NONE, WITHOUT_RECORDS), []);
}

/// An API manifest with a stream read by pages, one that starts a job, and a child of that one.
fn api(
    tag: &str,
    destination: &str,
    streams: &[&str],
) -> Vec<(&'static str, &'static str, String)> {
    register();
    let root = std::env::temp_dir().join(format!(
        "clyote-source-records-{tag}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(root.join("manifests/records")).unwrap();
    std::fs::create_dir_all(root.join("pipelines")).unwrap();
    let schema = json!({"type": "object", "properties": {"id": {"type": "integer"}}});
    let manifest = json!({
        "api_version": "clyote/v1", "kind": "manifest", "id": "records", "version": "0.1.0",
        "base_url": "https://example.invalid/",
        "streams": [
            {"name": "pages", "path": "/pages", "records_path": ["items"], "schema": schema},
            {
                "name": "jobs", "primary_key": ["id"], "schema": schema,
                "job": {
                    "create": {"path": "/jobs", "method": "POST"},
                    "poll": {
                        "request": {"path": "/jobs/{{ creation_response.id }}"},
                        "status_path": ["status"],
                        "statuses": {
                            "running": ["QUEUED"], "completed": ["READY"],
                            "failed": ["ERROR"], "timeout": ["EXPIRED"]
                        }
                    },
                    "target_path": ["result"],
                    "download": {
                        "request": {
                            "base_url": "https://example.invalid",
                            "path": "/results/{{ download_target }}"
                        },
                        "records_path": ["items"], "decoder": "json"
                    }
                }
            },
            {
                "name": "children", "path": "/children/{{ stream_partition.job }}",
                "records_path": ["items"], "schema": schema,
                "partitions": {"resolve": {
                    "parent_stream": "jobs", "parent_key": "id", "param": "job",
                    "inject_into": "path"
                }}
            }
        ]
    });
    std::fs::write(
        root.join("manifests/records/manifest.yaml"),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    let path = root.join("pipelines/records.yaml");
    std::fs::write(
        &path,
        serde_json::to_vec(&pipeline("records", destination, streams)).unwrap(),
    )
    .unwrap();
    let errors = found(super::super::load_pipeline(
        &path,
        super::super::LoadScope::All,
        None,
    ));
    std::fs::remove_dir_all(root).unwrap();
    errors
}

#[test]
fn an_api_is_refused_at_the_streams_that_start_a_job_and_their_children() {
    let all = ["pages", "jobs", "children"];
    assert_eq!(
        api("all", WITHOUT_RECORDS, &all),
        [
            (CODE, "pipeline", "/streams/1".to_owned()),
            (CODE, "pipeline", "/streams/2".to_owned())
        ]
    );
    assert_eq!(api("kept", WITH_RECORDS, &all), []);
    assert_eq!(api("pages", WITHOUT_RECORDS, &["pages"]), []);
}
