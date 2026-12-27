//! Amazon Redshift destination registration, document validation, and unknown-outcome recovery.

use std::any::Any;
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::sync::Arc;

use clyote_core::commit::{SourceSyncMode, WriteMode as CoreWriteMode};
use clyote_core::destinations::{
    self, CheckpointBehavior, ControlHandle, ControlOpenError, ControlRequest, ControlStorage,
    DataStorage, DestinationContract, DestinationFlags, DestinationOperation,
    DestinationRegistration, LoadedDestination, ModePair, OperationCapabilities,
    StorageRequirements, StreamSchemas, StreamSelection,
};
use clyote_core::mapping::OutputIdentity;
use clyote_core::{Diagnostic, ValidatedConfiguration, diagnostic};
use serde_json::Value;

use crate::data_api::{DataApiConfig, RedshiftTarget};

/// Destination `type` in a Clyote destination document.
pub const REDSHIFT_DESTINATION_TYPE: &str = "redshift";

/// Prefix for Redshift terminal commit records in the control store.
pub const REDSHIFT_COMMIT_PREFIX: &str = "redshift-commits";

/// The database schema of the stream tables when the document names none.
pub const DEFAULT_TARGET_SCHEMA: &str = "public";

/// What the format identity of a Redshift target names: the column layout this adapter writes
/// and the version of the output contract, as the SHA-256 digest of that text, which is the form
/// every identity of the commit protocol takes. A table written under another layout or contract
/// version has another identity.
#[must_use]
pub fn format_identity() -> String {
    clyote_core::digest::sha256_hex(format!(
        "redshift-columns-v1:output-contract-v{}",
        clyote_core::output_contract::CONTRACT_VERSION
    ))
}

/// Parsed Amazon Redshift destination settings.
#[derive(Clone, Debug)]
pub struct RedshiftDestinationConfig {
    pub region: String,
    pub database: String,
    /// The database schema of the stream tables (`target_schema`).
    pub target_schema: String,
    /// `overwrite` replaces a stream table with the rows of the run; `append` adds to it.
    pub mode: CoreWriteMode,
    /// The record schema the pipeline declares (`schema`), projected to the typed columns.
    pub record_schema: Value,
    /// The schema of each stream that has columns of its own.
    pub stream_schemas: StreamSchemas,
    /// The streams whose tables hold the payload and the control columns alone, as a Pipeline of
    /// 0.1.x with no `output.schema` made them. Found by the run, never read from the document.
    pub(crate) bare_streams: BTreeSet<String>,
    pub cluster_identifier: Option<String>,
    pub workgroup_name: Option<String>,
    pub db_user: Option<String>,
    pub secret_arn: Option<String>,
    pub s3_bucket: String,
    pub s3_prefix: Option<String>,
    pub iam_role_arn: String,
}

impl RedshiftDestinationConfig {
    /// Read a destination document. The error is the JSON pointer of the first value that is
    /// missing or invalid.
    pub(crate) fn parse(destination: &Value) -> Result<Self, String> {
        check_destination_document(destination)?;
        let obj = destination.as_object().ok_or_else(String::new)?;
        let str_field = |k: &str| {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        };
        let mode = match obj.get("write_mode") {
            None => CoreWriteMode::Overwrite,
            Some(_) => write_mode_of(destination).ok_or("/write_mode")?,
        };
        Ok(Self {
            mode,
            region: str_field("region").unwrap_or_default(),
            database: str_field("database").unwrap_or_default(),
            target_schema: str_field("target_schema")
                .unwrap_or_else(|| DEFAULT_TARGET_SCHEMA.to_owned()),
            record_schema: record_schema(destination),
            stream_schemas: stream_schemas(destination)?,
            bare_streams: BTreeSet::new(),
            cluster_identifier: str_field("cluster_identifier"),
            workgroup_name: str_field("workgroup_name"),
            db_user: str_field("db_user"),
            secret_arn: str_field("secret_arn"),
            s3_bucket: str_field("s3_bucket").unwrap_or_default(),
            s3_prefix: str_field("s3_prefix"),
            iam_role_arn: str_field("iam_role_arn").unwrap_or_default(),
        })
    }

    /// The settings for a table of the payload and the control columns alone.
    pub(crate) fn bare(&self) -> Self {
        Self {
            record_schema: open_object(),
            stream_schemas: StreamSchemas::default(),
            bare_streams: BTreeSet::new(),
            ..self.clone()
        }
    }

    /// The settings as they stand for one stream: its own schema when it has one, and none where
    /// its table was made without columns.
    pub(crate) fn for_stream(&self, stream: &str) -> Cow<'_, Self> {
        if self.bare_streams.contains(stream) {
            return Cow::Owned(self.bare());
        }
        match self.stream_schemas.of(stream) {
            Some(schema) => Cow::Owned(Self {
                record_schema: schema.clone(),
                ..self.clone()
            }),
            None => Cow::Borrowed(self),
        }
    }

    /// The identity a table of the record schema is written under. `None` for a schema that
    /// cannot be represented canonically.
    pub(crate) fn output_identity(&self) -> Option<OutputIdentity> {
        Some(OutputIdentity {
            schema: clyote_core::mapping::schema_document_identity(&self.record_schema)?,
            format: format_identity(),
        })
    }

    pub(crate) fn from_loaded(loaded: &ValidatedConfiguration) -> Option<&Self> {
        loaded
            .external_destination
            .as_ref()?
            .as_any()
            .downcast_ref::<RedshiftLoadedDestination>()
            .map(|loaded| &loaded.config)
    }

    /// Whether a repair can write into this destination: it replaces or adds rows of a table that a
    /// live run only appends to, so the write mode must be `append`. The refusal is a registered
    /// code.
    pub(crate) fn repair_write_mode_supported(&self) -> Result<(), &'static str> {
        if self.mode == CoreWriteMode::Append {
            Ok(())
        } else {
            Err("CLY-REPAIR-WRITE-MODE-UNSUPPORTED")
        }
    }

    /// Whether the table's columns can carry a repair of `dedup`: `replace` replaces rows by the cursor
    /// column, which must be declared as a date or a timestamp, and the other modes compare the
    /// primary key, whose paths must each be a declared column that holds no JSON text. The
    /// refusal is a registered code.
    pub(crate) fn repair_columns_supported(
        &self,
        dedup: clyote_core::commit::RepairDedup,
        cursor_field: &str,
        primary_key: &[Vec<String>],
    ) -> Result<(), &'static str> {
        let columns = crate::columns::project_columns(&self.record_schema)
            .map_err(|_| "destination_invalid")?;
        crate::repair::columns_supported(&columns, dedup, cursor_field, primary_key)
    }

    /// The cursor column as a repair's window bounds meet it, `None` when it is not a declared date
    /// or timestamp.
    pub(crate) fn repair_cursor_column(
        &self,
        cursor_field: &str,
    ) -> Option<clyote_core::destinations::RepairCursorColumn> {
        let columns = crate::columns::project_columns(&self.record_schema).ok()?;
        crate::repair::cursor_column(&columns, cursor_field)
    }

    /// Where the Data API statements go: the cluster or the workgroup.
    pub(crate) fn api_config(&self) -> Option<DataApiConfig> {
        let target = if let Some(cluster) = &self.cluster_identifier {
            RedshiftTarget::Provisioned {
                cluster_identifier: cluster.clone(),
                database: self.database.clone(),
                db_user: self.db_user.clone(),
                secret_arn: self.secret_arn.clone(),
            }
        } else if let Some(workgroup) = &self.workgroup_name {
            RedshiftTarget::Serverless {
                workgroup_name: workgroup.clone(),
                database: self.database.clone(),
                secret_arn: self.secret_arn.clone(),
            }
        } else {
            return None;
        };
        Some(DataApiConfig {
            region: self.region.clone(),
            target,
            endpoint_override: None,
            poll_interval: std::time::Duration::from_millis(250),
            poll_timeout: crate::store::IO,
        })
    }
}

pub(crate) struct RedshiftLoadedDestination {
    pub(crate) identity: OutputIdentity,
    pub(crate) config: RedshiftDestinationConfig,
}

impl LoadedDestination for RedshiftLoadedDestination {
    fn output_identity(&self) -> OutputIdentity {
        self.identity.clone()
    }

    fn stream_output_identity(&self, stream: &str) -> Option<OutputIdentity> {
        self.config.for_stream(stream).output_identity()
    }

    fn write_mode(&self, source_mode: SourceSyncMode) -> Result<CoreWriteMode, Diagnostic> {
        mode_for(self.config.mode, source_mode)
    }

    fn contract_mismatch(&self) -> Diagnostic {
        diagnostic(
            "CLY-REDSHIFT-DESTINATION-MISMATCH",
            "destination",
            "/schema",
            "Redshift destination output identity does not match the selected pipeline.",
        )
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// A full refresh replaces the table or adds to it; an incremental stream appends to it. The
/// cursor an incremental stream proposes is stored by the publication batch, so it advances
/// exactly when the rows it covers were published.
const REDSHIFT_MODE_PAIRS: &[ModePair] = &[
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: CoreWriteMode::Overwrite,
    },
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: CoreWriteMode::Append,
    },
    ModePair {
        source: SourceSyncMode::Incremental,
        destination: CoreWriteMode::Append,
    },
];

/// The write mode a document names, when it is one this destination has.
fn write_mode_of(destination: &Value) -> Option<CoreWriteMode> {
    destination
        .get("write_mode")
        .and_then(Value::as_str)
        .and_then(destinations::parse_write_mode)
        .filter(|mode| matches!(mode, CoreWriteMode::Overwrite | CoreWriteMode::Append))
}

fn mode_for(mode: CoreWriteMode, source: SourceSyncMode) -> Result<CoreWriteMode, Diagnostic> {
    if REDSHIFT_MODE_PAIRS
        .iter()
        .any(|pair| pair.source == source && pair.destination == mode)
    {
        Ok(mode)
    } else {
        Err(diagnostic(
            "CLY-SYNC-DESTINATION-INCOMPATIBLE",
            "destination",
            "/write_mode",
            "Redshift supports full refresh with overwrite or append, and incremental with append.",
        ))
    }
}

fn invalid_config(path: impl Into<String>) -> Diagnostic {
    diagnostic(
        "CLY-REDSHIFT-CONFIG",
        "destination",
        path,
        "Invalid Redshift destination configuration.",
    )
}

struct RedshiftContract;

impl DestinationContract for RedshiftContract {
    fn control_block_refusal(&self) -> Option<&'static str> {
        Some(clyote_core::destinations::ROWS_AND_POINTER_TOGETHER)
    }

    fn storage_requirements(&self) -> StorageRequirements {
        StorageRequirements {
            data: DataStorage::AdapterManaged,
            control: ControlStorage::AdapterManaged,
        }
    }

    fn capabilities(&self, _: DestinationOperation) -> Option<OperationCapabilities> {
        Some(OperationCapabilities {
            mode_pairs: REDSHIFT_MODE_PAIRS,
            default_write_mode: Some(CoreWriteMode::Overwrite),
            control_columns: true,
            // One commit unit: the run. Window checkpoints publish with the run, in its batch.
            checkpoint: CheckpointBehavior::WithRun,
            checkpoint_write_modes: &[CoreWriteMode::Append],
            unsupported_config_fields: &[],
        })
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        &[
            "type",
            "region",
            "database",
            "schema",
            "stream_schemas",
            "target_schema",
            "write_mode",
            "cluster_identifier",
            "workgroup_name",
            "db_user",
            "secret_arn",
            "s3_bucket",
            "s3_prefix",
            "iam_role_arn",
        ]
    }

    fn supports_control_store(&self) -> bool {
        true
    }

    fn open_control(
        &self,
        request: ControlRequest<'_>,
    ) -> Result<Option<ControlHandle>, ControlOpenError> {
        crate::runtime::open_control(request)
    }

    fn validate(&self, destination: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let config = match RedshiftDestinationConfig::parse(destination) {
            Ok(config) => config,
            Err(path) => return vec![invalid_config(path)],
        };
        streams
            .iter()
            .filter_map(|stream| match stream.sync_mode.as_deref() {
                Some("full_refresh") => Some(SourceSyncMode::FullRefresh),
                Some("incremental") => Some(SourceSyncMode::Incremental),
                _ => None,
            })
            .filter_map(|source| mode_for(config.mode, source).err())
            .collect()
    }

    fn load(&self, destination: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        let config = RedshiftDestinationConfig::parse(destination).map_err(invalid_config)?;
        let identity = config
            .output_identity()
            .ok_or_else(|| invalid_config("/schema"))?;
        Ok(Arc::new(RedshiftLoadedDestination { identity, config }))
    }
}

/// The record schema of the document: `schema`, or an open object when the pipeline declares
/// none, in which case a table holds the payload and the control columns only.
fn record_schema(destination: &Value) -> Value {
    destination
        .get("schema")
        .cloned()
        .unwrap_or_else(open_object)
}

fn open_object() -> Value {
    serde_json::json!({"type": "object"})
}

/// The `stream_schemas` of the document, each one a schema a table can be made of.
fn stream_schemas(destination: &Value) -> Result<StreamSchemas, String> {
    let Some(object) = destination.as_object() else {
        return Ok(StreamSchemas::default());
    };
    StreamSchemas::parse(object, |schema| {
        crate::columns::project_columns(schema).is_ok()
    })
}

fn valid_target_schema(name: &str) -> bool {
    let mut chars = name.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        && name.len() <= crate::columns::MAX_IDENTIFIER_BYTES
}

/// Validate a Redshift destination document. `schema` is the record schema the pipeline
/// declares, as for every table destination; the database schema is `target_schema`.
///
/// # Errors
/// Returns the JSON pointer of the first value that is missing or invalid.
pub fn check_destination_document(destination: &Value) -> Result<(), String> {
    let obj = destination.as_object().ok_or_else(String::new)?;

    for required in ["region", "database", "s3_bucket", "iam_role_arn"] {
        let val = obj
            .get(required)
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        if val.is_empty() {
            return Err(format!("/{required}"));
        }
    }
    // The region is part of the host the signed requests go to, so it holds no other character.
    let region = obj
        .get("region")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if !region
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err("/region".to_owned());
    }
    if obj.contains_key("write_mode") && write_mode_of(destination).is_none() {
        return Err("/write_mode".to_owned());
    }
    if let Some(target_schema) = obj.get("target_schema")
        && !target_schema.as_str().is_some_and(valid_target_schema)
    {
        return Err("/target_schema".to_owned());
    }
    crate::columns::project_columns(&record_schema(destination))?;
    stream_schemas(destination)?;

    let has_cluster = obj
        .get("cluster_identifier")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());
    let has_workgroup = obj
        .get("workgroup_name")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());

    match (has_cluster, has_workgroup) {
        (false, false) | (true, true) => return Err("/workgroup_name".to_owned()),
        _ => {}
    }

    Ok(())
}

/// Register the `redshift` destination contract and runtime in `clyote_core`.
pub fn register() -> Result<(), String> {
    destinations::register(DestinationRegistration {
        destination_type: REDSHIFT_DESTINATION_TYPE,
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        contract: Arc::new(RedshiftContract),
        terminal_records: Some(Arc::new(crate::receipt::TerminalRecords)),
    })
    .map_err(|e| format!("{e:?}"))?;
    destinations::register_runtime(
        REDSHIFT_DESTINATION_TYPE,
        Arc::new(crate::runtime::RedshiftRuntime::default()),
    );
    Ok(())
}

#[cfg(test)]
mod stream_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn each_stream_has_the_columns_of_its_own_schema() {
        let document = |streams: Value| {
            let mut document = json!({
                "type": "redshift", "region": "us-east-1", "database": "dev",
                "workgroup_name": "wg", "s3_bucket": "bucket",
                "iam_role_arn": "arn:aws:iam::123456789012:role/r",
                "schema": {"type": "object", "properties": {"id": {"type": "integer"}}},
            });
            document["stream_schemas"] = streams;
            RedshiftDestinationConfig::parse(&document).unwrap()
        };
        let config = document(json!(
            {"tags": {"type": "object", "properties": {"id": {"type": "string"}}}}
        ));
        let kind = |stream: &str| {
            crate::columns::project_columns(&config.for_stream(stream).record_schema)
                .unwrap()
                .first()
                .map(|column| column.kind)
        };
        assert_ne!(kind(r#"[null,"orders"]"#), kind(r#"[null,"tags"]"#));
        assert_ne!(
            config.for_stream("tags").output_identity(),
            config.output_identity()
        );
    }
}
