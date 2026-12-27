//! The Clyote-owned BigQuery destination document: parsing, offline
//! validation, write-mode resolution, and output identities.
use clyote_core::destinations::{STREAM_SCHEMAS_FIELD, StreamSchemas};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::cell::RefCell;

use crate::bigquery_planner::{
    OutputMetadata, RecordError, SchemaError, WriteMode, map_output_record,
    map_output_record_counted, output_schema, project_schema, quote_identifier,
};

/// The destination's write modes are the core `WriteMode`: the same variants and the same
/// `append`, `overwrite`, `append_deduped` and `overwrite_deduped` text.
pub type ConfiguredWriteMode = clyote_core::commit::WriteMode;

fn valid_project_id(value: &str) -> bool {
    (6..=30).contains(&value.len())
        && value.as_bytes()[0].is_ascii_lowercase()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        && !value.ends_with('-')
}

/// How a run's rows reach its attempt-scoped staging table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum StagingMethod {
    /// Streaming inserts (`tabledata.insertAll`), in size-bounded requests.
    #[default]
    InsertAll,
    /// One load job per stream from a newline-delimited JSON object the run writes to its
    /// control bucket: no streaming-insert cost or quota, and idempotent by job ID.
    LoadJob,
}

/// The table prefix of a destination that writes none.
pub const DEFAULT_TABLE_PREFIX: &str = "clyote";

/// Validated Clyote-owned BigQuery destination document. It deliberately does
/// not model or rewrite a foreign destination manifest.
#[derive(Clone, Debug, PartialEq)]
pub struct DestinationConfig {
    pub project_id: String,
    pub dataset_id: String,
    pub location: String,
    pub table_prefix: String,
    pub write_mode: ConfiguredWriteMode,
    pub schema: Value,
    pub staging_method: StagingMethod,
    pub reject_empty_overwrite: bool,
    /// The streams with a schema of their own; the others are written with `schema`.
    pub stream_schemas: StreamSchemas,
}

impl DestinationConfig {
    /// The executable contract of a native run.
    pub fn operation_capabilities(
        operation: clyote_core::destinations::DestinationOperation,
    ) -> clyote_core::destinations::OperationCapabilities {
        use clyote_core::commit::WriteMode;
        use clyote_core::destinations::{
            CheckpointBehavior, DestinationOperation, OperationCapabilities, STANDARD_MODE_PAIRS,
        };
        match operation {
            DestinationOperation::NativeRun => OperationCapabilities {
                mode_pairs: STANDARD_MODE_PAIRS,
                default_write_mode: None,
                control_columns: true,
                checkpoint: CheckpointBehavior::WithRun,
                checkpoint_write_modes: &[WriteMode::Append, WriteMode::AppendDeduped],
                unsupported_config_fields: &[],
            },
        }
    }

    /// Parse and validate the adapter-specific YAML/JSON document offline.
    pub fn parse(value: &Value) -> Result<Self, SchemaError> {
        let invalid = |path: &str| SchemaError {
            path: path.to_owned(),
        };
        let object = value.as_object().ok_or_else(|| invalid("/"))?;
        let allowed = [
            "type",
            "project",
            "dataset",
            "location",
            "table_prefix",
            "write_mode",
            "schema",
            STREAM_SCHEMAS_FIELD,
            "staging_method",
            "reject_empty_overwrite",
            // Read by the core: where the control records are kept.
            clyote_core::destinations::CONTROL_FIELD,
            clyote_core::destinations::CONTROL_SECRET_FIELD,
        ];
        if object.keys().any(|key| !allowed.contains(&key.as_str()))
            || object.get("type").and_then(Value::as_str) != Some("bigquery")
        {
            return Err(invalid("/type"));
        }
        let project_id = required_string(object, "project")?;
        if !valid_project_id(&project_id) {
            return Err(invalid("/project"));
        }
        let dataset_id = required_string(object, "dataset")?;
        if dataset_id.len() > 1024
            || !dataset_id
                .bytes()
                .next()
                .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
            || !dataset_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
        {
            return Err(invalid("/dataset"));
        }
        let location = required_string(object, "location")?;
        if location.len() > 128
            || !location
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(invalid("/location"));
        }
        // The table name ends in a digest of the pipeline and the stream, so the prefix only
        // makes it readable: an absent one is `clyote`, the default of the other table destinations.
        let table_prefix = match object.get("table_prefix") {
            None => DEFAULT_TABLE_PREFIX.to_owned(),
            Some(_) => required_string(object, "table_prefix")?,
        };
        if quote_identifier(&table_prefix).is_err() || table_prefix.len() > 991 {
            return Err(invalid("/table_prefix"));
        }
        let write_mode = ConfiguredWriteMode::parse(&required_string(object, "write_mode")?)
            .ok_or_else(|| invalid("/write_mode"))?;
        let staging_method = match object
            .get("staging_method")
            .and_then(Value::as_str)
            .unwrap_or("insert_all")
        {
            "insert_all" => StagingMethod::InsertAll,
            "load_job" => StagingMethod::LoadJob,
            _ => return Err(invalid("/staging_method")),
        };
        let reject_empty_overwrite = match object.get("reject_empty_overwrite") {
            None => true,
            Some(Value::Bool(value)) => *value,
            Some(_) => return Err(invalid("/reject_empty_overwrite")),
        };
        let schema = object
            .get("schema")
            .cloned()
            .ok_or_else(|| invalid("/schema"))?;
        // Their paths are below the schema: say so.
        let in_schema = |error: SchemaError| SchemaError {
            path: format!("/schema{}", error.path.trim_end_matches('/')),
        };
        let columns_of =
            |schema: &Value| output_schema(schema).and_then(|out| project_schema(&out));
        columns_of(&schema).map_err(in_schema)?;
        // The column a stream's own schema is refused for, to name it below the stream.
        let column = RefCell::new(String::new());
        let stream_schemas = StreamSchemas::parse(object, |schema| {
            columns_of(schema)
                .map_err(|error| column.replace(error.path))
                .is_ok()
        })
        .map_err(|path| invalid(&format!("{path}{}", column.borrow().trim_end_matches('/'))))?;
        Ok(Self {
            project_id,
            dataset_id,
            location,
            table_prefix,
            write_mode,
            schema,
            staging_method,
            reject_empty_overwrite,
            stream_schemas,
        })
    }

    /// The settings as they stand for one stream, by its key or name: its own schema when it
    /// has one.
    pub(crate) fn for_stream(&self, stream: &str) -> Cow<'_, Self> {
        match self.stream_schemas.of(stream) {
            Some(schema) => Cow::Owned(Self {
                schema: schema.clone(),
                ..self.clone()
            }),
            None => Cow::Borrowed(self),
        }
    }

    pub fn mode_for_source(&self, source_mode: &str) -> Result<WriteMode, SchemaError> {
        use clyote_core::commit::SourceSyncMode;
        use clyote_core::destinations::{DestinationOperation, parse_source_mode};
        let invalid = || SchemaError {
            path: "/write_mode".to_owned(),
        };
        let source = parse_source_mode(source_mode).ok_or_else(invalid)?;
        if !Self::operation_capabilities(DestinationOperation::NativeRun)
            .supports_pair(source, self.write_mode)
        {
            return Err(invalid());
        }
        Ok(match self.write_mode {
            ConfiguredWriteMode::Overwrite => WriteMode::FullRefreshOverwrite,
            ConfiguredWriteMode::OverwriteDeduped => WriteMode::FullRefreshOverwriteDeduped,
            ConfiguredWriteMode::AppendDeduped => WriteMode::IncrementalAppendDeduped,
            ConfiguredWriteMode::Append if source == SourceSyncMode::FullRefresh => {
                WriteMode::FullRefreshAppend
            }
            ConfiguredWriteMode::Append => WriteMode::IncrementalAppend,
        })
    }

    pub fn output_schema(&self) -> Result<Value, SchemaError> {
        output_schema(&self.schema)
    }

    /// Return canonical schema and mapping identities shared by validation, append
    /// compatibility, and external commit records.
    pub fn output_identity(&self) -> Result<(String, String), SchemaError> {
        let schema = self.output_schema()?;
        let schema_bytes = serde_json_canonicalizer::to_vec(&schema).map_err(|_| SchemaError {
            path: "/schema".to_owned(),
        })?;
        Ok((
            hex::encode(Sha256::digest(schema_bytes)),
            hex::encode(Sha256::digest(
                b"clyote-bigquery-v3:durable-record-context;lossless-payload",
            )),
        ))
    }

    pub fn partition_column(&self) -> &'static str {
        super::names::bigquery_extracted_at_column()
    }

    /// Map one record to its output row; `key_fields` (the stream's top-level primary key
    /// and cursor fields) are never nulled.
    pub fn map_configured_record(
        &self,
        record: &Value,
        metadata: &OutputMetadata,
        key_fields: &[&str],
    ) -> Result<Value, RecordError> {
        map_output_record(&self.schema, record, metadata, key_fields)
    }

    /// [`Self::map_configured_record`], and what was written as null in the row.
    pub fn map_configured_record_counted(
        &self,
        record: &Value,
        metadata: &OutputMetadata,
        key_fields: &[&str],
    ) -> Result<(Value, clyote_core::execution::RowNulls), RecordError> {
        map_output_record_counted(&self.schema, record, metadata, key_fields)
    }
}

fn required_string(object: &Map<String, Value>, field: &str) -> Result<String, SchemaError> {
    object
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(str::to_owned)
        .ok_or_else(|| SchemaError {
            path: format!("/{field}"),
        })
}

#[cfg(test)]
#[path = "../../tests/unit/bigquery_planner/config/tests.rs"]
mod tests;
