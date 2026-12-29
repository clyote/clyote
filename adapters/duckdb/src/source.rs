//! Bounded native DuckDB source-family adapter (`kind: duckdb`).
//!
//! Reads tables from a local DuckDB database file in read-only mode (by default)
//! with full-refresh and incremental (integer or datetime cursor) extraction,
//! schema discovery via `information_schema.columns`, and bounded resource limits.

use std::collections::BTreeSet;

use base64::Engine;
use chrono::{DateTime, Duration, NaiveDate, NaiveTime, Utc};
use clyote_core::commit::{CursorStateKind, SourceSyncMode};
use clyote_core::execution::{
    DiscoveredStream, ExecutionError, ExecutionOutcome, Mode, NullReason, Replaced, RowNulls,
    SyncMode, check_cursor_nulls,
};
use clyote_core::mapping::value_forms::number_of_double;
use clyote_core::postgres_contract::{CursorKind, CursorValue, parse_datetime, valid_identifier};
use clyote_core::sources::row_filter;
use clyote_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition, TableSample,
};
use duckdb::core::{LogicalTypeHandle, LogicalTypeId};
use duckdb::types::{TimeUnit, Value as DuckValue, ValueRef};
use duckdb::{AccessMode, Connection};
use serde_json::{Map, Value, json};

use crate::source_refusal::{
    absent, outside, query_failed, read_refused, refuse_outside, refused_source,
};
use crate::{quote_identifier, valid_local_database_path};

const SOURCE_TYPE: &str = "duckdb";
const PAGE_ROWS: usize = 512;
const MAX_STREAMS: usize = 256;

pub struct DuckDbSource;

pub fn register_source() -> Result<bool, sources::RegistrationError> {
    sources::register(std::sync::Arc::new(DuckDbSource))
}

impl SourceAdapter for DuckDbSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn record_shape(&self) -> clyote_core::sources::RecordShape {
        clyote_core::sources::RecordShape::Table
    }

    /// A `STRUCT`, `LIST`, `MAP` or `JSON` value is read as its text.
    fn gives_objects_as_text(&self) -> bool {
        true
    }

    fn where_rules(&self) -> Option<clyote_core::sources::row_filter::WhereRules> {
        Some(crate::where_rules::RULES)
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["path"],
                "properties": {
                    "path": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 4096,
                        "description": "Local DuckDB database file path."
                    },
                    "schema": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 128,
                        "default": "main",
                        "description": "Default schema for tables that do not declare one."
                    },
                    "read_only": {
                        "type": "boolean",
                        "default": true,
                        "description": "Open the DuckDB file in read-only mode (default true)."
                    },
                    "external_files": {
                        "type": "boolean",
                        "default": false,
                        "description": "Let the database read other files of this machine, as a view over Parquet or CSV does (default false). Set it only for a database file you trust."
                    }
                }
            }
        }))
    }

    fn stand_in_pipeline(&self, _source_document: &Value) -> Value {
        json!({"config": {"path": "source.duckdb"}})
    }

    /// A relative `path` is bound to the Pipeline's folder, as the destination's is.
    fn resolve_config(
        &self,
        folder: &std::path::Path,
        config: &mut Map<String, Value>,
    ) -> Result<(), clyote_core::Diagnostic> {
        let Some(path) = config.get("path").and_then(Value::as_str) else {
            return Ok(());
        };
        let bound = crate::folder::from_folder(folder, path).map_err(|message| {
            diag(
                crate::folder::ELSEWHERE,
                "pipeline",
                "/config/path",
                message,
            )
        })?;
        if let Some(bound) = bound {
            config.insert("path".to_owned(), Value::String(bound));
        }
        Ok(())
    }

    fn compile_source_document(
        &self,
        source_document: &Value,
        pipeline: &Value,
    ) -> Result<SourceDocumentPlan, clyote_core::Diagnostic> {
        compile_document(source_document, pipeline)
    }

    fn execute(&self, context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
        execute(context)
    }
}

fn diag(
    code: &'static str,
    document: &'static str,
    path: impl Into<String>,
    message: &'static str,
) -> clyote_core::Diagnostic {
    clyote_core::diagnostic(code, document, path, message)
}

fn reject_unknown(
    object: &Value,
    allowed: &[&str],
    document: &'static str,
    path: &str,
    code: &'static str,
) -> Result<(), clyote_core::Diagnostic> {
    let map = object
        .as_object()
        .ok_or_else(|| diag(code, document, path, "Expected an object."))?;
    for key in map.keys() {
        if !allowed.contains(&key.as_str()) {
            let field_path = if path.is_empty() {
                format!("/{key}")
            } else {
                format!("{path}/{key}")
            };
            return Err(diag(code, document, field_path, "Unknown field."));
        }
    }
    Ok(())
}

fn compile_document(
    document: &Value,
    pipeline: &Value,
) -> Result<SourceDocumentPlan, clyote_core::Diagnostic> {
    let config = pipeline
        .get("config")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| {
            diag(
                "CLY-DUCKDB-CONFIG-INVALID",
                "pipeline",
                "/config",
                "Pipeline requires a DuckDB config object.",
            )
        })?;
    if let Some(error) =
        sources::validate_resolved_configuration(SOURCE_TYPE, &Value::Object(config.clone()))
            .into_iter()
            .next()
    {
        return Err(error);
    }
    let db_path = config.get("path").and_then(Value::as_str).ok_or_else(|| {
        diag(
            "CLY-DUCKDB-CONFIG-INVALID",
            "pipeline",
            "/config/path",
            "DuckDB source requires a local database file path.",
        )
    })?;
    if !valid_local_database_path(db_path) {
        return Err(diag(
            "CLY-DUCKDB-CONFIG-INVALID",
            "pipeline",
            "/config/path",
            "DuckDB source path is not a valid local database file path.",
        ));
    }
    let default_schema = config
        .get("schema")
        .and_then(Value::as_str)
        .unwrap_or("main");
    if !valid_identifier(default_schema) {
        return Err(diag(
            "CLY-DUCKDB-IDENTIFIER-INVALID",
            "pipeline",
            "/config/schema",
            "DuckDB default schema must be a safe SQL identifier.",
        ));
    }

    reject_unknown(
        document,
        &["api_version", "kind", "streams"],
        "source",
        "",
        "CLY-DUCKDB-SOURCE-INVALID",
    )?;
    if let Some(api_version) = document.get("api_version")
        && api_version.as_str() != Some(clyote_core::product::document::API_VERSION)
    {
        return Err(diag(
            "CLY-DUCKDB-SOURCE-INVALID",
            "source",
            "/api_version",
            "Source api_version must be clyote/v1.",
        ));
    }
    if document.get("kind").and_then(Value::as_str) != Some(SOURCE_TYPE) {
        return Err(diag(
            "CLY-DUCKDB-SOURCE-INVALID",
            "source",
            "/kind",
            "Source kind must be duckdb.",
        ));
    }
    if document.get("streams").is_none() {
        return compile_dynamic_document(pipeline, default_schema);
    }
    let definitions = document
        .get("streams")
        .and_then(Value::as_array)
        .filter(|s| !s.is_empty() && s.len() <= MAX_STREAMS)
        .ok_or_else(|| {
            diag(
                "CLY-DUCKDB-STREAMS-INVALID",
                "source",
                "/streams",
                "DuckDB source must define between 1 and 256 streams.",
            )
        })?;

    let mut streams = Vec::with_capacity(definitions.len());
    let mut query_plans = Vec::with_capacity(definitions.len());
    let mut names = BTreeSet::new();
    for (i, item) in definitions.iter().enumerate() {
        let path = format!("/streams/{i}");
        reject_unknown(
            item,
            &[
                "name",
                "schema",
                "table",
                "primary_key",
                "cursor_field",
                "cursor_kind",
                "json_schema",
            ],
            "source",
            &path,
            "CLY-DUCKDB-STREAM-INVALID",
        )?;
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                diag(
                    "CLY-DUCKDB-STREAM-INVALID",
                    "source",
                    format!("{path}/name"),
                    "Stream name must be a non-empty string.",
                )
            })?;
        if !valid_identifier(name) {
            return Err(diag(
                "CLY-DUCKDB-IDENTIFIER-INVALID",
                "source",
                format!("{path}/name"),
                "Stream name must be a safe SQL identifier.",
            ));
        }
        if !names.insert(name.to_owned()) {
            return Err(diag(
                "CLY-DUCKDB-STREAM-DUPLICATE",
                "source",
                format!("{path}/name"),
                "Duplicate DuckDB stream name.",
            ));
        }
        let schema = match item.get("schema") {
            None => default_schema,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "CLY-DUCKDB-STREAM-INVALID",
                    "source",
                    format!("{path}/schema"),
                    "Stream schema must be a string.",
                )
            })?,
        };
        if !valid_identifier(schema) {
            return Err(diag(
                "CLY-DUCKDB-IDENTIFIER-INVALID",
                "source",
                format!("{path}/schema"),
                "Stream schema must be a safe SQL identifier.",
            ));
        }
        let table = match item.get("table") {
            None => name,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "CLY-DUCKDB-STREAM-INVALID",
                    "source",
                    format!("{path}/table"),
                    "Stream table must be a string.",
                )
            })?,
        };
        if !valid_identifier(table) {
            return Err(diag(
                "CLY-DUCKDB-IDENTIFIER-INVALID",
                "source",
                format!("{path}/table"),
                "Stream table must be a safe SQL identifier.",
            ));
        }
        let primary_key = parse_primary_key(item.get("primary_key"), &path)?;
        let cursor_field = parse_cursor_field(item.get("cursor_field"), &path)?;
        let cursor_kind =
            parse_cursor_kind(item.get("cursor_kind"), cursor_field.is_some(), &path)?;
        let json_schema = match item.get("json_schema") {
            None => None,
            Some(v) if v.is_object() => Some(v.clone()),
            Some(_) => {
                return Err(diag(
                    "CLY-DUCKDB-SCHEMA-INVALID",
                    "source",
                    format!("{path}/json_schema"),
                    "Stream json_schema must be a JSON Schema object.",
                ));
            }
        };
        let mut supported_sync_modes = vec![SyncMode::FullRefresh];
        if cursor_field.is_some() {
            supported_sync_modes.push(SyncMode::Incremental);
        }
        streams.push(SourceStreamDefinition {
            name: name.to_owned(),
            namespace: Some(schema.to_owned()),
            json_schema: json_schema.clone(),
            supported_sync_modes,
            primary_key,
            cursor_field: cursor_field.clone(),
            cursor_kind: cursor_kind.map(|k| match k {
                CursorKind::Incrementing => SourceCursorKind::Incrementing,
                CursorKind::Datetime => SourceCursorKind::Datetime,
            }),
            partitioned_cursor_state: false,
        });
        query_plans.push(json!({
            "name": name,
            "schema": schema,
            "table": table,
            "cursor_field": cursor_field,
            "cursor_kind": cursor_kind.map(|k| match k {
                CursorKind::Incrementing => "incrementing",
                CursorKind::Datetime => "datetime",
            }),
            "json_schema": json_schema,
        }));
    }

    let selected_streams = parse_selection(pipeline, &streams)?;
    clyote_core::sources::columns::apply_column_selections(
        pipeline,
        &selected_streams,
        &mut streams,
        &mut query_plans,
        &valid_identifier,
        false,
    )?;
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({ "queries": query_plans }),
    };
    plan.validate()?;
    Ok(plan)
}

fn parse_primary_key(
    value: Option<&Value>,
    stream_path: &str,
) -> Result<Vec<Vec<String>>, clyote_core::Diagnostic> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let arr = value
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= 16)
        .ok_or_else(|| {
            diag(
                "CLY-DUCKDB-PRIMARY-KEY-INVALID",
                "source",
                format!("{stream_path}/primary_key"),
                "primary_key must be a non-empty array of column names.",
            )
        })?;
    let mut seen = BTreeSet::new();
    let mut keys = Vec::with_capacity(arr.len());
    for entry in arr {
        let col = entry
            .as_str()
            .filter(|s| valid_identifier(s) && seen.insert((*s).to_owned()))
            .ok_or_else(|| {
                diag(
                    "CLY-DUCKDB-PRIMARY-KEY-INVALID",
                    "source",
                    format!("{stream_path}/primary_key"),
                    "Each primary_key column must be a distinct safe SQL identifier.",
                )
            })?;
        keys.push(vec![col.to_owned()]);
    }
    Ok(keys)
}

fn parse_cursor_field(
    value: Option<&Value>,
    stream_path: &str,
) -> Result<Option<String>, clyote_core::Diagnostic> {
    let Some(value) = value else {
        return Ok(None);
    };
    let field = value
        .as_str()
        .filter(|s| valid_identifier(s))
        .ok_or_else(|| {
            diag(
                "CLY-DUCKDB-CURSOR-INVALID",
                "source",
                format!("{stream_path}/cursor_field"),
                "cursor_field must be a safe SQL identifier.",
            )
        })?;
    Ok(Some(field.to_owned()))
}

fn parse_cursor_kind(
    value: Option<&Value>,
    has_cursor: bool,
    stream_path: &str,
) -> Result<Option<CursorKind>, clyote_core::Diagnostic> {
    match (value, has_cursor) {
        (None, false) => Ok(None),
        (None, true) => Ok(Some(CursorKind::Incrementing)),
        (Some(_), false) => Err(diag(
            "CLY-DUCKDB-CURSOR-KIND-INVALID",
            "source",
            format!("{stream_path}/cursor_kind"),
            "cursor_kind requires cursor_field.",
        )),
        (Some(v), true) => match v.as_str() {
            Some("incrementing") => Ok(Some(CursorKind::Incrementing)),
            Some("datetime") => Err(datetime_cursor_refused("source", stream_path)),
            _ => Err(diag(
                "CLY-DUCKDB-CURSOR-KIND-INVALID",
                "source",
                format!("{stream_path}/cursor_kind"),
                "cursor_kind must be incrementing.",
            )),
        },
    }
}

/// A date cursor would read past the rows that share the last instant and arrive later, so the
/// DuckDB source takes an integer cursor only.
fn datetime_cursor_refused(document: &'static str, stream_path: &str) -> clyote_core::Diagnostic {
    diag(
        "CLY-DUCKDB-CURSOR-KIND-INVALID",
        document,
        format!("{stream_path}/cursor_kind"),
        "cursor_kind datetime is not supported by the DuckDB source. Use an integer cursor_field, or read the stream with sync_mode full_refresh.",
    )
}

fn parse_selection(
    pipeline: &Value,
    streams: &[SourceStreamDefinition],
) -> Result<Vec<SelectedSourceStream>, clyote_core::Diagnostic> {
    let Some(entries) = pipeline.get("streams").and_then(Value::as_array) else {
        return Ok((0..streams.len())
            .map(|source_index| SelectedSourceStream {
                source_index,
                sync_mode: SyncMode::FullRefresh,
            })
            .collect());
    };
    if entries.is_empty() {
        return Err(diag(
            "CLY-DUCKDB-SELECTION-INVALID",
            "pipeline",
            "/streams",
            "Pipeline must select at least one stream.",
        ));
    }
    let mut seen = BTreeSet::new();
    let mut selected = Vec::with_capacity(entries.len());
    for (idx, entry) in entries.iter().enumerate() {
        let path = format!("/streams/{idx}");
        let name = entry.get("name").and_then(Value::as_str).ok_or_else(|| {
            diag(
                "CLY-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream must have a string name.",
            )
        })?;
        let source_index = streams.iter().position(|s| s.name == name).ok_or_else(|| {
            diag(
                "CLY-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream is not declared in the DuckDB manifest.",
            )
        })?;
        if !seen.insert(source_index) {
            return Err(diag(
                "CLY-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Duplicate selected stream in pipeline.",
            ));
        }
        let sync_mode = match entry.get("sync_mode").and_then(Value::as_str) {
            None | Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => {
                if streams[source_index].cursor_field.is_none() {
                    return Err(diag(
                        "CLY-DUCKDB-SELECTION-INVALID",
                        "pipeline",
                        format!("{path}/sync_mode"),
                        "Incremental sync_mode requires cursor_field on the stream.",
                    ));
                }
                SyncMode::Incremental
            }
            Some(_) => {
                return Err(diag(
                    "CLY-DUCKDB-SELECTION-INVALID",
                    "pipeline",
                    format!("{path}/sync_mode"),
                    "sync_mode must be full_refresh or incremental.",
                ));
            }
        };
        selected.push(SelectedSourceStream {
            source_index,
            sync_mode,
        });
    }
    Ok(selected)
}

pub(crate) fn open_source_connection(
    config: &Map<String, Value>,
) -> Result<Connection, ExecutionError> {
    let path = config
        .get("path")
        .and_then(Value::as_str)
        .filter(|p| valid_local_database_path(p))
        .ok_or(ExecutionError::Configuration)?;
    let read_only = config
        .get("read_only")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let mut cfg = crate::connection_config().map_err(|_| ExecutionError::Configuration)?;
    if read_only {
        cfg = cfg
            .access_mode(AccessMode::ReadOnly)
            .map_err(|_| ExecutionError::Configuration)?;
    }
    let refused = |_: duckdb::Error| {
        let what = if std::path::Path::new(path).exists() {
            "could not be opened"
        } else {
            "is not there"
        };
        refused_source("CLY-DUCKDB-SOURCE-FILE", format!("File {path} {what}."))
    };
    let connection = Connection::open_with_flags(path, cfg).map_err(refused)?;
    let external_files = config
        .get("external_files")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !external_files {
        // Before any other statement, so nothing in the file, such as a view, reads another file.
        // Set on the open database and not with the open flag: what stays allowed (the file, its
        // WAL and the spill folder) is then what the engine opened, also behind a symbolic link.
        // The engine refuses to turn it on again. The proxy settings start from the machine's
        // environment, and a view could copy them, password included, into the rows.
        connection
            .execute_batch(
                "SET enable_external_access = false; SET http_proxy = ''; \
                 SET http_proxy_username = ''; SET http_proxy_password = ''",
            )
            .map_err(refused)?;
    }
    Ok(connection)
}

/// Try the stream's `where` on no row, so a column or a value the engine refuses stops here.
fn try_where(
    connection: &Connection,
    schema: &str,
    table: &str,
    query: &Value,
) -> Result<(), ExecutionError> {
    let Some(condition) = row_filter::condition(query) else {
        return Ok(());
    };
    let sql = format!(
        "SELECT 1 FROM {}.{}{} LIMIT 0",
        quote_identifier(schema),
        quote_identifier(table),
        row_filter::clause(Some(condition), None)
    );
    let refused = |_: duckdb::Error| row_filter::refused(&format!("{schema}.{table}"));
    let mut statement = connection.prepare(&sql).map_err(refused)?;
    // Binding is done; no row is asked for.
    let _rows = statement.query([]).map_err(refused)?;
    Ok(())
}

fn check_control(context: &mut SourceRunContext<'_>) -> Result<(), ExecutionError> {
    if let Some(cancel) = context.cancellation
        && cancel.is_cancelled()
    {
        return Err(ExecutionError::Cancelled);
    }
    if context.clock.elapsed() >= context.limits.elapsed {
        return Err(ExecutionError::Deadline);
    }
    if let Some(lease) = context.lease_supervisor.as_deref_mut() {
        lease.before_effect(context.clock.now())?;
    }
    Ok(())
}

fn parse_cursor_state(value: &Value, kind: CursorKind) -> Result<CursorValue, ExecutionError> {
    let raw = value
        .get("value")
        .or_else(|| value.get("cursor"))
        .unwrap_or(value);
    match kind {
        CursorKind::Incrementing => raw
            .as_i64()
            .or_else(|| raw.as_str().and_then(|s| s.parse::<i64>().ok()))
            .map(CursorValue::Integer)
            .ok_or(ExecutionError::SourceCursorInvalid),
        CursorKind::Datetime => raw
            .as_str()
            .and_then(parse_datetime)
            .map(CursorValue::Datetime)
            .ok_or(ExecutionError::SourceCursorInvalid),
    }
}

fn execute(mut context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
    let plan = context
        .adapter_plan
        .and_then(|v| v.get("queries"))
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?
        .clone();

    check_control(&mut context)?;
    let connection = open_source_connection(context.config)?;
    let mut outcome = ExecutionOutcome::new();

    if matches!(context.mode, Mode::Check) {
        for selected in &context.selected_streams {
            let query = plan
                .get(selected.source_index)
                .ok_or(ExecutionError::Configuration)?;
            let schema = query["schema"]
                .as_str()
                .ok_or(ExecutionError::Configuration)?;
            let table = query["table"]
                .as_str()
                .ok_or(ExecutionError::Configuration)?;
            if let Some(missing) = absent(&connection, context.config, schema, table) {
                return Err(missing);
            }
            refuse_outside(&connection, schema, table)?;
            try_where(&connection, schema, table, query)?;
        }
        return Ok(outcome);
    }

    if matches!(context.mode, Mode::Discover) {
        let dynamic_catalog = context
            .adapter_plan
            .and_then(|v| v.get("dynamic_catalog"))
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if dynamic_catalog || context.selected_streams.is_empty() {
            outcome.discovered_streams = discover_catalog(&connection)?;
        } else {
            for selected in &context.selected_streams {
                let query = plan
                    .get(selected.source_index)
                    .ok_or(ExecutionError::Configuration)?;
                let schema = query["schema"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?;
                let table = query["table"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?;
                refuse_outside(&connection, schema, table)?;
                let discovered = discover_table_schema(&connection, schema, table)?;
                outcome
                    .discovered_schemas
                    .insert(selected.source_index, discovered);
            }
        }
        return Ok(outcome);
    }

    let page_limit = TableSample::run_pages(context.mode, context.limits);
    let batch_byte_limit = context
        .limits
        .response_bytes
        .min(context.limits.total_bytes)
        .max(1);

    let mut pages_used = 0usize;
    let mut records_used = 0usize;
    let mut total_bytes = 0usize;

    let selected_streams = context.selected_streams.clone();
    for selected in selected_streams {
        check_control(&mut context)?;
        let query = plan
            .get(selected.source_index)
            .ok_or(ExecutionError::Configuration)?;
        let schema = query["schema"]
            .as_str()
            .filter(|s| valid_identifier(s))
            .ok_or(ExecutionError::Configuration)?;
        let table = query["table"]
            .as_str()
            .filter(|s| valid_identifier(s))
            .ok_or(ExecutionError::Configuration)?;
        let cursor_field = query.get("cursor_field").and_then(Value::as_str);
        let cursor_kind = match query.get("cursor_kind").and_then(Value::as_str) {
            None | Some("incrementing") => CursorKind::Incrementing,
            Some("datetime") => CursorKind::Datetime,
            Some(_) => return Err(ExecutionError::Configuration),
        };
        let incremental = context.allow_incremental
            && selected.source_mode == SourceSyncMode::Incremental
            && cursor_field.is_some();
        let committed_cursor = if incremental {
            context
                .committed_cursor_states
                .get(&selected.source_index)
                .map(|v| parse_cursor_state(v, cursor_kind))
                .transpose()?
        } else {
            None
        };

        let table_sql = format!("{}.{}", quote_identifier(schema), quote_identifier(table));
        refuse_outside(&connection, schema, table)?;
        try_where(&connection, schema, table, query)
            .map_err(|error| absent(&connection, context.config, schema, table).unwrap_or(error))?;
        // Only the columns the pipeline lists are selected; none listed reads them all.
        let selected_columns = clyote_core::sources::columns::from_plan(query)?;
        let config = context.config;
        let failed = || {
            read_refused(
                &connection,
                config,
                schema,
                table,
                selected_columns.as_deref(),
                cursor_field.filter(|_| incremental),
            )
        };
        let condition = row_filter::condition(query);
        if condition.is_some() && committed_cursor.is_some() {
            row_filter::note_resumed(&format!("{schema}.{table}"));
        }
        if incremental {
            // No comparison matches NULL, so a cursor would leave such a row out on every run.
            let field = cursor_field.ok_or(ExecutionError::Configuration)?;
            let empty = format!("{} IS NULL", quote_identifier(field));
            let rows: i64 = connection
                .query_row(
                    &format!(
                        "SELECT COUNT(*) FROM {table_sql}{}",
                        row_filter::clause(condition, Some(&empty))
                    ),
                    [],
                    |row| row.get(0),
                )
                .map_err(|_| failed())?;
            check_cursor_nulls(
                u64::try_from(rows).map_err(|_| ExecutionError::Response)?,
                &format!("{schema}.{table}"),
                field,
            )?;
        }
        let select_list = clyote_core::sources::columns::select_list(
            selected_columns.as_deref(),
            &quote_identifier,
        );
        let (sql, bound_param): (String, Option<String>) = if incremental {
            let cursor_col = quote_identifier(cursor_field.ok_or(ExecutionError::Configuration)?);
            match &committed_cursor {
                Some(CursorValue::Integer(n)) => (
                    format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(
                            condition,
                            Some(&format!("{cursor_col} > CAST(? AS BIGINT)"))
                        )
                    ),
                    Some(n.to_string()),
                ),
                Some(CursorValue::Datetime(dt)) => (
                    format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(
                            condition,
                            Some(&format!("{cursor_col} > CAST(? AS TIMESTAMPTZ)"))
                        )
                    ),
                    Some(dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                ),
                None => (
                    format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(condition, None)
                    ),
                    None,
                ),
            }
        } else {
            (
                format!(
                    "SELECT {select_list} FROM {table_sql}{}",
                    row_filter::clause(condition, None)
                ),
                None,
            )
        };

        let mut sample = TableSample::of(context.mode, context.limits);
        let sql = match sample.row_limit() {
            Some(rows) => format!("{sql} LIMIT {rows}"),
            None => sql,
        };

        // A function such as `glob` reaches for its files only when the read runs.
        let not_run = |error: duckdb::Error| outside(&error, schema, table).unwrap_or_else(failed);
        let mut stmt = connection.prepare(&sql).map_err(not_run)?;
        let mut rows = match &bound_param {
            Some(param) => stmt
                .query(duckdb::params![param.as_str()])
                .map_err(not_run)?,
            None => stmt.query([]).map_err(not_run)?,
        };
        // In duckdb-rs, column metadata is available after starting query execution.
        let statement = rows.as_ref().ok_or(ExecutionError::Response)?;
        let column_names: Vec<String> = statement.column_names();
        // Before the first row: the library panics on a value of some of these types.
        for (idx, column) in column_names.iter().enumerate() {
            if let Some(kind) = unreadable_type(&statement.column_logical_type(idx), false) {
                return Err(unreadable_column(schema, table, column, kind));
            }
        }
        context.sink.columns(selected.source_index, &column_names)?;

        let mut batch: Vec<Value> = Vec::with_capacity(PAGE_ROWS);
        let mut nulls = Vec::new();
        let mut batch_bytes = 0usize;
        let mut max_cursor: Option<CursorValue> = None;

        while let Some(row) = rows.next().map_err(|_| failed())? {
            if sample.full() {
                outcome.report.note_incomplete_sample(selected.source_index);
                break;
            }
            if records_used >= context.limits.records {
                return Err(ExecutionError::Budget);
            }
            let mut obj = Map::with_capacity(column_names.len());
            let mut replaced = RowNulls::default();
            for (idx, col_name) in column_names.iter().enumerate() {
                let raw = row.get_ref(idx).map_err(|_| ExecutionError::Response)?;
                let mut lost = false;
                let value = value_ref_to_json(raw, &mut lost)
                    .map_err(|kind| unreadable_column(schema, table, col_name, kind))?;
                // A number or a date that JSON and the row cannot hold, such as `NaN` or an
                // infinite date, is written as null.
                if lost {
                    replaced
                        .replaced
                        .push(Replaced::new(col_name.clone(), NullReason::OutOfRange));
                }
                obj.insert(col_name.clone(), value);
            }
            let record = Value::Object(obj);
            let record_bytes = serde_json::to_vec(&record)
                .map_err(|_| ExecutionError::Response)?
                .len();
            if record_bytes > context.limits.response_bytes
                || total_bytes.saturating_add(record_bytes) > context.limits.total_bytes
            {
                return Err(ExecutionError::Budget);
            }

            if incremental && let Some(field) = cursor_field {
                let value = match cursor_kind {
                    CursorKind::Incrementing => record
                        .get(field)
                        .and_then(Value::as_i64)
                        .map(CursorValue::Integer),
                    CursorKind::Datetime => record
                        .get(field)
                        .and_then(Value::as_str)
                        .and_then(parse_datetime)
                        .map(CursorValue::Datetime),
                }
                .ok_or(ExecutionError::Response)?;
                if committed_cursor
                    .as_ref()
                    .is_some_and(|lower| !value.follows(lower))
                {
                    return Err(ExecutionError::Response);
                }
                max_cursor = Some(max_cursor.map_or(value.clone(), |prev| prev.max(value)));
            }

            if !batch.is_empty() && batch_bytes.saturating_add(record_bytes) > batch_byte_limit {
                if pages_used >= page_limit {
                    return Err(ExecutionError::Budget);
                }
                check_control(&mut context)?;
                let emitted = batch.len();
                context
                    .sink
                    .note_replaced(&mut outcome.report, selected.source_index, &mut nulls);
                context
                    .sink
                    .owned_page(selected.source_index, std::mem::take(&mut batch))?;
                outcome.report.records += emitted;
                outcome.report.pages += 1;
                pages_used += 1;
                batch_bytes = 0;
                sample.page_sent();
                if sample.full() {
                    outcome.report.note_incomplete_sample(selected.source_index);
                    break;
                }
            }
            if !replaced.is_empty() {
                nulls.push((batch.len(), replaced));
            }
            batch.push(record);
            records_used += 1;
            total_bytes += record_bytes;
            batch_bytes += record_bytes;

            if batch.len() == PAGE_ROWS || batch_bytes >= batch_byte_limit {
                if pages_used >= page_limit {
                    return Err(ExecutionError::Budget);
                }
                check_control(&mut context)?;
                let emitted = batch.len();
                context
                    .sink
                    .note_replaced(&mut outcome.report, selected.source_index, &mut nulls);
                context
                    .sink
                    .owned_page(selected.source_index, std::mem::take(&mut batch))?;
                outcome.report.records += emitted;
                outcome.report.pages += 1;
                pages_used += 1;
                batch_bytes = 0;
                sample.page_sent();
            }
        }

        if !batch.is_empty() {
            if pages_used >= page_limit {
                return Err(ExecutionError::Budget);
            }
            check_control(&mut context)?;
            let emitted = batch.len();
            context
                .sink
                .note_replaced(&mut outcome.report, selected.source_index, &mut nulls);
            context.sink.owned_page(selected.source_index, batch)?;
            outcome.report.records += emitted;
            outcome.report.pages += 1;
            pages_used += 1;
        }

        if incremental && let Some(cursor_value) = max_cursor {
            let (kind, value) = match cursor_value {
                CursorValue::Integer(n) => (CursorStateKind::Incrementing, json!(n)),
                CursorValue::Datetime(dt) => (
                    CursorStateKind::Datetime,
                    json!(dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                ),
            };
            outcome.set_cursor_candidate(selected.source_index, kind, value)?;
        }
    }

    Ok(outcome)
}

fn compile_dynamic_document(
    pipeline: &Value,
    default_schema: &str,
) -> Result<SourceDocumentPlan, clyote_core::Diagnostic> {
    let Some(entries) = pipeline.get("streams").and_then(Value::as_array) else {
        let plan = SourceDocumentPlan {
            streams: Vec::new(),
            selected_streams: Vec::new(),
            adapter_plan: json!({ "dynamic_catalog": true, "queries": [] }),
        };
        plan.validate()?;
        return Ok(plan);
    };
    if entries.is_empty() {
        let plan = SourceDocumentPlan {
            streams: Vec::new(),
            selected_streams: Vec::new(),
            adapter_plan: json!({ "dynamic_catalog": true, "queries": [] }),
        };
        plan.validate()?;
        return Ok(plan);
    }
    let mut streams = Vec::with_capacity(entries.len());
    let mut selected_streams = Vec::with_capacity(entries.len());
    let mut queries = Vec::with_capacity(entries.len());
    let mut seen = BTreeSet::new();
    for (idx, entry) in entries.iter().enumerate() {
        let path = format!("/streams/{idx}");
        let raw_name = entry.get("name").and_then(Value::as_str).ok_or_else(|| {
            diag(
                "CLY-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Each selected stream must have a string name.",
            )
        })?;
        let (schema, table) = match raw_name.split_once('.') {
            Some((s, t)) => (s, t),
            None => (
                entry
                    .get("namespace")
                    .and_then(Value::as_str)
                    .unwrap_or(default_schema),
                raw_name,
            ),
        };
        if !valid_identifier(schema) || !valid_identifier(table) {
            return Err(diag(
                "CLY-DUCKDB-IDENTIFIER-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Schema and table names must be safe SQL identifiers.",
            ));
        }
        if !seen.insert((schema.to_owned(), table.to_owned())) {
            return Err(diag(
                "CLY-DUCKDB-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Duplicate selected stream in pipeline.",
            ));
        }
        let cursor_field = entry
            .get("cursor_field")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if let Some(cf) = &cursor_field
            && !valid_identifier(cf)
        {
            return Err(diag(
                "CLY-DUCKDB-CURSOR-INVALID",
                "pipeline",
                format!("{path}/cursor_field"),
                "cursor_field must be a safe SQL identifier.",
            ));
        }
        if entry.get("cursor_kind").and_then(Value::as_str) == Some("datetime") {
            return Err(datetime_cursor_refused("pipeline", &path));
        }
        let cursor_kind = cursor_field
            .as_ref()
            .map(|_| SourceCursorKind::Incrementing);
        let supported_sync_modes = if cursor_field.is_some() {
            vec![SyncMode::FullRefresh, SyncMode::Incremental]
        } else {
            vec![SyncMode::FullRefresh]
        };
        let sync_mode = match entry.get("sync_mode").and_then(Value::as_str) {
            None | Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => SyncMode::Incremental,
            Some(_) => {
                return Err(diag(
                    "CLY-DUCKDB-SELECTION-INVALID",
                    "pipeline",
                    format!("{path}/sync_mode"),
                    "sync_mode must be full_refresh or incremental.",
                ));
            }
        };
        streams.push(SourceStreamDefinition {
            name: table.to_owned(),
            namespace: Some(schema.to_owned()),
            json_schema: None,
            supported_sync_modes,
            primary_key: Vec::new(),
            cursor_field: cursor_field.clone(),
            cursor_kind,
            partitioned_cursor_state: false,
        });
        selected_streams.push(SelectedSourceStream {
            source_index: idx,
            sync_mode,
        });
        queries.push(json!({
            "name": table,
            "schema": schema,
            "table": table,
            "cursor_field": cursor_field,
            "cursor_kind": cursor_field.as_ref().map(|_| "incrementing"),
            "json_schema": null,
        }));
    }
    clyote_core::sources::columns::apply_column_selections(
        pipeline,
        &selected_streams,
        &mut streams,
        &mut queries,
        &valid_identifier,
        false,
    )?;
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({ "dynamic_catalog": true, "queries": queries }),
    };
    plan.validate()?;
    Ok(plan)
}

fn list_failed() -> ExecutionError {
    query_failed("The list of tables could not be read.".to_owned())
}

fn discover_catalog(connection: &Connection) -> Result<Vec<DiscoveredStream>, ExecutionError> {
    let mut stmt = connection
        .prepare(
            "SELECT table_schema, table_name \
             FROM information_schema.tables \
             WHERE table_type = 'BASE TABLE' \
               AND table_schema NOT IN ('information_schema', 'pg_catalog') \
             ORDER BY table_schema, table_name",
        )
        .map_err(|_| list_failed())?;
    let mut rows = stmt.query([]).map_err(|_| list_failed())?;
    let mut tables = Vec::new();
    while let Some(row) = rows.next().map_err(|_| list_failed())? {
        let schema: String = row.get(0).map_err(|_| ExecutionError::Response)?;
        let table: String = row.get(1).map_err(|_| ExecutionError::Response)?;
        tables.push((schema, table));
    }
    drop(rows);
    drop(stmt);

    let mut streams = Vec::with_capacity(tables.len());
    for (schema, table) in tables {
        let json_schema = discover_table_schema(connection, &schema, &table)?;
        streams.push(DiscoveredStream {
            name: table,
            namespace: Some(schema),
            json_schema: Some(json_schema),
            schema_is_dynamic: false,
            supported_sync_modes: vec![SyncMode::FullRefresh],
            source_mode: None,
            primary_key: Vec::new(),
            cursor_field: None,
        });
    }
    Ok(streams)
}

fn discover_table_schema(
    connection: &Connection,
    schema: &str,
    table: &str,
) -> Result<Value, ExecutionError> {
    let failed = || query_failed(format!("Table {schema}.{table}."));
    let mut stmt = connection
        .prepare(
            "SELECT column_name, data_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema = ? AND table_name = ? \
             ORDER BY ordinal_position",
        )
        .map_err(|_| failed())?;
    let mut rows = stmt
        .query(duckdb::params![schema, table])
        .map_err(|_| failed())?;
    let mut props = Map::new();
    let mut required = Vec::new();
    while let Some(row) = rows.next().map_err(|_| failed())? {
        let name: String = row.get(0).map_err(|_| ExecutionError::Response)?;
        let data_type: String = row.get(1).map_err(|_| ExecutionError::Response)?;
        let is_nullable: String = row.get(2).map_err(|_| ExecutionError::Response)?;
        let nullable = is_nullable.eq_ignore_ascii_case("YES");
        let (json_type, format) = duckdb_type_to_json_schema(&data_type);
        let mut prop = Map::new();
        if nullable {
            prop.insert("type".to_owned(), json!([json_type, "null"]));
        } else {
            prop.insert("type".to_owned(), json!(json_type));
            required.push(Value::String(name.clone()));
        }
        if let Some(fmt) = format {
            prop.insert("format".to_owned(), json!(fmt));
        }
        props.insert(name, Value::Object(prop));
    }
    if props.is_empty() {
        return Err(ExecutionError::Response);
    }
    let mut out = json!({
        "type": "object",
        "properties": props,
        "additionalProperties": false,
    });
    if !required.is_empty() {
        out["required"] = Value::Array(required);
    }
    Ok(out)
}

fn duckdb_type_to_json_schema(sql_type: &str) -> (&'static str, Option<&'static str>) {
    let upper = sql_type.to_ascii_uppercase();
    // The type of a nested value or of an `ENUM` holds other type names and the column's own
    // words, so it is told apart before they are looked for.
    let nested = upper.ends_with(']')
        || ["STRUCT", "MAP", "UNION", "ENUM"]
            .iter()
            .any(|prefix| upper.starts_with(prefix));
    if nested {
        ("string", None)
    } else if upper.contains("BOOL") {
        ("boolean", None)
    } else if upper.contains("INT") && !upper.contains("INTERVAL") {
        ("integer", None)
    } else if upper.contains("FLOAT")
        || upper.contains("DOUBLE")
        || upper.contains("REAL")
        || upper.contains("DECIMAL")
        || upper.contains("NUMERIC")
    {
        ("number", None)
    } else if upper == "DATE" {
        ("string", Some("date"))
    } else if upper.contains("TIMESTAMP") {
        ("string", Some("date-time"))
    } else {
        ("string", None)
    }
}

/// The first part of a column's type that cannot be read without changing its values: a time
/// whose offset would be dropped, a type the library panics on, or a `UHUGEINT` inside another
/// type, which arrives negative above the largest `HUGEINT`.
fn unreadable_type(kind: &LogicalTypeHandle, nested: bool) -> Option<&'static str> {
    match kind.id() {
        LogicalTypeId::TimeTZ => Some("TIME WITH TIME ZONE"),
        LogicalTypeId::TimeNs => Some("TIME_NS"),
        LogicalTypeId::UHugeint if nested => Some("UHUGEINT inside another type"),
        _ => (0..kind.num_children()).find_map(|child| unreadable_type(&kind.child(child), true)),
    }
}

fn unreadable_column(schema: &str, table: &str, column: &str, kind: &str) -> ExecutionError {
    refused_source(
        "CLY-DUCKDB-COLUMN-TYPE-UNSUPPORTED",
        format!(
            "Column {column} of {schema}.{table} has the type {kind}, which this source cannot read without changing its values. Leave it out with columns, or read a view with CAST({column} AS VARCHAR)."
        ),
    )
}

/// A column's value as JSON; the error names a type that is not read. `lost` is set when a value
/// that is held is written as null, also inside a list or a struct. Nested values are JSON text,
/// which keeps the column a string.
pub(crate) fn value_ref_to_json(raw: ValueRef<'_>, lost: &mut bool) -> Result<Value, &'static str> {
    let value = match raw {
        ValueRef::Null => Value::Null,
        ValueRef::Boolean(b) => Value::Bool(b),
        ValueRef::TinyInt(n) => json!(n),
        ValueRef::SmallInt(n) => json!(n),
        ValueRef::Int(n) => json!(n),
        ValueRef::BigInt(n) => json!(n),
        ValueRef::HugeInt(n) => {
            i64::try_from(n).map_or_else(|_| Value::String(n.to_string()), |n| json!(n))
        }
        ValueRef::UTinyInt(n) => json!(n),
        ValueRef::USmallInt(n) => json!(n),
        ValueRef::UInt(n) => json!(n),
        ValueRef::UBigInt(n) => json!(n),
        ValueRef::UHugeInt(n) => {
            i64::try_from(n).map_or_else(|_| Value::String(n.to_string()), |n| json!(n))
        }
        ValueRef::Float(f) => number_of_double(f64::from(f)).map_or(Value::Null, Value::Number),
        ValueRef::Double(f) => number_of_double(f).map_or(Value::Null, Value::Number),
        ValueRef::Decimal(d) => {
            // The number keeps the digits of the text: a double holds about 16 of them.
            let text = d.to_string();
            text.parse::<serde_json::Number>()
                .map_or_else(|_| Value::String(text), Value::Number)
        }
        ValueRef::Text(bytes) => Value::String(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) | ValueRef::Geometry(bytes) => {
            Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
        }
        ValueRef::Date32(days) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|epoch| epoch.checked_add_signed(Duration::days(i64::from(days))))
            .map_or(Value::Null, |d| {
                Value::String(d.format("%Y-%m-%d").to_string())
            }),
        ValueRef::Time64(unit, raw) => {
            let nanos = match unit {
                TimeUnit::Second => raw.saturating_mul(1_000_000_000),
                TimeUnit::Millisecond => raw.saturating_mul(1_000_000),
                TimeUnit::Microsecond => raw.saturating_mul(1_000),
                TimeUnit::Nanosecond => raw,
            };
            let secs = (nanos / 1_000_000_000).clamp(0, 86_399) as u32;
            let sub_nanos = (nanos % 1_000_000_000).clamp(0, 999_999_999) as u32;
            NaiveTime::from_num_seconds_from_midnight_opt(secs, sub_nanos)
                .map_or(Value::Null, |t| {
                    Value::String(t.format("%H:%M:%S%.f").to_string())
                })
        }
        ValueRef::Timestamp(unit, raw) => {
            let dt: Option<DateTime<Utc>> = match unit {
                TimeUnit::Second => DateTime::from_timestamp(raw, 0),
                TimeUnit::Millisecond => DateTime::from_timestamp_millis(raw),
                TimeUnit::Microsecond => DateTime::from_timestamp_micros(raw),
                TimeUnit::Nanosecond => Some(DateTime::from_timestamp_nanos(raw)),
            };
            dt.map_or(Value::Null, |ts| {
                Value::String(ts.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
            })
        }
        ValueRef::Interval {
            months,
            days,
            nanos,
        } => Value::String(interval_text(months, days, nanos)),
        ValueRef::Enum(..) => Value::String(raw.as_str().map_err(|_| "ENUM")?.to_owned()),
        ValueRef::List(..)
        | ValueRef::Array(..)
        | ValueRef::Struct(..)
        | ValueRef::Map(..)
        | ValueRef::Union(..) => match nested_to_json(&raw.to_owned(), lost)? {
            // A union whose member holds NULL is NULL: nothing is lost.
            Value::Null => return Ok(Value::Null),
            value => Value::String(value.to_string()),
        },
        _ => return Err("unknown to this release"),
    };
    *lost |= value.is_null() && !matches!(raw, ValueRef::Null);
    Ok(value)
}

/// A value of a list, a struct, a map or a union as JSON. The library cannot borrow an owned
/// value of these kinds, so they are matched here and only the others are borrowed.
fn nested_to_json(value: &DuckValue, lost: &mut bool) -> Result<Value, &'static str> {
    Ok(match value {
        DuckValue::Enum(label) => Value::String(label.clone()),
        DuckValue::List(items) | DuckValue::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| nested_to_json(item, lost))
                .collect::<Result<_, _>>()?,
        ),
        DuckValue::Struct(fields) => Value::Object(
            fields
                .iter()
                .map(|(name, item)| nested_to_json(item, lost).map(|item| (name.clone(), item)))
                .collect::<Result<_, _>>()?,
        ),
        DuckValue::Map(entries) => {
            let pairs = entries
                .iter()
                .map(|(key, item)| -> Result<_, &'static str> {
                    Ok((nested_to_json(key, lost)?, nested_to_json(item, lost)?))
                })
                .collect::<Result<Vec<_>, _>>()?;
            if pairs.iter().all(|(key, _)| key.is_string()) {
                Value::Object(
                    pairs
                        .into_iter()
                        .filter_map(|(key, item)| Some((key.as_str()?.to_owned(), item)))
                        .collect(),
                )
            } else {
                Value::Array(
                    pairs
                        .into_iter()
                        .map(|(key, item)| json!({ "key": key, "value": item }))
                        .collect(),
                )
            }
        }
        DuckValue::Union(member) => nested_to_json(member, lost)?,
        scalar => value_ref_to_json(ValueRef::from(scalar), lost)?,
    })
}

/// An interval as ISO 8601 writes one, its three parts kept apart: none converts to another.
/// Each part carries its own sign, and a part that is zero is left out.
fn interval_text(months: i32, days: i32, nanos: i64) -> String {
    let mut text = "P".to_owned();
    if months != 0 {
        text += &format!("{months}M");
    }
    if days != 0 {
        text += &format!("{days}D");
    }
    if nanos != 0 || (months == 0 && days == 0) {
        let sign = if nanos < 0 { "-" } else { "" };
        let nanos = nanos.unsigned_abs();
        let (seconds, rest) = (nanos / 1_000_000_000, nanos % 1_000_000_000);
        let fraction = if rest == 0 {
            String::new()
        } else if rest % 1_000_000 == 0 {
            format!(".{:03}", rest / 1_000_000)
        } else {
            format!(".{:06}", rest / 1_000)
        };
        text += &format!("T{sign}{seconds}{fraction}S");
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;
    use clyote_core::execution::{
        Clock, HttpPort, HttpRequest, HttpResponse, Limits, RecordSink, SecretPort, SecretValue,
        SelectedStreamDescriptor,
    };
    use std::collections::BTreeMap;
    use std::time::Duration as StdDuration;

    #[test]
    fn a_double_is_given_as_a_number_a_column_takes() {
        for held in [
            1.5,
            1e23,
            -12_345_678_901_234_567_890.5,
            f64::from(1e23_f32),
        ] {
            let mut lost = false;
            let value = value_ref_to_json(ValueRef::Double(held), &mut lost).expect("a number");
            let number = value.as_number().expect("a number");
            assert_eq!(
                clyote_core::mapping::value_forms::exact_number_as_f64(number),
                Some(held),
                "{number}"
            );
        }
    }

    struct FixedClock;
    impl Clock for FixedClock {
        fn now(&self) -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        }
        fn elapsed(&self) -> StdDuration {
            StdDuration::ZERO
        }
        fn sleep(&mut self, _: StdDuration) {}
    }
    struct NoHttp;
    impl HttpPort for NoHttp {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: StdDuration,
        ) -> Result<HttpResponse, ExecutionError> {
            Err(ExecutionError::Http)
        }
    }
    struct NoSecrets;
    impl SecretPort for NoSecrets {
        fn access(&mut self, _: &str, _: StdDuration) -> Result<SecretValue, ExecutionError> {
            Err(ExecutionError::Secret)
        }
    }
    #[derive(Default)]
    struct CollectSink(BTreeMap<usize, Vec<Value>>);
    impl RecordSink for CollectSink {
        fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
            self.0
                .entry(stream)
                .or_default()
                .extend(records.iter().cloned());
            Ok(())
        }
        fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
            self.0.entry(stream).or_default().extend(records);
            Ok(())
        }
    }

    #[test]
    fn duckdb_source_discovers_reads_full_refresh_and_incremental_cursors() {
        let _ = register_source();
        let db_path = std::env::temp_dir().join(format!(
            "clyote-duckdb-source-test-{}.duckdb",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&db_path);
        {
            let connection = Connection::open(&db_path).unwrap();
            connection.execute_batch(
                "CREATE TABLE orders (id BIGINT NOT NULL, customer VARCHAR, amount DOUBLE, created_date DATE, updated_at TIMESTAMPTZ);
                 INSERT INTO orders VALUES
                   (1, 'Alice', 19.5, DATE '2026-01-01', TIMESTAMPTZ '2026-01-01 10:00:00+00'),
                   (2, 'Bob', 42.0, DATE '2026-01-02', TIMESTAMPTZ '2026-01-02 12:30:00+00'),
                   (3, 'Cara', NULL, DATE '2026-01-03', TIMESTAMPTZ '2026-01-03 15:00:00+00');",
            )
            .unwrap();
        }

        let source_doc = json!({
            "api_version": "clyote/v1",
            "kind": "duckdb",
            "streams": [{
                "name": "orders",
                "primary_key": ["id"],
                "cursor_field": "id",
                "cursor_kind": "incrementing"
            }]
        });
        let conn_doc = json!({
            "config": { "path": db_path.to_str().unwrap() },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let plan = compile_document(&source_doc, &conn_doc).expect("compile");
        let cfg = conn_doc["config"].as_object().unwrap().clone();
        let limits = Limits::default();
        let selected = vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: "[main,\"orders\"]".into(),
            source_mode: SourceSyncMode::Incremental,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: Some("id".into()),
        }];

        // 1. Check
        let mut sink = CollectSink::default();
        execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: selected.clone(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Check,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("check");

        // 2. Discover
        let discovered = execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: selected.clone(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Discover,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("discover");
        let schema = &discovered.discovered_schemas[&0];
        assert_eq!(schema["properties"]["id"]["type"], json!("integer"));
        assert_eq!(
            schema["properties"]["created_date"]["format"],
            json!("date")
        );

        // 3. Initial incremental run -> 3 rows, candidate cursor = 3
        let first = execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: selected.clone(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("initial extract");
        assert_eq!(sink.0[&0].len(), 3);
        assert_eq!(sink.0[&0][0]["customer"], json!("Alice"));
        assert_eq!(sink.0[&0][0]["created_date"], json!("2026-01-01"));
        let cursor_state = first.next_cursor_states[&0].clone();

        // 4. Insert row 4 and run incremental with committed cursor -> reads ONLY row 4!
        {
            let connection = Connection::open(&db_path).unwrap();
            connection.execute(
                "INSERT INTO orders VALUES (4, 'Dan', 99.0, DATE '2026-01-04', TIMESTAMPTZ '2026-01-04 08:00:00+00')",
                [],
            )
            .unwrap();
        }
        let mut sink2 = CollectSink::default();
        let second = execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: selected,
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::from([(0, cursor_state)]),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink2,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("incremental extract");
        assert_eq!(sink2.0[&0].len(), 1);
        assert_eq!(sink2.0[&0][0]["id"], json!(4));
        assert_eq!(sink2.0[&0][0]["customer"], json!("Dan"));
        assert!(second.next_cursor_states.contains_key(&0));

        let _ = std::fs::remove_file(&db_path);
    }

    /// A database of the named tables, a source over all of them and its compiled plan.
    fn tables(
        name: &str,
        setup: &str,
        streams: Value,
        entries: Value,
    ) -> (std::path::PathBuf, Map<String, Value>, SourceDocumentPlan) {
        let _ = register_source();
        let db_path = std::env::temp_dir().join(format!(
            "clyote-duckdb-source-{name}-{}.duckdb",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&db_path);
        Connection::open(&db_path)
            .unwrap()
            .execute_batch(setup)
            .unwrap();
        let document = json!({ "api_version": "clyote/v1", "kind": "duckdb", "streams": streams });
        let pipeline = json!({
            "config": { "path": db_path.to_str().unwrap() },
            "streams": entries,
        });
        let plan = compile_document(&document, &pipeline).expect("compile");
        let config = pipeline["config"].as_object().unwrap().clone();
        (db_path, config, plan)
    }

    fn read(
        config: &Map<String, Value>,
        plan: &SourceDocumentPlan,
        mode: Mode,
        committed: BTreeMap<usize, Value>,
    ) -> (ExecutionOutcome, BTreeMap<usize, Vec<Value>>) {
        try_read(config, plan, mode, committed).expect("read")
    }

    #[allow(clippy::type_complexity)]
    fn try_read(
        config: &Map<String, Value>,
        plan: &SourceDocumentPlan,
        mode: Mode,
        committed: BTreeMap<usize, Value>,
    ) -> Result<(ExecutionOutcome, BTreeMap<usize, Vec<Value>>), ExecutionError> {
        let limits = Limits::default();
        let mut sink = CollectSink::default();
        let outcome = execute(SourceRunContext {
            config,
            secret_references: &BTreeMap::new(),
            selected_streams: plan
                .selected_streams
                .iter()
                .map(|selected| SelectedStreamDescriptor {
                    source_index: selected.source_index,
                    stream_key: plan.streams[selected.source_index].name.clone(),
                    source_mode: selected.sync_mode,
                    primary_key_paths: Vec::new(),
                    cursor_field: plan.streams[selected.source_index].cursor_field.clone(),
                })
                .collect(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: committed,
            limits: &limits,
            mode,
            allow_incremental: matches!(mode, Mode::Extract),
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut NoSecrets,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(&mut sink, &Default::default()),
            lease_supervisor: None,
            cancellation: None,
        })?;
        Ok((outcome, sink.0))
    }

    /// `plan` with `condition` as the `where` of its one stream, as the loader puts it.
    fn filtered(plan: &SourceDocumentPlan, condition: &str) -> SourceDocumentPlan {
        let mut plan = plan.clone();
        let pipeline = json!({ "streams": [{ "name": "orders", "where": condition }] });
        row_filter::apply(DuckDbSource.where_rules(), &pipeline, &mut plan).expect("where");
        plan
    }

    #[test]
    fn where_keeps_its_rows_in_every_read_of_a_stream() {
        let (path, config, plan) = tables(
            "where",
            "CREATE TABLE orders (id BIGINT, status VARCHAR);
             INSERT INTO orders VALUES (1, 'paid'), (2, 'draft'), (3, 'sent'), (4, 'draft');",
            json!([{ "name": "orders", "cursor_field": "id", "cursor_kind": "incrementing" }]),
            json!([{ "name": "orders", "sync_mode": "incremental" }]),
        );
        // An OR: without its parentheses, the second read would give the rows of `paid` again.
        let plan = filtered(&plan, "status = 'paid' OR status = 'sent'");
        let ids = |records: &BTreeMap<usize, Vec<Value>>| -> Vec<i64> {
            records.get(&0).map_or_else(Vec::new, |rows| {
                rows.iter().filter_map(|row| row["id"].as_i64()).collect()
            })
        };
        read(&config, &plan, Mode::Check, BTreeMap::new());
        let (_, full) = read(&config, &plan, Mode::Read, BTreeMap::new());
        assert_eq!(ids(&full), [1, 3]);
        let _ = sources::warnings::take();
        let (first, rows) = read(&config, &plan, Mode::Extract, BTreeMap::new());
        assert_eq!(ids(&rows), [1, 3]);
        assert!(sources::warnings::take().is_empty());

        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "UPDATE orders SET status = 'sent' WHERE id = 2;
                 INSERT INTO orders VALUES (5, 'draft'), (6, 'paid');",
            )
            .unwrap();
        let (_, next) = read(
            &config,
            &plan,
            Mode::Extract,
            first.next_cursor_states.clone(),
        );
        // Row 2 matches now, behind the cursor: it is not read, and the run says so.
        assert_eq!(ids(&next), [6]);
        let warnings = sources::warnings::take();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(warnings[0].contains("main.orders"));
        assert!(!warnings[0].contains("paid"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_pipeline_with_where_loads_with_the_condition_in_its_plan() {
        let _ = register_source();
        let _ = crate::register();
        let root =
            std::env::temp_dir().join(format!("clyote-duckdb-where-load-{}", std::process::id()));
        std::fs::create_dir_all(root.join("manifests/db")).unwrap();
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        std::fs::write(
            root.join("manifests/db/manifest.yaml"),
            "api_version: clyote/v1\nkind: duckdb\nstreams:\n  - name: orders\n    json_schema:\n      type: object\n      properties:\n        id:\n          type: integer\n",
        )
        .unwrap();
        let path = root.join("pipelines/pipeline.json");
        let pipeline = json!({
            "api_version": "clyote/v1",
            "kind": "pipeline",
            "id": "where-load",
            "source": {
                "manifest": "db",
                "config": { "path": root.join("source.duckdb").to_str().unwrap() }
            },
            "destination": {
                "manifest": "duckdb",
                "config": { "path": root.join("destination.duckdb").to_str().unwrap() }
            },
            "streams": [{ "name": "orders", "sync_mode": "full_refresh", "where": "id != 1" }],
            "output": {
                "write_mode": "overwrite",
                "schema": { "type": "object", "properties": { "id": { "type": "integer" } } }
            }
        });
        std::fs::write(&path, serde_json::to_vec(&pipeline).unwrap()).unwrap();
        let loaded =
            clyote_core::load_pipeline(&path, clyote_core::LoadScope::All, None).expect("load");
        let queries = &loaded.plan.source_adapter_plan().expect("a plan")["queries"];
        assert_eq!(row_filter::condition(&queries[0]), Some("id <> 1"));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A repair loads one stream, and what it checks of the table is that stream's own schema,
    /// not the one schema of the Pipeline.
    #[test]
    fn a_repair_checks_the_columns_of_the_stream_s_own_schema() {
        use clyote_core::commit::RepairDedup;
        use clyote_core::destinations::DestinationRuntime;

        let _ = register_source();
        let _ = crate::register();
        let root = std::env::temp_dir().join(format!(
            "clyote-duckdb-repair-schema-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(root.join("manifests/db")).unwrap();
        std::fs::create_dir_all(root.join("pipelines")).unwrap();
        std::fs::write(
            root.join("manifests/db/manifest.yaml"),
            "api_version: clyote/v1\nkind: duckdb\nstreams:\n  - name: orders\n    json_schema:\n      type: object\n      properties:\n        id: {type: integer}\n        day: {type: string, format: date}\n",
        )
        .unwrap();
        let path = root.join("pipelines/pipeline.json");
        let pipeline = json!({
            "api_version": "clyote/v1",
            "kind": "pipeline",
            "id": "repair-schema",
            "source": {
                "manifest": "db",
                "config": { "path": root.join("source.duckdb").to_str().unwrap() }
            },
            "destination": {
                "manifest": "duckdb",
                "config": { "path": root.join("destination.duckdb").to_str().unwrap() }
            },
            "streams": [{
                "name": "orders",
                "sync_mode": "full_refresh",
                "schema": { "type": "object", "properties": {
                    "id": { "type": "integer" },
                    "day": { "type": "string", "format": "date" }
                } }
            }],
            "output": {
                "write_mode": "append",
                "schema": { "type": "object", "properties": { "other": { "type": "string" } } }
            }
        });
        std::fs::write(&path, serde_json::to_vec(&pipeline).unwrap()).unwrap();
        let loaded =
            clyote_core::load_pipeline(&path, clyote_core::LoadScope::All, None).expect("load");
        let key = vec![vec!["id".to_owned()]];
        for dedup in [RepairDedup::Replace, RepairDedup::SkipExisting] {
            assert_eq!(
                crate::DuckDbRuntime.repair_dedup_support(&loaded, dedup, "day", &key),
                Ok(())
            );
        }
        assert!(
            crate::DuckDbRuntime
                .repair_cursor_column(&loaded, "day")
                .is_some()
        );
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_read_the_engine_refuses_names_the_missing_column_or_its_own_code() {
        let refusal = |name: &str, setup: &str, entry: Value| {
            let (path, config, plan) =
                tables(name, setup, json!([{ "name": "orders" }]), json!([entry]));
            let Err(ExecutionError::SourceRefused(refusal)) =
                try_read(&config, &plan, Mode::Read, BTreeMap::new())
            else {
                panic!("the read is refused by name");
            };
            let _ = std::fs::remove_file(&path);
            refusal
        };

        let missing = refusal(
            "missing-column",
            "CREATE TABLE orders (id BIGINT);",
            json!({ "name": "orders", "columns": ["ID", "nope"] }),
        );
        assert_eq!(missing.code, "CLY-COLUMNS-UNKNOWN");
        assert_eq!(missing.detail, "Table main.orders has no column nope.");

        // The engine's message holds the value it could not convert.
        let failed = refusal(
            "failed-read",
            "CREATE TABLE raw (id VARCHAR);
             INSERT INTO raw VALUES ('canary@example.test');
             CREATE VIEW orders AS SELECT CAST(id AS BIGINT) AS id FROM raw;",
            json!({ "name": "orders" }),
        );
        assert_eq!(failed.code, "CLY-DUCKDB-SOURCE-QUERY-FAILED");
        assert_eq!(failed.detail, "Table main.orders.");
    }

    #[test]
    fn a_where_the_engine_refuses_stops_check_and_run_without_its_text() {
        let (path, config, plan) = tables(
            "where-refused",
            "CREATE TABLE orders (id BIGINT);",
            json!([{ "name": "orders" }]),
            json!([{ "name": "orders" }]),
        );
        let plan = filtered(&plan, "canary_column = 'canary@example.test'");
        for mode in [Mode::Check, Mode::Read] {
            let Err(error) = try_read(&config, &plan, mode, BTreeMap::new()) else {
                panic!("the column does not exist");
            };
            let shown = error.to_string();
            assert!(shown.starts_with(row_filter::CODE_REFUSED), "{shown}");
            assert!(shown.contains("main.orders"), "{shown}");
            assert!(!shown.contains("canary"), "{shown}");
        }
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_value_json_cannot_hold_is_counted_as_replaced_and_a_null_is_not() {
        let (path, config, plan) = tables(
            "replaced",
            "CREATE TABLE readings (id BIGINT, level DOUBLE, day DATE);
             INSERT INTO readings VALUES
               (1, CAST('nan' AS DOUBLE), DATE '2026-01-01'),
               (2, NULL, NULL),
               (3, CAST('infinity' AS DOUBLE), CAST('infinity' AS DATE));",
            json!([{ "name": "readings" }]),
            json!([{ "name": "readings" }]),
        );
        let (outcome, rows) = read(&config, &plan, Mode::Read, BTreeMap::new());
        assert_eq!(rows[&0].len(), 3);
        let nulled = &outcome.report.nulled_values[&0];
        assert_eq!(nulled.rows, 2);
        assert_eq!(
            nulled.by_field,
            BTreeMap::from([("day".to_owned(), 1), ("level".to_owned(), 2)])
        );
        assert!(
            nulled
                .reasons
                .keys()
                .all(|(_, reason)| *reason == NullReason::OutOfRange)
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_decimal_keeps_every_digit_in_a_full_and_an_incremental_read() {
        let (path, config, plan) = tables(
            "decimal",
            "CREATE TABLE amounts (id BIGINT, amount DECIMAL(38,10));
             INSERT INTO amounts VALUES
               (1, CAST('123456789012345678.9012345678' AS DECIMAL(38,10))),
               (2, CAST('-0.0120000000' AS DECIMAL(38,10)));",
            json!([{ "name": "amounts", "cursor_field": "id", "cursor_kind": "incrementing" }]),
            json!([{ "name": "amounts", "sync_mode": "incremental" }]),
        );
        let digits = |records: &[Value]| -> Vec<String> {
            records
                .iter()
                .map(|record| record["amount"].to_string())
                .collect()
        };
        let exact = ["123456789012345678.9012345678", "-0.0120000000"];
        let (_, full) = read(&config, &plan, Mode::Read, BTreeMap::new());
        assert_eq!(digits(&full[&0]), exact);
        let (outcome, first) = read(&config, &plan, Mode::Extract, BTreeMap::new());
        assert_eq!(digits(&first[&0]), exact);
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "INSERT INTO amounts VALUES
                   (3, CAST('9999999999999999999999999999.0000000001' AS DECIMAL(38,10)));",
            )
            .unwrap();
        let (_, next) = read(
            &config,
            &plan,
            Mode::Extract,
            outcome.next_cursor_states.clone(),
        );
        assert_eq!(
            digits(&next[&0]),
            ["9999999999999999999999999999.0000000001"]
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_sample_takes_its_page_of_each_table_and_succeeds() {
        let (path, config, plan) = tables(
            "sample",
            "CREATE TABLE rows_a AS SELECT range AS id FROM range(600);
             CREATE TABLE rows_b AS SELECT range AS id FROM range(600);
             CREATE TABLE rows_c AS SELECT range AS id FROM range(512);",
            json!([{ "name": "rows_a" }, { "name": "rows_b" }, { "name": "rows_c" }]),
            json!([{ "name": "rows_a" }, { "name": "rows_b" }, { "name": "rows_c" }]),
        );
        let (outcome, records) = read(&config, &plan, Mode::Sample { pages: 1 }, BTreeMap::new());
        for stream in 0..3 {
            assert_eq!(records[&stream].len(), 512, "stream {stream}");
        }
        assert_eq!(outcome.report.pages, 3);
        assert_eq!(outcome.report.records, 1_536);
        assert!(outcome.report.incomplete_sampling);

        // A run reads the whole tables.
        let (outcome, records) = read(&config, &plan, Mode::Read, BTreeMap::new());
        assert_eq!(records[&0].len(), 600);
        assert!(!outcome.report.incomplete_sampling);

        // Two pages hold the 600 rows: nothing is left out.
        let (outcome, records) = read(&config, &plan, Mode::Sample { pages: 2 }, BTreeMap::new());
        assert_eq!(records[&1].len(), 600);
        assert!(!outcome.report.incomplete_sampling);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn nested_and_special_types_are_read_as_their_values() {
        let (path, config, plan) = tables(
            "values",
            "CREATE TABLE orders (
               status ENUM('open', 'paid'),
               quantities INTEGER[],
               tags VARCHAR[],
               sizes INTEGER[2],
               delivery STRUCT(city VARCHAR, day DATE),
               labels MAP(VARCHAR, INTEGER),
               codes MAP(INTEGER, VARCHAR),
               lines STRUCT(sku VARCHAR, units INTEGER)[],
               choice UNION(units INTEGER, note VARCHAR),
               lead_time INTERVAL,
               overdue INTERVAL,
               no_time INTERVAL,
               few UHUGEINT,
               many UHUGEINT,
               levels DOUBLE[]);
             INSERT INTO orders VALUES (
               'paid', [1, 2], ['a', NULL], [3, 4],
               {'city': 'Porto', 'day': DATE '2026-01-02'},
               MAP {'gift': 1}, MAP {7: 'express'},
               [{'sku': 'A1', 'units': 2}],
               union_value(note := 'call first'),
               INTERVAL '1 month 2 days 3.004 seconds',
               INTERVAL '-1 month -2 days -3 seconds',
               INTERVAL '0 seconds',
               '5', '340282366920938463463374607431768211455',
               [CAST('nan' AS DOUBLE)]);
             INSERT INTO orders DEFAULT VALUES;",
            json!([{ "name": "orders" }]),
            json!([{ "name": "orders" }]),
        );
        let (outcome, rows) = read(&config, &plan, Mode::Read, BTreeMap::new());
        assert_eq!(
            rows[&0][0],
            json!({
                "status": "paid",
                "quantities": "[1,2]",
                "tags": "[\"a\",null]",
                "sizes": "[3,4]",
                "delivery": "{\"city\":\"Porto\",\"day\":\"2026-01-02\"}",
                "labels": "{\"gift\":1}",
                "codes": "[{\"key\":7,\"value\":\"express\"}]",
                "lines": "[{\"sku\":\"A1\",\"units\":2}]",
                "choice": "\"call first\"",
                "lead_time": "P1M2DT3.004S",
                "overdue": "P-1M-2DT-3S",
                "no_time": "PT0S",
                "few": 5,
                "many": "340282366920938463463374607431768211455",
                "levels": "[null]",
            })
        );
        assert!(
            rows[&0][1]
                .as_object()
                .is_some_and(|row| row.values().all(Value::is_null))
        );
        assert_eq!(
            outcome.report.nulled_values[&0].by_field,
            BTreeMap::from([("levels".to_owned(), 1)])
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_type_that_cannot_be_read_is_refused_by_the_column_name() {
        let setup = "CREATE TABLE orders (
               id BIGINT,
               opens TIMETZ,
               sharp TIME_NS,
               totals UHUGEINT[],
               deep STRUCT(counts MAP(VARCHAR, UHUGEINT)),
               kind ENUM('TIME_NS'));
             INSERT INTO orders VALUES
               (1, '10:00:00+02', '10:00:00.000000001', [1], {'counts': MAP {'a': 1}}, 'TIME_NS');";
        for column in ["opens", "sharp", "totals", "deep"] {
            let (path, config, plan) = tables(
                column,
                setup,
                json!([{ "name": "orders" }]),
                json!([{ "name": "orders", "columns": ["id", column] }]),
            );
            let Err(error) = try_read(&config, &plan, Mode::Read, BTreeMap::new()) else {
                panic!("{column} is read");
            };
            let shown = error.to_string();
            assert!(
                shown.starts_with("CLY-DUCKDB-COLUMN-TYPE-UNSUPPORTED"),
                "{shown}"
            );
            assert!(
                shown.contains(&format!("Column {column} of main.orders")),
                "{shown}"
            );
            let _ = std::fs::remove_file(&path);
        }
        // Left out, they stop nothing, and a label that spells a type name is a label.
        let (path, config, plan) = tables(
            "left-out",
            setup,
            json!([{ "name": "orders" }]),
            json!([{ "name": "orders", "columns": ["id", "kind"] }]),
        );
        let (_, rows) = read(&config, &plan, Mode::Read, BTreeMap::new());
        assert_eq!(rows[&0], [json!({ "id": 1, "kind": "TIME_NS" })]);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_nested_type_is_discovered_as_a_string() {
        for kind in [
            "INTEGER[]",
            "INTEGER[3]",
            "STRUCT(a INTEGER)",
            "MAP(VARCHAR, INTEGER)",
            "UNION(units INTEGER, note VARCHAR)",
            "ENUM('print', 'web')",
        ] {
            assert_eq!(duckdb_type_to_json_schema(kind), ("string", None), "{kind}");
        }
    }

    #[test]
    fn a_null_cursor_stops_an_incremental_read() {
        let (path, config, plan) = tables(
            "null-cursor",
            "CREATE TABLE orders (id BIGINT, status VARCHAR);
             INSERT INTO orders VALUES (1, 'paid'), (NULL, 'draft');",
            json!([{ "name": "orders", "cursor_field": "id", "cursor_kind": "incrementing" }]),
            json!([{ "name": "orders", "sync_mode": "incremental" }]),
        );
        // A NULL outside `where` is not a row of the stream.
        let filtered = filtered(&plan, "status = 'paid'");
        let (first, rows) = read(&config, &filtered, Mode::Extract, BTreeMap::new());
        assert_eq!(rows[&0].len(), 1);
        // On the first run and after it, the count comes before any row.
        for committed in [BTreeMap::new(), first.next_cursor_states.clone()] {
            let Err(error) = try_read(&config, &plan, Mode::Extract, committed) else {
                panic!("the NULL cursor is left out");
            };
            let shown = error.to_string();
            assert!(shown.starts_with("CLY-SOURCE-CURSOR-NULL"), "{shown}");
            assert!(shown.contains("main.orders, column id: 1 row"), "{shown}");
        }
        // A read of the whole table takes the row.
        let (_, whole) = read(&config, &plan, Mode::Read, BTreeMap::new());
        assert_eq!(whole[&0].len(), 2);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_datetime_cursor_is_refused_before_any_read() {
        let _ = register_source();
        let pipeline = |entry: Value| {
            json!({
                "config": { "path": "/tmp/clyote-cursor-kind.duckdb" },
                "streams": [entry],
            })
        };
        let declared = json!({
            "api_version": "clyote/v1",
            "kind": "duckdb",
            "streams": [{ "name": "orders", "cursor_field": "updated_at", "cursor_kind": "datetime" }],
        });
        let error = compile_document(&declared, &pipeline(json!({ "name": "orders" })))
            .expect_err("declared stream");
        assert_eq!(error.code, "CLY-DUCKDB-CURSOR-KIND-INVALID");
        let undeclared = json!({ "api_version": "clyote/v1", "kind": "duckdb" });
        let entry = json!({
            "name": "orders",
            "sync_mode": "incremental",
            "cursor_field": "updated_at",
            "cursor_kind": "datetime",
        });
        let error = compile_document(&undeclared, &pipeline(entry)).expect_err("pipeline stream");
        assert_eq!(error.code, "CLY-DUCKDB-CURSOR-KIND-INVALID");
    }

    #[test]
    fn listed_columns_are_validated_offline_and_reach_the_plan() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "duckdb",
            "streams": [{
                "name": "orders",
                "primary_key": ["id"],
                "cursor_field": "id",
                "cursor_kind": "incrementing",
                "json_schema": {"type": "object", "properties": {
                    "id": {"type": "integer"},
                    "customer": {"type": "string"}
                }}
            }]
        });
        let pipeline = |columns: Value| {
            json!({
                "config": { "path": "/tmp/clyote-columns-offline.duckdb" },
                "streams": [{ "name": "orders", "sync_mode": "incremental", "columns": columns }]
            })
        };
        let plan = compile_document(&doc, &pipeline(json!(["id"]))).unwrap();
        assert_eq!(plan.adapter_plan["queries"][0]["columns"], json!(["id"]));
        for (columns, code) in [
            (json!(["id", "nope"]), "CLY-COLUMNS-UNKNOWN"),
            (json!(["customer"]), "CLY-COLUMNS-KEY-OMITTED"),
            (json!([]), "CLY-COLUMNS-INVALID"),
        ] {
            assert_eq!(
                compile_document(&doc, &pipeline(columns)).unwrap_err().code,
                code
            );
        }
    }

    #[test]
    fn a_view_reads_another_file_only_with_external_files() {
        let csv = std::env::temp_dir().join(format!(
            "clyote-duckdb-source-external-{}.csv",
            std::process::id()
        ));
        std::fs::write(&csv, "id\n7\n").unwrap();
        let file = csv.to_str().unwrap();
        let setup = format!(
            "CREATE TABLE orders (id BIGINT); INSERT INTO orders VALUES (1);
             CREATE VIEW recent AS SELECT * FROM orders;
             CREATE VIEW from_csv AS SELECT * FROM read_csv('{file}');
             CREATE VIEW from_text AS SELECT content FROM read_text('{file}');
             CREATE VIEW from_glob AS SELECT file FROM glob('{file}');"
        );
        let open = |name: &str| {
            tables(
                &format!("external-{name}"),
                &setup,
                json!([{ "name": name }]),
                json!([{ "name": name }]),
            )
        };
        for name in ["orders", "recent"] {
            let (path, config, plan) = open(name);
            for mode in [Mode::Check, Mode::Discover] {
                assert!(try_read(&config, &plan, mode, BTreeMap::new()).is_ok());
            }
            let (_, records) = read(&config, &plan, Mode::Read, BTreeMap::new());
            assert_eq!(records[&0].len(), 1, "{name}");
            let _ = std::fs::remove_file(&path);
        }
        // `glob` reaches for its file only when the read runs.
        let every = [Mode::Check, Mode::Discover, Mode::Read];
        for (name, modes) in [
            ("from_csv", &every[..]),
            ("from_text", &every[..]),
            ("from_glob", &every[2..]),
        ] {
            let (path, mut config, plan) = open(name);
            for &mode in modes {
                let Err(ExecutionError::SourceRefused(refusal)) =
                    try_read(&config, &plan, mode, BTreeMap::new())
                else {
                    panic!("{name} is refused");
                };
                assert_eq!(refusal.code, "CLY-DUCKDB-SOURCE-EXTERNAL-FILE", "{name}");
                assert!(refusal.detail.contains("external_files"), "{name}");
                assert!(!refusal.detail.contains(file), "{name}");
            }
            config.insert("external_files".to_owned(), json!(true));
            let (_, records) = read(&config, &plan, Mode::Read, BTreeMap::new());
            assert_eq!(records[&0].len(), 1, "{name}");
            let _ = std::fs::remove_file(&path);
        }
        let _ = std::fs::remove_file(&csv);
    }

    #[test]
    fn a_file_reads_the_proxy_of_the_machine_only_with_external_files() {
        const PROXY: &str = "http://user:word@proxy.example:3128";
        if std::env::var("HTTP_PROXY").as_deref() != Ok(PROXY) {
            // The engine takes the proxy from the environment, so the test runs again with one.
            let (_, module) = module_path!().split_once("::").unwrap();
            let name =
                format!("{module}::a_file_reads_the_proxy_of_the_machine_only_with_external_files");
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &name])
                .env("HTTP_PROXY", PROXY)
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&output.stdout);
            assert!(output.status.success(), "{said}");
            assert!(said.contains("1 passed"), "{said}");
            return;
        }
        let (path, mut config, _) = tables(
            "external-proxy",
            "CREATE TABLE orders (id BIGINT);",
            json!([{ "name": "orders" }]),
            json!([{ "name": "orders" }]),
        );
        let seen = |config: &Map<String, Value>| -> String {
            open_source_connection(config)
                .expect("open")
                .query_row("SELECT current_setting('http_proxy')", [], |row| row.get(0))
                .unwrap()
        };
        assert_eq!(seen(&config), "");
        config.insert("external_files".to_owned(), json!(true));
        assert_eq!(seen(&config), PROXY);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn external_files_is_a_boolean_of_the_source_config() {
        let _ = register_source();
        let document = json!({ "api_version": "clyote/v1", "kind": "duckdb" });
        let pipeline = |value: Value| {
            json!({
                "config": { "path": "source.duckdb", "external_files": value },
                "streams": [{ "name": "orders" }],
            })
        };
        assert!(compile_document(&document, &pipeline(json!(true))).is_ok());
        assert!(compile_document(&document, &pipeline(json!("yes"))).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_database_behind_a_link_with_a_write_ahead_log_is_read() {
        let (path, mut config, _) = tables(
            "external-link",
            "PRAGMA disable_checkpoint_on_shutdown; SET checkpoint_threshold = '1TB';
             CREATE TABLE orders (id BIGINT); INSERT INTO orders VALUES (1);",
            json!([{ "name": "orders" }]),
            json!([{ "name": "orders" }]),
        );
        let log = std::path::PathBuf::from(format!("{}.wal", path.display()));
        assert!(log.exists(), "the rows are still in the log");
        let link = path.with_extension("link");
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(&path, &link).unwrap();
        config.insert("path".to_owned(), json!(link.to_str().unwrap()));
        {
            let connection = open_source_connection(&config).expect("open");
            let rows: i64 = connection
                .query_row("SELECT COUNT(*) FROM main.orders", [], |row| row.get(0))
                .unwrap();
            assert_eq!(rows, 1);
            // The engine does not let it be turned on again.
            assert!(
                connection
                    .execute_batch("SET enable_external_access = true")
                    .is_err()
            );
        }
        for file in [link, log, path] {
            let _ = std::fs::remove_file(file);
        }
    }

    #[test]
    fn rows_that_do_not_fit_in_memory_spill_beside_the_file() {
        let (path, config, _) = tables(
            "external-spill",
            "CREATE TABLE orders (id BIGINT);",
            json!([{ "name": "orders" }]),
            json!([{ "name": "orders" }]),
        );
        {
            let connection = open_source_connection(&config).expect("open");
            // About 300 MB of rows under a limit of 64 MB.
            connection
                .execute_batch(
                    "SET memory_limit = '64MB'; SET threads = 1;
                     CREATE TEMP TABLE big AS
                     SELECT i, repeat(md5(i::VARCHAR), 32) AS pad FROM range(300000) t(i);",
                )
                .expect("the rows spill");
            let read: i64 = connection
                .query_row("SELECT sum(length(pad))::BIGINT FROM big", [], |row| {
                    row.get(0)
                })
                .expect("the rows are read back");
            assert_eq!(read, 300_000 * 1024);
            assert!(std::path::Path::new(&format!("{}.tmp", path.display())).is_dir());
        }
        let _ = std::fs::remove_file(&path);
    }
}
