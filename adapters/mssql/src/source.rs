//! Bounded native Microsoft SQL Server source-family adapter (`kind: mssql`).
//!
//! Reads tables over TDS 7.3 (`tiberius-ng`) with TLS encryption enabled by
//! default, SQL password or Entra/AAD access-token authentication, full-refresh
//! and incremental (integer or datetime cursor) extraction, schema discovery via
//! `INFORMATION_SCHEMA.COLUMNS`, and bounded resource limits.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use clyote_core::commit::{CursorStateKind, SourceSyncMode};
use clyote_core::execution::{
    CursorColumn, ExecutionError, ExecutionOutcome, Mode, SyncMode, check_cursor_column,
    check_cursor_nulls, parse_cursor_time,
};
use clyote_core::postgres_contract::{CursorKind, CursorValue, parse_datetime, valid_identifier};
use clyote_core::sources::row_filter;
use clyote_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition, TableSample,
};
use serde_json::{Map, Value, json};
use tiberius::{AuthMethod, Client, Config, EncryptionLevel, Row};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

use crate::quote;

mod values;
pub(crate) use values::{ReadColumn, mssql_type_to_json_schema, row_to_json};

const SOURCE_TYPE: &str = "mssql";
const PAGE_ROWS: usize = 512;
const MAX_STREAMS: usize = 256;

pub struct MssqlSource;

pub fn register_source() -> Result<bool, sources::RegistrationError> {
    sources::register(std::sync::Arc::new(MssqlSource))
}

impl SourceAdapter for MssqlSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn login_secret(
        &self,
        config: &serde_json::Map<String, serde_json::Value>,
        given: &dyn Fn(&str) -> bool,
    ) -> Option<&'static str> {
        (config.contains_key("username") && !given("access_token")).then_some("password")
    }

    fn record_shape(&self) -> clyote_core::sources::RecordShape {
        clyote_core::sources::RecordShape::Table
    }

    /// SQL Server keeps JSON in character columns, read as text.
    fn gives_objects_as_text(&self) -> bool {
        true
    }

    fn where_rules(&self) -> Option<clyote_core::sources::row_filter::WhereRules> {
        Some(crate::where_rules::RULES)
    }

    fn reads_oldest_first(&self) -> bool {
        true
    }

    fn specification(&self) -> Option<Value> {
        Some(json!({
            "type": "Spec",
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["host", "database"],
                "properties": {
                    "host": { "type": "string", "minLength": 1, "maxLength": 253 },
                    "port": { "type": "integer", "minimum": 1, "maximum": 65535, "default": 1433 },
                    "database": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "schema": { "type": "string", "minLength": 1, "maxLength": 128, "default": "dbo" },
                    "username": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "password": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Supply using source.secrets.password when username is set."
                    },
                    "access_token": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Supply using source.secrets.access_token for Entra/AAD auth."
                    },
                    "ssl_mode": {
                        "type": "string",
                        "enum": ["verify-full", "disable"],
                        "default": "verify-full"
                    },
                    "replication_method": {
                        "type": "string",
                        "enum": ["standard", "cdc"],
                        "default": "standard",
                        "description": "`standard` reads tables via snapshot/cursor; `cdc` uses SQL Server Change Tracking and reads inside one snapshot-isolation transaction, so the database must have ALLOW_SNAPSHOT_ISOLATION ON. Delivery is at-least-once."
                    },
                    "connect_timeout_seconds": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 60,
                        "default": 10
                    }
                }
            }
        }))
    }

    fn stand_in_pipeline(&self, _source_document: &Value) -> Value {
        json!({
            "config": {"host": "host", "database": "source_database", "username": "username"},
            "secrets": {"password": "env:PASSWORD"},
        })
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
                "CLY-MSSQL-CONFIG-INVALID",
                "pipeline",
                "/config",
                "Pipeline requires a SQL Server config object.",
            )
        })?;
    if let Some(error) =
        sources::validate_resolved_configuration(SOURCE_TYPE, &Value::Object(config.clone()))
            .into_iter()
            .next()
    {
        return Err(error);
    }
    let ssl_mode = config
        .get("ssl_mode")
        .and_then(Value::as_str)
        .unwrap_or("verify-full");
    if !matches!(ssl_mode, "verify-full" | "disable") {
        return Err(diag(
            "CLY-MSSQL-SSL-MODE-INVALID",
            "pipeline",
            "/config/ssl_mode",
            "ssl_mode must be verify-full or disable.",
        ));
    }
    let has_username = config
        .get("username")
        .and_then(Value::as_str)
        .is_some_and(|u| !u.trim().is_empty());
    let has_secret = |key: &str| {
        pipeline
            .get("secrets")
            .and_then(Value::as_object)
            .and_then(|refs| refs.get(key))
            .and_then(Value::as_str)
            .is_some_and(|reference| !reference.trim().is_empty())
    };
    let has_password = has_secret("password");
    let has_token = has_secret("access_token");
    let valid_auth = (has_username && has_password && !has_token)
        || (!has_username && !has_password && has_token);
    if !valid_auth {
        return Err(diag(
            "CLY-MSSQL-AUTH-INVALID",
            "pipeline",
            "/secrets",
            "SQL Server source requires either username + secrets.password or secrets.access_token.",
        ));
    }
    let default_schema = config
        .get("schema")
        .and_then(Value::as_str)
        .unwrap_or("dbo");
    if !valid_identifier(default_schema) {
        return Err(diag(
            "CLY-MSSQL-IDENTIFIER-INVALID",
            "pipeline",
            "/config/schema",
            "SQL Server default schema must be a safe SQL identifier.",
        ));
    }

    reject_unknown(
        document,
        &["api_version", "kind", "streams"],
        "source",
        "",
        "CLY-MSSQL-SOURCE-INVALID",
    )?;
    if let Some(api_version) = document.get("api_version")
        && api_version.as_str() != Some(clyote_core::product::document::API_VERSION)
    {
        return Err(diag(
            "CLY-MSSQL-SOURCE-INVALID",
            "source",
            "/api_version",
            "Source api_version must be clyote/v1.",
        ));
    }
    if document.get("kind").and_then(Value::as_str) != Some(SOURCE_TYPE) {
        return Err(diag(
            "CLY-MSSQL-SOURCE-INVALID",
            "source",
            "/kind",
            "Source kind must be mssql.",
        ));
    }
    let cdc_enabled = config.get("replication_method").and_then(Value::as_str) == Some("cdc");
    if document.get("streams").is_none() {
        return crate::cdc::compile_dynamic_document(pipeline, default_schema, cdc_enabled);
    }
    let definitions = document
        .get("streams")
        .and_then(Value::as_array)
        .filter(|s| !s.is_empty() && s.len() <= MAX_STREAMS)
        .ok_or_else(|| {
            diag(
                "CLY-MSSQL-STREAMS-INVALID",
                "source",
                "/streams",
                "SQL Server source must define between 1 and 256 streams.",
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
            "CLY-MSSQL-STREAM-INVALID",
        )?;
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                diag(
                    "CLY-MSSQL-STREAM-INVALID",
                    "source",
                    format!("{path}/name"),
                    "Stream name must be a non-empty string.",
                )
            })?;
        if !valid_identifier(name) {
            return Err(diag(
                "CLY-MSSQL-IDENTIFIER-INVALID",
                "source",
                format!("{path}/name"),
                "Stream name must be a safe SQL identifier.",
            ));
        }
        if !names.insert(name.to_owned()) {
            return Err(diag(
                "CLY-MSSQL-STREAM-DUPLICATE",
                "source",
                format!("{path}/name"),
                "Duplicate SQL Server stream name.",
            ));
        }
        let schema = match item.get("schema") {
            None => default_schema,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "CLY-MSSQL-STREAM-INVALID",
                    "source",
                    format!("{path}/schema"),
                    "Stream schema must be a string.",
                )
            })?,
        };
        if !valid_identifier(schema) {
            return Err(diag(
                "CLY-MSSQL-IDENTIFIER-INVALID",
                "source",
                format!("{path}/schema"),
                "Stream schema must be a safe SQL identifier.",
            ));
        }
        let table = match item.get("table") {
            None => name,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "CLY-MSSQL-STREAM-INVALID",
                    "source",
                    format!("{path}/table"),
                    "Stream table must be a string.",
                )
            })?,
        };
        if !valid_identifier(table) {
            return Err(diag(
                "CLY-MSSQL-IDENTIFIER-INVALID",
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
                    "CLY-MSSQL-SCHEMA-INVALID",
                    "source",
                    format!("{path}/json_schema"),
                    "Stream json_schema must be a JSON Schema object.",
                ));
            }
        };
        // Change capture reads the log, so its position is the cursor whatever column the
        // manifest names for a table read.
        let (cursor_field, stream_kind, plan_kind) = if cdc_enabled {
            (
                Some(clyote_core::output_contract::CDC_CURSOR_COLUMN.to_owned()),
                Some(SourceCursorKind::SyncToken),
                Some("sync_token"),
            )
        } else {
            (
                cursor_field,
                cursor_kind.map(|k| match k {
                    CursorKind::Incrementing => SourceCursorKind::Incrementing,
                    CursorKind::Datetime => SourceCursorKind::Datetime,
                }),
                cursor_kind.map(|k| match k {
                    CursorKind::Incrementing => "incrementing",
                    CursorKind::Datetime => "datetime",
                }),
            )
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
            cursor_kind: stream_kind,
            partitioned_cursor_state: false,
        });
        query_plans.push(json!({
            "name": name,
            "schema": schema,
            "table": table,
            "cursor_field": cursor_field,
            "cursor_kind": plan_kind,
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
        cdc_enabled,
    )?;
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({ "queries": query_plans }),
    };
    plan.validate()?;
    Ok(plan)
}

/// The select list of a read: every listed column quoted (each with the `alias.` prefix when one is
/// given), or `*` (`alias.*`) for a stream that reads them all. `read` describes what that list
/// gives; when it holds money, every column is named and each money column is cast.
pub(crate) fn select_sql(
    columns: Option<&[String]>,
    alias: Option<&str>,
    read: &[ReadColumn],
) -> Result<String, ExecutionError> {
    let prefix = alias.map(|alias| format!("{alias}.")).unwrap_or_default();
    let named = |name: &String, decimal: Option<&str>| -> Result<String, ExecutionError> {
        let quoted = quote(name).map_err(|_| ExecutionError::Configuration)?;
        Ok(match decimal {
            Some(decimal) => format!("CAST({prefix}{quoted} AS {decimal}) AS {quoted}"),
            None => format!("{prefix}{quoted}"),
        })
    };
    let selected = if read.iter().any(|(_, decimal)| decimal.is_some()) {
        read.iter()
            .map(|(name, decimal)| named(name, *decimal))
            .collect::<Result<Vec<_>, ExecutionError>>()?
    } else if let Some(columns) = columns {
        columns
            .iter()
            .map(|name| named(name, None))
            .collect::<Result<Vec<_>, ExecutionError>>()?
    } else {
        return Ok(format!("{prefix}*"));
    };
    Ok(selected.join(", "))
}

/// The statement that asks the server what a read of these columns gives, without a row.
pub(crate) fn describe_sql(
    columns: Option<&[String]>,
    table_sql: &str,
) -> Result<String, ExecutionError> {
    let select_list = select_sql(columns, None, &[])?;
    Ok(format!("SELECT TOP (0) {select_list} FROM {table_sql}"))
}

/// The select list of a table read, with the row limit of a sample.
fn table_select(
    columns: Option<&[String]>,
    read: &[ReadColumn],
    row_limit: Option<usize>,
) -> Result<String, ExecutionError> {
    let select_list = select_sql(columns, None, read)?;
    Ok(match row_limit {
        Some(rows) => format!("TOP ({rows}) {select_list}"),
        None => select_list,
    })
}

/// Run a [`describe_sql`] statement.
pub(crate) async fn describe_read(
    client: &mut Client<tokio_util::compat::Compat<TcpStream>>,
    statement: &str,
) -> Result<Vec<ReadColumn>, ExecutionError> {
    let mut stream = client
        .query(statement, &[])
        .await
        .map_err(|_| ExecutionError::Http)?;
    let columns = stream
        .columns()
        .await
        .map_err(|_| ExecutionError::Http)?
        .ok_or(ExecutionError::Response)?
        .iter()
        .map(|column| {
            (
                column.name().to_owned(),
                values::decimal_type_of_money(column.column_type()),
            )
        })
        .collect();
    stream
        .into_results()
        .await
        .map_err(|_| ExecutionError::Http)?;
    Ok(columns)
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
                "CLY-MSSQL-PRIMARY-KEY-INVALID",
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
                    "CLY-MSSQL-PRIMARY-KEY-INVALID",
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
                "CLY-MSSQL-CURSOR-INVALID",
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
            "CLY-MSSQL-CURSOR-KIND-INVALID",
            "source",
            format!("{stream_path}/cursor_kind"),
            "cursor_kind requires cursor_field.",
        )),
        (Some(v), true) => match v.as_str() {
            Some("incrementing") => Ok(Some(CursorKind::Incrementing)),
            Some("datetime") => Ok(Some(CursorKind::Datetime)),
            _ => Err(diag(
                "CLY-MSSQL-CURSOR-KIND-INVALID",
                "source",
                format!("{stream_path}/cursor_kind"),
                "cursor_kind must be incrementing or datetime.",
            )),
        },
    }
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
            "CLY-MSSQL-SELECTION-INVALID",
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
                "CLY-MSSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream must have a string name.",
            )
        })?;
        let source_index = streams.iter().position(|s| s.name == name).ok_or_else(|| {
            diag(
                "CLY-MSSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream is not declared in the SQL Server manifest.",
            )
        })?;
        if !seen.insert(source_index) {
            return Err(diag(
                "CLY-MSSQL-SELECTION-INVALID",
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
                        "CLY-MSSQL-SELECTION-INVALID",
                        "pipeline",
                        format!("{path}/sync_mode"),
                        "Incremental sync_mode requires cursor_field on the stream.",
                    ));
                }
                SyncMode::Incremental
            }
            Some(_) => {
                return Err(diag(
                    "CLY-MSSQL-SELECTION-INVALID",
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
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let host = context
        .config
        .get("host")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?
        .to_owned();
    let port = context
        .config
        .get("port")
        .and_then(Value::as_u64)
        .and_then(|p| u16::try_from(p).ok())
        .unwrap_or(1433);
    let database = context
        .config
        .get("database")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?
        .to_owned();
    let ssl_mode = context
        .config
        .get("ssl_mode")
        .and_then(Value::as_str)
        .unwrap_or("verify-full");
    let plaintext = match ssl_mode {
        "verify-full" => false,
        "disable" => true,
        _ => return Err(ExecutionError::Configuration),
    };
    let connect_timeout = Duration::from_secs(
        context
            .config
            .get("connect_timeout_seconds")
            .and_then(Value::as_u64)
            .unwrap_or(10),
    );

    let mut secret_pins = BTreeMap::new();
    let auth = if let Some(username) = context.config.get("username").and_then(Value::as_str) {
        let password_ref = context
            .secret_references
            .get("password")
            .ok_or(ExecutionError::Secret)?;
        let secret = context.secrets.access(password_ref, connect_timeout)?;
        if !secret.version.is_empty() {
            secret_pins.insert("password".to_owned(), secret.version);
        }
        AuthMethod::sql_server(username, secret.value)
    } else {
        let token_ref = context
            .secret_references
            .get("access_token")
            .ok_or(ExecutionError::Secret)?;
        let secret = context.secrets.access(token_ref, connect_timeout)?;
        if !secret.version.is_empty() {
            secret_pins.insert("access_token".to_owned(), secret.version);
        }
        AuthMethod::aad_token(secret.value)
    };
    if let Some(lease) = context.lease_supervisor.as_deref_mut()
        && !secret_pins.is_empty()
    {
        lease.record_secret_versions(&secret_pins, context.clock.now())?;
    }

    let mut tds_config = Config::new();
    tds_config.host(&host);
    tds_config.port(port);
    tds_config.database(&database);
    tds_config.encryption(if plaintext {
        EncryptionLevel::NotSupported
    } else {
        EncryptionLevel::On
    });
    tds_config.authentication(auth);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| ExecutionError::Http)?;
    let mut client = runtime.block_on(async {
        tokio::time::timeout(connect_timeout, async {
            let tcp = TcpStream::connect((host.as_str(), port))
                .await
                .map_err(|_| ExecutionError::Http)?;
            if plaintext && !tcp.peer_addr().is_ok_and(|peer| peer.ip().is_loopback()) {
                return Err(ExecutionError::Configuration);
            }
            Client::connect(tds_config, tcp.compat_write())
                .await
                .map_err(|_| ExecutionError::Http)
        })
        .await
        .map_err(|_| ExecutionError::Deadline)?
    })?;

    let mut outcome = ExecutionOutcome::new();
    outcome.secret_pins.extend(secret_pins);
    let dynamic_catalog = context
        .adapter_plan
        .and_then(|v| v.get("dynamic_catalog"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let cdc_enabled = context
        .config
        .get("replication_method")
        .and_then(Value::as_str)
        == Some("cdc");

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
            let count: i32 = runtime
                .block_on(async {
                    let row = client
                        .query(
                            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2",
                            &[&schema, &table],
                        )
                        .await
                        .map_err(|_| ExecutionError::Http)?
                        .into_row()
                        .await
                        .map_err(|_| ExecutionError::Http)?;
                    Ok::<i32, ExecutionError>(
                        row.and_then(|r| r.get::<i32, _>(0)).unwrap_or(0),
                    )
                })?;
            if count == 0 {
                return Err(ExecutionError::Response);
            }
            if !cdc_enabled
                && selected.source_mode == SourceSyncMode::Incremental
                && let Some(field) = query.get("cursor_field").and_then(Value::as_str)
            {
                let datetime = query["cursor_kind"].as_str() == Some("datetime");
                let column = cursor_column(&runtime, &mut client, schema, table, field)?;
                let shown = format!("{schema}.{table}");
                check_cursor_column(datetime, column.class(), &shown, field)?;
            }
            if !cdc_enabled {
                try_where(&runtime, &mut client, schema, table, query)?;
            }
            outcome.report.checked_streams += 1;
        }
        if cdc_enabled {
            let mut session = crate::cdc::ClientSession {
                runtime: &runtime,
                client: &mut client,
            };
            crate::cdc::require_snapshot_isolation(&mut session)?;
            for selected in &context.selected_streams {
                if selected.source_mode != SourceSyncMode::Incremental {
                    continue;
                }
                let query = plan
                    .get(selected.source_index)
                    .ok_or(ExecutionError::Configuration)?;
                let schema = query["schema"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?;
                let table = query["table"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?;
                crate::cdc::require_tracked_table(&mut session, schema, table)?;
            }
        }
        return Ok(outcome);
    }

    if matches!(context.mode, Mode::Discover) {
        if dynamic_catalog || context.selected_streams.is_empty() {
            outcome.discovered_streams =
                crate::cdc::discover_catalog(&runtime, &mut client, cdc_enabled)?;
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
                let discovered = discover_table_schema(&runtime, &mut client, schema, table)?;
                outcome
                    .discovered_schemas
                    .insert(selected.source_index, discovered);
            }
        }
        return Ok(outcome);
    }

    if cdc_enabled {
        let mut session = crate::cdc::ClientSession {
            runtime: &runtime,
            client: &mut client,
        };
        crate::cdc::execute_cdc(&mut session, &mut context, &plan, &mut outcome)?;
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

        let table_sql = format!(
            "{}.{}",
            quote(schema).map_err(|_| ExecutionError::Configuration)?,
            quote(table).map_err(|_| ExecutionError::Configuration)?
        );
        let shown = format!("{schema}.{table}");
        try_where(&runtime, &mut client, schema, table, query)?;
        let condition = row_filter::condition(query);
        if condition.is_some() && committed_cursor.is_some() {
            row_filter::note_resumed(&shown);
        }
        let mut column_type = String::new();
        if incremental {
            let field = cursor_field.ok_or(ExecutionError::Configuration)?;
            let column = cursor_column(&runtime, &mut client, schema, table, field)?;
            check_cursor_column(
                cursor_kind == CursorKind::Datetime,
                column.class(),
                &shown,
                field,
            )?;
            if column.nullable {
                let column_name = quote(field).map_err(|_| ExecutionError::Configuration)?;
                let sql = format!(
                    "SELECT COUNT_BIG(*) FROM {table_sql}{}",
                    row_filter::clause(condition, Some(&format!("{column_name} IS NULL")))
                );
                let rows = runtime.block_on(async {
                    let row = client
                        .query(&sql, &[])
                        .await
                        .map_err(|_| ExecutionError::Http)?
                        .into_row()
                        .await
                        .map_err(|_| ExecutionError::Http)?;
                    row.and_then(|row| row.get::<i64, _>(0))
                        .and_then(|rows| u64::try_from(rows).ok())
                        .ok_or(ExecutionError::Response)
                })?;
                check_cursor_nulls(rows, &shown, field)?;
            }
            column_type = column.data_type;
        }
        // Only the columns the pipeline lists are selected; none listed reads them all.
        let selected_columns = clyote_core::sources::columns::from_plan(query)?;
        let describe = describe_sql(selected_columns.as_deref(), &table_sql)?;
        let read = runtime
            .block_on(describe_read(&mut client, &describe))
            .map_err(|error| match (error, &selected_columns) {
                (ExecutionError::Http, Some(listed)) => {
                    let mut session = crate::cdc::ClientSession {
                        runtime: &runtime,
                        client: &mut client,
                    };
                    crate::cdc::missing_column(&mut session, schema, table, listed)
                        .unwrap_or(ExecutionError::Http)
                }
                (error, _) => error,
            })?;
        let mut sample = TableSample::of(context.mode, context.limits);
        let select_list = table_select(selected_columns.as_deref(), &read, sample.row_limit())?;
        let rows: Vec<Row> = if incremental {
            let cursor_col = quote(cursor_field.ok_or(ExecutionError::Configuration)?)
                .map_err(|_| ExecutionError::Configuration)?;
            match &committed_cursor {
                Some(CursorValue::Integer(n)) => {
                    let sql = format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(condition, Some(&format!("{cursor_col} > @P1")))
                    );
                    runtime.block_on(async {
                        client
                            .query(&sql, &[n])
                            .await
                            .map_err(|_| ExecutionError::Http)?
                            .into_first_result()
                            .await
                            .map_err(|_| ExecutionError::Http)
                    })?
                }
                // The committed instant is taken again: rows that share it may have been
                // written since, and the ones delivered are dropped.
                Some(CursorValue::Datetime(dt)) => {
                    let (bound, value) = time_bound(&column_type, *dt);
                    let sql = format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(condition, Some(&format!("{cursor_col} >= {bound}")))
                    );
                    runtime.block_on(async {
                        client
                            .query(&sql, &[&value.as_str()])
                            .await
                            .map_err(|_| ExecutionError::Http)?
                            .into_first_result()
                            .await
                            .map_err(|_| ExecutionError::Http)
                    })?
                }
                None => {
                    let sql = format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(condition, None)
                    );
                    runtime.block_on(async {
                        client
                            .query(&sql, &[])
                            .await
                            .map_err(|_| ExecutionError::Http)?
                            .into_first_result()
                            .await
                            .map_err(|_| ExecutionError::Http)
                    })?
                }
            }
        } else {
            let sql = format!(
                "SELECT {select_list} FROM {table_sql}{}",
                row_filter::clause(condition, None)
            );
            runtime.block_on(async {
                client
                    .query(&sql, &[])
                    .await
                    .map_err(|_| ExecutionError::Http)?
                    .into_first_result()
                    .await
                    .map_err(|_| ExecutionError::Http)
            })?
        };

        if let Some(row) = rows.first() {
            context.sink.columns(
                selected.source_index,
                row.columns().iter().map(|column| column.name()),
            )?;
        }

        let mut batch: Vec<Value> = Vec::with_capacity(PAGE_ROWS);
        let mut batch_bytes = 0usize;
        let mut max_cursor: Option<CursorValue> = None;
        let mut dates = (incremental && cursor_kind == CursorKind::Datetime).then(|| {
            let committed = match &committed_cursor {
                Some(CursorValue::Datetime(value)) => Some(*value),
                _ => None,
            };
            let delivered = context
                .lease_supervisor
                .as_deref_mut()
                .map(|lease| lease.take_cursor_boundary(selected.source_index))
                .unwrap_or_default();
            context
                .sink
                .date_cursor(selected.source_index, committed, delivered)
        });

        for row in rows {
            if sample.full() {
                outcome.report.note_incomplete_sample(selected.source_index);
                break;
            }
            if records_used >= context.limits.records {
                return Err(ExecutionError::Budget);
            }
            let record = row_to_json(row);
            let record_bytes = serde_json::to_vec(&record)
                .map_err(|_| ExecutionError::Response)?
                .len();
            if record_bytes > context.limits.response_bytes
                || total_bytes.saturating_add(record_bytes) > context.limits.total_bytes
            {
                return Err(ExecutionError::Budget);
            }

            if incremental && let Some(field) = cursor_field {
                let value = record.get(field).ok_or(ExecutionError::Response)?;
                // A row written between the count of NULL rows and this read.
                if value.is_null() {
                    check_cursor_nulls(1, &shown, field)?;
                }
                if let Some(dates) = dates.as_mut() {
                    let at = value
                        .as_str()
                        .and_then(parse_cursor_time)
                        .ok_or(ExecutionError::Response)?;
                    if !dates.admit(at, &record)? {
                        continue;
                    }
                } else {
                    let value = value
                        .as_i64()
                        .map(CursorValue::Integer)
                        .ok_or(ExecutionError::Response)?;
                    if committed_cursor
                        .as_ref()
                        .is_some_and(|lower| !value.follows(lower))
                    {
                        return Err(ExecutionError::Response);
                    }
                    max_cursor = Some(max_cursor.map_or(value.clone(), |prev| prev.max(value)));
                }
            }

            if !batch.is_empty() && batch_bytes.saturating_add(record_bytes) > batch_byte_limit {
                if pages_used >= page_limit {
                    return Err(ExecutionError::Budget);
                }
                check_control(&mut context)?;
                let emitted = batch.len();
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
            context.sink.owned_page(selected.source_index, batch)?;
            outcome.report.records += emitted;
            outcome.report.pages += 1;
            pages_used += 1;
        }

        if let Some(dates) = dates {
            dates.finish(selected.source_index, &mut outcome)?;
        } else if incremental && let Some(CursorValue::Integer(n)) = max_cursor {
            outcome.set_cursor_candidate(
                selected.source_index,
                CursorStateKind::Incrementing,
                json!(n),
            )?;
        }
    }

    Ok(outcome)
}

/// What the cursor column of a table is, as `INFORMATION_SCHEMA` says.
struct CursorColumnFacts {
    /// Empty when the table has no such column.
    data_type: String,
    nullable: bool,
}

impl CursorColumnFacts {
    fn class(&self) -> CursorColumn {
        cursor_column_class(&self.data_type)
    }
}

/// `timestamp`, the other name of `rowversion`, is a version number and not a time.
fn cursor_column_class(data_type: &str) -> CursorColumn {
    match data_type {
        "tinyint" | "smallint" | "int" | "bigint" => CursorColumn::Integer,
        "date" | "datetime" | "datetime2" | "smalldatetime" | "datetimeoffset" => {
            CursorColumn::Time
        }
        _ => CursorColumn::Other,
    }
}

/// The SQL of a date or time bound and the text of its parameter. The parameter is converted to
/// the column's own type, never the column, so that an index on it is used. A time without a
/// zone is UTC, as the records carry it.
fn time_bound(data_type: &str, at: DateTime<Utc>) -> (&'static str, String) {
    let naive = || at.naive_utc().format("%Y-%m-%dT%H:%M:%S%.6f").to_string();
    match data_type {
        "date" => ("CAST(@P1 AS date)", at.format("%Y-%m-%d").to_string()),
        "datetimeoffset" => (
            "CAST(@P1 AS datetimeoffset(7))",
            at.to_rfc3339_opts(SecondsFormat::Micros, true),
        ),
        // Their literals take three fraction digits at most: read it as datetime2 first.
        "datetime" => ("CAST(CAST(@P1 AS datetime2(7)) AS datetime)", naive()),
        "smalldatetime" => ("CAST(CAST(@P1 AS datetime2(7)) AS smalldatetime)", naive()),
        _ => ("CAST(@P1 AS datetime2(7))", naive()),
    }
}

/// Try the stream's `where` on no row, so a column or a value the server refuses stops here.
fn try_where(
    runtime: &tokio::runtime::Runtime,
    client: &mut Client<tokio_util::compat::Compat<TcpStream>>,
    schema: &str,
    table: &str,
    query: &Value,
) -> Result<(), ExecutionError> {
    let Some(condition) = row_filter::condition(query) else {
        return Ok(());
    };
    let sql = format!(
        "SELECT TOP (0) 1 AS kept FROM {}.{}{}",
        quote(schema).map_err(|_| ExecutionError::Configuration)?,
        quote(table).map_err(|_| ExecutionError::Configuration)?,
        row_filter::clause(Some(condition), None)
    );
    runtime
        .block_on(async { client.simple_query(sql).await?.into_results().await })
        .map(drop)
        .map_err(|error| match error {
            tiberius::error::Error::Server(_) => row_filter::refused(&format!("{schema}.{table}")),
            _ => ExecutionError::Http,
        })
}

fn cursor_column(
    runtime: &tokio::runtime::Runtime,
    client: &mut Client<tokio_util::compat::Compat<TcpStream>>,
    schema: &str,
    table: &str,
    field: &str,
) -> Result<CursorColumnFacts, ExecutionError> {
    let row: Option<Row> = runtime.block_on(async {
        client
            .query(
                "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE \
                 FROM INFORMATION_SCHEMA.COLUMNS \
                 WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2 AND COLUMN_NAME = @P3",
                &[&schema, &table, &field],
            )
            .await
            .map_err(|_| ExecutionError::Http)?
            .into_row()
            .await
            .map_err(|_| ExecutionError::Http)
    })?;
    // The server matches a column name whatever its case; a record carries its spelling.
    let found = row
        .as_ref()
        .filter(|row| row.get::<&str, _>(0) == Some(field));
    Ok(CursorColumnFacts {
        data_type: found
            .and_then(|row| row.get::<&str, _>(1))
            .unwrap_or_default()
            .to_ascii_lowercase(),
        nullable: found
            .and_then(|row| row.get::<&str, _>(2))
            .is_some_and(|nullable| nullable.eq_ignore_ascii_case("YES")),
    })
}

fn discover_table_schema(
    runtime: &tokio::runtime::Runtime,
    client: &mut Client<tokio_util::compat::Compat<TcpStream>>,
    schema: &str,
    table: &str,
) -> Result<Value, ExecutionError> {
    let rows: Vec<Row> = runtime.block_on(async {
        client
            .query(
                "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE \
                 FROM INFORMATION_SCHEMA.COLUMNS \
                 WHERE TABLE_SCHEMA = @P1 AND TABLE_NAME = @P2 \
                 ORDER BY ORDINAL_POSITION",
                &[&schema, &table],
            )
            .await
            .map_err(|_| ExecutionError::Http)?
            .into_first_result()
            .await
            .map_err(|_| ExecutionError::Http)
    })?;
    if rows.is_empty() {
        return Err(ExecutionError::Response);
    }
    let mut props = Map::new();
    let mut required = Vec::new();
    for row in rows {
        let name = row
            .get::<&str, _>(0)
            .ok_or(ExecutionError::Response)?
            .to_owned();
        let data_type = row.get::<&str, _>(1).ok_or(ExecutionError::Response)?;
        let is_nullable = row.get::<&str, _>(2).unwrap_or("YES");
        let nullable = is_nullable.eq_ignore_ascii_case("YES");
        let (json_type, format) = mssql_type_to_json_schema(data_type);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mssql_source_compiles_with_password_or_token_and_refuses_invalid_auth() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "mssql",
            "streams": [{
                "name": "orders",
                "schema": "sales",
                "primary_key": ["id"],
                "cursor_field": "id",
                "cursor_kind": "incrementing"
            }]
        });
        let missing_auth = json!({
            "config": { "host": "127.0.0.1", "database": "app", "username": "sa" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let err = compile_document(&doc, &missing_auth).expect_err("must require password secret");
        assert_eq!(err.code, "CLY-MSSQL-AUTH-INVALID");

        let valid_password = json!({
            "config": {
                "host": "127.0.0.1",
                "port": 1433,
                "database": "app",
                "username": "sa",
                "ssl_mode": "disable"
            },
            "secrets": { "password": "env:MSSQL_PASSWORD" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let plan = compile_document(&doc, &valid_password).expect("valid password auth");
        assert_eq!(plan.streams[0].namespace.as_deref(), Some("sales"));
        assert_eq!(
            plan.streams[0].cursor_kind,
            Some(SourceCursorKind::Incrementing)
        );

        let valid_token = json!({
            "config": { "host": "sql.example.net", "database": "app" },
            "secrets": { "access_token": "env:MSSQL_TOKEN" },
            "streams": [{ "name": "orders", "sync_mode": "full_refresh" }]
        });
        assert!(compile_document(&doc, &valid_token).is_ok());
    }

    #[test]
    fn listed_columns_are_validated_offline_and_reach_the_plan() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "mssql",
            "streams": [{
                "name": "orders",
                "schema": "sales",
                "primary_key": ["id"],
                "cursor_field": "updated_at",
                "cursor_kind": "datetime",
                "json_schema": {"type": "object", "properties": {
                    "id": {"type": "integer"},
                    "updated_at": {"type": "string"},
                    "email": {"type": "string"}
                }}
            }]
        });
        let pipeline = |columns: Value| {
            json!({
                "config": {
                    "host": "127.0.0.1", "port": 1433, "database": "app",
                    "username": "sa", "ssl_mode": "disable"
                },
                "secrets": { "password": "env:MSSQL_PASSWORD" },
                "streams": [{ "name": "orders", "sync_mode": "incremental", "columns": columns }]
            })
        };
        let plan = compile_document(&doc, &pipeline(json!(["id", "updated_at"]))).unwrap();
        assert_eq!(
            plan.adapter_plan["queries"][0]["columns"],
            json!(["id", "updated_at"])
        );
        for (columns, code) in [
            (json!(["id", "updated_at", "nope"]), "CLY-COLUMNS-UNKNOWN"),
            (json!(["updated_at"]), "CLY-COLUMNS-KEY-OMITTED"),
            (json!([]), "CLY-COLUMNS-INVALID"),
        ] {
            assert_eq!(
                compile_document(&doc, &pipeline(columns)).unwrap_err().code,
                code
            );
        }
        assert_eq!(select_sql(None, None, &[]).unwrap(), "*");
        assert_eq!(select_sql(None, Some("t"), &[]).unwrap(), "t.*");
        assert_eq!(
            select_sql(Some(&["id".to_owned(), "name".to_owned()]), Some("t"), &[]).unwrap(),
            "t.[id], t.[name]"
        );
    }

    #[test]
    fn a_read_that_holds_money_names_every_column_and_casts_it() {
        let plain = [("id".to_owned(), None), ("name".to_owned(), None)];
        assert_eq!(select_sql(None, None, &plain).unwrap(), "*");
        let priced = [
            ("id".to_owned(), None),
            ("unit price".to_owned(), Some("decimal(19,4)")),
            ("fee".to_owned(), Some("decimal(10,4)")),
        ];
        assert_eq!(
            select_sql(None, None, &priced).unwrap(),
            "[id], CAST([unit price] AS decimal(19,4)) AS [unit price], \
             CAST([fee] AS decimal(10,4)) AS [fee]"
        );
        assert_eq!(
            select_sql(None, Some("t"), &priced[..2]).unwrap(),
            "t.[id], CAST(t.[unit price] AS decimal(19,4)) AS [unit price]"
        );
        assert_eq!(
            describe_sql(None, "[dbo].[orders]").unwrap(),
            "SELECT TOP (0) * FROM [dbo].[orders]"
        );
        // A sample asks for one row more than it takes, and never for the whole table.
        assert_eq!(
            table_select(None, &plain, Some(513)).unwrap(),
            "TOP (513) *"
        );
        assert_eq!(table_select(None, &plain, None).unwrap(), "*");
    }

    #[test]
    fn a_date_bound_is_converted_to_the_type_of_its_column() {
        // `timestamp` is the other name of rowversion.
        for data_type in ["timestamp", "rowversion", "time", "nvarchar", ""] {
            assert_eq!(cursor_column_class(data_type), CursorColumn::Other);
        }
        let at = parse_cursor_time("2026-12-22T10:00:00.123456Z").unwrap();
        assert_eq!(
            time_bound("datetime2", at),
            (
                "CAST(@P1 AS datetime2(7))",
                "2026-12-22T10:00:00.123456".to_owned()
            )
        );
        assert_eq!(
            time_bound("datetime", at).0,
            "CAST(CAST(@P1 AS datetime2(7)) AS datetime)"
        );
        assert_eq!(
            time_bound("datetimeoffset", at),
            (
                "CAST(@P1 AS datetimeoffset(7))",
                "2026-12-22T10:00:00.123456Z".to_owned()
            )
        );
        assert_eq!(
            time_bound("date", at),
            ("CAST(@P1 AS date)", "2026-12-22".to_owned())
        );
    }
}
