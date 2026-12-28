//! Bounded native MySQL source-family adapter (`kind: mysql`).
//!
//! Reads tables from a MySQL server over the MySQL wire protocol (`mysql_async`)
//! with TLS verification enabled by default, full-refresh and incremental
//! (integer or datetime cursor) extraction, schema discovery via
//! `information_schema.columns`, and bounded resource limits.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use base64::Engine;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use clyote_core::commit::{CursorStateKind, SourceSyncMode};
use clyote_core::execution::{
    CursorColumn, ExecutionError, ExecutionOutcome, Mode, NullReason, RowNulls, SyncMode,
    check_cursor_column, check_cursor_nulls, parse_cursor_time,
};
use clyote_core::postgres_contract::{CursorKind, CursorValue, parse_datetime, valid_identifier};
use clyote_core::sources::row_filter;
use clyote_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition, TableSample,
};
use mysql_async::prelude::Queryable;
use mysql_async::{Conn, Opts, OptsBuilder, Row, Value as MysqlValue};
use serde_json::{Map, Value, json};

use crate::sql;

const SOURCE_TYPE: &str = "mysql";
const PAGE_ROWS: usize = 512;
const MAX_STREAMS: usize = 256;

pub struct MysqlSource;

pub fn register_source() -> Result<bool, sources::RegistrationError> {
    sources::register(std::sync::Arc::new(MysqlSource))
}

impl SourceAdapter for MysqlSource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
    }

    fn login_secret(
        &self,
        _config: &serde_json::Map<String, serde_json::Value>,
        _given: &dyn Fn(&str) -> bool,
    ) -> Option<&'static str> {
        Some("password")
    }

    fn record_shape(&self) -> clyote_core::sources::RecordShape {
        clyote_core::sources::RecordShape::Table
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
                "required": ["host", "database", "username"],
                "properties": {
                    "host": { "type": "string", "minLength": 1, "maxLength": 253 },
                    "port": { "type": "integer", "minimum": 1, "maximum": 65535, "default": 3306 },
                    "database": { "type": "string", "minLength": 1, "maxLength": 64 },
                    "username": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "password": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Supply using source.secrets.password."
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
                        "description": "`standard` reads tables via snapshot/cursor; `cdc` streams row changes from MySQL binlog. `cdc` needs binlog_format ROW, binlog_row_image FULL and an empty binlog_row_value_options, and the first read takes a short global read lock (RELOAD or FLUSH_TABLES privilege) to pair the snapshot with its binlog coordinate. Delivery is at-least-once."
                    },
                    "server_id": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 4_294_967_295_u64,
                        "default": 1001,
                        "description": "Unique replica server_id used when replication_method is cdc."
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
                "CLY-MYSQL-CONFIG-INVALID",
                "pipeline",
                "/config",
                "Pipeline requires a MySQL config object.",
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
            "CLY-MYSQL-SSL-MODE-INVALID",
            "pipeline",
            "/config/ssl_mode",
            "ssl_mode must be verify-full or disable.",
        ));
    }
    let has_password_ref = pipeline
        .get("secrets")
        .and_then(Value::as_object)
        .and_then(|refs| refs.get("password"))
        .and_then(Value::as_str)
        .is_some_and(|reference| !reference.trim().is_empty());
    if !has_password_ref {
        return Err(diag(
            "CLY-MYSQL-PASSWORD-REFERENCE-MISSING",
            "pipeline",
            "/secrets/password",
            "MySQL password must be supplied through source.secrets.password.",
        ));
    }
    let database = config
        .get("database")
        .and_then(Value::as_str)
        .filter(|db| sql::valid_identifier(db))
        .ok_or_else(|| {
            diag(
                "CLY-MYSQL-IDENTIFIER-INVALID",
                "pipeline",
                "/config/database",
                "MySQL database name must be a valid identifier.",
            )
        })?;

    reject_unknown(
        document,
        &["api_version", "kind", "streams"],
        "source",
        "",
        "CLY-MYSQL-SOURCE-INVALID",
    )?;
    if let Some(api_version) = document.get("api_version")
        && api_version.as_str() != Some(clyote_core::product::document::API_VERSION)
    {
        return Err(diag(
            "CLY-MYSQL-SOURCE-INVALID",
            "source",
            "/api_version",
            "Source api_version must be clyote/v1.",
        ));
    }
    if document.get("kind").and_then(Value::as_str) != Some(SOURCE_TYPE) {
        return Err(diag(
            "CLY-MYSQL-SOURCE-INVALID",
            "source",
            "/kind",
            "Source kind must be mysql.",
        ));
    }
    let cdc_enabled = config.get("replication_method").and_then(Value::as_str) == Some("cdc");
    if document.get("streams").is_none() {
        return crate::cdc::compile_dynamic_document(pipeline, database, cdc_enabled);
    }
    let definitions = document
        .get("streams")
        .and_then(Value::as_array)
        .filter(|s| !s.is_empty() && s.len() <= MAX_STREAMS)
        .ok_or_else(|| {
            diag(
                "CLY-MYSQL-STREAMS-INVALID",
                "source",
                "/streams",
                "MySQL source must define between 1 and 256 streams.",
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
                "table",
                "primary_key",
                "cursor_field",
                "cursor_kind",
                "json_schema",
            ],
            "source",
            &path,
            "CLY-MYSQL-STREAM-INVALID",
        )?;
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                diag(
                    "CLY-MYSQL-STREAM-INVALID",
                    "source",
                    format!("{path}/name"),
                    "Stream name must be a non-empty string.",
                )
            })?;
        if !valid_identifier(name) {
            return Err(diag(
                "CLY-MYSQL-IDENTIFIER-INVALID",
                "source",
                format!("{path}/name"),
                "Stream name must be a safe SQL identifier.",
            ));
        }
        if !names.insert(name.to_owned()) {
            return Err(diag(
                "CLY-MYSQL-STREAM-DUPLICATE",
                "source",
                format!("{path}/name"),
                "Duplicate MySQL stream name.",
            ));
        }
        let table = match item.get("table") {
            None => name,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "CLY-MYSQL-STREAM-INVALID",
                    "source",
                    format!("{path}/table"),
                    "Stream table must be a string.",
                )
            })?,
        };
        if !valid_identifier(table) {
            return Err(diag(
                "CLY-MYSQL-IDENTIFIER-INVALID",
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
                    "CLY-MYSQL-SCHEMA-INVALID",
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
            namespace: Some(database.to_owned()),
            json_schema: json_schema.clone(),
            supported_sync_modes,
            primary_key,
            cursor_field: cursor_field.clone(),
            cursor_kind: stream_kind,
            partitioned_cursor_state: false,
        });
        query_plans.push(json!({
            "name": name,
            "database": database,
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
                "CLY-MYSQL-PRIMARY-KEY-INVALID",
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
                    "CLY-MYSQL-PRIMARY-KEY-INVALID",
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
                "CLY-MYSQL-CURSOR-INVALID",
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
            "CLY-MYSQL-CURSOR-KIND-INVALID",
            "source",
            format!("{stream_path}/cursor_kind"),
            "cursor_kind requires cursor_field.",
        )),
        (Some(v), true) => match v.as_str() {
            Some("incrementing") => Ok(Some(CursorKind::Incrementing)),
            Some("datetime") => Ok(Some(CursorKind::Datetime)),
            _ => Err(diag(
                "CLY-MYSQL-CURSOR-KIND-INVALID",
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
            "CLY-MYSQL-SELECTION-INVALID",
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
                "CLY-MYSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream must have a string name.",
            )
        })?;
        let source_index = streams.iter().position(|s| s.name == name).ok_or_else(|| {
            diag(
                "CLY-MYSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream is not declared in the MySQL manifest.",
            )
        })?;
        if !seen.insert(source_index) {
            return Err(diag(
                "CLY-MYSQL-SELECTION-INVALID",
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
                        "CLY-MYSQL-SELECTION-INVALID",
                        "pipeline",
                        format!("{path}/sync_mode"),
                        "Incremental sync_mode requires cursor_field on the stream.",
                    ));
                }
                SyncMode::Incremental
            }
            Some(_) => {
                return Err(diag(
                    "CLY-MYSQL-SELECTION-INVALID",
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

fn build_opts(config: &Map<String, Value>, password: String) -> Result<Opts, ExecutionError> {
    let host = config
        .get("host")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?;
    let port = config
        .get("port")
        .and_then(Value::as_u64)
        .and_then(|p| u16::try_from(p).ok())
        .unwrap_or(3306);
    let database = config
        .get("database")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?;
    let username = config
        .get("username")
        .and_then(Value::as_str)
        .ok_or(ExecutionError::Configuration)?;
    let ssl_mode = config
        .get("ssl_mode")
        .and_then(Value::as_str)
        .unwrap_or("verify-full");
    let use_tls = match ssl_mode {
        "verify-full" => true,
        "disable" => false,
        _ => return Err(ExecutionError::Configuration),
    };
    Ok(OptsBuilder::default()
        .ip_or_hostname(host)
        .tcp_port(port)
        .db_name(Some(database))
        .user(Some(username))
        .pass(Some(password))
        .prefer_socket(false)
        .stmt_cache_size(0)
        // The server renders a TIMESTAMP in the session's zone; records carry UTC.
        .init(vec!["SET time_zone = '+00:00'"])
        .ssl_opts(use_tls.then(crate::config::tls_options))
        .into())
}

fn execute(mut context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
    let plan = context
        .adapter_plan
        .and_then(|v| v.get("queries"))
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?
        .clone();

    check_control(&mut context)?;
    let connect_timeout = Duration::from_secs(
        context
            .config
            .get("connect_timeout_seconds")
            .and_then(Value::as_u64)
            .unwrap_or(10),
    );
    let password_ref = context
        .secret_references
        .get("password")
        .ok_or(ExecutionError::Secret)?;
    let secret = context.secrets.access(password_ref, connect_timeout)?;
    let mut secret_pins = BTreeMap::new();
    if !secret.version.is_empty() {
        secret_pins.insert("password".to_owned(), secret.version);
    }
    if let Some(lease) = context.lease_supervisor.as_deref_mut()
        && !secret_pins.is_empty()
    {
        lease.record_secret_versions(&secret_pins, context.clock.now())?;
    }

    let options = build_opts(context.config, secret.value)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| ExecutionError::Http)?;
    let mut connection = runtime
        .block_on(async { tokio::time::timeout(connect_timeout, Conn::new(options.clone())).await })
        .map_err(|_| ExecutionError::Deadline)?
        .map_err(|_| ExecutionError::Http)?;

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
    // A `where` only chooses rows, and the session that runs it cannot write either.
    if row_filter::in_use(&plan) {
        runtime
            .block_on(connection.query_drop("SET SESSION TRANSACTION READ ONLY"))
            .map_err(|_| ExecutionError::Http)?;
    }

    if matches!(context.mode, Mode::Check) {
        for selected in &context.selected_streams {
            let query = plan
                .get(selected.source_index)
                .ok_or(ExecutionError::Configuration)?;
            let database = query["database"]
                .as_str()
                .ok_or(ExecutionError::Configuration)?;
            let table = query["table"]
                .as_str()
                .ok_or(ExecutionError::Configuration)?;
            let count: Option<u64> = runtime
                .block_on(connection.exec_first(
                    "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                    (database, table),
                ))
                .map_err(|_| ExecutionError::Http)?;
            // Change capture says which table it is and what to do, in `check_cdc`.
            if count.unwrap_or(0) == 0 && !cdc_enabled {
                return Err(ExecutionError::Response);
            }
            if !cdc_enabled
                && selected.source_mode == SourceSyncMode::Incremental
                && let Some(field) = query.get("cursor_field").and_then(Value::as_str)
            {
                let datetime = query["cursor_kind"].as_str() == Some("datetime");
                let column = cursor_column(&runtime, &mut connection, database, table, field)?;
                let shown = format!("{database}.{table}");
                check_cursor_column(datetime, column.class, &shown, field)?;
            }
            if !cdc_enabled {
                try_where(&runtime, &mut connection, database, table, query)?;
            }
            outcome.report.checked_streams += 1;
        }
        if cdc_enabled {
            let checked = check_cdc(&runtime, &mut connection, &context.selected_streams, &plan);
            let _ = runtime.block_on(connection.disconnect());
            checked?;
            return Ok(outcome);
        }
        let _ = runtime.block_on(connection.disconnect());
        return Ok(outcome);
    }

    if matches!(context.mode, Mode::Discover) {
        if dynamic_catalog || context.selected_streams.is_empty() {
            let database = context
                .config
                .get("database")
                .and_then(Value::as_str)
                .ok_or(ExecutionError::Configuration)?;
            outcome.discovered_streams =
                crate::cdc::discover_catalog(&runtime, &mut connection, database, cdc_enabled)?;
        } else {
            for selected in &context.selected_streams {
                let query = plan
                    .get(selected.source_index)
                    .ok_or(ExecutionError::Configuration)?;
                let database = query["database"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?;
                let table = query["table"]
                    .as_str()
                    .ok_or(ExecutionError::Configuration)?;
                let discovered = discover_table_schema(&runtime, &mut connection, database, table)?;
                outcome
                    .discovered_schemas
                    .insert(selected.source_index, discovered);
            }
        }
        let _ = runtime.block_on(connection.disconnect());
        return Ok(outcome);
    }

    if cdc_enabled {
        let server_id = context
            .config
            .get("server_id")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
            .unwrap_or(1001);
        let executed = crate::cdc::execute_cdc(
            &runtime,
            options,
            &mut connection,
            &mut context,
            &plan,
            server_id,
            &mut outcome,
        );
        // The connection closes on failure too, so no snapshot transaction or lock outlives it.
        let _ = runtime.block_on(connection.disconnect());
        executed?;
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
        let database = query["database"]
            .as_str()
            .filter(|s| sql::valid_identifier(s))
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

        let table_sql = format!("{}.{}", sql::quote(database), sql::quote(table));
        let shown = format!("{database}.{table}");
        try_where(&runtime, &mut connection, database, table, query)?;
        let condition = row_filter::condition(query);
        if condition.is_some() && committed_cursor.is_some() {
            row_filter::note_resumed(&shown);
        }
        let mut date_column = false;
        if incremental {
            let field = cursor_field.ok_or(ExecutionError::Configuration)?;
            let column = cursor_column(&runtime, &mut connection, database, table, field)?;
            check_cursor_column(
                cursor_kind == CursorKind::Datetime,
                column.class,
                &shown,
                field,
            )?;
            if column.nullable {
                let rows: Option<u64> = runtime
                    .block_on(connection.query_first(format!(
                        "SELECT COUNT(*) FROM {table_sql}{}",
                        row_filter::clause(
                            condition,
                            Some(&format!("{} IS NULL", sql::quote(field)))
                        )
                    )))
                    .map_err(|_| ExecutionError::Http)?;
                check_cursor_nulls(rows.unwrap_or(0), &shown, field)?;
            }
            date_column = column.date;
        }
        // Only the columns the pipeline lists are selected; none listed reads them all.
        let selected_columns = clyote_core::sources::columns::from_plan(query)?;
        let select_list =
            clyote_core::sources::columns::select_list(selected_columns.as_deref(), &sql::quote);
        let (query_sql, params): (String, Vec<MysqlValue>) = if incremental {
            let cursor_col = sql::quote(cursor_field.ok_or(ExecutionError::Configuration)?);
            match &committed_cursor {
                Some(CursorValue::Integer(n)) => (
                    format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(condition, Some(&format!("{cursor_col} > ?")))
                    ),
                    vec![MysqlValue::Int(*n)],
                ),
                // The committed instant is taken again: rows that share it may have been
                // written since, and the ones delivered are dropped.
                Some(CursorValue::Datetime(dt)) => (
                    format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(condition, Some(&format!("{cursor_col} >= ?")))
                    ),
                    vec![MysqlValue::Bytes(time_bound(*dt, date_column).into_bytes())],
                ),
                None => (
                    format!(
                        "SELECT {select_list} FROM {table_sql}{} ORDER BY {cursor_col} ASC",
                        row_filter::clause(condition, None)
                    ),
                    Vec::new(),
                ),
            }
        } else {
            (
                format!(
                    "SELECT {select_list} FROM {table_sql}{}",
                    row_filter::clause(condition, None)
                ),
                Vec::new(),
            )
        };

        let mut sample = TableSample::of(context.mode, context.limits);
        let query_sql = match sample.row_limit() {
            Some(rows) => format!("{query_sql} LIMIT {rows}"),
            None => query_sql,
        };

        let read: mysql_async::Result<Vec<Row>> =
            runtime.block_on(connection.exec(&query_sql, params));
        let rows: Vec<Row> = read.map_err(|error| {
            // 1054: a column the statement names is none of the table's.
            let unknown =
                matches!(&error, mysql_async::Error::Server(server) if server.code == 1054);
            selected_columns
                .as_deref()
                .filter(|_| unknown)
                .and_then(|listed| {
                    let mut session = crate::cdc::ConnSession {
                        runtime: &runtime,
                        connection: &mut connection,
                    };
                    crate::cdc::missing_column(&mut session, database, table, listed)
                })
                .unwrap_or(ExecutionError::Http)
        })?;
        if let Some(row) = rows.first() {
            context.sink.columns(
                selected.source_index,
                row.columns_ref()
                    .iter()
                    .map(|column| column.name_str().into_owned()),
            )?;
        }

        let mut batch: Vec<Value> = Vec::with_capacity(PAGE_ROWS);
        let mut nulls = Vec::new();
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
                let _ = runtime.block_on(connection.disconnect());
                return Err(ExecutionError::Budget);
            }
            let (record, nulled) = row_to_json(&row);
            let record_bytes = serde_json::to_vec(&record)
                .map_err(|_| ExecutionError::Response)?
                .len();
            if record_bytes > context.limits.response_bytes
                || total_bytes.saturating_add(record_bytes) > context.limits.total_bytes
            {
                let _ = runtime.block_on(connection.disconnect());
                return Err(ExecutionError::Budget);
            }

            if incremental && let Some(field) = cursor_field {
                let value = record.get(field).ok_or(ExecutionError::Response)?;
                // A row written since the count of NULL rows, or a zero date.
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
                        let _ = runtime.block_on(connection.disconnect());
                        return Err(ExecutionError::Response);
                    }
                    max_cursor = Some(max_cursor.map_or(value.clone(), |prev| prev.max(value)));
                }
            }

            if !batch.is_empty() && batch_bytes.saturating_add(record_bytes) > batch_byte_limit {
                if pages_used >= page_limit {
                    let _ = runtime.block_on(connection.disconnect());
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
            note_nulled(&mut nulls, batch.len(), nulled);
            batch.push(record);
            records_used += 1;
            total_bytes += record_bytes;
            batch_bytes += record_bytes;

            if batch.len() == PAGE_ROWS || batch_bytes >= batch_byte_limit {
                if pages_used >= page_limit {
                    let _ = runtime.block_on(connection.disconnect());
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
                let _ = runtime.block_on(connection.disconnect());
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

    let _ = runtime.block_on(connection.disconnect());
    Ok(outcome)
}

/// Try the stream's `where` on no row, so a column or a value the server refuses stops here.
fn try_where(
    runtime: &tokio::runtime::Runtime,
    connection: &mut Conn,
    database: &str,
    table: &str,
    query: &Value,
) -> Result<(), ExecutionError> {
    let Some(condition) = row_filter::condition(query) else {
        return Ok(());
    };
    let sql = format!(
        "SELECT 1 FROM {}.{}{} LIMIT 0",
        sql::quote(database),
        sql::quote(table),
        row_filter::clause(Some(condition), None)
    );
    runtime
        .block_on(connection.query_drop(sql))
        .map_err(|error| match error {
            mysql_async::Error::Server(_) => row_filter::refused(&format!("{database}.{table}")),
            _ => ExecutionError::Http,
        })
}

/// What the cursor column of a table is, as `information_schema` says.
struct CursorColumnFacts {
    class: CursorColumn,
    nullable: bool,
    /// A `DATE`, whose bound is written without a time.
    date: bool,
}

fn cursor_column_class(data_type: &str) -> CursorColumn {
    match data_type.to_ascii_lowercase().as_str() {
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "year" => {
            CursorColumn::Integer
        }
        "date" | "datetime" | "timestamp" => CursorColumn::Time,
        _ => CursorColumn::Other,
    }
}

/// The text a date or time bound is compared as. The session reads and writes UTC.
fn time_bound(at: DateTime<Utc>, date: bool) -> String {
    let format = if date {
        "%Y-%m-%d"
    } else {
        "%Y-%m-%d %H:%M:%S%.6f"
    };
    at.naive_utc().format(format).to_string()
}

fn cursor_column(
    runtime: &tokio::runtime::Runtime,
    connection: &mut Conn,
    database: &str,
    table: &str,
    field: &str,
) -> Result<CursorColumnFacts, ExecutionError> {
    let found: Option<(String, String, String)> = runtime
        .block_on(connection.exec_first(
            "SELECT column_name, data_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema = ? AND table_name = ? AND column_name = ?",
            (database, table, field),
        ))
        .map_err(|_| ExecutionError::Http)?;
    // MySQL matches a column name whatever its case; a record carries the server's spelling.
    Ok(match found {
        Some((name, data_type, nullable)) if name == field => CursorColumnFacts {
            class: cursor_column_class(&data_type),
            nullable: nullable.eq_ignore_ascii_case("YES"),
            date: data_type.eq_ignore_ascii_case("date"),
        },
        _ => CursorColumnFacts {
            class: CursorColumn::Other,
            nullable: false,
            date: false,
        },
    })
}

fn discover_table_schema(
    runtime: &tokio::runtime::Runtime,
    connection: &mut Conn,
    database: &str,
    table: &str,
) -> Result<Value, ExecutionError> {
    let rows: Vec<(String, String, String, String)> = runtime
        .block_on(connection.exec(
            "SELECT column_name, data_type, column_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema = ? AND table_name = ? \
             ORDER BY ordinal_position",
            (database, table),
        ))
        .map_err(|_| ExecutionError::Http)?;
    if rows.is_empty() {
        return Err(ExecutionError::Response);
    }
    let mut props = Map::new();
    let mut required = Vec::new();
    for (name, data_type, column_type, is_nullable) in rows {
        let nullable = is_nullable.eq_ignore_ascii_case("YES");
        let (json_type, format) = mysql_type_to_json_schema(&data_type, &column_type);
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

pub(crate) fn mysql_type_to_json_schema(
    data_type: &str,
    column_type: &str,
) -> (&'static str, Option<&'static str>) {
    let lower = data_type.to_ascii_lowercase();
    if column_type.eq_ignore_ascii_case("tinyint(1)") || column_type.eq_ignore_ascii_case("bit(1)")
    {
        ("boolean", None)
    } else if matches!(
        lower.as_str(),
        "tinyint" | "smallint" | "mediumint" | "int" | "integer" | "bigint" | "year" | "bit"
    ) {
        ("integer", None)
    } else if matches!(
        lower.as_str(),
        "float" | "double" | "decimal" | "numeric" | "real"
    ) {
        ("number", None)
    } else if lower == "date" {
        ("string", Some("date"))
    } else if matches!(lower.as_str(), "datetime" | "timestamp") {
        ("string", Some("date-time"))
    } else {
        ("string", None)
    }
}

/// A row as a JSON object, and the columns written as null although the server sent a value: a
/// zero date, or one that no calendar has.
pub(crate) fn row_to_json(row: &Row) -> (Value, Vec<String>) {
    let mut obj = Map::with_capacity(row.len());
    let mut nulled = Vec::new();
    for (idx, col) in row.columns_ref().iter().enumerate() {
        let name = col.name_str().into_owned();
        let sent = row.as_ref(idx);
        let val = sent.map_or(Value::Null, |v| mysql_value_to_json(v, col));
        if val.is_null() && matches!(sent, Some(MysqlValue::Date(..))) {
            nulled.push(name.clone());
        }
        obj.insert(name, val);
    }
    (Value::Object(obj), nulled)
}

/// Notes the values written as null here ([`row_to_json`]) in the row at `row` of the next page.
pub(crate) fn note_nulled(nulls: &mut Vec<(usize, RowNulls)>, row: usize, fields: Vec<String>) {
    if !fields.is_empty() {
        nulls.push((row, RowNulls::of(fields, NullReason::InvalidDate)));
    }
}

/// A `bit` column: `bit(1)` is a boolean, a wider one the number its bytes spell.
pub(crate) fn bit_value(bytes: &[u8], single: bool) -> Value {
    let number = bytes
        .iter()
        .fold(0u64, |number, byte| (number << 8) | u64::from(*byte));
    if single {
        Value::Bool(number != 0)
    } else {
        json!(number)
    }
}

fn mysql_value_to_json(value: &MysqlValue, col: &mysql_async::Column) -> Value {
    match value {
        MysqlValue::NULL => Value::Null,
        MysqlValue::Int(n) => {
            if col.column_type() == mysql_async::consts::ColumnType::MYSQL_TYPE_TINY
                && col.column_length() == 1
            {
                Value::Bool(*n != 0)
            } else {
                json!(*n)
            }
        }
        MysqlValue::UInt(n) => json!(*n),
        MysqlValue::Float(f) => {
            serde_json::Number::from_f64(f64::from(*f)).map_or(Value::Null, Value::Number)
        }
        MysqlValue::Double(f) => {
            serde_json::Number::from_f64(*f).map_or(Value::Null, Value::Number)
        }
        MysqlValue::Bytes(bytes) => {
            use mysql_async::consts::{ColumnFlags, ColumnType};
            match col.column_type() {
                ColumnType::MYSQL_TYPE_BIT => bit_value(bytes, col.column_length() == 1),
                // `binary` and `varbinary` come as strings of the binary character set, which
                // an `enum` or a `set` can have too.
                ColumnType::MYSQL_TYPE_STRING
                | ColumnType::MYSQL_TYPE_VAR_STRING
                | ColumnType::MYSQL_TYPE_VARCHAR
                    if col.character_set() == 63
                        && !col
                            .flags()
                            .intersects(ColumnFlags::ENUM_FLAG | ColumnFlags::SET_FLAG) =>
                {
                    Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
                }
                ColumnType::MYSQL_TYPE_GEOMETRY => {
                    Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
                }
                ColumnType::MYSQL_TYPE_JSON => serde_json::from_slice(bytes)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(bytes).into_owned())),
                ColumnType::MYSQL_TYPE_NEWDECIMAL | ColumnType::MYSQL_TYPE_DECIMAL => {
                    exact_decimal(bytes)
                }
                ColumnType::MYSQL_TYPE_TINY_BLOB
                | ColumnType::MYSQL_TYPE_MEDIUM_BLOB
                | ColumnType::MYSQL_TYPE_LONG_BLOB
                | ColumnType::MYSQL_TYPE_BLOB
                    if col.character_set() == 63 =>
                {
                    Value::String(base64::engine::general_purpose::STANDARD.encode(bytes))
                }
                _ => Value::String(String::from_utf8_lossy(bytes).into_owned()),
            }
        }
        MysqlValue::Date(y, m, d, hh, mm, ss, us) => {
            let Some(date) = NaiveDate::from_ymd_opt(i32::from(*y), u32::from(*m), u32::from(*d))
            else {
                return Value::Null;
            };
            if col.column_type() == mysql_async::consts::ColumnType::MYSQL_TYPE_DATE {
                Value::String(date.format("%Y-%m-%d").to_string())
            } else if let Some(time) =
                NaiveTime::from_hms_micro_opt(u32::from(*hh), u32::from(*mm), u32::from(*ss), *us)
            {
                let dt = NaiveDateTime::new(date, time).and_utc();
                Value::String(dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
            } else {
                Value::String(date.format("%Y-%m-%d").to_string())
            }
        }
        MysqlValue::Time(neg, days, hh, mm, ss, us) => {
            let sign = if *neg { "-" } else { "" };
            let total_hours = u64::from(*days) * 24 + u64::from(*hh);
            if *us == 0 {
                Value::String(format!("{sign}{total_hours:02}:{mm:02}:{ss:02}"))
            } else {
                Value::String(format!("{sign}{total_hours:02}:{mm:02}:{ss:02}.{us:06}"))
            }
        }
    }
}

/// A decimal as a JSON number with the digits the server sent, which a float would round.
pub(crate) fn exact_decimal(bytes: &[u8]) -> Value {
    let text = String::from_utf8_lossy(bytes);
    // A `ZEROFILL` column pads with zeros, and a JSON number has no leading zero.
    let mut digits: &str = &text;
    while digits.len() > 1 && digits.starts_with('0') && digits.as_bytes()[1].is_ascii_digit() {
        digits = &digits[1..];
    }
    digits
        .parse::<serde_json::Number>()
        .map_or_else(|_| Value::String(text.to_string()), Value::Number)
}

/// The checks of a binlog capture that run before any read: row images, the privileges of the
/// global read lock the snapshot takes and of the binary log, and the storage engine of every
/// selected table.
fn check_cdc(
    runtime: &tokio::runtime::Runtime,
    connection: &mut Conn,
    selected: &[clyote_core::execution::SelectedStreamDescriptor],
    plan: &[Value],
) -> Result<(), ExecutionError> {
    let mut session = crate::cdc::ConnSession {
        runtime,
        connection,
    };
    crate::cdc::require_full_row_images(&mut session)?;
    crate::cdc::require_snapshot_privilege(&mut session)?;
    crate::cdc::require_replication_privileges(&mut session)?;
    for stream in selected {
        let (database, table, listed) = crate::cdc::stream_table(plan, stream.source_index)?;
        crate::cdc::require_captured_table(
            &mut session,
            database,
            table,
            listed.as_deref(),
            stream.source_mode == SourceSyncMode::Incremental,
        )?;
        crate::cdc::require_snapshot_engine(&mut session, database, table)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_decimal_keeps_the_digits_the_server_sent() {
        let column =
            mysql_async::Column::new(mysql_async::consts::ColumnType::MYSQL_TYPE_NEWDECIMAL);
        let read = |text: &str| {
            mysql_value_to_json(&MysqlValue::Bytes(text.as_bytes().to_vec()), &column).to_string()
        };
        let long = "123456789012345678.0123456789";
        assert_eq!(read(long), long);
        assert_eq!(read("-0.10"), "-0.10");
        assert_eq!(read("000012.50"), "12.50");
        assert_eq!(read("0000"), "0");
    }

    #[test]
    fn mysql_source_compiles_and_rejects_missing_password_secret() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "mysql",
            "streams": [{
                "name": "orders",
                "primary_key": ["id"],
                "cursor_field": "updated_at",
                "cursor_kind": "datetime"
            }]
        });
        let missing_secret = json!({
            "config": { "host": "127.0.0.1", "database": "app", "username": "reader" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let err = compile_document(&doc, &missing_secret).expect_err("must require secret");
        assert_eq!(err.code, "CLY-MYSQL-PASSWORD-REFERENCE-MISSING");

        let valid = json!({
            "config": {
                "host": "127.0.0.1",
                "port": 3306,
                "database": "app",
                "username": "reader",
                "ssl_mode": "disable"
            },
            "secrets": { "password": "env:MYSQL_PASSWORD" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let plan = compile_document(&doc, &valid).expect("valid mysql source");
        assert_eq!(plan.streams.len(), 1);
        assert_eq!(plan.streams[0].name, "orders");
        assert_eq!(
            plan.streams[0].cursor_kind,
            Some(SourceCursorKind::Datetime)
        );
    }

    #[test]
    fn listed_columns_are_validated_offline_and_reach_the_plan() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "mysql",
            "streams": [{
                "name": "orders",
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
                    "host": "127.0.0.1", "port": 3306, "database": "app",
                    "username": "reader", "ssl_mode": "disable"
                },
                "secrets": { "password": "env:MYSQL_PASSWORD" },
                "streams": [{ "name": "orders", "sync_mode": "incremental", "columns": columns }]
            })
        };
        let plan = compile_document(&doc, &pipeline(json!(["id", "updated_at"]))).unwrap();
        assert_eq!(
            plan.adapter_plan["queries"][0]["columns"],
            json!(["id", "updated_at"])
        );
        assert!(
            plan.streams[0].json_schema.as_ref().unwrap()["properties"]
                .get("email")
                .is_none()
        );
        for (columns, code) in [
            (json!(["id", "updated_at", "nope"]), "CLY-COLUMNS-UNKNOWN"),
            (json!(["updated_at"]), "CLY-COLUMNS-KEY-OMITTED"),
            (json!(["id"]), "CLY-COLUMNS-KEY-OMITTED"),
            (json!([]), "CLY-COLUMNS-INVALID"),
        ] {
            let error = compile_document(&doc, &pipeline(columns)).unwrap_err();
            assert_eq!(error.code, code);
        }
    }

    #[test]
    #[ignore = "needs a disposable loopback MySQL: CLYOTE_TEST_MYSQL_DISPOSABLE=1, CLYOTE_TEST_MYSQL_PORT and CLYOTE_TEST_MYSQL_PASSWORD"]
    fn mysql_source_reads_real_mysql_full_refresh_and_incremental() {
        use clyote_core::execution::{
            Clock, HttpPort, HttpRequest, HttpResponse, Limits, RecordSink, SecretPort,
            SecretValue, SelectedStreamDescriptor,
        };
        assert_eq!(
            std::env::var("CLYOTE_TEST_MYSQL_DISPOSABLE").as_deref(),
            Ok("1")
        );
        let port: u16 = std::env::var("CLYOTE_TEST_MYSQL_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let password = std::env::var("CLYOTE_TEST_MYSQL_PASSWORD").unwrap();
        let db = format!("clyote_src_{}", std::process::id());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let admin_opts: Opts = OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port)
            .user(Some("root"))
            .pass(Some(password.clone()))
            .prefer_socket(false)
            .into();
        rt.block_on(async {
            let mut c = Conn::new(admin_opts).await.unwrap();
            c.query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                .await
                .unwrap();
            c.query_drop(format!("CREATE DATABASE `{db}`"))
                .await
                .unwrap();
            c.query_drop(format!(
                "CREATE TABLE `{db}`.`orders` (\
                   id BIGINT NOT NULL PRIMARY KEY, \
                   customer VARCHAR(64) NOT NULL, \
                   paid TINYINT(1) NOT NULL, \
                   amount DECIMAL(10,2), \
                   created_date DATE, \
                   updated_at DATETIME(6) NOT NULL\
                 ) ENGINE=InnoDB"
            ))
            .await
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO `{db}`.`orders` VALUES \
                   (1, 'Alice', 1, 19.50, '2026-01-01', '2026-01-01 10:00:00.000000'), \
                   (2, 'Bob', 0, 42.00, '2026-01-02', '2026-01-02 12:30:00.000000')"
            ))
            .await
            .unwrap();
            c.disconnect().await.unwrap();
        });

        struct FixedClock;
        impl Clock for FixedClock {
            fn now(&self) -> chrono::DateTime<chrono::Utc> {
                chrono::DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
                    .unwrap()
                    .with_timezone(&chrono::Utc)
            }
            fn elapsed(&self) -> Duration {
                Duration::ZERO
            }
            fn sleep(&mut self, _: Duration) {}
        }
        struct NoHttp;
        impl HttpPort for NoHttp {
            fn send(
                &mut self,
                _: &HttpRequest,
                _: usize,
                _: Duration,
            ) -> Result<HttpResponse, ExecutionError> {
                Err(ExecutionError::Http)
            }
        }
        struct FixedSecret(String);
        impl SecretPort for FixedSecret {
            fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
                Ok(SecretValue {
                    value: self.0.clone(),
                    version: "v1".into(),
                })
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
            fn owned_page(
                &mut self,
                stream: usize,
                records: Vec<Value>,
            ) -> Result<(), ExecutionError> {
                self.0.entry(stream).or_default().extend(records);
                Ok(())
            }
        }

        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "mysql",
            "streams": [{
                "name": "orders",
                "primary_key": ["id"],
                "cursor_field": "id",
                "cursor_kind": "incrementing"
            }]
        });
        let conn_doc = json!({
            "config": {
                "host": "127.0.0.1",
                "port": port,
                "database": db,
                "username": "root",
                "ssl_mode": "disable"
            },
            "secrets": { "password": "env:MYSQL_PASSWORD" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let plan = compile_document(&doc, &conn_doc).expect("compile");
        let cfg = conn_doc["config"].as_object().unwrap().clone();
        let secret_refs = BTreeMap::from([(
            "password".into(),
            clyote_core::secrets::SecretRef::from_backend("env:MYSQL_PASSWORD".into()),
        )]);
        let limits = Limits::default();
        let selected = vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: format!("[{db},\"orders\"]"),
            source_mode: SourceSyncMode::Incremental,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: Some("id".into()),
        }];

        // Discover
        let mut sink = CollectSink::default();
        let discovered = execute(SourceRunContext {
            config: &cfg,
            secret_references: &secret_refs,
            selected_streams: selected.clone(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Discover,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut FixedSecret(password.clone()),
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("discover");
        assert_eq!(
            discovered.discovered_schemas[&0]["properties"]["paid"]["type"],
            json!("boolean")
        );

        // Initial extract
        let first = execute(SourceRunContext {
            config: &cfg,
            secret_references: &secret_refs,
            selected_streams: selected.clone(),
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut FixedSecret(password.clone()),
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("initial extract");
        assert_eq!(sink.0[&0].len(), 2);
        assert_eq!(sink.0[&0][0]["customer"], json!("Alice"));
        assert_eq!(sink.0[&0][0]["paid"], json!(true));
        assert_eq!(sink.0[&0][0]["created_date"], json!("2026-01-01"));
        let cursor = first.next_cursor_states[&0].clone();

        // Insert row 3 and verify incremental reads ONLY row 3
        let admin_opts2: Opts = OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port)
            .user(Some("root"))
            .pass(Some(password.clone()))
            .prefer_socket(false)
            .into();
        rt.block_on(async {
            let mut c = Conn::new(admin_opts2).await.unwrap();
            c.query_drop(format!(
                "INSERT INTO `{db}`.`orders` VALUES \
                   (3, 'Cara', 1, 77.25, '2026-01-03', '2026-01-03 15:00:00.000000')"
            ))
            .await
            .unwrap();
            c.disconnect().await.unwrap();
        });
        let mut sink2 = CollectSink::default();
        execute(SourceRunContext {
            config: &cfg,
            secret_references: &secret_refs,
            selected_streams: selected,
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::from([(0, cursor)]),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut FixedSecret(password.clone()),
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
        assert_eq!(sink2.0[&0][0]["id"], json!(3));
        assert_eq!(sink2.0[&0][0]["customer"], json!("Cara"));

        // `run --sample --pages 1` of two tables of 600 rows: one page of each, and success.
        let admin_opts_sample: Opts = OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port)
            .user(Some("root"))
            .pass(Some(password.clone()))
            .prefer_socket(false)
            .into();
        rt.block_on(async {
            let mut c = Conn::new(admin_opts_sample).await.unwrap();
            let rows = (1..=600)
                .map(|id| format!("({id})"))
                .collect::<Vec<_>>()
                .join(",");
            for table in ["sample_a", "sample_b"] {
                c.query_drop(format!(
                    "CREATE TABLE `{db}`.`{table}` (id BIGINT NOT NULL PRIMARY KEY)"
                ))
                .await
                .unwrap();
                c.query_drop(format!("INSERT INTO `{db}`.`{table}` VALUES {rows}"))
                    .await
                    .unwrap();
            }
            c.disconnect().await.unwrap();
        });
        let sample_doc = json!({
            "api_version": "clyote/v1",
            "kind": "mysql",
            "streams": [
                { "name": "sample_a", "primary_key": ["id"] },
                { "name": "sample_b", "primary_key": ["id"] }
            ]
        });
        let mut sample_conn = conn_doc.clone();
        sample_conn["streams"] = json!([
            { "name": "sample_a", "sync_mode": "full_refresh" },
            { "name": "sample_b", "sync_mode": "full_refresh" }
        ]);
        let sample_plan = compile_document(&sample_doc, &sample_conn).expect("compile sample");
        let mut sampled = CollectSink::default();
        let outcome = execute(SourceRunContext {
            config: &cfg,
            secret_references: &secret_refs,
            selected_streams: ["sample_a", "sample_b"]
                .into_iter()
                .enumerate()
                .map(|(source_index, table)| SelectedStreamDescriptor {
                    source_index,
                    stream_key: format!("[{db},\"{table}\"]"),
                    source_mode: SourceSyncMode::FullRefresh,
                    primary_key_paths: vec![vec!["id".into()]],
                    cursor_field: None,
                })
                .collect(),
            adapter_plan: Some(&sample_plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Sample { pages: 1 },
            allow_incremental: false,
            pins: &BTreeMap::new(),
            http: &mut NoHttp,
            secrets: &mut FixedSecret(password.clone()),
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(&mut sampled, &Default::default()),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("sample");
        assert_eq!(sampled.0[&0].len(), 512);
        assert_eq!(sampled.0[&1].len(), 512);
        assert!(outcome.report.incomplete_sampling);

        // Cleanup database
        let admin_opts3: Opts = OptsBuilder::default()
            .ip_or_hostname("127.0.0.1")
            .tcp_port(port)
            .user(Some("root"))
            .pass(Some(password))
            .prefer_socket(false)
            .into();
        rt.block_on(async {
            let mut c = Conn::new(admin_opts3).await.unwrap();
            c.query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                .await
                .unwrap();
            c.disconnect().await.unwrap();
        });
    }

    #[test]
    fn a_cursor_column_is_typed_and_bound_by_what_the_server_says_it_is() {
        for data_type in ["tinyint", "int", "bigint", "year"] {
            assert_eq!(cursor_column_class(data_type), CursorColumn::Integer);
        }
        for data_type in ["date", "datetime", "TIMESTAMP"] {
            assert_eq!(cursor_column_class(data_type), CursorColumn::Time);
        }
        for data_type in ["time", "varchar", "decimal", ""] {
            assert_eq!(cursor_column_class(data_type), CursorColumn::Other);
        }
        let at = parse_cursor_time("2026-12-22T10:00:00.123456Z").unwrap();
        assert_eq!(time_bound(at, false), "2026-12-22 10:00:00.123456");
        assert_eq!(time_bound(at, true), "2026-12-22");
    }
}
