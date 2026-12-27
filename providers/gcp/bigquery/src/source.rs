//! Bounded native Google BigQuery source-family adapter (`kind: bigquery`).
//!
//! Reads tables via the BigQuery REST v2 API (`tables.get`, `jobs.query`, and
//! `jobs.getQueryResults` pagination) through Clyote's `HttpPort` with Google
//! ADC or an explicit OAuth bearer token secret (`source.secrets.access_token`).

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use clyote_core::commit::{CursorStateKind, SourceSyncMode};
use clyote_core::destinations::{check_identity_host, valid_api_root};
use clyote_core::execution::{
    CursorColumn, ExecutionError, ExecutionOutcome, HttpMethod, HttpRequest, HttpResponse, Mode,
    SyncMode, check_cursor_column, check_cursor_nulls, parse_cursor_time,
};
use clyote_core::postgres_contract::{CursorKind, CursorValue, parse_datetime, valid_identifier};
use clyote_core::sources::columns::refuse_missing;
use clyote_core::sources::row_filter;
use clyote_core::sources::{
    self, SelectedSourceStream, SourceAdapter, SourceCursorKind, SourceDocumentPlan,
    SourceRunContext, SourceStreamDefinition, TableSample,
};
use clyote_gcp_auth::{GOOGLE_IDENTITY, GoogleAdcTokenProvider, GoogleTokenPort};
use serde_json::{Value, json};

use crate::bigquery_rest::BIGQUERY_API_ROOT;
use crate::source_cdc::{bq_fields_to_json_schema, decode_bq_row};

const SOURCE_TYPE: &str = "bigquery";
const BIGQUERY_READONLY_SCOPE: &str = "https://www.googleapis.com/auth/bigquery.readonly";
const MAX_STREAMS: usize = 256;
const DEFAULT_MAX_RESULTS: u64 = 1_000;
/// The query parameter of `jobs.getQueryResults` for the form of a TIMESTAMP.
const INT64_TIMESTAMPS: &str = "formatOptions.useInt64Timestamp=true";

pub struct BigQuerySource;

pub fn register_source() -> Result<bool, sources::RegistrationError> {
    sources::register(std::sync::Arc::new(BigQuerySource))
}

impl SourceAdapter for BigQuerySource {
    fn source_type(&self) -> &'static str {
        SOURCE_TYPE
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
                "required": ["project", "dataset"],
                "properties": {
                    "project": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "dataset": { "type": "string", "minLength": 1, "maxLength": 1024 },
                    "location": { "type": "string", "minLength": 1, "maxLength": 64 },
                    "replication_method": {
                        "type": "string",
                        "enum": ["standard", "cdc"],
                        "default": "standard",
                        "description": "`standard` queries tables via snapshot or cursor. `cdc` reads a first snapshot as of ten minutes before the run and then table changes via BigQuery CHANGES() in intervals of at most one day that end ten minutes before the current time; it needs the table option enable_change_history and a committed position inside the time travel window, and a change committed exactly at an interval boundary may be delivered again (at-least-once)."
                    },
                    "endpoint": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 512,
                        "description": "Optional BigQuery REST API root override (HTTPS or loopback only)."
                    },
                    "max_results_per_page": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 10000,
                        "default": 1000
                    },
                    "access_token": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Optional bearer token supplied via source.secrets.access_token; defaults to Google ADC."
                    }
                }
            }
        }))
    }

    fn stand_in_pipeline(&self, _source_document: &Value) -> Value {
        json!({"config": {"project": "example-project", "dataset": "example_dataset"}})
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

pub(crate) fn valid_bq_project(project: &str) -> bool {
    !project.is_empty()
        && project.len() <= 128
        && project
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b':' | b'.'))
}

pub(crate) fn valid_bq_ident(ident: &str) -> bool {
    !ident.is_empty()
        && ident.len() <= 1024
        && ident
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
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
                "CLY-BIGQUERY-CONFIG-INVALID",
                "pipeline",
                "/config",
                "Pipeline requires a BigQuery config object.",
            )
        })?;
    if let Some(error) =
        sources::validate_resolved_configuration(SOURCE_TYPE, &Value::Object(config.clone()))
            .into_iter()
            .next()
    {
        return Err(error);
    }
    let project = config
        .get("project")
        .and_then(Value::as_str)
        .filter(|p| valid_bq_project(p))
        .ok_or_else(|| {
            diag(
                "CLY-BIGQUERY-IDENTIFIER-INVALID",
                "pipeline",
                "/config/project",
                "BigQuery project must be a valid GCP project identifier.",
            )
        })?;
    let default_dataset = config
        .get("dataset")
        .and_then(Value::as_str)
        .filter(|d| valid_bq_ident(d))
        .ok_or_else(|| {
            diag(
                "CLY-BIGQUERY-IDENTIFIER-INVALID",
                "pipeline",
                "/config/dataset",
                "BigQuery dataset must be a valid identifier.",
            )
        })?;
    if let Some(root) = config.get("endpoint").and_then(Value::as_str)
        && !valid_api_root(root)
    {
        return Err(diag(
            "CLY-BIGQUERY-CONFIG-INVALID",
            "pipeline",
            "/config/endpoint",
            "endpoint must be an HTTPS URL (or loopback HTTP for local testing).",
        ));
    }

    reject_unknown(
        document,
        &["api_version", "kind", "streams"],
        "source",
        "",
        "CLY-BIGQUERY-SOURCE-INVALID",
    )?;
    if let Some(api_version) = document.get("api_version")
        && api_version.as_str() != Some(clyote_core::product::document::API_VERSION)
    {
        return Err(diag(
            "CLY-BIGQUERY-SOURCE-INVALID",
            "source",
            "/api_version",
            "Source api_version must be clyote/v1.",
        ));
    }
    if document.get("kind").and_then(Value::as_str) != Some(SOURCE_TYPE) {
        return Err(diag(
            "CLY-BIGQUERY-SOURCE-INVALID",
            "source",
            "/kind",
            "Source kind must be bigquery.",
        ));
    }
    let cdc_enabled = config.get("replication_method").and_then(Value::as_str) == Some("cdc");
    if document.get("streams").is_none() {
        return crate::source_cdc::compile_dynamic_document(
            pipeline,
            project,
            default_dataset,
            cdc_enabled,
        );
    }
    let definitions = document
        .get("streams")
        .and_then(Value::as_array)
        .filter(|s| !s.is_empty() && s.len() <= MAX_STREAMS)
        .ok_or_else(|| {
            diag(
                "CLY-BIGQUERY-STREAMS-INVALID",
                "source",
                "/streams",
                "BigQuery source must define between 1 and 256 streams.",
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
                "dataset",
                "table",
                "primary_key",
                "cursor_field",
                "cursor_kind",
                "json_schema",
            ],
            "source",
            &path,
            "CLY-BIGQUERY-STREAM-INVALID",
        )?;
        let name = item
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                diag(
                    "CLY-BIGQUERY-STREAM-INVALID",
                    "source",
                    format!("{path}/name"),
                    "Stream name must be a non-empty string.",
                )
            })?;
        if !valid_bq_ident(name) {
            return Err(diag(
                "CLY-BIGQUERY-IDENTIFIER-INVALID",
                "source",
                format!("{path}/name"),
                "Stream name must be a valid BigQuery identifier.",
            ));
        }
        if !names.insert(name.to_owned()) {
            return Err(diag(
                "CLY-BIGQUERY-STREAM-DUPLICATE",
                "source",
                format!("{path}/name"),
                "Duplicate BigQuery stream name.",
            ));
        }
        let dataset = match item.get("dataset") {
            None => default_dataset,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "CLY-BIGQUERY-STREAM-INVALID",
                    "source",
                    format!("{path}/dataset"),
                    "Stream dataset must be a string.",
                )
            })?,
        };
        if !valid_bq_ident(dataset) {
            return Err(diag(
                "CLY-BIGQUERY-IDENTIFIER-INVALID",
                "source",
                format!("{path}/dataset"),
                "Stream dataset must be a valid BigQuery identifier.",
            ));
        }
        let table = match item.get("table") {
            None => name,
            Some(v) => v.as_str().ok_or_else(|| {
                diag(
                    "CLY-BIGQUERY-STREAM-INVALID",
                    "source",
                    format!("{path}/table"),
                    "Stream table must be a string.",
                )
            })?,
        };
        if !valid_bq_ident(table) {
            return Err(diag(
                "CLY-BIGQUERY-IDENTIFIER-INVALID",
                "source",
                format!("{path}/table"),
                "Stream table must be a valid BigQuery identifier.",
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
                    "CLY-BIGQUERY-SCHEMA-INVALID",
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
            namespace: Some(dataset.to_owned()),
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
            "project": project,
            "dataset": dataset,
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
                "CLY-BIGQUERY-PRIMARY-KEY-INVALID",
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
                    "CLY-BIGQUERY-PRIMARY-KEY-INVALID",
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
                "CLY-BIGQUERY-CURSOR-INVALID",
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
            "CLY-BIGQUERY-CURSOR-KIND-INVALID",
            "source",
            format!("{stream_path}/cursor_kind"),
            "cursor_kind requires cursor_field.",
        )),
        (Some(v), true) => match v.as_str() {
            Some("incrementing") => Ok(Some(CursorKind::Incrementing)),
            Some("datetime") => Ok(Some(CursorKind::Datetime)),
            _ => Err(diag(
                "CLY-BIGQUERY-CURSOR-KIND-INVALID",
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
            "CLY-BIGQUERY-SELECTION-INVALID",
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
                "CLY-BIGQUERY-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream must have a string name.",
            )
        })?;
        let source_index = streams.iter().position(|s| s.name == name).ok_or_else(|| {
            diag(
                "CLY-BIGQUERY-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Selected stream is not declared in the BigQuery manifest.",
            )
        })?;
        if !seen.insert(source_index) {
            return Err(diag(
                "CLY-BIGQUERY-SELECTION-INVALID",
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
                        "CLY-BIGQUERY-SELECTION-INVALID",
                        "pipeline",
                        format!("{path}/sync_mode"),
                        "Incremental sync_mode requires cursor_field on the stream.",
                    ));
                }
                SyncMode::Incremental
            }
            Some(_) => {
                return Err(diag(
                    "CLY-BIGQUERY-SELECTION-INVALID",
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

fn resolve_bearer_token(
    context: &mut SourceRunContext<'_>,
    api_root: &str,
) -> Result<(String, BTreeMap<String, String>), ExecutionError> {
    let timeout = Duration::from_secs(10);
    if let Some(token_ref) = context.secret_references.get("access_token") {
        let secret = context.secrets.access(token_ref, timeout)?;
        let mut pins = BTreeMap::new();
        if !secret.version.is_empty() {
            pins.insert("access_token".to_owned(), secret.version);
        }
        return Ok((secret.value, pins));
    }
    check_identity_host(
        GOOGLE_IDENTITY,
        api_root,
        None,
        "a token of your own in access_token",
    )?;
    let mut provider = GoogleAdcTokenProvider::with_scopes(&[BIGQUERY_READONLY_SCOPE]);
    let token = provider
        .access_token(timeout)
        .map_err(|_| ExecutionError::Secret)?;
    Ok((
        token.expose_to_authorization_header().to_owned(),
        BTreeMap::new(),
    ))
}

pub(crate) fn send_json(
    context: &mut SourceRunContext<'_>,
    method: HttpMethod,
    url: String,
    token: &str,
    body: Option<Value>,
    requests_used: &mut usize,
) -> Result<Value, ExecutionError> {
    let resp = send_request(context, method, url, token, body, requests_used)?;
    if !(200..300).contains(&resp.status) {
        return Err(ExecutionError::Http);
    }
    serde_json::from_slice(&resp.body).map_err(|_| ExecutionError::Response)
}

/// Sends one request and gives the answer with its status, whatever it is.
fn send_request(
    context: &mut SourceRunContext<'_>,
    method: HttpMethod,
    url: String,
    token: &str,
    body: Option<Value>,
    requests_used: &mut usize,
) -> Result<HttpResponse, ExecutionError> {
    if *requests_used >= context.limits.requests {
        return Err(ExecutionError::Budget);
    }
    check_control(context)?;
    let mut headers = BTreeMap::new();
    headers.insert("Authorization".to_owned(), format!("Bearer {token}"));
    headers.insert("Accept".to_owned(), "application/json".to_owned());
    let encoded_body = if let Some(b) = body {
        headers.insert("Content-Type".to_owned(), "application/json".to_owned());
        Some(serde_json::to_vec(&b).map_err(|_| ExecutionError::Configuration)?)
    } else {
        None
    };
    let req = HttpRequest {
        method,
        url,
        headers,
        body: encoded_body,
        json_rpc_id: None,
        transport: clyote_core::execution::HttpTransportOptions::service(),
    };
    let timeout = Duration::from_secs(30);
    let resp = context
        .http
        .send(&req, context.limits.response_bytes, timeout)?;
    *requests_used += 1;
    Ok(resp)
}

/// `error` of a query, or the refusal that names a column of `listed` that the table does not
/// have, when the service refused the query and the table's metadata says so.
pub(crate) fn name_missing_column(
    context: &mut SourceRunContext<'_>,
    api_root: &str,
    token: &str,
    query: &Value,
    listed: Option<&[String]>,
    error: ExecutionError,
    requests_used: &mut usize,
) -> ExecutionError {
    let (Some(listed), ExecutionError::Http) = (listed, &error) else {
        return error;
    };
    let metadata = table_url(api_root, query)
        .and_then(|url| send_json(context, HttpMethod::Get, url, token, None, requests_used));
    let named = metadata.ok().and_then(|metadata| {
        let held: Vec<String> = metadata["schema"]["fields"]
            .as_array()?
            .iter()
            .filter_map(|field| field["name"].as_str().map(str::to_owned))
            .collect();
        let shown = format!(
            "{}.{}",
            query["dataset"].as_str()?,
            query["table"].as_str()?
        );
        refuse_missing(listed, &held, &shown)
    });
    named.unwrap_or(error)
}

/// Try the stream's `where` as a dry run, which checks names and types and runs no job, so a
/// column or a value the service refuses stops here.
fn try_where(
    context: &mut SourceRunContext<'_>,
    api_root: &str,
    token: &str,
    query: &Value,
    requests_used: &mut usize,
) -> Result<(), ExecutionError> {
    let Some(condition) = row_filter::condition(query) else {
        return Ok(());
    };
    let name = |key: &str, valid: fn(&str) -> bool| {
        query[key]
            .as_str()
            .filter(|name| valid(name))
            .ok_or(ExecutionError::Configuration)
    };
    let project = name("project", valid_bq_project)?;
    let dataset = name("dataset", valid_bq_ident)?;
    let table = name("table", valid_bq_ident)?;
    let mut body = json!({
        "query": format!(
            "SELECT 1 FROM `{project}.{dataset}.{table}`{} LIMIT 0",
            row_filter::clause(Some(condition), None)
        ),
        "useLegacySql": false,
        "dryRun": true,
    });
    if let Some(location) = context.config.get("location").and_then(Value::as_str) {
        body["location"] = Value::String(location.to_owned());
    }
    let url = format!("{api_root}/projects/{project}/queries");
    let resp = send_request(
        context,
        HttpMethod::Post,
        url,
        token,
        Some(body),
        requests_used,
    )?;
    match resp.status {
        200..=299 => Ok(()),
        400 => Err(row_filter::refused(&format!("{dataset}.{table}"))),
        _ => Err(ExecutionError::Http),
    }
}

/// Runs one query job through to its last result page.
///
/// The synchronous `jobs.query` call may answer before the job finished, and a
/// finished job may hold more rows than one response carries. This reader polls
/// until the job is complete and then follows every continuation token, handing
/// each non-empty page to `on_page`. It returns `Ok` only after the service sent
/// a page without a continuation token, so a caller may treat a successful
/// return as the end of the result and propose progress from it.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_query_job(
    context: &mut SourceRunContext<'_>,
    api_root: &str,
    project: &str,
    token: &str,
    location: Option<&str>,
    max_results: u64,
    mut body: Value,
    requests_used: &mut usize,
    mut on_page: impl FnMut(&mut SourceRunContext<'_>, &[Value], &[Value]) -> Result<(), ExecutionError>,
) -> Result<(), ExecutionError> {
    // A TIMESTAMP comes as whole microseconds. The default form is seconds with a fraction, which
    // is exact to the microsecond only when it is never read as a floating-point number. Every
    // request that returns rows asks for it.
    body["formatOptions"] = json!({ "useInt64Timestamp": true });
    let query_url = format!("{api_root}/projects/{project}/queries");
    let mut response = send_json(
        context,
        HttpMethod::Post,
        query_url,
        token,
        Some(body),
        requests_used,
    )?;

    let job_id = response
        .get("jobReference")
        .and_then(|j| j.get("jobId"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let job_location = response
        .get("jobReference")
        .and_then(|j| j.get("location"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| location.map(str::to_owned));

    // Poll if the synchronous jobs.query call did not finish immediately. A
    // response that does not state completion is read as complete, which is
    // what the service sends for a finished job.
    while response.get("jobComplete").and_then(Value::as_bool) == Some(false) {
        let jid = job_id.as_deref().ok_or(ExecutionError::Response)?;
        let mut poll_url = format!(
            "{api_root}/projects/{project}/queries/{jid}?maxResults={max_results}&{INT64_TIMESTAMPS}"
        );
        if let Some(loc) = &job_location {
            poll_url.push_str(&format!("&location={}", query_component(loc)));
        }
        response = send_json(
            context,
            HttpMethod::Get,
            poll_url,
            token,
            None,
            requests_used,
        )?;
    }

    let schema_fields = response
        .get("schema")
        .and_then(|s| s.get("fields"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    loop {
        if let Some(rows) = response.get("rows").and_then(Value::as_array)
            && !rows.is_empty()
        {
            on_page(context, &schema_fields, rows)?;
        }
        let Some(next_token) = response
            .get("pageToken")
            .and_then(Value::as_str)
            .filter(|t| !t.is_empty())
        else {
            return Ok(());
        };
        let jid = job_id.as_deref().ok_or(ExecutionError::Response)?;
        let mut next_url = format!(
            "{api_root}/projects/{project}/queries/{jid}?maxResults={max_results}&{INT64_TIMESTAMPS}&pageToken={}",
            query_component(next_token)
        );
        if let Some(loc) = &job_location {
            next_url.push_str(&format!("&location={}", query_component(loc)));
        }
        response = send_json(
            context,
            HttpMethod::Get,
            next_url,
            token,
            None,
            requests_used,
        )?;
    }
}

/// Percent-encode a value for a URL query string. A page token is base64 text that can hold
/// `+`, `/` and `=`; left raw, the server reads `+` as a space and returns another page or an
/// error.
pub(crate) fn query_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn execute(mut context: SourceRunContext<'_>) -> Result<ExecutionOutcome, ExecutionError> {
    let plan = context
        .adapter_plan
        .and_then(|v| v.get("queries"))
        .and_then(Value::as_array)
        .ok_or(ExecutionError::Configuration)?
        .clone();
    let api_root = context
        .config
        .get("endpoint")
        .and_then(Value::as_str)
        .unwrap_or(BIGQUERY_API_ROOT)
        .trim_end_matches('/')
        .to_owned();
    if !valid_api_root(&api_root) {
        return Err(ExecutionError::Configuration);
    }
    let location = context
        .config
        .get("location")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let max_results = context
        .config
        .get("max_results_per_page")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_MAX_RESULTS);

    check_control(&mut context)?;
    let (token, secret_pins) = resolve_bearer_token(&mut context, &api_root)?;
    if let Some(lease) = context.lease_supervisor.as_deref_mut()
        && !secret_pins.is_empty()
    {
        lease.record_secret_versions(&secret_pins, context.clock.now())?;
    }

    let mut outcome = ExecutionOutcome::new();
    outcome.secret_pins.extend(secret_pins);
    let mut requests_used = 0usize;

    if matches!(context.mode, Mode::Check) {
        let selected = context.selected_streams.clone();
        for s in selected {
            let query = plan
                .get(s.source_index)
                .ok_or(ExecutionError::Configuration)?;
            let url = table_url(&api_root, query)?;
            let metadata = send_json(
                &mut context,
                HttpMethod::Get,
                url,
                &token,
                None,
                &mut requests_used,
            )?;
            // Change capture names its own cursor, which is no column of the table.
            if s.source_mode == SourceSyncMode::Incremental
                && context
                    .config
                    .get("replication_method")
                    .and_then(Value::as_str)
                    != Some("cdc")
                && let Some(field) = query["cursor_field"].as_str()
            {
                check_cursor_column(
                    query["cursor_kind"].as_str() == Some("datetime"),
                    cursor_column(&metadata, field).class(),
                    &format!(
                        "{}.{}",
                        query["dataset"].as_str().unwrap_or_default(),
                        query["table"].as_str().unwrap_or_default()
                    ),
                    field,
                )?;
            }
            try_where(&mut context, &api_root, &token, query, &mut requests_used)?;
        }
        outcome.report.requests = requests_used;
        return Ok(outcome);
    }

    if matches!(context.mode, Mode::Discover) {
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
        if dynamic_catalog || context.selected_streams.is_empty() {
            outcome.discovered_streams = crate::source_cdc::discover_catalog(
                &mut context,
                &api_root,
                &token,
                cdc_enabled,
                &mut requests_used,
            )?;
        } else {
            let selected = context.selected_streams.clone();
            for s in selected {
                let query = plan
                    .get(s.source_index)
                    .ok_or(ExecutionError::Configuration)?;
                let url = table_url(&api_root, query)?;
                let meta = send_json(
                    &mut context,
                    HttpMethod::Get,
                    url,
                    &token,
                    None,
                    &mut requests_used,
                )?;
                let fields = meta
                    .get("schema")
                    .and_then(|s| s.get("fields"))
                    .and_then(Value::as_array)
                    .ok_or(ExecutionError::Response)?;
                outcome
                    .discovered_schemas
                    .insert(s.source_index, bq_fields_to_json_schema(fields));
            }
        }
        outcome.report.requests = requests_used;
        return Ok(outcome);
    }

    if context
        .config
        .get("replication_method")
        .and_then(Value::as_str)
        == Some("cdc")
    {
        crate::source_cdc::execute_cdc(
            &mut context,
            &plan,
            &api_root,
            &token,
            location.as_deref(),
            max_results,
            &mut requests_used,
            &mut outcome,
        )?;
        return Ok(outcome);
    }

    let page_limit = TableSample::run_pages(context.mode, context.limits);

    let mut pages_used = 0usize;
    let mut records_used = 0usize;
    let mut total_bytes = 0usize;

    let selected_streams = context.selected_streams.clone();
    for selected in selected_streams {
        check_control(&mut context)?;
        let query = plan
            .get(selected.source_index)
            .ok_or(ExecutionError::Configuration)?;
        let project = query["project"]
            .as_str()
            .filter(|s| valid_bq_project(s))
            .ok_or(ExecutionError::Configuration)?;
        let dataset = query["dataset"]
            .as_str()
            .filter(|s| valid_bq_ident(s))
            .ok_or(ExecutionError::Configuration)?;
        let table = query["table"]
            .as_str()
            .filter(|s| valid_bq_ident(s))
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

        let shown = format!("{dataset}.{table}");
        try_where(&mut context, &api_root, &token, query, &mut requests_used)?;
        let condition = row_filter::condition(query);
        if condition.is_some() && committed_cursor.is_some() {
            row_filter::note_resumed(&shown);
        }
        let mut column_type = String::new();
        if incremental {
            let field = cursor_field.ok_or(ExecutionError::Configuration)?;
            let metadata = send_json(
                &mut context,
                HttpMethod::Get,
                table_url(&api_root, query)?,
                &token,
                None,
                &mut requests_used,
            )?;
            let column = cursor_column(&metadata, field);
            check_cursor_column(
                cursor_kind == CursorKind::Datetime,
                column.class(),
                &shown,
                field,
            )?;
            if column.nullable {
                let mut counted = json!({
                    "query": format!(
                        "SELECT COUNT(*) FROM `{project}.{dataset}.{table}`{}",
                        row_filter::clause(condition, Some(&format!("`{field}` IS NULL")))
                    ),
                    "useLegacySql": false,
                });
                if let Some(location) = &location {
                    counted["location"] = Value::String(location.clone());
                }
                let mut rows_held = None;
                run_query_job(
                    &mut context,
                    &api_root,
                    project,
                    &token,
                    location.as_deref(),
                    max_results,
                    counted,
                    &mut requests_used,
                    |_, _, rows| {
                        if let Some(row) = rows.first() {
                            rows_held = row["f"][0]["v"]
                                .as_str()
                                .and_then(|count| count.parse::<u64>().ok());
                        }
                        Ok(())
                    },
                )?;
                check_cursor_nulls(rows_held.ok_or(ExecutionError::Response)?, &shown, field)?;
            }
            column_type = column.type_name;
        }

        let listed = clyote_core::sources::columns::from_plan(query)?;
        let mut body = build_query_request(
            project,
            dataset,
            table,
            cursor_field,
            incremental,
            committed_cursor.as_ref(),
            &column_type,
            max_results,
            location.as_deref(),
            listed.as_deref(),
            condition,
        )?;
        // A page of a sample is 512 rows, whatever a page of the service holds.
        let sample = TableSample::of(context.mode, context.limits);
        limit_query(&mut body, sample.row_limit());
        let mut sampled = 0usize;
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
        let sink_index = selected.source_index;
        let read = run_query_job(
            &mut context,
            &api_root,
            project,
            &token,
            location.as_deref(),
            max_results,
            std::mem::take(&mut body),
            &mut requests_used,
            |context, schema_fields, rows| {
                if pages_used >= page_limit {
                    return Err(ExecutionError::Budget);
                }
                let mut page_records = Vec::with_capacity(rows.len());
                for wire_row in rows {
                    if sample.rows().is_some_and(|most| sampled >= most) {
                        outcome.report.note_incomplete_sample(sink_index);
                        break;
                    }
                    sampled += 1;
                    if records_used >= context.limits.records {
                        return Err(ExecutionError::Budget);
                    }
                    let record = decode_bq_row(wire_row, schema_fields)?;
                    let record_bytes = serde_json::to_vec(&record)
                        .map_err(|_| ExecutionError::Response)?
                        .len();
                    if total_bytes.saturating_add(record_bytes) > context.limits.total_bytes {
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
                            max_cursor = Some(match max_cursor.take() {
                                Some(prev) => prev.max(value),
                                None => value,
                            });
                        }
                    }
                    records_used += 1;
                    total_bytes += record_bytes;
                    page_records.push(record);
                }
                let emitted = page_records.len();
                context.sink.columns(
                    sink_index,
                    schema_fields
                        .iter()
                        .filter_map(|field| field.get("name").and_then(Value::as_str)),
                )?;
                if emitted == 0 && sample.rows().is_some() {
                    return Ok(());
                }
                context.sink.owned_page(sink_index, page_records)?;
                outcome.report.records += emitted;
                outcome.report.pages += 1;
                pages_used += 1;
                Ok(())
            },
        );
        if let Err(error) = read {
            return Err(name_missing_column(
                &mut context,
                &api_root,
                &token,
                query,
                listed.as_deref(),
                error,
                &mut requests_used,
            ));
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

    outcome.report.requests = requests_used;
    Ok(outcome)
}

fn table_url(api_root: &str, query: &Value) -> Result<String, ExecutionError> {
    let project = query["project"]
        .as_str()
        .ok_or(ExecutionError::Configuration)?;
    let dataset = query["dataset"]
        .as_str()
        .ok_or(ExecutionError::Configuration)?;
    let table = query["table"]
        .as_str()
        .ok_or(ExecutionError::Configuration)?;
    Ok(format!(
        "{api_root}/projects/{project}/datasets/{dataset}/tables/{table}"
    ))
}

/// What the cursor column of a table is, as its metadata says.
struct CursorColumnFacts {
    /// Empty when the table has no such column, or it repeats.
    type_name: String,
    nullable: bool,
}

impl CursorColumnFacts {
    fn class(&self) -> CursorColumn {
        match self.type_name.as_str() {
            "INTEGER" | "INT64" => CursorColumn::Integer,
            "TIMESTAMP" | "DATETIME" | "DATE" => CursorColumn::Time,
            _ => CursorColumn::Other,
        }
    }
}

fn cursor_column(table: &Value, field: &str) -> CursorColumnFacts {
    let found = table["schema"]["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|column| column["name"].as_str() == Some(field));
    let mode = found.and_then(|column| column["mode"].as_str());
    CursorColumnFacts {
        type_name: found
            .filter(|_| mode != Some("REPEATED"))
            .and_then(|column| column["type"].as_str())
            .unwrap_or_default()
            .to_ascii_uppercase(),
        nullable: found.is_some() && mode != Some("REQUIRED"),
    }
}

/// The type and text of a date or time bound: those of the column, so that it is compared as it
/// is and a partition on it still prunes.
fn time_parameter(column_type: &str, at: DateTime<Utc>) -> (&'static str, String) {
    match column_type {
        "DATE" => ("DATE", at.format("%Y-%m-%d").to_string()),
        "DATETIME" => (
            "DATETIME",
            at.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
        ),
        _ => ("TIMESTAMP", at.to_rfc3339_opts(SecondsFormat::Micros, true)),
    }
}

/// Add the row limit of a sample to the statement of a query request.
pub(crate) fn limit_query(body: &mut Value, row_limit: Option<usize>) {
    if let (Some(rows), Some(sql)) = (row_limit, body["query"].as_str()) {
        let limited = format!("{sql} LIMIT {rows}");
        body["query"] = Value::String(limited);
    }
}

#[allow(clippy::too_many_arguments)]
fn build_query_request(
    project: &str,
    dataset: &str,
    table: &str,
    cursor_field: Option<&str>,
    incremental: bool,
    committed_cursor: Option<&CursorValue>,
    column_type: &str,
    max_results: u64,
    location: Option<&str>,
    columns: Option<&[String]>,
    condition: Option<&str>,
) -> Result<Value, ExecutionError> {
    let fq_table = format!("`{project}.{dataset}.{table}`");
    let select_list =
        clyote_core::sources::columns::select_list(columns, &|name| format!("`{name}`"));
    let (sql, params) = if incremental {
        let cursor = cursor_field.ok_or(ExecutionError::Configuration)?;
        match committed_cursor {
            Some(CursorValue::Integer(n)) => (
                format!(
                    "SELECT {select_list} FROM {fq_table}{} ORDER BY `{cursor}` ASC",
                    row_filter::clause(condition, Some(&format!("`{cursor}` > @cursor")))
                ),
                Some(json!([{
                    "name": "cursor",
                    "parameterType": { "type": "INT64" },
                    "parameterValue": { "value": n.to_string() }
                }])),
            ),
            // The committed instant is taken again: rows that share it may have been written
            // since, and the ones delivered are dropped.
            Some(CursorValue::Datetime(dt)) => {
                let (kind, value) = time_parameter(column_type, *dt);
                (
                    format!(
                        "SELECT {select_list} FROM {fq_table}{} ORDER BY `{cursor}` ASC",
                        row_filter::clause(condition, Some(&format!("`{cursor}` >= @cursor")))
                    ),
                    Some(json!([{
                        "name": "cursor",
                        "parameterType": { "type": kind },
                        "parameterValue": { "value": value }
                    }])),
                )
            }
            None => (
                format!(
                    "SELECT {select_list} FROM {fq_table}{} ORDER BY `{cursor}` ASC",
                    row_filter::clause(condition, None)
                ),
                None,
            ),
        }
    } else {
        (
            format!(
                "SELECT {select_list} FROM {fq_table}{}",
                row_filter::clause(condition, None)
            ),
            None,
        )
    };
    let mut req = json!({
        "query": sql,
        "useLegacySql": false,
        "maxResults": max_results,
    });
    if let Some(loc) = location {
        req["location"] = Value::String(loc.to_owned());
    }
    if let Some(qp) = params {
        req["parameterMode"] = json!("NAMED");
        req["queryParameters"] = qp;
    }
    Ok(req)
}

#[cfg(test)]
mod tests {
    use super::*;
    use clyote_core::execution::{
        Clock, HttpPort, HttpResponse, Limits, RecordSink, SecretPort, SecretValue,
        SelectedStreamDescriptor,
    };

    struct FixedClock;
    impl Clock for FixedClock {
        fn now(&self) -> DateTime<Utc> {
            DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
                .unwrap()
                .with_timezone(&Utc)
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {}
    }

    struct FixedSecret;
    impl SecretPort for FixedSecret {
        fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
            Ok(SecretValue {
                value: "ya29.test-token".into(),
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
        fn owned_page(&mut self, stream: usize, records: Vec<Value>) -> Result<(), ExecutionError> {
            self.0.entry(stream).or_default().extend(records);
            Ok(())
        }
    }

    struct MockBqHttp {
        calls: Vec<(HttpMethod, String)>,
    }

    impl HttpPort for MockBqHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            assert_eq!(
                request.headers.get("Authorization").map(String::as_str),
                Some("Bearer ya29.test-token")
            );
            assert!(request.transport.service_address);
            self.calls.push((request.method, request.url.clone()));
            let payload = if request.url.contains("/tables/orders") {
                json!({
                    "schema": {
                        "fields": [
                            { "name": "id", "type": "INT64", "mode": "REQUIRED" },
                            { "name": "customer", "type": "STRING", "mode": "NULLABLE" },
                            { "name": "tags", "type": "STRING", "mode": "REPEATED" },
                            { "name": "updated_at", "type": "TIMESTAMP", "mode": "REQUIRED" }
                        ]
                    }
                })
            } else if request.method == HttpMethod::Post && request.url.ends_with("/queries") {
                json!({
                    "jobComplete": true,
                    "jobReference": { "jobId": "job-42", "location": "US" },
                    "pageToken": "tok-2",
                    "schema": {
                        "fields": [
                            { "name": "id", "type": "INT64", "mode": "REQUIRED" },
                            { "name": "customer", "type": "STRING", "mode": "NULLABLE" },
                            { "name": "tags", "type": "STRING", "mode": "REPEATED" },
                            { "name": "updated_at", "type": "TIMESTAMP", "mode": "REQUIRED" }
                        ]
                    },
                    "rows": [{
                        "f": [
                            { "v": "10" },
                            { "v": "Alice" },
                            { "v": [{ "v": "vip" }, { "v": "br" }] },
                            { "v": "1767261600000000" }
                        ]
                    }]
                })
            } else if request.url.contains("pageToken=tok-2") {
                json!({
                    "jobComplete": true,
                    "jobReference": { "jobId": "job-42", "location": "US" },
                    "rows": [{
                        "f": [
                            { "v": "11" },
                            { "v": "Bob" },
                            { "v": [] },
                            { "v": "1767348000000000" }
                        ]
                    }]
                })
            } else {
                return Err(ExecutionError::Http);
            };
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&payload).unwrap(),
            })
        }
    }

    #[test]
    fn bigquery_source_checks_discovers_paginates_and_advances_cursor() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "bigquery",
            "streams": [{
                "name": "orders",
                "primary_key": ["id"],
                "cursor_field": "id",
                "cursor_kind": "incrementing"
            }]
        });
        let conn_doc = json!({
            "config": {
                "project": "acme-data",
                "dataset": "sales",
                "location": "US",
                "endpoint": "http://127.0.0.1:9050/bigquery/v2"
            },
            "secrets": { "access_token": "env:BQ_TOKEN" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let plan = compile_document(&doc, &conn_doc).expect("compile");
        let cfg = conn_doc["config"].as_object().unwrap().clone();
        let secret_refs = BTreeMap::from([(
            "access_token".into(),
            clyote_core::secrets::SecretRef::from_backend("env:BQ_TOKEN".into()),
        )]);
        let limits = Limits::default();
        let selected = vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: "[sales,\"orders\"]".into(),
            source_mode: SourceSyncMode::Incremental,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: Some("id".into()),
        }];

        // Discover
        let mut http = MockBqHttp { calls: Vec::new() };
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
            http: &mut http,
            secrets: &mut FixedSecret,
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
            discovered.discovered_schemas[&0]["properties"]["id"]["type"],
            json!("integer")
        );
        assert_eq!(
            discovered.discovered_schemas[&0]["properties"]["tags"]["type"],
            json!("array")
        );

        // Multi-page extract + cursor candidate
        let outcome = execute(SourceRunContext {
            config: &cfg,
            secret_references: &secret_refs,
            selected_streams: selected,
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut http,
            secrets: &mut FixedSecret,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("extract");
        assert_eq!(sink.0[&0].len(), 2);
        assert_eq!(sink.0[&0][0]["id"], json!(10));
        assert_eq!(sink.0[&0][0]["tags"], json!(["vip", "br"]));
        assert_eq!(sink.0[&0][1]["id"], json!(11));
        assert_eq!(sink.0[&0][1]["customer"], json!("Bob"));
        assert!(outcome.next_cursor_states.contains_key(&0));
        // The run records the token's version under the field that named it, never its reference.
        assert_eq!(
            outcome.secret_pins,
            BTreeMap::from([("access_token".to_owned(), "v1".to_owned())])
        );
    }

    /// Answers every query with the first 513 rows of a table of 600, as a statement with the row
    /// limit of a sample gets them.
    #[derive(Default)]
    struct SampledHttp {
        statements: Vec<Value>,
    }

    impl HttpPort for SampledHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            let body: Value = serde_json::from_slice(request.body.as_deref().unwrap()).unwrap();
            self.statements.push(body);
            let rows: Vec<Value> = (0..513)
                .map(|id| json!({ "f": [{ "v": id.to_string() }] }))
                .collect();
            let payload = json!({
                "jobComplete": true,
                "jobReference": { "jobId": "job-1", "location": "US" },
                "schema": { "fields": [{ "name": "id", "type": "INT64", "mode": "REQUIRED" }] },
                "rows": rows,
            });
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&payload).unwrap(),
            })
        }
    }

    #[test]
    fn the_login_of_this_machine_is_not_sent_to_a_host_of_the_documents_own() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "bigquery",
            "streams": [{ "name": "orders" }]
        });
        let conn_doc = json!({
            "config": {
                "project": "acme-data",
                "dataset": "sales",
                "endpoint": "https://gateway.example/bigquery/v2"
            },
            "streams": [{ "name": "orders" }]
        });
        let plan = compile_document(&doc, &conn_doc).expect("compile");
        let cfg = conn_doc["config"].as_object().unwrap().clone();
        let limits = Limits::default();
        let mut http = MockBqHttp { calls: Vec::new() };
        let mut sink = CollectSink::default();
        let error = execute(SourceRunContext {
            config: &cfg,
            secret_references: &BTreeMap::new(),
            selected_streams: vec![SelectedStreamDescriptor {
                source_index: 0,
                stream_key: "orders".into(),
                source_mode: SourceSyncMode::FullRefresh,
                primary_key_paths: Vec::new(),
                cursor_field: None,
            }],
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Extract,
            allow_incremental: false,
            pins: &BTreeMap::new(),
            http: &mut http,
            secrets: &mut FixedSecret,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(
                &mut sink,
                &clyote_core::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        })
        .err()
        .unwrap();
        assert_eq!(error.code(), "CLY-EXECUTION-IDENTITY-HOST-REFUSED");
        assert!(error.to_string().contains("gateway.example"), "{error}");
        assert!(http.calls.is_empty());
    }

    #[test]
    fn a_sample_takes_512_rows_of_each_table_and_succeeds() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "bigquery",
            "streams": [{ "name": "orders" }, { "name": "events" }]
        });
        let conn_doc = json!({
            "config": {
                "project": "acme-data",
                "dataset": "sales",
                "endpoint": "http://127.0.0.1:9050/bigquery/v2"
            },
            "secrets": { "access_token": "env:BQ_TOKEN" },
            "streams": [{ "name": "orders" }, { "name": "events" }]
        });
        let plan = compile_document(&doc, &conn_doc).expect("compile");
        let cfg = conn_doc["config"].as_object().unwrap().clone();
        let secret_refs = BTreeMap::from([(
            "access_token".into(),
            clyote_core::secrets::SecretRef::from_backend("env:BQ_TOKEN".into()),
        )]);
        let selected: Vec<SelectedStreamDescriptor> = (0..2)
            .map(|source_index| SelectedStreamDescriptor {
                source_index,
                stream_key: format!("stream-{source_index}"),
                source_mode: SourceSyncMode::FullRefresh,
                primary_key_paths: Vec::new(),
                cursor_field: None,
            })
            .collect();
        let limits = Limits::default();
        let mut http = SampledHttp::default();
        let mut sink = CollectSink::default();
        let outcome = execute(SourceRunContext {
            config: &cfg,
            secret_references: &secret_refs,
            selected_streams: selected,
            adapter_plan: Some(&plan.adapter_plan),
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: Mode::Sample { pages: 1 },
            allow_incremental: false,
            pins: &BTreeMap::new(),
            http: &mut http,
            secrets: &mut FixedSecret,
            clock: &mut FixedClock,
            sink: clyote_core::protect::SourceSink::new(&mut sink, &Default::default()),
            lease_supervisor: None,
            cancellation: None,
        })
        .expect("sample");
        assert_eq!(sink.0[&0].len(), 512);
        assert_eq!(sink.0[&1].len(), 512);
        assert!(outcome.report.incomplete_sampling);
        assert_eq!(outcome.report.records, 1_024);
        let statements: Vec<&str> = http
            .statements
            .iter()
            .map(|body| body["query"].as_str().unwrap())
            .collect();
        assert_eq!(
            statements,
            [
                "SELECT * FROM `acme-data.sales.orders` LIMIT 513",
                "SELECT * FROM `acme-data.sales.events` LIMIT 513",
            ]
        );
        for body in &http.statements {
            assert_eq!(body["formatOptions"]["useInt64Timestamp"], json!(true));
        }
    }

    #[test]
    fn a_date_bound_has_the_type_of_its_column() {
        let table = json!({"schema":{"fields":[
            {"name":"id","type":"INTEGER","mode":"REQUIRED"},
            {"name":"updated_at","type":"TIMESTAMP","mode":"NULLABLE"},
            {"name":"days","type":"DATE","mode":"REPEATED"}
        ]}});
        let id = cursor_column(&table, "id");
        assert_eq!(id.class(), CursorColumn::Integer);
        assert!(!id.nullable);
        let updated = cursor_column(&table, "updated_at");
        assert_eq!(updated.class(), CursorColumn::Time);
        assert!(updated.nullable);
        assert_eq!(cursor_column(&table, "days").class(), CursorColumn::Other);
        assert_eq!(cursor_column(&table, "absent").class(), CursorColumn::Other);

        let at = parse_cursor_time("2026-12-22T10:00:00.123456Z").unwrap();
        assert_eq!(
            time_parameter("TIMESTAMP", at),
            ("TIMESTAMP", "2026-12-22T10:00:00.123456Z".to_owned())
        );
        assert_eq!(
            time_parameter("DATETIME", at),
            ("DATETIME", "2026-12-22 10:00:00.123456".to_owned())
        );
        assert_eq!(
            time_parameter("DATE", at),
            ("DATE", "2026-12-22".to_owned())
        );
    }

    /// A table of one nullable `id`, and every query body asked. A dry run answers `dry_run`.
    struct FilteredHttp {
        dry_run: u16,
        bodies: Vec<Value>,
    }

    impl HttpPort for FilteredHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            let fields = json!([{ "name": "id", "type": "INT64", "mode": "NULLABLE" }]);
            let mut status = 200;
            let payload = match request.body.as_deref() {
                None => json!({ "schema": { "fields": fields } }),
                Some(body) => {
                    let body: Value = serde_json::from_slice(body).unwrap();
                    let counted = body["query"].as_str().unwrap().contains("COUNT(*)");
                    let dry_run = body["dryRun"] == true;
                    self.bodies.push(body);
                    if dry_run {
                        status = self.dry_run;
                    }
                    json!({
                        "jobComplete": true,
                        "schema": { "fields": fields },
                        "rows": [{ "f": [{ "v": if counted { "0" } else { "6" } }] }],
                    })
                }
            };
            Ok(HttpResponse {
                status,
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&payload).unwrap(),
            })
        }
    }

    /// A table of one column `id`, whose service refuses every query.
    struct RefusingHttp;

    impl HttpPort for RefusingHttp {
        fn send(
            &mut self,
            request: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            let fields = json!([{ "name": "id", "type": "INT64" }]);
            Ok(HttpResponse {
                status: if request.body.is_some() { 400 } else { 200 },
                headers: BTreeMap::new(),
                body: serde_json::to_vec(&json!({ "schema": { "fields": fields } })).unwrap(),
            })
        }
    }

    #[test]
    fn a_listed_column_the_table_lacks_is_named_when_the_query_is_refused() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "bigquery",
            "streams": [{ "name": "orders" }]
        });
        let read = |columns: Value| {
            let conn_doc = json!({
                "config": {
                    "project": "acme-data",
                    "dataset": "sales",
                    "endpoint": "http://127.0.0.1:9050/bigquery/v2"
                },
                "secrets": { "access_token": "env:BQ_TOKEN" },
                "streams": [{ "name": "orders", "sync_mode": "full_refresh", "columns": columns }]
            });
            let plan = compile_document(&doc, &conn_doc).expect("compile");
            let cfg = conn_doc["config"].as_object().unwrap().clone();
            let secret_refs = BTreeMap::from([(
                "access_token".into(),
                clyote_core::secrets::SecretRef::from_backend("env:BQ_TOKEN".into()),
            )]);
            let limits = Limits::default();
            execute(SourceRunContext {
                config: &cfg,
                secret_references: &secret_refs,
                selected_streams: vec![SelectedStreamDescriptor {
                    source_index: 0,
                    stream_key: "[sales,\"orders\"]".into(),
                    source_mode: SourceSyncMode::FullRefresh,
                    primary_key_paths: Vec::new(),
                    cursor_field: None,
                }],
                adapter_plan: Some(&plan.adapter_plan),
                committed_cursor_states: BTreeMap::new(),
                limits: &limits,
                mode: Mode::Read,
                allow_incremental: false,
                pins: &BTreeMap::new(),
                http: &mut RefusingHttp,
                secrets: &mut FixedSecret,
                clock: &mut FixedClock,
                sink: clyote_core::protect::SourceSink::new(
                    &mut CollectSink::default(),
                    &clyote_core::protect::UNPROTECTED,
                ),
                lease_supervisor: None,
                cancellation: None,
            })
            .map(|_| ())
        };
        let Err(ExecutionError::SourceRefused(refusal)) = read(json!(["id", "nope"])) else {
            panic!("the column is named");
        };
        assert_eq!(refusal.code, "CLY-COLUMNS-UNKNOWN");
        assert_eq!(refusal.detail, "Table sales.orders has no column nope.");
        // A query refused for another reason stays what it was.
        assert!(matches!(read(json!(["id"])), Err(ExecutionError::Http)));
    }

    #[test]
    fn where_is_tried_as_a_dry_run_and_is_in_every_query() {
        let _ = register_source();
        let doc = json!({
            "api_version": "clyote/v1",
            "kind": "bigquery",
            "streams": [{ "name": "orders", "cursor_field": "id", "cursor_kind": "incrementing" }]
        });
        let mut conn_doc = json!({
            "config": {
                "project": "acme-data",
                "dataset": "sales",
                "endpoint": "http://127.0.0.1:9050/bigquery/v2"
            },
            "secrets": { "access_token": "env:BQ_TOKEN" },
            "streams": [{ "name": "orders", "sync_mode": "incremental" }]
        });
        let mut plan = compile_document(&doc, &conn_doc).expect("compile");
        conn_doc["streams"][0]["where"] = json!("note != 'canary' or note is null");
        row_filter::apply(BigQuerySource.where_rules(), &conn_doc, &mut plan).expect("where");
        let cfg = conn_doc["config"].as_object().unwrap().clone();
        let secret_refs = BTreeMap::from([(
            "access_token".into(),
            clyote_core::secrets::SecretRef::from_backend("env:BQ_TOKEN".into()),
        )]);
        let limits = Limits::default();
        let run = |mode: Mode, http: &mut FilteredHttp| {
            execute(SourceRunContext {
                config: &cfg,
                secret_references: &secret_refs,
                selected_streams: vec![SelectedStreamDescriptor {
                    source_index: 0,
                    stream_key: "[sales,\"orders\"]".into(),
                    source_mode: SourceSyncMode::Incremental,
                    primary_key_paths: Vec::new(),
                    cursor_field: Some("id".into()),
                }],
                adapter_plan: Some(&plan.adapter_plan),
                committed_cursor_states: BTreeMap::from([(0, json!({ "value": 5 }))]),
                limits: &limits,
                mode,
                allow_incremental: true,
                pins: &BTreeMap::new(),
                http,
                secrets: &mut FixedSecret,
                clock: &mut FixedClock,
                sink: clyote_core::protect::SourceSink::new(
                    &mut CollectSink::default(),
                    &clyote_core::protect::UNPROTECTED,
                ),
                lease_supervisor: None,
                cancellation: None,
            })
        };
        let kept = "(note <> 'canary' OR note IS NULL)";
        let table = "`acme-data.sales.orders`";
        let statements = |http: &FilteredHttp| -> Vec<String> {
            http.bodies
                .iter()
                .map(|body| body["query"].as_str().unwrap().to_owned())
                .collect()
        };

        let mut http = FilteredHttp {
            dry_run: 200,
            bodies: Vec::new(),
        };
        run(Mode::Check, &mut http).expect("check");
        assert_eq!(
            statements(&http),
            [format!("SELECT 1 FROM {table} WHERE {kept} LIMIT 0")]
        );
        assert_eq!(http.bodies[0]["dryRun"], json!(true));

        http.bodies.clear();
        run(Mode::Extract, &mut http).expect("extract");
        assert_eq!(
            statements(&http)[1..],
            [
                format!("SELECT COUNT(*) FROM {table} WHERE {kept} AND `id` IS NULL"),
                format!("SELECT * FROM {table} WHERE {kept} AND `id` > @cursor ORDER BY `id` ASC"),
            ]
        );

        // A refused dry run stops before any query job, and keeps the condition out of the error.
        for (status, refused) in [(400, true), (403, false)] {
            let mut http = FilteredHttp {
                dry_run: status,
                bodies: Vec::new(),
            };
            let Err(error) = run(Mode::Extract, &mut http) else {
                panic!("the dry run refuses");
            };
            assert_eq!(http.bodies.len(), 1);
            let shown = error.to_string();
            assert_eq!(
                shown.starts_with(row_filter::CODE_REFUSED),
                refused,
                "{shown}"
            );
            assert!(!shown.contains("canary"), "{shown}");
        }
    }
}
