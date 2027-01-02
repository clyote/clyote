//! Google Sheets destination adapter (`type: sheets`).
//!
//! Writes extracted records and output contract columns to Google Sheets tabs
//! via the Google Sheets API v4 (one atomic `spreadsheets.batchUpdate` for overwrite,
//! `values:append` after a header check for append) using Clyote's `HttpPort` and Google ADC or
//! an explicit bearer token secret.

use std::any::Any;
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use clyote_core::commit::{
    ExternalCommittedOutput, ExternalTableRef, ManifestCounts, ManifestInputs, RunFailure,
    RunManifest, SourceSyncMode, TerminalStatus, WriteMode,
};
use clyote_core::destinations::{
    self, ControlLocation, ControlReceiptReader, DestinationContract, DestinationFlags,
    DestinationOperation, DestinationRegistration, DestinationRuntime, DynSecrets,
    LoadedDestination, ModePair, OperationCapabilities, Prepared, RunInvocation, RunOutputs,
    RunResult, STREAM_SCHEMAS_FIELD, StreamSchemas, StreamSelection, check_identity_host,
};
use clyote_core::execution::{
    BufferedRows, DestinationBufferMetrics, ExecutionError, HttpMethod, HttpPort, HttpRequest,
    Mode, RecordSink,
};
use clyote_core::mapping::{OutputIdentity, RecordContext};
use clyote_core::output_contract::{
    CONTROL_COLUMNS, ControlValues, PAYLOAD_COLUMN, RowInput, RunLoad, canonical_json,
};
use clyote_core::sources::SourceRunContext;
use clyote_core::{Diagnostic, ValidatedConfiguration};
use clyote_gcp_auth::{GOOGLE_IDENTITY, GoogleAdcTokenProvider, GoogleTokenPort};
use serde_json::{Value, json};

mod controlled;
mod steps;
use controlled::{run_controlled, tab_target_ok};

const DESTINATION_TYPE: &str = "sheets";
/// The first path segment of the receipts a run under a declared control location writes.
pub const SHEETS_COMMIT_PREFIX: &str = "sheets-commits";
const SHEETS_API_ROOT: &str = "https://sheets.googleapis.com/v4";
const SHEETS_WRITE_SCOPE: &str = "https://www.googleapis.com/auth/spreadsheets";
const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "spreadsheet_id",
    "sheet_prefix",
    "endpoint",
    "access_token_secret",
    "control",
    "control_secret",
    "write_mode",
    "schema",
    STREAM_SCHEMAS_FIELD,
];

/// The most rows one request of an append carries.
pub const MAX_ROWS_PER_REQUEST: usize = 1_000;
/// The most bytes of rows one request of an append carries, counted as the JSON text of its rows.
/// A single row over it is sent alone.
pub const MAX_REQUEST_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct SheetsDestinationConfig {
    pub spreadsheet_id: String,
    pub sheet_prefix: String,
    pub api_root: String,
    pub access_token_secret: Option<String>,
    /// Where the commit pointer, the cursor and the receipts are kept. A spreadsheet cannot fence
    /// a cursor, so an incremental selection needs it.
    pub control: Option<ControlLocation>,
    pub mode: WriteMode,
    pub schema: Option<Value>,
    /// The streams with a schema of their own, whose tabs have their own header.
    pub stream_schemas: StreamSchemas,
}

impl SheetsDestinationConfig {
    pub fn parse(value: &Value) -> Result<Self, &'static str> {
        let obj = value.as_object().ok_or("/")?;
        if obj.keys().any(|k| !SUPPORTED_FIELDS.contains(&k.as_str())) {
            return Err("/");
        }
        let spreadsheet_id = value
            .get("spreadsheet_id")
            .and_then(Value::as_str)
            .filter(|s| {
                !s.is_empty()
                    && s.len() <= 128
                    && s.bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            })
            .ok_or("/spreadsheet_id")?
            .to_owned();
        let sheet_prefix = match value.get("sheet_prefix") {
            None => String::new(),
            Some(v) => v
                .as_str()
                .filter(|s| s.len() <= 64 && !s.chars().any(char::is_control))
                .ok_or("/sheet_prefix")?
                .to_owned(),
        };
        let api_root = match value.get("endpoint") {
            None => SHEETS_API_ROOT.to_owned(),
            Some(v) => v
                .as_str()
                .filter(|s| clyote_core::destinations::valid_api_root(s))
                .ok_or("/endpoint")?
                .trim_end_matches('/')
                .to_owned(),
        };
        let access_token_secret = match value.get("access_token_secret") {
            None => None,
            Some(v) => Some(
                v.as_str()
                    .filter(|s| s.len() <= 512 && clyote_core::secrets::reference_is_valid(s))
                    .ok_or("/access_token_secret")?
                    .to_owned(),
            ),
        };
        let control = ControlLocation::parse(value)?;
        let mode = match value.get("write_mode") {
            None => WriteMode::Append,
            Some(v) => v
                .as_str()
                .and_then(destinations::parse_write_mode)
                .filter(|m| matches!(m, WriteMode::Append | WriteMode::Overwrite))
                .ok_or("/write_mode")?,
        };
        let schema = match value.get("schema") {
            None => None,
            Some(s) if s.get("type").and_then(Value::as_str) == Some("object") => {
                jsonschema::validator_for(s).map_err(|_| "/schema")?;
                Some(s.clone())
            }
            Some(_) => return Err("/schema"),
        };
        let stream_schemas =
            StreamSchemas::parse(obj, |schema| jsonschema::validator_for(schema).is_ok())
                .map_err(|_| "/stream_schemas")?;
        Ok(Self {
            spreadsheet_id,
            sheet_prefix,
            api_root,
            access_token_secret,
            control,
            mode,
            schema,
            stream_schemas,
        })
    }

    /// The schema of one stream, by its key or name: its own when it has one.
    fn schema_of(&self, stream: &str) -> Option<&Value> {
        self.stream_schemas.of(stream).or(self.schema.as_ref())
    }

    /// The header of one stream's tab.
    fn headers_of(&self, stream: &str) -> Vec<String> {
        sheet_headers(self.schema_of(stream))
    }

    /// The columns of one stream that a row takes from its record.
    fn data_columns_of(&self, stream: &str) -> Vec<String> {
        self.schema_of(stream)
            .and_then(|schema| schema.get("properties"))
            .and_then(Value::as_object)
            .map(|props| props.keys().cloned().collect())
            .unwrap_or_default()
    }
}

struct LoadedSheets(SheetsDestinationConfig);

impl LoadedDestination for LoadedSheets {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn output_identity(&self) -> OutputIdentity {
        // A tab has no column types, and its header is checked before anything is appended. So
        // streams with schemas of their own keep the identity of no declared schema, the one their
        // appends had when the tabs held no column of their own.
        let declared = self
            .0
            .schema
            .as_ref()
            .filter(|_| self.0.stream_schemas.is_empty());
        OutputIdentity {
            schema: declared
                .and_then(clyote_core::mapping::schema_document_identity)
                .unwrap_or_else(|| clyote_core::digest::sha256_hex("sheets-any")),
            // A digest, as the commit records require of every identity.
            format: clyote_core::digest::sha256_hex(format!(
                "sheets-v4:output-contract-v{}",
                clyote_core::output_contract::CONTRACT_VERSION
            )),
        }
    }
    fn write_mode(&self, mode: SourceSyncMode) -> Result<WriteMode, Diagnostic> {
        mode_for(&self.0, mode)
    }
    fn contract_mismatch(&self) -> Diagnostic {
        clyote_core::diagnostic(
            "CLY-SHEETS-DESTINATION-INVALID",
            "destination",
            "/schema",
            "Google Sheets destination output identity does not match.",
        )
    }
}

/// Full refresh with append or overwrite, and incremental with append. A spreadsheet offers no
/// conditional write to fence a cursor kept in it, so an incremental selection needs a control
/// location in the document (`control`): the document-level check is [`mode_for`], and the static
/// pair here only lets such a document through.
const SHEETS_MODE_PAIRS: &[ModePair] = &[
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Append,
    },
    ModePair {
        source: SourceSyncMode::FullRefresh,
        destination: WriteMode::Overwrite,
    },
    ModePair {
        source: SourceSyncMode::Incremental,
        destination: WriteMode::Append,
    },
];

/// The write mode of a source mode for this document, or the refusal that names what is missing.
fn mode_for(
    config: &SheetsDestinationConfig,
    source: SourceSyncMode,
) -> Result<WriteMode, Diagnostic> {
    if !capabilities().supports_pair(source, config.mode) {
        return Err(clyote_core::diagnostic(
            "CLY-SYNC-DESTINATION-INCOMPATIBLE",
            "destination",
            "/write_mode",
            "Google Sheets destination supports full_refresh with append or overwrite, and incremental with append.",
        ));
    }
    if source == SourceSyncMode::Incremental && config.control.is_none() {
        return Err(clyote_core::diagnostic(
            "CLY-SYNC-DESTINATION-INCOMPATIBLE",
            "destination",
            "/control",
            "An incremental stream needs a control location: a spreadsheet cannot fence a cursor, so set control to the store that keeps it (object store, directory or PostgreSQL).",
        ));
    }
    Ok(config.mode)
}

fn capabilities() -> OperationCapabilities {
    OperationCapabilities {
        mode_pairs: SHEETS_MODE_PAIRS,
        default_write_mode: Some(WriteMode::Append),
        control_columns: true,
        // One commit unit: the run. Window checkpoints publish with the run.
        checkpoint: destinations::CheckpointBehavior::WithRun,
        checkpoint_write_modes: &[WriteMode::Append],
        unsupported_config_fields: &[],
    }
}

struct SheetsDestinationContract;

impl DestinationContract for SheetsDestinationContract {
    fn source_records(&self, destination: &Value) -> destinations::SourceRecords {
        destinations::SourceRecords::in_control_location(destination)
    }

    fn records_protection(&self) -> bool {
        false
    }

    fn storage_requirements(&self) -> destinations::StorageRequirements {
        destinations::StorageRequirements {
            data: destinations::DataStorage::AdapterManaged,
            control: destinations::ControlStorage::AdapterManaged,
        }
    }

    fn capabilities(&self, _: DestinationOperation) -> Option<OperationCapabilities> {
        Some(capabilities())
    }

    fn specification(&self) -> Option<Value> {
        Some(capabilities().constrain_specification(json!({
            "connection_specification": {
                "type": "object",
                "additionalProperties": false,
                "required": ["type", "spreadsheet_id"],
                "properties": {
                    "type": { "const": "sheets" },
                    "spreadsheet_id": { "type": "string", "minLength": 1, "maxLength": 128 },
                    "sheet_prefix": { "type": "string", "maxLength": 64, "default": "" },
                    "endpoint": { "type": "string", "minLength": 1, "maxLength": 512 },
                    "access_token_secret": { "type": "string", "maxLength": 512, "secret": true },
                    "control": { "type": "object" },
                    "control_secret": { "type": "string", "maxLength": 512, "secret": true },
                    "write_mode": { "type": "string" },
                    "schema": { "type": "object" },
                    "stream_schemas": { "type": "object", "additionalProperties": { "type": "object" } }
                }
            }
        })))
    }

    fn allowed_fields(&self) -> &'static [&'static str] {
        SUPPORTED_FIELDS
    }

    fn validate(&self, value: &Value, streams: &[StreamSelection]) -> Vec<Diagnostic> {
        let config = match SheetsDestinationConfig::parse(value) {
            Ok(c) => c,
            Err(path) => {
                return vec![clyote_core::diagnostic(
                    "CLY-SHEETS-DESTINATION-INVALID",
                    "destination",
                    path,
                    "Invalid Google Sheets destination configuration.",
                )];
            }
        };
        let mut errors = Vec::new();
        for stream in streams {
            let source_mode = match stream.sync_mode.as_deref() {
                Some("full_refresh") => SourceSyncMode::FullRefresh,
                Some("incremental") => SourceSyncMode::Incremental,
                _ => continue,
            };
            if let Err(refusal) = mode_for(&config, source_mode) {
                errors.push(refusal);
            }
        }
        if let Some(Err((path, message))) = config.control.as_ref().map(ControlLocation::check) {
            errors.push(clyote_core::diagnostic(
                "CLY-SHEETS-DESTINATION-INVALID",
                "destination",
                path,
                message,
            ));
        }
        errors
    }

    fn load(&self, value: &Value) -> Result<Arc<dyn LoadedDestination>, Diagnostic> {
        SheetsDestinationConfig::parse(value)
            .map(|c| Arc::new(LoadedSheets(c)) as Arc<dyn LoadedDestination>)
            .map_err(|path| {
                clyote_core::diagnostic(
                    "CLY-SHEETS-DESTINATION-INVALID",
                    "destination",
                    path,
                    "Invalid Google Sheets destination configuration.",
                )
            })
    }
}

/// Build the ordered header names for a Google Sheets tab: declared schema properties
/// followed by the Clyote output contract payload and control columns.
pub fn sheet_headers(schema: Option<&Value>) -> Vec<String> {
    let mut headers: Vec<String> = schema
        .and_then(|s| s.get("properties"))
        .and_then(Value::as_object)
        .map(|props| props.keys().cloned().collect())
        .unwrap_or_default();
    headers.push(PAYLOAD_COLUMN.to_owned());
    for col in CONTROL_COLUMNS {
        headers.push(col.name.to_owned());
    }
    headers
}

/// Encode one record into a Google Sheets cell row aligned to `headers` + the output contract.
/// The control values come from `context` (see [`clyote_core::output_contract::RunLoad`]);
/// `record_index` is the row's position in the stream's extraction.
pub fn encode_sheet_row(
    record: &Value,
    data_columns: &[String],
    context: &RecordContext,
    stream_index: usize,
    record_index: usize,
) -> Result<(Vec<Value>, ControlValues), ExecutionError> {
    let canonical = canonical_json(record).map_err(|_| ExecutionError::Response)?;
    let input = RowInput {
        stream_index,
        record_index,
        canonical: &canonical,
        extracted_at: context.extracted_at,
        context: Some(context),
        content_identity: false,
        changes: &[],
    };
    let control = ControlValues::derive(&input).map_err(|_| ExecutionError::Response)?;
    let mut row = Vec::with_capacity(data_columns.len() + 1 + CONTROL_COLUMNS.len());
    for col in data_columns {
        let cell = match record.get(col) {
            None | Some(Value::Null) => Value::String(String::new()),
            Some(Value::String(s)) => Value::String(s.clone()),
            Some(Value::Bool(b)) => Value::Bool(*b),
            Some(Value::Number(n)) => Value::Number(n.clone()),
            Some(other) => Value::String(other.to_string()),
        };
        row.push(cell);
    }
    row.push(Value::String(control.payload.clone()));
    row.push(Value::String(control.raw_id.to_string()));
    row.push(Value::String(
        control
            .extracted_at
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    ));
    row.push(Value::String(
        control
            .loaded_at
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    ));
    row.push(
        control
            .generation_id
            .map_or_else(|| Value::String(String::new()), |g| json!(g)),
    );
    row.push(Value::String(control.meta.clone()));
    Ok((row, control))
}

/// Why a publication to Google Sheets was refused or failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SheetsWriteError {
    /// An overwrite received no rows for a stream. Nothing was sent.
    EmptyOverwrite,
    /// Two selected streams resolve to the same tab. Nothing was sent.
    TabCollision,
    /// An append target exists and its first row is not the expected header. Nothing was written
    /// to that tab.
    LayoutMismatch,
    /// A request failed or the service answered outside the 2xx range.
    Transport,
}

impl SheetsWriteError {
    /// The stable outcome code of the failed run.
    pub fn safe_code(self) -> &'static str {
        match self {
            Self::EmptyOverwrite => "empty_overwrite_rejected",
            Self::TabCollision => "destination_target_collision",
            Self::LayoutMismatch => "destination_layout_mismatch",
            Self::Transport => "destination_write_failed",
        }
    }
}

/// The rows of one stream and the tab they are published to.
#[derive(Clone, Debug)]
pub struct TabWrite<'a> {
    pub tab_name: String,
    pub rows: &'a [Vec<Value>],
}

/// The tab of a stream: the configured prefix, the namespace and a dot when the stream has a
/// namespace, then the stream name. `stream_key` is the JSON text `[namespace, name]`.
pub fn tab_name_for_stream(sheet_prefix: &str, stream_key: &str) -> String {
    let (namespace, name): (Option<String>, String) =
        serde_json::from_str(stream_key).unwrap_or((None, stream_key.to_owned()));
    match namespace.filter(|n| !n.is_empty()) {
        Some(namespace) => format!("{sheet_prefix}{namespace}.{name}"),
        None => format!("{sheet_prefix}{name}"),
    }
}

/// What the spreadsheet says about one existing tab.
pub(crate) struct TabProperties {
    sheet_id: i64,
    pub(crate) rows: u64,
    columns: u64,
}

fn send_json(
    http: &mut dyn HttpPort,
    step: &'static str,
    method: HttpMethod,
    url: String,
    bearer_token: &str,
    body: Option<&Value>,
    max_response_bytes: usize,
) -> Result<Value, SheetsWriteError> {
    let mut headers = BTreeMap::new();
    headers.insert("Authorization".to_owned(), format!("Bearer {bearer_token}"));
    if body.is_some() {
        headers.insert("Content-Type".to_owned(), "application/json".to_owned());
    }
    let body = match body {
        Some(value) => Some(serde_json::to_vec(value).map_err(|_| SheetsWriteError::Transport)?),
        None => None,
    };
    let request = HttpRequest {
        method,
        url,
        headers,
        body,
        json_rpc_id: None,
        transport: clyote_core::execution::HttpTransportOptions::service(),
    };
    let response = http
        .send(&request, max_response_bytes, Duration::from_secs(30))
        .map_err(|error| {
            steps::note_port_error(step, &error);
            SheetsWriteError::Transport
        })?;
    if !(200..300).contains(&response.status) {
        steps::note_answer(step, response.status);
        return Err(SheetsWriteError::Transport);
    }
    serde_json::from_slice(&response.body).map_err(|_| {
        steps::note(step, "response_invalid");
        SheetsWriteError::Transport
    })
}

/// Read the id and grid size of every tab.
fn read_tabs(
    http: &mut dyn HttpPort,
    config: &SheetsDestinationConfig,
    bearer_token: &str,
    max_response_bytes: usize,
) -> Result<BTreeMap<String, TabProperties>, SheetsWriteError> {
    let url = format!(
        "{}/spreadsheets/{}?fields=sheets.properties",
        config.api_root, config.spreadsheet_id
    );
    let document = send_json(
        http,
        "tabs_read",
        HttpMethod::Get,
        url,
        bearer_token,
        None,
        max_response_bytes,
    )?;
    tab_properties(&document).ok_or(SheetsWriteError::Transport)
}

/// The tabs of a `spreadsheets.get` answer, keyed by the lowercase title: the service refuses two
/// tabs whose titles differ only in case, so a title is matched without regard to case.
pub(crate) fn tab_properties(document: &Value) -> Option<BTreeMap<String, TabProperties>> {
    let mut tabs = BTreeMap::new();
    for sheet in document
        .get("sheets")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or(&[])
    {
        let properties = &sheet["properties"];
        let title = properties["title"].as_str()?;
        // The service omits a zero-valued field, and the first tab of a spreadsheet has id 0.
        let sheet_id = properties.get("sheetId").map_or(Some(0), Value::as_i64)?;
        let grid = &properties["gridProperties"];
        tabs.insert(
            title.to_lowercase(),
            TabProperties {
                sheet_id,
                rows: grid["rowCount"].as_u64().unwrap_or(0),
                columns: grid["columnCount"].as_u64().unwrap_or(0),
            },
        );
    }
    Some(tabs)
}

/// One literal cell. An empty string is an empty cell; a string is never read as a formula.
fn cell_data(value: &Value) -> Value {
    match value {
        Value::Null => json!({}),
        Value::String(text) if text.is_empty() => json!({}),
        Value::String(text) => json!({ "userEnteredValue": { "stringValue": text } }),
        Value::Bool(flag) => json!({ "userEnteredValue": { "boolValue": flag } }),
        Value::Number(number) => json!({ "userEnteredValue": { "numberValue": number } }),
        other => json!({ "userEnteredValue": { "stringValue": other.to_string() } }),
    }
}

fn row_data(headers: &[String], rows: &[Vec<Value>]) -> Vec<Value> {
    let header: Vec<Value> = headers
        .iter()
        .map(|name| cell_data(&Value::String(name.clone())))
        .collect();
    std::iter::once(json!({ "values": header }))
        .chain(
            rows.iter()
                .map(|row| json!({ "values": row.iter().map(cell_data).collect::<Vec<_>>() })),
        )
        .collect()
}

/// The requests that give one tab exactly the header and `rows`: the tab is created when it is
/// absent, grown when its grid is too small, and every cell of the whole tab that the new rows
/// do not cover is cleared by the same `updateCells` request.
fn replace_tab_requests(
    existing: Option<&TabProperties>,
    new_sheet_id: i64,
    tab_name: &str,
    headers: &[String],
    rows: &[Vec<Value>],
) -> Vec<Value> {
    let needed_rows = rows.len() as u64 + 1;
    let needed_columns = headers.len() as u64;
    let mut requests = Vec::new();
    let sheet_id = match existing {
        Some(tab) => {
            if tab.rows < needed_rows {
                requests.push(json!({ "appendDimension": {
                    "sheetId": tab.sheet_id,
                    "dimension": "ROWS",
                    "length": needed_rows - tab.rows,
                }}));
            }
            if tab.columns < needed_columns {
                requests.push(json!({ "appendDimension": {
                    "sheetId": tab.sheet_id,
                    "dimension": "COLUMNS",
                    "length": needed_columns - tab.columns,
                }}));
            }
            tab.sheet_id
        }
        None => {
            requests.push(json!({ "addSheet": { "properties": {
                "sheetId": new_sheet_id,
                "title": tab_name,
                "gridProperties": { "rowCount": needed_rows, "columnCount": needed_columns },
            }}}));
            new_sheet_id
        }
    };
    requests.push(json!({ "updateCells": {
        "range": { "sheetId": sheet_id },
        "rows": row_data(headers, rows),
        "fields": "userEnteredValue",
    }}));
    requests
}

fn batch_update(
    http: &mut dyn HttpPort,
    step: &'static str,
    config: &SheetsDestinationConfig,
    bearer_token: &str,
    requests: Vec<Value>,
    max_response_bytes: usize,
) -> Result<(), SheetsWriteError> {
    let url = format!(
        "{}/spreadsheets/{}:batchUpdate",
        config.api_root, config.spreadsheet_id
    );
    send_json(
        http,
        step,
        HttpMethod::Post,
        url,
        bearer_token,
        Some(&json!({ "requests": requests })),
        max_response_bytes,
    )
    .map(|_| ())
}

fn quoted_range(tab_name: &str, cells: &str) -> String {
    percent_encode_range(&format!("'{}'!{cells}", tab_name.replace('\'', "''")))
}

/// Read the cell values of `cells` in one tab, as the service formats them.
fn read_values(
    http: &mut dyn HttpPort,
    step: &'static str,
    config: &SheetsDestinationConfig,
    bearer_token: &str,
    tab_name: &str,
    cells: Option<&str>,
    max_response_bytes: usize,
) -> Result<Vec<Value>, SheetsWriteError> {
    let range = match cells {
        Some(cells) => quoted_range(tab_name, cells),
        None => percent_encode_range(&format!("'{}'", tab_name.replace('\'', "''"))),
    };
    let url = format!(
        "{}/spreadsheets/{}/values/{}",
        config.api_root, config.spreadsheet_id, range
    );
    let document = send_json(
        http,
        step,
        HttpMethod::Get,
        url,
        bearer_token,
        None,
        max_response_bytes,
    )?;
    Ok(document
        .get("values")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default())
}

/// Whether an existing tab of `grid_rows` rows has a value anywhere below its header. Only a
/// sure "no" lets an empty overwrite go on.
fn has_rows_below_header(
    http: &mut dyn HttpPort,
    config: &SheetsDestinationConfig,
    bearer_token: &str,
    tab_name: &str,
    grid_rows: u64,
    max_response_bytes: usize,
) -> Result<bool, SheetsWriteError> {
    let mut look = |cells: Option<&str>| {
        read_values(
            &mut *http,
            "tab_read",
            config,
            bearer_token,
            tab_name,
            cells,
            max_response_bytes,
        )
    };
    Ok(match grid_rows {
        // The grid ends at the header, and the service refuses a range outside the grid.
        1 => false,
        // The answer named no row count, so no range can be named: the whole tab is read.
        0 => look(None)?
            .iter()
            .skip(1)
            .any(|row| row.as_array().is_none_or(|cells| !cells.is_empty())),
        // Row 2 settles most tabs that have rows, however long they are. A blank one says nothing
        // about the rows under it. The service leaves trailing empty rows out of an answer.
        rows => {
            !look(Some("2:2"))?.is_empty()
                || (rows > 2 && !look(Some(&format!("3:{rows}")))?.is_empty())
        }
    })
}

/// Publish the rows of every selected stream to its tab through `http`, every tab under the same
/// header. See [`publish_headed_tabs`].
///
/// # Errors
/// As [`publish_headed_tabs`].
pub fn publish_tabs(
    http: &mut dyn HttpPort,
    config: &SheetsDestinationConfig,
    bearer_token: &str,
    headers: &[String],
    tabs: &[TabWrite<'_>],
    max_response_bytes: usize,
) -> Result<(), SheetsWriteError> {
    let headers = vec![headers.to_vec(); tabs.len()];
    publish_headed_tabs(
        http,
        config,
        bearer_token,
        &headers,
        tabs,
        max_response_bytes,
    )
}

/// Publish the rows of every selected stream to its tab through `http`, each tab under its own
/// header: `headers[n]` is the header of `tabs[n]`.
///
/// Two streams that resolve to one tab are refused before the first request. An overwrite with a
/// stream that has no rows is refused, before any write, only when its tab has a row below the
/// header; a tab that is missing or has none takes the header alone.
///
/// Overwrite sends one `spreadsheets.batchUpdate` for all tabs. The service applies all of its
/// requests or none, so the previous content of every tab stays until the replacement of all of
/// them is accepted, and no cell of the previous content outlives it.
///
/// Append writes to a tab only after its header is known to be the expected one: a missing tab
/// is created with the header and its first rows in one `spreadsheets.batchUpdate`, an existing
/// tab with no value at all gets the header and its first rows the same way, and an existing tab
/// must carry exactly the expected header in its first row. A tab that streams of unlike schemas
/// were appended to before each had columns of its own holds the payload and control columns
/// alone: it goes on taking those. The rows go out in requests of a
/// bounded row count and size (see [`MAX_ROWS_PER_REQUEST`] and [`MAX_REQUEST_BYTES`]), so a
/// request that fails part-way leaves the earlier ones in the tab, and appending to several tabs
/// is not atomic across tabs. Overwrite is the exception: it stays one request, so that the
/// previous content of every tab is replaced whole or not at all.
///
/// # Errors
/// The refusal, or the failure of a request.
pub fn publish_headed_tabs(
    http: &mut dyn HttpPort,
    config: &SheetsDestinationConfig,
    bearer_token: &str,
    headers: &[Vec<String>],
    tabs: &[TabWrite<'_>],
    max_response_bytes: usize,
) -> Result<(), SheetsWriteError> {
    let mut seen = std::collections::BTreeSet::new();
    for tab in tabs {
        if !seen.insert(tab.tab_name.to_lowercase()) {
            steps::note_refusal("tab_collision", &ExecutionError::Configuration);
            return Err(SheetsWriteError::TabCollision);
        }
    }
    let overwrite = config.mode == WriteMode::Overwrite;
    // An overwrite also writes the tabs of empty streams (the header alone); an append has
    // nothing to add to them.
    let pending: Vec<(&TabWrite<'_>, &Vec<String>)> = tabs
        .iter()
        .zip(headers)
        .filter(|(tab, _)| overwrite || !tab.rows.is_empty())
        .collect();
    if pending.is_empty() {
        return Ok(());
    }
    let existing = read_tabs(http, config, bearer_token, max_response_bytes)?;
    for (tab, _) in pending.iter().filter(|(tab, _)| tab.rows.is_empty()) {
        let Some(properties) = existing.get(&tab.tab_name.to_lowercase()) else {
            continue;
        };
        if has_rows_below_header(
            http,
            config,
            bearer_token,
            &tab.tab_name,
            properties.rows,
            max_response_bytes,
        )? {
            let stream = tab
                .tab_name
                .strip_prefix(&config.sheet_prefix)
                .unwrap_or(&tab.tab_name);
            clyote_core::destinations::note_empty_overwrite(stream, "its tab", false);
            return Err(SheetsWriteError::EmptyOverwrite);
        }
    }
    let mut used: std::collections::BTreeSet<i64> =
        existing.values().map(|tab| tab.sheet_id).collect();
    let mut new_sheet_id = || allocate_sheet_id(&mut used);
    if overwrite {
        let mut requests = Vec::new();
        for (tab, headers) in &pending {
            requests.extend(replace_tab_requests(
                existing.get(&tab.tab_name.to_lowercase()),
                new_sheet_id(),
                &tab.tab_name,
                headers,
                tab.rows,
            ));
        }
        return batch_update(
            http,
            "tab_replace",
            config,
            bearer_token,
            requests,
            max_response_bytes,
        );
    }
    let bare = sheet_headers(None);
    let cells =
        |names: &[String]| -> Vec<Value> { names.iter().cloned().map(Value::String).collect() };
    // Every tab is read and judged before any is written: a tab whose header does not match
    // stops the run with nothing written to the tabs that came before it.
    let mut plan = Vec::with_capacity(pending.len());
    for (tab, headers) in pending {
        let found = existing.get(&tab.tab_name.to_lowercase());
        let expected = cells(headers);
        let mut rows = Cow::Borrowed(tab.rows);
        let initialise = match found {
            None => true,
            Some(_) => {
                let first_row = read_values(
                    http,
                    "header_read",
                    config,
                    bearer_token,
                    &tab.tab_name,
                    Some("1:1"),
                    max_response_bytes,
                )?;
                match first_row.first().and_then(Value::as_array) {
                    Some(row) if *row == expected => false,
                    // The tab of a stream that had no column of its own. The columns of a
                    // record come first in a row, the payload and control columns after them.
                    Some(row) if !config.stream_schemas.is_empty() && *row == cells(&bare) => {
                        let data = headers.len().saturating_sub(bare.len());
                        rows = Cow::Owned(
                            tab.rows
                                .iter()
                                .map(|row| row.iter().skip(data).cloned().collect())
                                .collect(),
                        );
                        false
                    }
                    Some(row) if !row.is_empty() => return Err(layout_mismatch()),
                    // No header. The tab is a target only when it holds no value anywhere.
                    _ => {
                        let any = read_values(
                            http,
                            "tab_read",
                            config,
                            bearer_token,
                            &tab.tab_name,
                            None,
                            max_response_bytes,
                        )?;
                        if !any.is_empty() {
                            return Err(layout_mismatch());
                        }
                        true
                    }
                }
            }
        };
        plan.push((tab, headers, rows, found, initialise));
    }
    for (tab, headers, rows, found, initialise) in &plan {
        let mut chunks = request_chunks(rows).into_iter();
        if *initialise {
            // A new or empty tab gets its header with the first rows, and the rest follow.
            let first = chunks.next().unwrap_or(&[]);
            let requests =
                replace_tab_requests(*found, new_sheet_id(), &tab.tab_name, headers, first);
            batch_update(
                http,
                "tab_create",
                config,
                bearer_token,
                requests,
                max_response_bytes,
            )?;
        }
        for rows in chunks {
            let url = format!(
                "{}/spreadsheets/{}/values/{}:append?valueInputOption=RAW&insertDataOption=INSERT_ROWS",
                config.api_root,
                config.spreadsheet_id,
                quoted_range(&tab.tab_name, "A1")
            );
            send_json(
                http,
                "rows_append",
                HttpMethod::Post,
                url,
                bearer_token,
                Some(&json!({ "values": rows })),
                max_response_bytes,
            )?;
        }
    }
    Ok(())
}

/// Notes the refusal of a tab whose first row is not the expected header, and returns the error.
fn layout_mismatch() -> SheetsWriteError {
    steps::note_refusal("layout_mismatch", &ExecutionError::Sink);
    SheetsWriteError::LayoutMismatch
}

/// Split `rows` into consecutive runs that one request may carry: at most
/// [`MAX_ROWS_PER_REQUEST`] rows and about [`MAX_REQUEST_BYTES`] of row text, and at least one row
/// each. The runs go out in order, so a retry after a failure part-way sends the rows again from
/// the first run, which is the duplicate window of an at-least-once destination.
fn request_chunks(rows: &[Vec<Value>]) -> Vec<&[Vec<Value>]> {
    let mut chunks = Vec::new();
    let mut start = 0;
    let mut bytes = 0_usize;
    for (index, row) in rows.iter().enumerate() {
        let size = serde_json::to_vec(row).map_or(0, |text| text.len());
        let full = index - start >= MAX_ROWS_PER_REQUEST
            || (index > start && bytes.saturating_add(size) > MAX_REQUEST_BYTES);
        if full {
            chunks.push(&rows[start..index]);
            start = index;
            bytes = 0;
        }
        bytes = bytes.saturating_add(size);
    }
    if start < rows.len() {
        chunks.push(&rows[start..]);
    }
    chunks
}

/// A sheet id for a new tab. Google stores it as a signed 32-bit integer, so an id above
/// `i32::MAX` is refused with HTTP 400. The id is the one after the highest in use when that
/// fits, and otherwise the lowest unused positive id. The ids in use are few (one per tab), so
/// the search ends.
pub(crate) fn allocate_sheet_id(used: &mut std::collections::BTreeSet<i64>) -> i64 {
    let max = i64::from(i32::MAX);
    let after_highest = used
        .iter()
        .next_back()
        .copied()
        .unwrap_or(0)
        .saturating_add(1);
    let id = if (1..=max).contains(&after_highest) {
        after_highest
    } else {
        (1..=max).find(|id| !used.contains(id)).unwrap_or(max)
    };
    used.insert(id);
    id
}

fn percent_encode_range(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len() * 2);
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'!' | b':') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

struct BufferSink {
    load: RunLoad,
    stream_keys: BTreeMap<usize, String>,
    /// The columns of each stream index.
    data_columns: BTreeMap<usize, Vec<String>>,
    rows_by_stream: BTreeMap<usize, Vec<Vec<Value>>>,
    held: BufferedRows,
}

impl RecordSink for BufferSink {
    fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
        let entry = self.rows_by_stream.entry(stream).or_default();
        let key = self
            .stream_keys
            .get(&stream)
            .cloned()
            .unwrap_or_else(|| format!("[null,\"stream_{stream}\"]"));
        let context = self.load.start_context(&key);
        let columns = self
            .data_columns
            .get(&stream)
            .map_or(&[][..], Vec::as_slice);
        for record in records {
            let ordinal = entry.len();
            let (row, _) = encode_sheet_row(record, columns, &context, stream, ordinal)?;
            self.held.hold_cells(&row);
            entry.push(row);
        }
        Ok(())
    }

    fn destination_buffer_metrics(&self) -> DestinationBufferMetrics {
        self.held.metrics()
    }
}

pub struct SheetsDestinationRuntime;

impl DestinationRuntime for SheetsDestinationRuntime {
    fn run(&self, invocation: RunInvocation<'_>, _: Option<&Prepared>) -> RunResult {
        let config = destination_config(invocation.loaded)
            .cloned()
            .ok_or(RunFailure::Execution("destination_invalid"))?;
        match config.control.clone() {
            Some(location) => run_controlled(invocation, config, &location),
            None => run_without_control(invocation, config),
        }
    }

    fn describe_outputs(&self, manifest: &RunManifest) -> RunOutputs {
        describe(manifest)
    }
}

/// Refuses to send the login of this machine to an `endpoint` it may not go to.
fn machine_login_allowed(config: &SheetsDestinationConfig) -> Result<(), ExecutionError> {
    check_identity_host(
        GOOGLE_IDENTITY,
        &config.api_root,
        None,
        "a token of your own in access_token_secret",
    )
}

/// A full-refresh run with no control location: the rows go to the tabs and nothing else is
/// kept.
fn run_without_control(
    invocation: RunInvocation<'_>,
    config: SheetsDestinationConfig,
) -> RunResult {
    {
        let RunInvocation {
            loaded,
            run_id,
            attempt_id,
            limits,
            http,
            secrets,
            clock,
            cancellation,
            ..
        } = invocation;
        let started_at = clock.now();
        let selected = loaded.plan.selected_stream_descriptors();
        let headers: Vec<Vec<String>> = selected
            .iter()
            .map(|s| config.headers_of(&s.stream_key))
            .collect();
        let data_columns = selected
            .iter()
            .map(|s| (s.source_index, config.data_columns_of(&s.stream_key)))
            .collect();
        // Validation refuses an incremental selection without a control location. This is the
        // same refusal for a caller that reaches the runtime without it: nothing is kept here
        // that could hold a cursor, so nothing may be read as one.
        if selected
            .iter()
            .any(|s| s.source_mode == SourceSyncMode::Incremental)
        {
            return Err(RunFailure::Execution("incremental_unsupported"));
        }
        let stream_keys: BTreeMap<usize, String> = selected
            .iter()
            .map(|s| (s.source_index, s.stream_key.clone()))
            .collect();
        // The load begins here, after the configuration is read and before the first record.
        let mut sink = BufferSink {
            load: RunLoad::new(
                &loaded.pipeline_id,
                run_id,
                attempt_id,
                started_at,
                clock.now(),
            ),
            stream_keys,
            data_columns,
            rows_by_stream: BTreeMap::new(),
            held: BufferedRows::for_run(limits, loaded.plan.resources().memory_bytes),
        };
        let mut dyn_secrets = DynSecrets(secrets);
        let context = SourceRunContext {
            config: loaded.plan.source_config(),
            secret_references: loaded.plan.secret_references(),
            selected_streams: selected.clone(),
            adapter_plan: loaded.plan.source_adapter_plan(),
            committed_cursor_states: BTreeMap::new(),
            limits,
            mode: Mode::Extract,
            allow_incremental: false,
            pins: &loaded.resolver_secret_pins,
            http,
            secrets: &mut dyn_secrets,
            clock,
            sink: clyote_core::protect::SourceSink::new(&mut sink, loaded.plan.protection()),
            lease_supervisor: None,
            cancellation: Some(cancellation),
        };
        let _outcome = loaded
            .plan
            .execute_selected_checked(loaded.plan.source_type(), context)
            .map_err(|error| {
                RunFailure::Execution(
                    if matches!(
                        error,
                        clyote_core::execution::ExecutionError::QualityCheckFailed
                    ) {
                        clyote_core::quality::CODE_CHECK_FAILED
                    } else {
                        "source_execution_failed"
                    },
                )
            })?;

        let bearer_token = if let Some(secret_ref) = &config.access_token_secret {
            let resolved = clyote_core::execution::resolve_destination_secret(
                &mut dyn_secrets,
                secret_ref,
                None,
                Duration::from_secs(10),
            )
            .map_err(|_| {
                steps::note("secret_resolve", "secret_unavailable");
                RunFailure::Execution("secret_unavailable")
            })?;
            resolved.value
        } else {
            machine_login_allowed(&config).map_err(|error| {
                steps::note_refusal("credential_obtain", &error);
                RunFailure::Execution(error.code())
            })?;
            let mut provider = GoogleAdcTokenProvider::with_scopes(&[SHEETS_WRITE_SCOPE]);
            let tok = provider
                .access_token(Duration::from_secs(10))
                .map_err(|_| {
                    steps::note("credential_obtain", "secret_unavailable");
                    RunFailure::Execution("secret_unavailable")
                })?;
            tok.expose_to_authorization_header().to_owned()
        };

        let identity = LoadedSheets(config.clone()).output_identity();
        let tabs: Vec<TabWrite<'_>> = selected
            .iter()
            .map(|s| TabWrite {
                tab_name: tab_name_for_stream(&config.sheet_prefix, &s.stream_key),
                rows: sink
                    .rows_by_stream
                    .get(&s.source_index)
                    .map(Vec::as_slice)
                    .unwrap_or(&[]),
            })
            .collect();
        publish_headed_tabs(
            http,
            &config,
            &bearer_token,
            &headers,
            &tabs,
            limits.response_bytes,
        )
        .map_err(|error| RunFailure::Execution(error.safe_code()))?;
        let mut external_outputs = Vec::new();
        let mut total_records = 0u64;
        for (s, tab) in selected.iter().zip(&tabs) {
            total_records += tab.rows.len() as u64;
            external_outputs.push(ExternalCommittedOutput {
                stream: s.stream_key.clone(),
                identity: identity.clone(),
                target: ExternalTableRef {
                    project: String::new(),
                    dataset: config.spreadsheet_id.clone(),
                    table: tab.tab_name.clone(),
                },
                mode: config.mode,
                source_mode: s.source_mode,
                records: tab.rows.len() as u64,
                evolution: None,
            });
        }

        let finished_at = clock.now();
        let output_tables = external_outputs.len();
        let manifest = RunManifest {
            source_schema_observations: BTreeMap::new(),
            schema_version: 1,
            pipeline_id: loaded.pipeline_id.clone(),
            run_id: run_id.to_owned(),
            attempt_id: attempt_id.to_owned(),
            status: TerminalStatus::Succeeded,
            created_at: started_at,
            finished_at,
            configuration: ManifestInputs {
                schema_version: 1,
                source_sha256: loaded.report.source_sha256.clone(),
                pipeline_sha256: loaded.report.pipeline_sha256.clone(),
                destination_sha256: loaded.report.destination_sha256.clone(),
                source_type: Some(loaded.source_type.clone()),
                destination_type: DESTINATION_TYPE.to_owned(),
                selected_streams: selected.len(),
                selected_stream_names: selected.iter().map(|s| s.stream_key.clone()).collect(),
                ..ManifestInputs::default()
            },
            counts: ManifestCounts {
                records: total_records,
                output_objects: 0,
                output_tables,
            },
            outputs: Vec::new(),
            external_outputs,
            cursor_boundaries: BTreeMap::new(),
            safe_error_code: None,
            http_error: None,
            execution_failure: None,
            step_failure: None,
            transport_kind: Some("sheets".to_owned()),
            destination_buffer_peak_bytes: None,
            memory_estimate: None,
            continuation: BTreeMap::new(),
            ended_by_expiry: false,
            windows_remaining: false,
            partition_states_evicted: 0,
            checkpoint_outputs: Vec::new(),
            dedup_deltas: false,
            ended_streams: Vec::new(),
            run_progress: None,
            idle: None,
            publication_warnings: Vec::new(),
            table_folders: Default::default(),
            partition_retries: BTreeMap::new(),
            repair_stop: None,
        };
        Ok((manifest, false))
    }
}

fn describe(manifest: &RunManifest) -> RunOutputs {
    {
        let lines = if manifest.status == TerminalStatus::Succeeded {
            manifest
                .external_outputs
                .iter()
                .map(|o| {
                    format!(
                        "Wrote {} rows to Google Sheet {} tab {}",
                        o.records, o.target.dataset, o.target.table
                    )
                })
                .collect()
        } else {
            Vec::new()
        };
        let rows = manifest
            .external_outputs
            .iter()
            .map(|o| {
                json!({
                    "stream": o.stream,
                    "spreadsheet_id": o.target.dataset,
                    "tab": o.target.table,
                    "records": o.records,
                })
            })
            .collect();
        RunOutputs {
            lines,
            json: vec![("sheets_outputs", Value::Array(rows))],
        }
    }
}

pub fn register_destination() -> Result<(), &'static str> {
    destinations::register(DestinationRegistration {
        destination_type: DESTINATION_TYPE,
        contract: Arc::new(SheetsDestinationContract),
        flags: DestinationFlags {
            skip_previous_object_reads: true,
            retries_expired_runs: true,
            accepts_files: false,
        },
        terminal_records: Some(Arc::new(ControlReceiptReader {
            destination_type: DESTINATION_TYPE,
            record_prefix: SHEETS_COMMIT_PREFIX,
            target_ok: tab_target_ok,
        })),
    })
    .map_err(|_| "Google Sheets destination contract registration rejected")?;
    destinations::register_runtime(DESTINATION_TYPE, Arc::new(SheetsDestinationRuntime));
    Ok(())
}

pub fn destination_config(loaded: &ValidatedConfiguration) -> Option<&SheetsDestinationConfig> {
    loaded
        .external_destination
        .as_ref()?
        .as_any()
        .downcast_ref::<LoadedSheets>()
        .map(|l| &l.0)
}

#[cfg(test)]
#[path = "../tests/unit/destination.rs"]
mod tests;
