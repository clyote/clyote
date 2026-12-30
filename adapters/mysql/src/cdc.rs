//! Dynamic catalog discovery and native MySQL Binlog CDC (`kind: mysql`).
//!
//! - Dynamic catalog discovery inspects `information_schema` tables, columns, and
//!   primary-key constraints so a MySQL source never requires pre-fixed tables.
//! - Native CDC opens a consistent repeatable-read snapshot and reads the binlog
//!   `(file, pos)` while a global read lock holds writers back, so the coordinate
//!   and the snapshot describe the same point. It then streams row-level
//!   `WriteRows`, `UpdateRows`, and `DeleteRows` binlog events via `COM_BINLOG_DUMP`
//!   (`BINLOG_DUMP_NON_BLOCK`) using `mysql_async::BinlogStream`.
//! - Capture needs full row images and full JSON values. The server settings are
//!   checked before any read, and the decoder refuses an event that still omits a
//!   column or carries a partial JSON update instead of writing a null.
//! - A row of the log carries its values by position. [`crate::table_layout`] says which column
//!   each one belongs to, and refuses the row when an `ALTER TABLE` has made that uncertain.
//! - The position never passes a change that was not delivered. [`crate::cdc_log`] says what
//!   each event of the log means and where the next run may start.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine;
use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use clyote_core::commit::{CursorStateKind, SourceSyncMode};
use clyote_core::execution::{
    DiscoveredStream, ExecutionError, ExecutionOutcome, RowNulls, SourceRefusal, SyncMode,
};
use clyote_core::mapping::value_forms::number_of_double;
use clyote_core::output_contract::{CDC_CURSOR_COLUMN, CDC_DELETED_AT_COLUMN, CDC_OP_COLUMN};
use clyote_core::postgres_contract::valid_identifier;
use clyote_core::sources::columns::refuse_missing;
use clyote_core::sources::{
    SelectedSourceStream, SourceCursorKind, SourceDocumentPlan, SourceRunContext,
    SourceStreamDefinition, TableSample,
};
use futures_util::StreamExt;
use mysql_async::binlog::events::RowsEventData;
use mysql_async::binlog::jsonb::{JsonContainer, JsonDom, JsonNumber, JsonScalar};
use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::prelude::Queryable;
use mysql_async::{BinlogStreamRequest, Conn, Opts, Row, Value as MysqlValue};
use serde_json::{Map, Value, json};

use crate::cdc_log::{self, Change, LogReading};
use crate::charset;
use crate::source::{
    bit_value, exact_decimal, mysql_type_to_json_schema, note_nulled, row_to_json,
};
use crate::sql;
use crate::table_layout::{self, Saved};

const PAGE_ROWS: usize = 512;

/// Compile a MySQL source when `streams` is omitted from the source manifest.
pub(crate) fn compile_dynamic_document(
    pipeline: &Value,
    database: &str,
    cdc_enabled: bool,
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
            clyote_core::diagnostic(
                "CLY-MYSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Each selected stream must have a string name.",
            )
        })?;
        let (db, table) = match raw_name.split_once('.') {
            Some((d, t)) => (d, t),
            None => (
                entry
                    .get("namespace")
                    .and_then(Value::as_str)
                    .unwrap_or(database),
                raw_name,
            ),
        };
        if !sql::valid_identifier(db) || !valid_identifier(table) {
            return Err(clyote_core::diagnostic(
                "CLY-MYSQL-IDENTIFIER-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Database and table names must be safe MySQL identifiers.",
            ));
        }
        if !seen.insert((db.to_owned(), table.to_owned())) {
            return Err(clyote_core::diagnostic(
                "CLY-MYSQL-SELECTION-INVALID",
                "pipeline",
                format!("{path}/name"),
                "Duplicate selected stream in pipeline.",
            ));
        }
        let sync_mode = match entry.get("sync_mode").and_then(Value::as_str) {
            None | Some("full_refresh") => SyncMode::FullRefresh,
            Some("incremental") => SyncMode::Incremental,
            Some(_) => {
                return Err(clyote_core::diagnostic(
                    "CLY-MYSQL-SELECTION-INVALID",
                    "pipeline",
                    format!("{path}/sync_mode"),
                    "sync_mode must be full_refresh or incremental.",
                ));
            }
        };
        // Change capture reads the log, whatever cursor the stream names for a table read.
        let by_time = !cdc_enabled
            && clyote_core::execution::entry_cursor_is_datetime(entry).ok_or_else(|| {
                clyote_core::diagnostic(
                    "CLY-MYSQL-CURSOR-KIND-INVALID",
                    "pipeline",
                    format!("{path}/cursor_kind"),
                    "cursor_kind must be `datetime` or `incrementing`, beside a cursor_field.",
                )
            })?;
        let (cursor_field, cursor_kind, supported_sync_modes) = if cdc_enabled {
            (
                Some(CDC_CURSOR_COLUMN.to_owned()),
                Some(SourceCursorKind::SyncToken),
                vec![SyncMode::FullRefresh, SyncMode::Incremental],
            )
        } else if let Some(cf) = entry.get("cursor_field").and_then(Value::as_str) {
            if !valid_identifier(cf) {
                return Err(clyote_core::diagnostic(
                    "CLY-MYSQL-CURSOR-INVALID",
                    "pipeline",
                    format!("{path}/cursor_field"),
                    "cursor_field must be a safe SQL identifier.",
                ));
            }
            (
                Some(cf.to_owned()),
                Some(if by_time {
                    SourceCursorKind::Datetime
                } else {
                    SourceCursorKind::Incrementing
                }),
                vec![SyncMode::FullRefresh, SyncMode::Incremental],
            )
        } else {
            (None, None, vec![SyncMode::FullRefresh])
        };
        let primary_key: Vec<Vec<String>> = entry
            .get("primary_key")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(|c| vec![c.to_owned()])
                    .collect()
            })
            .unwrap_or_default();

        streams.push(SourceStreamDefinition {
            name: table.to_owned(),
            namespace: Some(db.to_owned()),
            json_schema: None,
            supported_sync_modes,
            primary_key,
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
            "database": db,
            "table": table,
            "cursor_field": cursor_field,
            "cursor_kind": if cdc_enabled {
                "sync_token"
            } else if by_time {
                "datetime"
            } else {
                "incrementing"
            },
            "json_schema": null,
        }));
    }

    clyote_core::sources::columns::apply_column_selections(
        pipeline,
        &selected_streams,
        &mut streams,
        &mut queries,
        &valid_identifier,
        cdc_enabled,
    )?;
    let plan = SourceDocumentPlan {
        streams,
        selected_streams,
        adapter_plan: json!({ "dynamic_catalog": true, "queries": queries }),
    };
    plan.validate()?;
    Ok(plan)
}

/// Discover all base tables, columns, and primary keys in `database`.
pub(crate) fn discover_catalog(
    runtime: &tokio::runtime::Runtime,
    connection: &mut Conn,
    database: &str,
    cdc_enabled: bool,
) -> Result<Vec<DiscoveredStream>, ExecutionError> {
    let tables: Vec<String> = runtime
        .block_on(connection.exec(
            "SELECT table_name \
             FROM information_schema.tables \
             WHERE table_schema = ? AND table_type = 'BASE TABLE' \
             ORDER BY table_name",
            (database,),
        ))
        .map_err(|_| ExecutionError::Http)?;

    let col_rows: Vec<(String, String, String, String, String)> = runtime
        .block_on(connection.exec(
            "SELECT table_name, column_name, data_type, column_type, is_nullable \
             FROM information_schema.columns \
             WHERE table_schema = ? \
             ORDER BY table_name, ordinal_position",
            (database,),
        ))
        .map_err(|_| ExecutionError::Http)?;

    let mut columns_by_table: BTreeMap<String, (Map<String, Value>, Vec<Value>)> = BTreeMap::new();
    for (table, col_name, data_type, col_type, is_nullable) in col_rows {
        let nullable = is_nullable.eq_ignore_ascii_case("YES");
        let (json_type, fmt) = mysql_type_to_json_schema(&data_type, &col_type);
        let mut prop = Map::new();
        if nullable {
            prop.insert("type".to_owned(), json!([json_type, "null"]));
        } else {
            prop.insert("type".to_owned(), json!(json_type));
        }
        if let Some(f) = fmt {
            prop.insert("format".to_owned(), json!(f));
        }
        let entry = columns_by_table.entry(table).or_default();
        if !nullable {
            entry.1.push(Value::String(col_name.clone()));
        }
        entry.0.insert(col_name, Value::Object(prop));
    }

    let pk_rows: Vec<(String, String)> = runtime
        .block_on(connection.exec(
            "SELECT table_name, column_name \
             FROM information_schema.key_column_usage \
             WHERE table_schema = ? AND constraint_name = 'PRIMARY' \
             ORDER BY table_name, ordinal_position",
            (database,),
        ))
        .map_err(|_| ExecutionError::Http)?;
    let mut pks_by_table: BTreeMap<String, Vec<Vec<String>>> = BTreeMap::new();
    for (table, col) in pk_rows {
        pks_by_table.entry(table).or_default().push(vec![col]);
    }

    let mut streams = Vec::with_capacity(tables.len());
    for table in tables {
        let (props, required) = columns_by_table.remove(&table).unwrap_or_default();
        let mut json_schema = json!({
            "type": "object",
            "properties": props,
            "additionalProperties": false,
        });
        if !required.is_empty() {
            json_schema["required"] = Value::Array(required);
        }
        let primary_key = pks_by_table.remove(&table).unwrap_or_default();
        let (supported_sync_modes, cursor_field) = if cdc_enabled {
            (
                vec![SyncMode::FullRefresh, SyncMode::Incremental],
                Some(CDC_CURSOR_COLUMN.to_owned()),
            )
        } else {
            (vec![SyncMode::FullRefresh], None)
        };
        streams.push(DiscoveredStream {
            name: table,
            namespace: Some(database.to_owned()),
            json_schema: Some(json_schema),
            schema_is_dynamic: false,
            supported_sync_modes,
            source_mode: None,
            primary_key,
            cursor_field,
        });
    }
    Ok(streams)
}

#[derive(Clone, Debug)]
struct BinlogCoord {
    file: String,
    pos: u64,
}

/// The saved position and the columns the table had there.
fn parse_binlog_coord(state: &Value) -> Result<(BinlogCoord, Saved), ExecutionError> {
    let token_str = state
        .get("token")
        .and_then(Value::as_str)
        .or_else(|| state.as_str())
        .ok_or(ExecutionError::SourceCursorInvalid)?;
    let parsed: Value =
        serde_json::from_str(token_str).map_err(|_| ExecutionError::SourceCursorInvalid)?;
    let file = parsed
        .get("file")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(ExecutionError::SourceCursorInvalid)?
        .to_owned();
    let pos = parsed
        .get("pos")
        .and_then(Value::as_u64)
        .ok_or(ExecutionError::SourceCursorInvalid)?;
    let saved = table_layout::saved_columns(&parsed)?;
    Ok((BinlogCoord { file, pos }, saved))
}

/// The statements snapshot and preflight send, behind a seam a test can record.
pub(crate) trait CaptureSession {
    /// Run a statement that returns nothing.
    fn execute(&mut self, statement: &str) -> Result<(), ExecutionError>;
    /// Read every row with each cell as text.
    fn text_rows(&mut self, statement: &str) -> Result<Vec<Vec<Option<String>>>, ExecutionError>;
    /// Read every row as a JSON object, with the columns written as null ([`row_to_json`]).
    fn rows(&mut self, statement: &str) -> Result<Vec<(Value, Vec<String>)>, ExecutionError>;
}

pub(crate) struct ConnSession<'a> {
    pub(crate) runtime: &'a tokio::runtime::Runtime,
    pub(crate) connection: &'a mut Conn,
}

/// The server error codes that say the account lacks a privilege the statement needs:
/// `ER_DBACCESS_DENIED_ERROR`, `ER_ACCESS_DENIED_ERROR`, `ER_TABLEACCESS_DENIED_ERROR`,
/// `ER_COLUMNACCESS_DENIED_ERROR` and `ER_SPECIFIC_ACCESS_DENIED_ERROR`.
const DENIED_CODES: [u16; 5] = [1044, 1045, 1142, 1143, 1227];

/// A refusal by the server for a missing privilege is a configuration error the operator can
/// fix, not a transient transport failure that a retry could cure.
fn classify(error: &mysql_async::Error) -> ExecutionError {
    match error {
        mysql_async::Error::Server(server) if DENIED_CODES.contains(&server.code) => {
            ExecutionError::Configuration
        }
        _ => ExecutionError::Http,
    }
}

impl CaptureSession for ConnSession<'_> {
    fn execute(&mut self, statement: &str) -> Result<(), ExecutionError> {
        self.runtime
            .block_on(self.connection.query_drop(statement))
            .map_err(|error| classify(&error))
    }

    fn text_rows(&mut self, statement: &str) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
        let rows: Vec<Row> = self
            .runtime
            .block_on(self.connection.query(statement))
            .map_err(|error| classify(&error))?;
        rows.iter()
            .map(|row| {
                (0..row.len())
                    .map(|index| {
                        row.get_opt::<Option<String>, _>(index)
                            .ok_or(ExecutionError::Response)?
                            .map_err(|_| ExecutionError::Response)
                    })
                    .collect()
            })
            .collect()
    }

    fn rows(&mut self, statement: &str) -> Result<Vec<(Value, Vec<String>)>, ExecutionError> {
        // Prepared, so the server sends typed values as it does for a table read: the text
        // protocol would give every number and time of a snapshot as a string.
        let rows: Vec<Row> = self
            .runtime
            .block_on(self.connection.exec(statement, ()))
            .map_err(|error| classify(&error))?;
        Ok(rows.iter().map(row_to_json).collect())
    }
}

pub(crate) const ROW_IMAGE_SETTINGS_SQL: &str = "SHOW GLOBAL VARIABLES WHERE Variable_name IN \
     ('log_bin', 'binlog_format', 'binlog_row_image', 'binlog_row_value_options', \
     'binlog_row_metadata')";
const GRANTS_SQL: &str = "SHOW GRANTS FOR CURRENT_USER()";
const LOCK_SQL: &str = "FLUSH TABLES WITH READ LOCK";
const UNLOCK_SQL: &str = "UNLOCK TABLES";
const REPEATABLE_READ_SQL: &str = "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ";
const START_SNAPSHOT_SQL: &str = "START TRANSACTION WITH CONSISTENT SNAPSHOT";
const BINLOG_STATUS_SQL: &str = "SHOW BINARY LOG STATUS";
const PRE_8_4_BINLOG_STATUS_SQL: &str = "SHOW MASTER STATUS";

/// A server setting does not let change capture read the binary log.
const SETTINGS_CODE: &str = "CLY-MYSQL-CDC-SETTINGS";
/// The account lacks a privilege that change capture needs.
const PRIVILEGE_CODE: &str = "CLY-MYSQL-CDC-PRIVILEGE";
/// A stream names a table the server does not have.
const TABLE_MISSING_CODE: &str = "CLY-MYSQL-CDC-TABLE-MISSING";
/// A stream names a view, or another relation that is not a base table.
const RELATION_CODE: &str = "CLY-MYSQL-CDC-RELATION-UNSUPPORTED";
const FOLDS_NAMES_SQL: &str = "SELECT @@lower_case_table_names";

fn refused(code: &'static str, detail: String) -> ExecutionError {
    ExecutionError::SourceRefused(SourceRefusal { code, detail })
}

/// Refuse binlog capture unless the server writes full row images and full JSON values.
///
/// A minimal or no-blob row image leaves columns out of an event, and partial JSON updates
/// replace a JSON value with a diff. Neither can be told apart from a real null once it is a
/// record, so capture is refused before any read, naming the settings. A server that has no
/// `binlog_row_value_options` setting cannot write partial JSON updates and passes.
///
/// `true` when the server also writes the column names beside each row
/// (`binlog_row_metadata=FULL`), which no capture requires.
pub(crate) fn require_full_row_images(
    session: &mut dyn CaptureSession,
) -> Result<bool, ExecutionError> {
    let mut settings = BTreeMap::new();
    for row in session.text_rows(ROW_IMAGE_SETTINGS_SQL)? {
        let mut cells = row.into_iter();
        if let (Some(Some(name)), Some(value)) = (cells.next(), cells.next()) {
            settings.insert(name.to_ascii_lowercase(), value.unwrap_or_default());
        }
    }
    let is = |name: &str, expected: &str| {
        settings
            .get(name)
            .is_some_and(|value| value.trim().eq_ignore_ascii_case(expected))
    };
    let now = |name: &str| match settings.get(name) {
        Some(value) if !value.trim().is_empty() => value.trim().to_string(),
        _ => "not set".to_string(),
    };
    let mut wrong = Vec::new();
    if !(is("log_bin", "ON") || is("log_bin", "1")) {
        wrong.push(format!("log_bin must be ON and is {}.", now("log_bin")));
    }
    for (name, expected) in [("binlog_format", "ROW"), ("binlog_row_image", "FULL")] {
        if !is(name, expected) {
            wrong.push(format!("{name} must be {expected} and is {}.", now(name)));
        }
    }
    if settings
        .get("binlog_row_value_options")
        .is_some_and(|value| !value.trim().is_empty())
    {
        wrong.push(format!(
            "binlog_row_value_options must be empty and is {}.",
            now("binlog_row_value_options")
        ));
    }
    if wrong.is_empty() {
        Ok(is("binlog_row_metadata", "FULL"))
    } else {
        Err(refused(SETTINGS_CODE, wrong.join(" ")))
    }
}

/// The text of a string literal for a statement that cannot bind parameters.
fn text_literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

/// Refuse a table whose storage engine takes no consistent snapshot.
///
/// `START TRANSACTION WITH CONSISTENT SNAPSHOT` gives a snapshot only to InnoDB. On another
/// engine (MyISAM, for one) the rows read after the barrier is released include writes that the
/// binlog also carries after the coordinate, so a record would be read twice. A table that is
/// absent is refused the same way: it has no engine to vouch for it.
pub(crate) fn require_snapshot_engine(
    session: &mut dyn CaptureSession,
    database: &str,
    table: &str,
) -> Result<(), ExecutionError> {
    let rows = session.text_rows(&format!(
        "SELECT engine FROM information_schema.tables WHERE table_schema = {} AND table_name = {}",
        text_literal(database),
        text_literal(table)
    ))?;
    let engine = rows
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next().flatten());
    match engine {
        Some(engine) if engine.eq_ignore_ascii_case("InnoDB") => Ok(()),
        _ => Err(ExecutionError::Configuration),
    }
}

/// Refuse an account that cannot take the global read lock the snapshot needs.
///
/// The lock needs `RELOAD` (or `FLUSH_TABLES` on 8.0 and later) at the global level. The check
/// reads `SHOW GRANTS` and looks for `ALL PRIVILEGES` or one of the two on `*.*`. A grant to a
/// role is not expanded: when the account holds a role and no direct global grant, the check
/// cannot tell and lets the extraction decide, where the same refusal is classified as a
/// configuration error.
pub(crate) fn require_snapshot_privilege(
    session: &mut dyn CaptureSession,
) -> Result<(), ExecutionError> {
    let grants = global_grants(session)?;
    if grants.hold(&["RELOAD", "FLUSH_TABLES"]) {
        Ok(())
    } else {
        Err(refused(
            PRIVILEGE_CODE,
            "The first read of a table needs RELOAD on *.*.".to_string(),
        ))
    }
}

/// Refuse an account that cannot read the binary log: its position needs `REPLICATION CLIENT`
/// (`BINLOG MONITOR` on MariaDB, or `SUPER`), and its events need `REPLICATION SLAVE`.
pub(crate) fn require_replication_privileges(
    session: &mut dyn CaptureSession,
) -> Result<(), ExecutionError> {
    let grants = global_grants(session)?;
    let mut missing = Vec::new();
    if !grants.hold(&["REPLICATION SLAVE", "REPLICATION REPLICA"]) {
        missing.push("REPLICATION SLAVE");
    }
    if !grants.hold(&["REPLICATION CLIENT", "BINLOG MONITOR", "SUPER"]) {
        missing.push("REPLICATION CLIENT");
    }
    if missing.is_empty() {
        Ok(())
    } else {
        Err(refused(
            PRIVILEGE_CODE,
            format!("Capture needs {} on *.*.", missing.join(" and ")),
        ))
    }
}

/// The privileges the account holds on `*.*`, and whether it holds a role, which is not expanded.
struct GlobalGrants {
    privileges: Vec<String>,
    holds_role: bool,
}

impl GlobalGrants {
    /// Whether one of `names` may be held: granted, or possibly through a role.
    fn hold(&self, names: &[&str]) -> bool {
        self.holds_role
            || self.privileges.iter().any(|granted| {
                granted.contains("ALL PRIVILEGES")
                    || names.iter().any(|name| granted.contains(name))
            })
    }
}

fn global_grants(session: &mut dyn CaptureSession) -> Result<GlobalGrants, ExecutionError> {
    let mut found = GlobalGrants {
        privileges: Vec::new(),
        holds_role: false,
    };
    for row in session.text_rows(GRANTS_SQL)? {
        let Some(grant) = row.into_iter().next().flatten() else {
            continue;
        };
        let upper = grant.to_ascii_uppercase();
        let Some((privileges, _)) = upper.split_once(" ON ") else {
            found.holds_role = found.holds_role || upper.starts_with("GRANT ");
            continue;
        };
        if upper.contains(" ON *.* ") {
            found.privileges.push(privileges.to_string());
        }
    }
    Ok(found)
}

fn read_binlog_status(session: &mut dyn CaptureSession) -> Result<BinlogCoord, ExecutionError> {
    // MySQL 8.4+ uses SHOW BINARY LOG STATUS; older MySQL 8.0 / 5.7 uses SHOW MASTER STATUS.
    let rows = session
        .text_rows(BINLOG_STATUS_SQL)
        .or_else(|_| session.text_rows(PRE_8_4_BINLOG_STATUS_SQL))?;
    let row = rows
        .into_iter()
        .next()
        .ok_or(ExecutionError::Configuration)?;
    let mut cells = row.into_iter();
    let file = cells
        .next()
        .flatten()
        .filter(|file| !file.is_empty())
        .ok_or(ExecutionError::Response)?;
    let pos = cells
        .next()
        .flatten()
        .and_then(|pos| pos.parse::<u64>().ok())
        .ok_or(ExecutionError::Response)?;
    Ok(BinlogCoord { file, pos })
}

/// A table as it was at one coordinate of the binlog.
struct Snapshot {
    coord: BinlogCoord,
    columns: Vec<(String, String)>,
    rows: Vec<(Value, Vec<String>)>,
}

/// Read one table as a consistent snapshot together with the binlog coordinate it ends at.
///
/// The global read lock is the write barrier: no commit can land between the moment the
/// snapshot is established and the moment the coordinate is read, so every change is either in
/// the snapshot or after the coordinate. The lock is released as soon as both exist, before the
/// table is read; the open transaction keeps the snapshot. This is the statement order the
/// vendor's own dump tool uses for a consistent dump with a coordinate. The account needs the
/// privilege to take the global read lock (`RELOAD` or `FLUSH_TABLES`). `row_limit` bounds the
/// read of a sample.
fn snapshot_table(
    session: &mut dyn CaptureSession,
    database: &str,
    table: &str,
    // The columns the pipeline lists, as a select list; none when it lists none.
    listed: Option<&str>,
    row_limit: Option<usize>,
) -> Result<Snapshot, ExecutionError> {
    let table_sql = format!("{}.{}", sql::quote(database), sql::quote(table));
    session.execute(LOCK_SQL)?;
    // The barrier also holds back `ALTER TABLE`, so these are the columns at the coordinate.
    let opened = open_snapshot(session).and_then(|coord| {
        load_column_metadata(session, database, table).map(|columns| (coord, columns))
    });
    // Always release the barrier, also when establishing the snapshot failed.
    let unlocked = session.execute(UNLOCK_SQL);
    let read = opened.and_then(|(coord, columns)| {
        unlocked?;
        let limit = row_limit.map_or_else(String::new, |rows| format!(" LIMIT {rows}"));
        // `SELECT *` leaves out an INVISIBLE column, which every row of the log carries: each
        // column is named, so that the first copy and the changes hold the same ones.
        let every = || {
            let names: Vec<String> = columns.iter().map(|(name, _)| sql::quote(name)).collect();
            names.join(", ")
        };
        let select_list = listed.map_or_else(every, str::to_owned);
        let rows = session.rows(&format!("SELECT {select_list} FROM {table_sql}{limit}"))?;
        Ok(Snapshot {
            coord,
            columns,
            rows,
        })
    });
    // The snapshot transaction ends in every case: the rows are read, or a failure must not leave
    // it open on the connection.
    let ended = session.execute(if read.is_ok() { "COMMIT" } else { "ROLLBACK" });
    let result = read?;
    let _ = ended;
    Ok(result)
}

fn open_snapshot(session: &mut dyn CaptureSession) -> Result<BinlogCoord, ExecutionError> {
    session.execute(REPEATABLE_READ_SQL)?;
    session.execute(START_SNAPSHOT_SQL)?;
    read_binlog_status(session)
}

/// The refusal that names a column of `listed` that the table does not have, for a read the
/// server refused; `None` when it has them all, or when that cannot be asked.
pub(crate) fn missing_column(
    session: &mut dyn CaptureSession,
    database: &str,
    table: &str,
    listed: &[String],
) -> Option<ExecutionError> {
    let held: Vec<String> = load_column_metadata(session, database, table)
        .ok()?
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    // A table that is not there, or that the account may not see, lists no column: the failure
    // of the read is not about one of them.
    if held.is_empty() {
        return None;
    }
    refuse_missing(listed, &held, &format!("{database}.{table}"))
}

/// Each column of a table with its declared type, in the order a row of the log holds them.
/// Generated and invisible columns are among them. The type of a text column carries its
/// character set ([`charset::declared`]).
fn load_column_metadata(
    session: &mut dyn CaptureSession,
    database: &str,
    table: &str,
) -> Result<Vec<(String, String)>, ExecutionError> {
    let rows = session.text_rows(&format!(
        "SELECT column_name, column_type, character_set_name FROM information_schema.columns \
         WHERE table_schema = {} AND table_name = {} ORDER BY ordinal_position",
        text_literal(database),
        text_literal(table)
    ))?;
    rows.into_iter()
        .map(|row| {
            let mut cells = row.into_iter();
            match (cells.next().flatten(), cells.next().flatten()) {
                (Some(name), Some(column_type)) => {
                    let set = cells.next().flatten();
                    Ok((name, charset::declared(column_type, set.as_deref())))
                }
                _ => Err(ExecutionError::Response),
            }
        })
        .collect()
}

/// The database and the table of one selected stream, and the columns the pipeline lists for it.
pub(crate) fn stream_table(
    plan: &[Value],
    source_index: usize,
) -> Result<(&str, &str, Option<Vec<String>>), ExecutionError> {
    let query = plan
        .get(source_index)
        .ok_or(ExecutionError::Configuration)?;
    let database = query["database"]
        .as_str()
        .filter(|s| sql::valid_identifier(s))
        .ok_or(ExecutionError::Configuration)?;
    let table = query["table"]
        .as_str()
        .filter(|s| valid_identifier(s))
        .ok_or(ExecutionError::Configuration)?;
    let columns = clyote_core::sources::columns::from_plan(query)?;
    Ok((database, table, columns))
}

/// What the table of a stream needs before anything is read, and its database and name as the
/// server stores them: the log names them so, while a server that folds case answers to any
/// spelling. A table the server does not have is refused, not read as one without changes, and so
/// is a view: the log holds the changes of the tables behind it, under their names. A stream that
/// is not incremental takes a snapshot, which the server converts, and reads no log.
pub(crate) fn require_captured_table(
    session: &mut dyn CaptureSession,
    database: &str,
    table: &str,
    listed: Option<&[String]>,
    incremental: bool,
) -> Result<(String, String), ExecutionError> {
    let found: Vec<(String, String, String)> = session
        .text_rows(&format!(
            "SELECT table_schema, table_name, table_type FROM information_schema.tables \
             WHERE table_schema = {} AND table_name = {}",
            text_literal(database),
            text_literal(table)
        ))?
        .into_iter()
        .filter_map(|row| {
            let mut cells = row.into_iter();
            Some((cells.next()??, cells.next()??, cells.next()??))
        })
        .collect();
    let (schema, name, kind) = found
        .iter()
        .find(|(schema, name, _)| schema == database && name == table)
        .or_else(|| found.first())
        .cloned()
        .ok_or_else(|| {
            refused(
                TABLE_MISSING_CODE,
                format!("Table {database}.{table} is not on the server."),
            )
        })?;
    if kind != "BASE TABLE" {
        let what = if kind == "VIEW" {
            "a view"
        } else {
            "not a base table"
        };
        return Err(refused(
            RELATION_CODE,
            format!(
                "{database}.{table} is {what}, so the binary log holds no change under its name."
            ),
        ));
    }
    if incremental {
        let columns = load_column_metadata(session, database, table)?;
        charset::require_decodable(&format!("{database}.{table}"), &columns, listed)?;
    }
    Ok((schema, name))
}

/// Whether the server compares table names without their letter case.
fn folds_table_names(session: &mut dyn CaptureSession) -> Result<bool, ExecutionError> {
    let rows = session.text_rows(FOLDS_NAMES_SQL)?;
    let setting = rows.first().and_then(|row| row.first()).cloned().flatten();
    Ok(setting.ok_or(ExecutionError::Response)? != "0")
}

/// Whether an event of the log is of the table `stored` names.
fn is_table(stored: &(String, String), folds: bool, database: &str, table: &str) -> bool {
    if folds {
        stored.0.eq_ignore_ascii_case(database) && stored.1.eq_ignore_ascii_case(table)
    } else {
        stored.0 == database && stored.1 == table
    }
}

/// What the run has delivered, counted against its limits.
#[derive(Default)]
struct Delivered {
    records: usize,
    pages: usize,
    bytes: usize,
}

/// The records of the next page of a stream, and what was written as null in them.
#[derive(Default)]
struct Batch {
    records: Vec<Value>,
    nulls: Vec<(usize, RowNulls)>,
}

impl Batch {
    /// Note the values of the record that joins the batch next.
    fn note(&mut self, nulled: Vec<String>) {
        note_nulled(&mut self.nulls, self.records.len(), nulled);
    }
}

/// Give the sink the records gathered for a stream.
fn flush(
    batch: &mut Batch,
    delivered: &mut Delivered,
    context: &mut SourceRunContext<'_>,
    outcome: &mut ExecutionOutcome,
    source_index: usize,
) -> Result<(), ExecutionError> {
    if batch.records.is_empty() {
        return Ok(());
    }
    if delivered.pages >= TableSample::run_pages(context.mode, context.limits) {
        return Err(ExecutionError::Budget);
    }
    let emitted = batch.records.len();
    context
        .sink
        .note_replaced(&mut outcome.report, source_index, &mut batch.nulls);
    context
        .sink
        .owned_page(source_index, std::mem::take(&mut batch.records))?;
    outcome.report.records += emitted;
    outcome.report.pages += 1;
    delivered.pages += 1;
    Ok(())
}

/// Add a record to the batch of its stream, and send the batch when it is a page long.
fn deliver(
    record: Value,
    batch: &mut Batch,
    delivered: &mut Delivered,
    context: &mut SourceRunContext<'_>,
    outcome: &mut ExecutionOutcome,
    source_index: usize,
) -> Result<(), ExecutionError> {
    if delivered.records >= context.limits.records {
        return Err(ExecutionError::Budget);
    }
    let bytes = serde_json::to_vec(&record)
        .map_err(|_| ExecutionError::Response)?
        .len();
    if delivered.bytes.saturating_add(bytes) > context.limits.total_bytes {
        return Err(ExecutionError::Budget);
    }
    delivered.records += 1;
    delivered.bytes += bytes;
    batch.records.push(record);
    if batch.records.len() >= PAGE_ROWS {
        flush(batch, delivered, context, outcome, source_index)?;
    }
    Ok(())
}

/// Delivers the rows of a first read, marked with its binlog coordinate. A sample takes its pages
/// of the table and leaves the rest unread.
fn deliver_snapshot(
    rows: Vec<(Value, Vec<String>)>,
    cursor: &str,
    delivered: &mut Delivered,
    context: &mut SourceRunContext<'_>,
    outcome: &mut ExecutionOutcome,
    source_index: usize,
) -> Result<(), ExecutionError> {
    let mut sample = TableSample::of(context.mode, context.limits);
    let mut batch = Batch::default();
    for (row, nulled) in rows {
        if sample.full() {
            outcome.report.note_incomplete_sample(source_index);
            break;
        }
        batch.note(nulled);
        let mut val = row;
        if let Some(obj) = val.as_object_mut() {
            obj.insert(CDC_OP_COLUMN.to_owned(), json!("r"));
            obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(cursor));
            obj.insert(CDC_DELETED_AT_COLUMN.to_owned(), Value::Null);
        }
        context.observe_cdc(val[CDC_OP_COLUMN].as_str(), || None);
        let pages = delivered.pages;
        deliver(val, &mut batch, delivered, context, outcome, source_index)?;
        if delivered.pages > pages {
            sample.page_sent();
        }
    }
    flush(&mut batch, delivered, context, outcome, source_index)
}

/// Execute native MySQL Binlog CDC across selected streams.
pub(crate) fn execute_cdc(
    runtime: &tokio::runtime::Runtime,
    options: Opts,
    connection: &mut Conn,
    context: &mut SourceRunContext<'_>,
    plan: &[Value],
    server_id: u32,
    outcome: &mut ExecutionOutcome,
) -> Result<(), ExecutionError> {
    let _cdc = clyote_core::sources::CdcRead::start();
    let names_written = require_full_row_images(&mut ConnSession {
        runtime,
        connection,
    })?;

    let mut delivered = Delivered::default();
    let selected_streams = context.selected_streams.clone();

    // Every stream is looked at before any is read, so a refusal comes before any data.
    let folds = folds_table_names(&mut ConnSession {
        runtime,
        connection,
    })?;
    let mut stored_names = Vec::with_capacity(selected_streams.len());
    for selected in &selected_streams {
        let (database, table, listed) = stream_table(plan, selected.source_index)?;
        stored_names.push(require_captured_table(
            &mut ConnSession {
                runtime,
                connection,
            },
            database,
            table,
            listed.as_deref(),
            selected.source_mode == SourceSyncMode::Incremental,
        )?);
    }

    for (selected, stored) in selected_streams.into_iter().zip(stored_names) {
        // The columns the pipeline lists for the stream. The snapshot selects only them; a binlog
        // row image carries every column, so only they are decoded from it.
        let (database, table, selected_columns) = stream_table(plan, selected.source_index)?;
        let select_list = selected_columns
            .as_deref()
            .map(|columns| clyote_core::sources::columns::select_list(Some(columns), &sql::quote));
        // Only an incremental stream of a run that keeps positions has one. A full refresh, a
        // sample and a read take a snapshot: they read and propose no position.
        let tracked =
            context.allow_incremental && selected.source_mode == SourceSyncMode::Incremental;
        let committed = context
            .committed_cursor_states
            .get(&selected.source_index)
            .filter(|_| tracked)
            .map(parse_binlog_coord)
            .transpose()?;

        if let Some((start, saved)) = committed {
            let columns = load_column_metadata(
                &mut ConnSession {
                    runtime,
                    connection,
                },
                database,
                table,
            )?;
            // The rows are placed under these names, so `protect` is held against them.
            context
                .sink
                .columns(selected.source_index, columns.iter().map(|(name, _)| name))?;
            let label = format!("{database}.{table}");
            let mut log = LogReading::new(
                start.file.clone(),
                start.pos,
                cdc_log::unpacked_limit(context.limits),
            );
            let mut batch = Batch::default();

            let stream_conn = runtime
                .block_on(Conn::new(options.clone()))
                .map_err(|_| ExecutionError::Http)?;
            let request = BinlogStreamRequest::new(server_id)
                .with_filename(start.file.as_bytes())
                .with_pos(start.pos)
                .with_non_blocking();
            let mut binlog_stream = runtime
                .block_on(stream_conn.get_binlog_stream(request))
                .map_err(|_| ExecutionError::Http)?;

            loop {
                // The library that reads the stream panics on some events it cannot parse.
                let item = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    runtime.block_on(binlog_stream.next())
                }))
                .map_err(|_| {
                    cdc_log::unreadable(&format!(
                        "The event after {} could not be decoded",
                        log.place()
                    ))
                })?;
                let Some(item) = item else {
                    break;
                };
                let event = item.map_err(|error| cdc_log::stream_error(&error, &log.place()))?;
                let event_time =
                    || DateTime::<Utc>::from_timestamp(i64::from(event.header().timestamp()), 0);
                let re = match log.read(&event, database, table)? {
                    Change::Nothing => continue,
                    Change::Truncate => {
                        // A marker row: the table was emptied here. It has no column values.
                        let marker = json!({
                            (CDC_OP_COLUMN): "t",
                            (CDC_CURSOR_COLUMN): log.place(),
                            (CDC_DELETED_AT_COLUMN): null,
                        });
                        context.observe_cdc(Some("t"), event_time);
                        deliver(
                            marker,
                            &mut batch,
                            &mut delivered,
                            context,
                            outcome,
                            selected.source_index,
                        )?;
                        continue;
                    }
                    Change::Rows(re) => re,
                };
                let Some(tme) = binlog_stream.get_tme(re.table_id()) else {
                    cdc_log::require_no_rows(&re, &log.place())?;
                    continue;
                };
                if !is_table(&stored, folds, &tme.database_name(), &tme.table_name()) {
                    continue;
                }
                let op = match &re {
                    RowsEventData::WriteRowsEvent(_) | RowsEventData::WriteRowsEventV1(_) => "c",
                    RowsEventData::UpdateRowsEvent(_)
                    | RowsEventData::UpdateRowsEventV1(_)
                    | RowsEventData::PartialUpdateRowsEvent(_) => "u",
                    RowsEventData::DeleteRowsEvent(_) | RowsEventData::DeleteRowsEventV1(_) => "d",
                };
                let width =
                    usize::try_from(tme.columns_count()).map_err(|_| ExecutionError::Response)?;
                let names = table_layout::event_column_names(tme)?;
                let slots = table_layout::place(&label, &columns, &saved, width, names.as_deref())
                    .map_err(|error| {
                        if names_written {
                            table_layout::without_names_advice(error)
                        } else {
                            error
                        }
                    })?;
                let cursor_str = log.place();
                let deleted_at = if op == "d" {
                    event_time()
                        .map(|dt| Value::String(dt.to_rfc3339()))
                        .unwrap_or(Value::Null)
                } else {
                    Value::Null
                };
                let undecoded = || {
                    cdc_log::unreadable(&format!(
                        "A row event at {cursor_str} could not be decoded"
                    ))
                };
                let at = format!("table {label} at {cursor_str}");
                for pair in re.rows(tme) {
                    let (before, after) = pair.map_err(|_| undecoded())?;
                    let row_img = match op {
                        "d" => before,
                        _ => after.or(before),
                    };
                    let row_img = row_img.ok_or_else(undecoded)?;
                    let (mut obj, nulled) = binlog_row_to_map(
                        row_img,
                        &columns,
                        &slots,
                        width,
                        selected_columns.as_deref(),
                        &at,
                    )?;
                    obj.insert(CDC_OP_COLUMN.to_owned(), json!(op));
                    obj.insert(CDC_CURSOR_COLUMN.to_owned(), json!(cursor_str));
                    obj.insert(CDC_DELETED_AT_COLUMN.to_owned(), deleted_at.clone());
                    context.observe_cdc(Some(op), event_time);
                    batch.note(nulled);
                    deliver(
                        Value::Object(obj),
                        &mut batch,
                        &mut delivered,
                        context,
                        outcome,
                        selected.source_index,
                    )?;
                }
            }
            log.finish()?;
            let _ = runtime.block_on(binlog_stream.close());

            // An `ALTER TABLE` while the log was read: rows were placed under the columns read
            // before it. No position is proposed, and the next run reads the new columns.
            if load_column_metadata(
                &mut ConnSession {
                    runtime,
                    connection,
                },
                database,
                table,
            )? != columns
            {
                return Err(table_layout::columns_changed(
                    &label,
                    "the columns changed while the log was read",
                ));
            }
            flush(
                &mut batch,
                &mut delivered,
                context,
                outcome,
                selected.source_index,
            )?;
            let (file, pos) = log.position();
            let token = table_layout::position_token(file, pos, &columns);
            outcome.set_cursor_candidate(
                selected.source_index,
                CursorStateKind::SyncToken,
                json!({ "state_type": "sync_token", "token": token }),
            )?;
        } else {
            // Consistent initial snapshot with its binlog coordinate, taken under one barrier.
            let mut session = ConnSession {
                runtime,
                connection,
            };
            require_snapshot_engine(&mut session, database, table)?;
            let row_limit = TableSample::of(context.mode, context.limits).row_limit();
            let Snapshot {
                coord,
                columns,
                rows,
            } = snapshot_table(
                &mut session,
                database,
                table,
                select_list.as_deref(),
                row_limit,
            )
            .map_err(|error| match (error, &selected_columns) {
                (ExecutionError::Http, Some(listed)) => {
                    missing_column(&mut session, database, table, listed)
                        .unwrap_or(ExecutionError::Http)
                }
                (error, _) => error,
            })?;
            context
                .sink
                .columns(selected.source_index, columns.iter().map(|(name, _)| name))?;
            let cursor_str = format!("{}:{}", coord.file, coord.pos);
            deliver_snapshot(
                rows,
                &cursor_str,
                &mut delivered,
                context,
                outcome,
                selected.source_index,
            )?;
            if tracked {
                let token = table_layout::position_token(&coord.file, coord.pos, &columns);
                outcome.set_cursor_candidate(
                    selected.source_index,
                    CursorStateKind::SyncToken,
                    json!({ "state_type": "sync_token", "token": token }),
                )?;
            }
        }
    }

    Ok(())
}

/// Build a record from one binlog row image, refusing an image that is not complete.
///
/// `slots` says where in the image the value of each of `columns` is ([`table_layout::place`]);
/// a column without a place was added after the row was written and stays null. A column the
/// event left out of its image (a minimal or no-blob row image) is not a null, and a partial JSON
/// update is not a value, so either one fails the run and the binlog position is not proposed.
/// Only the columns of `listed` are decoded, when the pipeline lists some. `at` names the table
/// and the position, for a value that cannot be read.
fn binlog_row_to_map(
    mut row: BinlogRow,
    columns: &[(String, String)],
    slots: &[Option<usize>],
    width: usize,
    listed: Option<&[String]>,
    at: &str,
) -> Result<(Map<String, Value>, Vec<String>), ExecutionError> {
    // An image holds only the columns it carries, so one that leaves some out is shorter than
    // the table map's width, and its positions are not the table's.
    if row.len() != width {
        return Err(ExecutionError::Response);
    }
    let mut map = Map::with_capacity(columns.len());
    // Values the row holds that JSON cannot: a zero date, or one that no calendar has.
    let mut nulled = Vec::new();
    for ((col_name, col_type), slot) in columns.iter().zip(slots) {
        let wanted = listed.is_none_or(|listed| listed.contains(col_name));
        let val = match slot {
            None => Value::Null,
            Some(index) => match row.take(*index) {
                Some(BinlogValue::JsonDiff(_)) | None => return Err(ExecutionError::Response),
                Some(bv) if wanted => {
                    let sent = matches!(&bv, BinlogValue::Value(v) if *v != MysqlValue::NULL);
                    let value = binlog_value_to_json(bv, col_type).map_err(|why| {
                        cdc_log::unreadable(&format!(
                            "The value of column {col_name} of {at} {why}"
                        ))
                    })?;
                    if sent && value.is_null() {
                        nulled.push(col_name.clone());
                    }
                    value
                }
                Some(_) => continue,
            },
        };
        if wanted {
            map.insert(col_name.clone(), val);
        }
    }
    Ok((map, nulled))
}

/// One value of a row image as a table read gives it. The log carries the stored form: an
/// `enum` as its number, a `set` as its bits, a `timestamp` as seconds since 1970 and a `binary`
/// without its trailing zeros.
/// The error is why the value cannot be read, as the end of a sentence about it.
fn binlog_value_to_json(bv: BinlogValue<'_>, col_type: &str) -> Result<Value, &'static str> {
    let lower = col_type.to_ascii_lowercase();
    Ok(match bv {
        BinlogValue::Jsonb(j) => json_value(
            j.parse()
                .map_err(|_| "is a JSON document that could not be read")?,
        ),
        // Refused in `binlog_row_to_map` before a value is built.
        BinlogValue::JsonDiff(_) => Value::Null,
        BinlogValue::Value(v) => match v {
            MysqlValue::NULL => Value::Null,
            MysqlValue::Int(n) => {
                if lower == "tinyint(1)" {
                    Value::Bool(n != 0)
                } else if lower.starts_with("enum(") {
                    Value::String(enum_label(col_type, n).map_err(|_| "is no label of its type")?)
                } else {
                    json!(n)
                }
            }
            MysqlValue::UInt(n) => json!(n),
            MysqlValue::Float(f) => {
                number_of_double(f64::from(f)).map_or(Value::Null, Value::Number)
            }
            MysqlValue::Double(f) => number_of_double(f).map_or(Value::Null, Value::Number),
            MysqlValue::Bytes(bytes) => {
                if lower.starts_with("decimal") || lower.starts_with("numeric") {
                    exact_decimal(&bytes)
                } else if lower.starts_with("set(") {
                    Value::String(
                        set_labels(col_type, &bytes).map_err(|_| "is no set of its labels")?,
                    )
                } else if lower.starts_with("timestamp") {
                    epoch_timestamp(&bytes).map_err(|_| "is not a time")?
                } else if lower.starts_with("year") {
                    let year: u16 = std::str::from_utf8(&bytes)
                        .ok()
                        .and_then(|text| text.parse().ok())
                        .ok_or("is not a year")?;
                    // The decoder adds 1900 to the stored byte, also to the zero year's.
                    json!(if year == 1900 { 0 } else { year })
                } else if lower.starts_with("bit") {
                    bit_value(&bytes, lower == "bit(1)")
                } else if let Some(width) = lower
                    .strip_prefix("binary(")
                    .and_then(|rest| rest.split(')').next())
                    .and_then(|width| width.parse::<usize>().ok())
                {
                    let mut padded = bytes;
                    padded.resize(padded.len().max(width), 0);
                    Value::String(base64::engine::general_purpose::STANDARD.encode(&padded))
                } else if lower.ends_with("blob")
                    || lower.starts_with("varbinary")
                    || lower.starts_with("geom")
                    || lower.ends_with("point")
                    || lower.ends_with("linestring")
                    || lower.ends_with("polygon")
                {
                    Value::String(base64::engine::general_purpose::STANDARD.encode(&bytes))
                } else {
                    Value::String(
                        charset::text(bytes, col_type)
                            .ok_or("is not valid text of the column's character set")?,
                    )
                }
            }
            MysqlValue::Date(y, m, d, hh, mm, ss, us) => {
                let Some(date) = NaiveDate::from_ymd_opt(i32::from(y), u32::from(m), u32::from(d))
                else {
                    return Ok(Value::Null);
                };
                if col_type.eq_ignore_ascii_case("date") {
                    Value::String(date.format("%Y-%m-%d").to_string())
                } else if let Some(time) =
                    NaiveTime::from_hms_micro_opt(u32::from(hh), u32::from(mm), u32::from(ss), us)
                {
                    let dt = NaiveDateTime::new(date, time).and_utc();
                    Value::String(dt.to_rfc3339_opts(chrono::SecondsFormat::Micros, true))
                } else {
                    Value::String(date.format("%Y-%m-%d").to_string())
                }
            }
            MysqlValue::Time(neg, days, hh, mm, ss, us) => {
                let sign = if neg { "-" } else { "" };
                let hours = u64::from(days) * 24 + u64::from(hh);
                if us == 0 {
                    Value::String(format!("{sign}{hours:02}:{mm:02}:{ss:02}"))
                } else {
                    Value::String(format!("{sign}{hours:02}:{mm:02}:{ss:02}.{us:06}"))
                }
            }
        },
    })
}

/// A JSON document of the log as a table read gives it. A decimal, a date or a time inside one is
/// stored as its MySQL type: the decimal keeps its digits and the others are written as the
/// server writes them.
fn json_value(document: JsonDom) -> Value {
    match document {
        JsonDom::Container(JsonContainer::Array(items)) => {
            Value::Array(items.into_iter().map(json_value).collect())
        }
        JsonDom::Container(JsonContainer::Object(fields)) => Value::Object(
            fields
                .into_iter()
                .map(|(key, value)| (key, json_value(value)))
                .collect(),
        ),
        JsonDom::Scalar(JsonScalar::Number(JsonNumber::Decimal(decimal))) => {
            exact_decimal(decimal.to_string().as_bytes())
        }
        JsonDom::Scalar(scalar) => scalar.into(),
    }
}

/// The labels of an `enum(...)` or `set(...)` column type, in the order the type declares them.
pub(crate) fn type_labels(column_type: &str) -> Vec<String> {
    let mut labels = Vec::new();
    let mut chars = column_type.chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\'' {
            continue;
        }
        let mut label = String::new();
        while let Some(c) = chars.next() {
            match c {
                '\'' if chars.peek() == Some(&'\'') => {
                    chars.next();
                    label.push('\'');
                }
                '\'' => break,
                '\\' => label.extend(chars.next()),
                other => label.push(other),
            }
        }
        labels.push(label);
    }
    labels
}

/// The label an `enum` value numbers from one; zero is the empty value of a refused insert.
fn enum_label(column_type: &str, number: i64) -> Result<String, ExecutionError> {
    if number == 0 {
        return Ok(String::new());
    }
    usize::try_from(number - 1)
        .ok()
        .and_then(|index| type_labels(column_type).into_iter().nth(index))
        .ok_or(ExecutionError::Response)
}

/// The labels of the bits a `set` value holds, joined as a table read joins them.
fn set_labels(column_type: &str, bytes: &[u8]) -> Result<String, ExecutionError> {
    if bytes.len() > 8 {
        return Err(ExecutionError::Response);
    }
    let bits = bytes
        .iter()
        .rev()
        .fold(0u64, |bits, byte| (bits << 8) | u64::from(*byte));
    let labels = type_labels(column_type);
    if labels.len() < 64 && bits >> labels.len() != 0 {
        return Err(ExecutionError::Response);
    }
    Ok(labels
        .into_iter()
        .enumerate()
        .filter(|(index, _)| *index < 64 && bits & (1u64 << *index) != 0)
        .map(|(_, label)| label)
        .collect::<Vec<_>>()
        .join(","))
}

/// A `timestamp` of the log, `seconds` or `seconds.microseconds` since 1970, as a table read
/// gives it. Zero is the zero date, which a table read gives as null.
fn epoch_timestamp(bytes: &[u8]) -> Result<Value, ExecutionError> {
    let text = std::str::from_utf8(bytes).map_err(|_| ExecutionError::Response)?;
    let (seconds, micros) = text.split_once('.').unwrap_or((text, "0"));
    let seconds: i64 = seconds.parse().map_err(|_| ExecutionError::Response)?;
    let micros: u32 = micros.parse().map_err(|_| ExecutionError::Response)?;
    if seconds == 0 && micros == 0 {
        return Ok(Value::Null);
    }
    let time = DateTime::<Utc>::from_timestamp(seconds, micros.saturating_mul(1_000))
        .ok_or(ExecutionError::Response)?;
    Ok(Value::String(
        time.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clyote_core::commit::SourceSyncMode;
    use clyote_core::execution::{
        Clock, HttpPort, HttpRequest, HttpResponse, Limits, Mode, RecordSink, SecretPort,
        SecretValue, SelectedStreamDescriptor,
    };
    use clyote_core::sources::SourceAdapter;
    use std::time::Duration;

    /// Records every statement in order and answers from fixed values.
    #[derive(Default)]
    struct FakeSession {
        statements: Vec<String>,
        settings: Vec<(&'static str, &'static str)>,
        grants: Vec<&'static str>,
        engine: Option<&'static str>,
        fail_on: Option<&'static str>,
        /// Name, declared type and character set; none means the one column `id int`.
        columns: Vec<(&'static str, &'static str, Option<&'static str>)>,
        /// The names of the tables of `app` the server answers with.
        tables: Vec<&'static str>,
        /// The `table_type` of those tables; a base table without one.
        table_type: Option<&'static str>,
        folds: Option<&'static str>,
    }

    impl FakeSession {
        fn note(&mut self, statement: &str) -> Result<(), ExecutionError> {
            self.statements.push(statement.to_owned());
            if self.fail_on == Some(statement) {
                return Err(ExecutionError::Http);
            }
            Ok(())
        }
    }

    impl CaptureSession for FakeSession {
        fn execute(&mut self, statement: &str) -> Result<(), ExecutionError> {
            self.note(statement)
        }
        fn text_rows(
            &mut self,
            statement: &str,
        ) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
            self.note(statement)?;
            Ok(match statement {
                ROW_IMAGE_SETTINGS_SQL => self
                    .settings
                    .iter()
                    .map(|(name, value)| vec![Some((*name).to_owned()), Some((*value).to_owned())])
                    .collect(),
                GRANTS_SQL => self
                    .grants
                    .iter()
                    .map(|grant| vec![Some((*grant).to_owned())])
                    .collect(),
                engine if engine.starts_with("SELECT engine FROM information_schema.tables") => {
                    self.engine
                        .map(|engine| vec![vec![Some(engine.to_owned())]])
                        .unwrap_or_default()
                }
                columns if columns.starts_with("SELECT column_name, column_type") => self
                    .columns
                    .iter()
                    .map(|(name, column_type, charset)| {
                        vec![
                            Some((*name).to_owned()),
                            Some((*column_type).to_owned()),
                            charset.map(str::to_owned),
                        ]
                    })
                    .chain(
                        self.columns
                            .is_empty()
                            .then(|| vec![Some("id".to_owned()), Some("int".to_owned()), None]),
                    )
                    .collect(),
                FOLDS_NAMES_SQL => vec![vec![Some(self.folds.unwrap_or("0").to_owned())]],
                names if names.starts_with("SELECT table_schema, table_name, table_type") => self
                    .tables
                    .iter()
                    .map(|name| {
                        let kind = self.table_type.unwrap_or("BASE TABLE");
                        ["app", name, kind]
                            .map(|cell| Some(cell.to_owned()))
                            .to_vec()
                    })
                    .collect(),
                "SHOW BINARY LOG STATUS" | "SHOW MASTER STATUS" => {
                    vec![vec![
                        Some("binlog.000007".to_owned()),
                        Some("4242".to_owned()),
                    ]]
                }
                other => panic!("unexpected statement: {other}"),
            })
        }
        fn rows(&mut self, statement: &str) -> Result<Vec<(Value, Vec<String>)>, ExecutionError> {
            self.note(statement)?;
            Ok(vec![(json!({ "id": 1 }), Vec::new())])
        }
    }

    #[test]
    fn snapshot_and_coordinate_are_taken_under_one_write_barrier() {
        let mut session = FakeSession::default();
        let Snapshot {
            coord,
            columns,
            rows,
        } = snapshot_table(&mut session, "app", "orders", None, None).expect("snapshot");
        assert_eq!(
            session.statements,
            vec![
                "FLUSH TABLES WITH READ LOCK",
                "SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ",
                "START TRANSACTION WITH CONSISTENT SNAPSHOT",
                "SHOW BINARY LOG STATUS",
                "SELECT column_name, column_type, character_set_name FROM information_schema.columns \
                 WHERE table_schema = 'app' AND table_name = 'orders' ORDER BY ordinal_position",
                "UNLOCK TABLES",
                "SELECT `id` FROM `app`.`orders`",
                "COMMIT",
            ]
        );
        assert_eq!((coord.file.as_str(), coord.pos), ("binlog.000007", 4242));
        assert_eq!(rows, vec![(json!({ "id": 1 }), Vec::new())]);
        assert_eq!(columns, vec![("id".to_owned(), "int".to_owned())]);
    }

    #[test]
    fn snapshot_falls_back_to_the_pre_8_4_status_statement_inside_the_barrier() {
        let mut session = FakeSession {
            fail_on: Some("SHOW BINARY LOG STATUS"),
            ..FakeSession::default()
        };
        snapshot_table(&mut session, "app", "orders", None, None).expect("snapshot");
        assert_eq!(
            session.statements[3..5],
            ["SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"]
        );
        assert_eq!(session.statements[6], "UNLOCK TABLES");
    }

    #[test]
    fn write_barrier_is_released_when_the_snapshot_cannot_be_established() {
        let mut session = FakeSession {
            fail_on: Some("START TRANSACTION WITH CONSISTENT SNAPSHOT"),
            ..FakeSession::default()
        };
        assert!(snapshot_table(&mut session, "app", "orders", None, None).is_err());
        assert_eq!(
            session.statements[session.statements.len() - 2..],
            ["UNLOCK TABLES", "ROLLBACK"]
        );
        assert!(!session.statements.iter().any(|s| s.starts_with("SELECT")));
    }

    #[test]
    fn no_transaction_stays_open_when_the_binlog_coordinate_cannot_be_read() {
        let mut session = FakeSession {
            fail_on: Some("SHOW MASTER STATUS"),
            ..FakeSession::default()
        };
        // Both status statements fail: the second one is the fallback.
        session.fail_on = Some("SHOW MASTER STATUS");
        let mut failing = FailBoth(session);
        assert!(snapshot_table(&mut failing, "app", "orders", None, None).is_err());
        assert_eq!(
            failing.0.statements.last().map(String::as_str),
            Some("ROLLBACK"),
            "the snapshot transaction is rolled back"
        );
    }

    /// A session whose binlog status statements both fail.
    struct FailBoth(FakeSession);

    impl CaptureSession for FailBoth {
        fn execute(&mut self, statement: &str) -> Result<(), ExecutionError> {
            self.0.execute(statement)
        }
        fn text_rows(
            &mut self,
            statement: &str,
        ) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
            if statement == "SHOW BINARY LOG STATUS" {
                self.0.statements.push(statement.to_owned());
                return Err(ExecutionError::Http);
            }
            self.0.text_rows(statement)
        }
        fn rows(&mut self, statement: &str) -> Result<Vec<(Value, Vec<String>)>, ExecutionError> {
            self.0.rows(statement)
        }
    }

    /// A session whose statements all answer with no row.
    struct NoRows;

    impl CaptureSession for NoRows {
        fn execute(&mut self, _statement: &str) -> Result<(), ExecutionError> {
            Ok(())
        }
        fn text_rows(
            &mut self,
            _statement: &str,
        ) -> Result<Vec<Vec<Option<String>>>, ExecutionError> {
            Ok(Vec::new())
        }
        fn rows(&mut self, _statement: &str) -> Result<Vec<(Value, Vec<String>)>, ExecutionError> {
            Ok(Vec::new())
        }
    }

    #[test]
    fn a_table_that_lists_no_column_has_none_to_miss() {
        let listed = ["id".to_owned(), "nope".to_owned()];
        assert!(missing_column(&mut NoRows, "app", "orders", &listed).is_none());
        assert!(matches!(
            missing_column(&mut FakeSession::default(), "app", "orders", &listed),
            Some(ExecutionError::SourceRefused(_))
        ));
    }

    #[test]
    fn a_denied_privilege_is_a_configuration_error_and_other_failures_stay_transport() {
        let denied = |code| {
            mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: "denied".into(),
                state: "42000".into(),
            })
        };
        assert!(matches!(
            classify(&denied(1227)),
            ExecutionError::Configuration
        ));
        assert!(matches!(
            classify(&denied(1044)),
            ExecutionError::Configuration
        ));
        assert!(matches!(classify(&denied(1213)), ExecutionError::Http));
    }

    #[test]
    fn the_check_refuses_an_account_without_the_global_read_lock_privilege() {
        let check = |grants: Vec<&'static str>| {
            require_snapshot_privilege(&mut FakeSession {
                grants,
                ..FakeSession::default()
            })
        };
        assert!(refused_with(
            check(vec!["GRANT SELECT, REPLICATION CLIENT ON *.* TO `u`@`%`"]),
            PRIVILEGE_CODE
        ));
        check(vec!["GRANT ALL PRIVILEGES ON `app`.* TO `u`@`%`"]).unwrap_err();
        check(vec!["GRANT SELECT, RELOAD ON *.* TO `u`@`%`"]).unwrap();
        check(vec!["GRANT SELECT, FLUSH_TABLES ON *.* TO `u`@`%`"]).unwrap();
        check(vec!["GRANT ALL PRIVILEGES ON *.* TO `u`@`%`"]).unwrap();
        // A role is not expanded, so the check cannot refuse on it.
        check(vec!["GRANT `reader`@`%` TO `u`@`%`"]).unwrap();
    }

    fn refused_with(result: Result<(), ExecutionError>, code: &str) -> bool {
        matches!(result, Err(ExecutionError::SourceRefused(refusal)) if refusal.code == code)
    }

    #[test]
    fn the_check_refuses_an_account_that_cannot_read_the_binary_log() {
        let check = |grants: Vec<&'static str>| {
            require_replication_privileges(&mut FakeSession {
                grants,
                ..FakeSession::default()
            })
        };
        let Err(ExecutionError::SourceRefused(refusal)) =
            check(vec!["GRANT SELECT, RELOAD ON *.* TO `u`@`%`"])
        else {
            panic!("no replication privilege passed");
        };
        assert_eq!(refusal.code, PRIVILEGE_CODE);
        assert_eq!(
            refusal.detail,
            "Capture needs REPLICATION SLAVE and REPLICATION CLIENT on *.*."
        );
        assert!(refused_with(
            check(vec!["GRANT REPLICATION SLAVE ON *.* TO `u`@`%`"]),
            PRIVILEGE_CODE
        ));
        check(vec![
            "GRANT RELOAD, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO `u`@`%`",
        ])
        .unwrap();
        check(vec!["GRANT REPLICATION SLAVE, SUPER ON *.* TO `u`@`%`"]).unwrap();
        check(vec!["GRANT ALL PRIVILEGES ON *.* TO `u`@`%`"]).unwrap();
        check(vec!["GRANT `capture`@`%` TO `u`@`%`"]).unwrap();
    }

    #[test]
    fn the_check_refuses_a_table_that_is_not_innodb() {
        let check = |engine: Option<&'static str>| {
            require_snapshot_engine(
                &mut FakeSession {
                    engine,
                    ..FakeSession::default()
                },
                "app",
                "orders",
            )
        };
        check(Some("InnoDB")).unwrap();
        assert!(matches!(
            check(Some("MyISAM")),
            Err(ExecutionError::Configuration)
        ));
        assert!(matches!(check(None), Err(ExecutionError::Configuration)));
    }

    #[test]
    fn no_table_is_read_when_the_write_barrier_is_refused() {
        let mut session = FakeSession {
            fail_on: Some("FLUSH TABLES WITH READ LOCK"),
            ..FakeSession::default()
        };
        assert!(snapshot_table(&mut session, "app", "orders", None, None).is_err());
        assert_eq!(session.statements, vec!["FLUSH TABLES WITH READ LOCK"]);
    }

    #[test]
    fn the_first_copy_names_the_columns_that_select_star_leaves_out() {
        let mut session = FakeSession {
            // The second one is INVISIBLE on the server: its catalog row is like any other.
            columns: vec![("id", "int", None), ("secret_note", "int", None)],
            ..FakeSession::default()
        };
        snapshot_table(&mut session, "app", "orders", None, None).expect("snapshot");
        assert!(
            session
                .statements
                .contains(&"SELECT `id`, `secret_note` FROM `app`.`orders`".to_owned()),
            "{:?}",
            session.statements
        );
        // A listed stream selects what it lists.
        let mut session = FakeSession::default();
        snapshot_table(&mut session, "app", "orders", Some("`id`"), None).expect("snapshot");
        assert!(
            session
                .statements
                .contains(&"SELECT `id` FROM `app`.`orders`".to_owned())
        );
    }

    fn settings_check(settings: &[(&'static str, &'static str)]) -> Result<bool, ExecutionError> {
        let mut session = FakeSession {
            settings: settings.to_vec(),
            ..FakeSession::default()
        };
        let result = require_full_row_images(&mut session);
        assert_eq!(session.statements, vec![ROW_IMAGE_SETTINGS_SQL]);
        result
    }

    #[test]
    fn preflight_requires_full_row_images_and_full_json_values() {
        let full = [
            ("log_bin", "ON"),
            ("binlog_format", "ROW"),
            ("binlog_row_image", "FULL"),
            ("binlog_row_value_options", ""),
        ];
        assert!(!settings_check(&full).expect("full images pass"));
        for (metadata, written) in [("MINIMAL", false), ("FULL", true)] {
            let mut settings = full.to_vec();
            settings.push(("binlog_row_metadata", metadata));
            assert_eq!(settings_check(&settings).expect("passes"), written);
        }
        // A server without the partial JSON setting cannot write partial JSON updates.
        settings_check(&full[..3]).expect("older server passes");

        for (name, value) in [
            ("log_bin", "OFF"),
            ("binlog_format", "MIXED"),
            ("binlog_format", "STATEMENT"),
            ("binlog_row_image", "MINIMAL"),
            ("binlog_row_image", "NOBLOB"),
            ("binlog_row_value_options", "PARTIAL_JSON"),
        ] {
            let mut settings = full;
            for entry in &mut settings {
                if entry.0 == name {
                    entry.1 = value;
                }
            }
            let Err(ExecutionError::SourceRefused(refusal)) = settings_check(&settings) else {
                panic!("{name}={value} must be refused");
            };
            assert_eq!(refusal.code, SETTINGS_CODE, "{name}={value}");
            assert!(
                refusal.detail.starts_with(&format!("{name} must be ")),
                "{}",
                refusal.detail
            );
            assert!(
                refusal.detail.ends_with(&format!(" and is {value}.")),
                "{}",
                refusal.detail
            );
        }
        assert!(refused_with(
            settings_check(&[("log_bin", "ON"), ("binlog_format", "ROW")]).map(|_| ()),
            SETTINGS_CODE
        ));
    }

    fn image(values: Vec<Option<BinlogValue<'static>>>) -> BinlogRow {
        BinlogRow::new(values, Vec::<mysql_async::Column>::new().into())
    }

    fn two_columns() -> Vec<(String, String)> {
        vec![
            ("id".to_owned(), "bigint".to_owned()),
            ("doc".to_owned(), "json".to_owned()),
        ]
    }

    /// The places of the values of a row written under [`two_columns`].
    const BOTH: [Option<usize>; 2] = [Some(0), Some(1)];
    const AT: &str = "table app.orders at binlog.000001:4";

    #[test]
    fn decoder_keeps_a_real_null_and_refuses_a_column_missing_from_the_image() {
        let full = image(vec![
            Some(BinlogValue::Value(MysqlValue::Int(7))),
            Some(BinlogValue::Value(MysqlValue::NULL)),
        ]);
        let (map, _) =
            binlog_row_to_map(full, &two_columns(), &BOTH, 2, None, AT).expect("full image");
        assert_eq!(map["id"], json!(7));
        assert_eq!(map["doc"], Value::Null);

        // An image that leaves a column out holds fewer values than the event's width.
        for minimal in [
            image(vec![Some(BinlogValue::Value(MysqlValue::Int(7))), None]),
            image(vec![Some(BinlogValue::Value(MysqlValue::Int(7)))]),
        ] {
            assert!(matches!(
                binlog_row_to_map(minimal, &two_columns(), &BOTH, 2, None, AT),
                Err(ExecutionError::Response)
            ));
        }
    }

    #[test]
    fn a_date_that_does_not_exist_is_counted_and_a_real_null_is_not() {
        let columns = [
            ("made".to_owned(), "date".to_owned()),
            ("seen".to_owned(), "timestamp".to_owned()),
            ("gone".to_owned(), "datetime".to_owned()),
        ];
        let row = image(vec![
            Some(BinlogValue::Value(MysqlValue::Date(
                2026, 2, 30, 0, 0, 0, 0,
            ))),
            Some(BinlogValue::Value(MysqlValue::Bytes(b"0".to_vec()))),
            Some(BinlogValue::Value(MysqlValue::NULL)),
        ]);
        let slots = [Some(0), Some(1), Some(2)];
        let (map, nulled) = binlog_row_to_map(row, &columns, &slots, 3, None, AT).unwrap();
        assert!(map.values().all(Value::is_null));
        assert_eq!(nulled, ["made", "seen"]);
    }

    #[test]
    fn decoder_refuses_a_partial_json_update() {
        let partial = image(vec![
            Some(BinlogValue::Value(MysqlValue::Int(7))),
            Some(BinlogValue::JsonDiff(Vec::new())),
        ]);
        assert!(matches!(
            binlog_row_to_map(partial, &two_columns(), &BOTH, 2, None, AT),
            Err(ExecutionError::Response)
        ));
    }

    fn bytes_image(bytes: &[u8]) -> BinlogRow {
        image(vec![Some(BinlogValue::Value(MysqlValue::Bytes(
            bytes.to_vec(),
        )))])
    }

    #[test]
    fn text_of_the_log_is_read_in_the_character_set_of_its_column() {
        let column = |charset: &str| {
            let column_type = charset::declared("varchar(20)".to_owned(), Some(charset));
            [("name".to_owned(), column_type)]
        };
        let read = |columns: &[(String, String)], bytes: &[u8]| {
            binlog_row_to_map(bytes_image(bytes), columns, &[Some(0)], 1, None, AT)
        };
        assert_eq!(
            read(&column("latin1"), b"caf\xE9").unwrap().0["name"],
            json!("café")
        );
        assert_eq!(
            read(&column("utf8mb4"), "café".as_bytes()).unwrap().0["name"],
            json!("café")
        );
        let Err(ExecutionError::SourceRefused(refusal)) = read(&column("utf8mb4"), b"caf\xE9")
        else {
            panic!("bytes that are no text were read");
        };
        assert_eq!(
            refusal.detail,
            "The value of column name of table app.orders at binlog.000001:4 is not valid text \
             of the column's character set."
        );
        // A column the pipeline does not list is not decoded at all.
        let listed = ["other".to_owned()];
        let map = binlog_row_to_map(
            bytes_image(b"\xE9"),
            &column("utf8mb4"),
            &[Some(0)],
            1,
            Some(&listed),
            AT,
        );
        assert!(map.unwrap().0.is_empty());
    }

    #[test]
    fn a_character_set_that_is_not_read_is_refused_before_an_incremental_read() {
        let check = |incremental: bool| {
            let mut session = FakeSession {
                columns: vec![("id", "int", None), ("title", "varchar(20)", Some("sjis"))],
                tables: vec!["orders"],
                ..FakeSession::default()
            };
            require_captured_table(&mut session, "app", "orders", None, incremental).map(|_| ())
        };
        assert!(refused_with(check(true), charset::CHARSET_CODE));
        // A snapshot is converted by the server.
        check(false).unwrap();
    }

    #[test]
    fn a_json_document_keeps_its_decimals_dates_and_times() {
        use mysql_async::binlog::jsonb::{OpaqueValue, Value as Jsonb};
        use mysql_async::consts::ColumnType;

        let opaque = |kind: ColumnType, data: Vec<u8>| Jsonb::Opaque(OpaqueValue::new(kind, data));
        let read = |document: Jsonb<'static>| {
            binlog_value_to_json(BinlogValue::Jsonb(document), "json")
                .expect("a document")
                .to_string()
        };
        // 9.90 as MySQL packs it: precision 3, scale 2, then the digits with the sign bit set.
        let price = opaque(ColumnType::MYSQL_TYPE_NEWDECIMAL, vec![3, 2, 0x89, 0x5A]);
        assert_eq!(read(price.clone()), "9.90");
        // 2026-01-02 03:04:05.000006 as MySQL packs it.
        let day: i64 = ((2026 * 13 + 1) << 5) | 2;
        let time: i64 = (3 << 12) | (4 << 6) | 5;
        let packed = (((day << 17) | time) << 24) | 6;
        for (kind, text) in [
            (
                ColumnType::MYSQL_TYPE_DATETIME,
                "\"2026-01-02 03:04:05.000006\"",
            ),
            (ColumnType::MYSQL_TYPE_DATE, "\"2026-01-02\""),
        ] {
            assert_eq!(read(opaque(kind, packed.to_le_bytes().to_vec())), text);
        }
        // Inside a container too.
        let nested = JsonDom::Container(JsonContainer::Array(vec![price.parse().unwrap()]));
        assert_eq!(json_value(nested).to_string(), "[9.90]");
        // A document that cannot be read is an error, never a null.
        let broken = opaque(ColumnType::MYSQL_TYPE_DATETIME, vec![1, 2]);
        assert_eq!(
            binlog_value_to_json(BinlogValue::Jsonb(broken), "json"),
            Err("is a JSON document that could not be read")
        );
    }

    #[test]
    fn a_table_is_known_by_the_name_the_server_stores() {
        // A server that folds case answers to the spelling of the stream with its own.
        let mut session = FakeSession {
            tables: vec!["orders"],
            folds: Some("1"),
            ..FakeSession::default()
        };
        let stored = require_captured_table(&mut session, "app", "Orders", None, false).unwrap();
        assert_eq!(stored, ("app".to_owned(), "orders".to_owned()));
        let folds = folds_table_names(&mut session).unwrap();
        assert!(folds);
        assert!(is_table(&stored, folds, "app", "orders"));
        // Stored as written and logged in lower case (lower_case_table_names 2).
        let written = ("app".to_owned(), "Orders".to_owned());
        assert!(is_table(&written, true, "app", "orders"));
        assert!(!is_table(&written, false, "app", "orders"));
        assert!(!is_table(&stored, true, "app", "orders_old"));
    }

    #[test]
    fn a_table_the_server_does_not_have_is_refused_before_any_read() {
        for incremental in [false, true] {
            let mut session = FakeSession::default();
            let Err(ExecutionError::SourceRefused(refusal)) =
                require_captured_table(&mut session, "app", "gone", None, incremental)
            else {
                panic!("a missing table was read");
            };
            assert_eq!(refusal.code, TABLE_MISSING_CODE);
            assert_eq!(refusal.detail, "Table app.gone is not on the server.");
            assert_eq!(session.statements.len(), 1, "nothing else was asked");
        }
    }

    #[test]
    fn a_view_is_refused_before_any_read() {
        for (kind, words) in [
            ("VIEW", "is a view"),
            ("SYSTEM VIEW", "is not a base table"),
        ] {
            for incremental in [false, true] {
                let mut session = FakeSession {
                    tables: vec!["orders"],
                    table_type: Some(kind),
                    ..FakeSession::default()
                };
                let Err(ExecutionError::SourceRefused(refusal)) =
                    require_captured_table(&mut session, "app", "orders", None, incremental)
                else {
                    panic!("a view was captured");
                };
                assert_eq!(refusal.code, RELATION_CODE);
                assert!(refusal.detail.contains(words), "{}", refusal.detail);
                assert_eq!(session.statements.len(), 1, "nothing else was asked");
            }
        }
    }

    /// Stands for the ports a first read does not use, and counts the rows of each stream.
    #[derive(Default)]
    struct Unused(BTreeMap<usize, usize>);

    impl RecordSink for Unused {
        fn page(&mut self, stream: usize, records: &[Value]) -> Result<(), ExecutionError> {
            *self.0.entry(stream).or_default() += records.len();
            Ok(())
        }
    }
    impl HttpPort for Unused {
        fn send(
            &mut self,
            _: &HttpRequest,
            _: usize,
            _: Duration,
        ) -> Result<HttpResponse, ExecutionError> {
            Err(ExecutionError::Http)
        }
    }
    impl SecretPort for Unused {
        fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
            Err(ExecutionError::Configuration)
        }
    }
    impl Clock for Unused {
        fn now(&self) -> DateTime<Utc> {
            DateTime::default()
        }
        fn elapsed(&self) -> Duration {
            Duration::ZERO
        }
        fn sleep(&mut self, _: Duration) {}
    }

    /// Delivers the first read of two tables of `rows` rows each, in `mode`: the rows of each
    /// stream and the report.
    fn first_read(rows: usize, mode: Mode) -> (BTreeMap<usize, usize>, ExecutionOutcome) {
        let (limits, config) = (Limits::default(), Map::new());
        let (secret_references, pins) = (BTreeMap::new(), BTreeMap::new());
        let (mut http, mut secrets, mut clock) =
            (Unused::default(), Unused::default(), Unused::default());
        let mut sink = Unused::default();
        let mut context = SourceRunContext {
            config: &config,
            secret_references: &secret_references,
            selected_streams: Vec::new(),
            adapter_plan: None,
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode,
            allow_incremental: false,
            pins: &pins,
            http: &mut http,
            secrets: &mut secrets,
            clock: &mut clock,
            sink: clyote_core::protect::SourceSink::new(&mut sink, &Default::default()),
            lease_supervisor: None,
            cancellation: None,
        };
        let mut outcome = ExecutionOutcome::new();
        let mut delivered = Delivered::default();
        for source_index in [0, 1] {
            let table = (0..rows)
                .map(|id| (json!({ "id": id }), Vec::new()))
                .collect();
            deliver_snapshot(
                table,
                "binlog.000007:4242",
                &mut delivered,
                &mut context,
                &mut outcome,
                source_index,
            )
            .expect("first read");
        }
        (sink.0, outcome)
    }

    #[test]
    fn a_sample_takes_its_page_of_each_captured_table_and_a_run_reads_it_whole() {
        for (rows, incomplete) in [(600, true), (512, false)] {
            let (delivered, outcome) = first_read(rows, Mode::Sample { pages: 1 });
            assert_eq!(delivered, BTreeMap::from([(0, 512), (1, 512)]));
            assert_eq!(outcome.report.pages, 2);
            assert_eq!(outcome.report.incomplete_sampling, incomplete);
        }
        let (delivered, outcome) = first_read(600, Mode::Extract);
        assert_eq!(delivered, BTreeMap::from([(0, 600), (1, 600)]));
        assert!(!outcome.report.incomplete_sampling);

        // The statement of a sample asks for one row more than it takes, and no other has a limit.
        let mut session = FakeSession::default();
        snapshot_table(&mut session, "app", "orders", None, Some(513)).expect("snapshot");
        let select = "SELECT `id` FROM `app`.`orders` LIMIT 513".to_owned();
        assert!(session.statements.contains(&select));
    }

    #[test]
    fn a_value_of_the_log_reads_as_the_table_does() {
        let value = |value: MysqlValue, column_type: &str| {
            binlog_value_to_json(BinlogValue::Value(value), column_type).expect("a value")
        };
        let bytes = |text: &[u8]| MysqlValue::Bytes(text.to_vec());
        let kinds = "enum('new','paid','it''s')";
        assert_eq!(value(MysqlValue::Int(2), kinds), json!("paid"));
        assert_eq!(value(MysqlValue::Int(3), kinds), json!("it's"));
        assert_eq!(value(MysqlValue::Int(0), kinds), json!(""));
        assert_eq!(value(bytes(&[0b101]), "set('x','y','z')"), json!("x,z"));
        assert_eq!(
            value(bytes(b"1767323045"), "timestamp"),
            json!("2026-01-02T03:04:05.000000Z")
        );
        assert_eq!(
            value(bytes(b"1767323045.500000"), "timestamp(6)"),
            json!("2026-01-02T03:04:05.500000Z")
        );
        assert_eq!(value(bytes(b"0"), "timestamp"), Value::Null);
        let long = "123456789012345678.0123456789";
        let exact = value(bytes(long.as_bytes()), "decimal(28,10)");
        assert_eq!(exact.to_string(), long);
        assert_eq!(value(bytes(b"2026"), "year"), json!(2026));
        assert_eq!(value(bytes(&[1]), "bit(1)"), json!(true));
        assert_eq!(value(bytes(&[1, 0]), "bit(16)"), json!(256));
        // A `binary` column is stored without its trailing zeros.
        assert_eq!(value(bytes(&[1]), "binary(3)"), json!("AQAA"));
        assert_eq!(value(bytes(&[1]), "varbinary(3)"), json!("AQ=="));
        assert!(binlog_value_to_json(BinlogValue::Value(MysqlValue::Int(4)), kinds).is_err());
    }

    #[test]
    fn decoder_takes_each_value_from_its_place() {
        let narrow = image(vec![Some(BinlogValue::Value(MysqlValue::Int(7)))]);
        let (map, _) = binlog_row_to_map(narrow, &two_columns(), &[Some(0), None], 1, None, AT)
            .expect("a column added after the event");
        assert_eq!(map["id"], json!(7));
        assert_eq!(map["doc"], Value::Null);

        // The value of a dropped column has no place and reaches no other column.
        let wider = image(vec![
            Some(BinlogValue::Value(MysqlValue::Int(1))),
            Some(BinlogValue::Value(MysqlValue::Int(7))),
        ]);
        let one = [("id".to_owned(), "bigint".to_owned())];
        let (map, _) =
            binlog_row_to_map(wider, &one, &[Some(1)], 2, None, AT).expect("a dropped column");
        assert_eq!(map.len(), 1);
        assert_eq!(map["id"], json!(7));
    }

    #[test]
    fn a_saved_position_gives_its_columns_back() {
        let state = |token: String| json!({ "state_type": "sync_token", "token": token });
        let columns = two_columns();
        let token = table_layout::position_token("binlog.000002", 120, &columns);
        let (coord, saved) = parse_binlog_coord(&state(token)).expect("position");
        assert_eq!((coord.file.as_str(), coord.pos), ("binlog.000002", 120));
        assert_eq!(
            saved,
            Saved::Columns(vec![
                ("id".to_owned(), String::new()),
                ("doc".to_owned(), String::new()),
            ])
        );
        let earlier = r#"{"mode":"cdc","file":"binlog.000002","pos":120}"#.to_owned();
        let (_, saved) = parse_binlog_coord(&state(earlier)).expect("an earlier position");
        assert_eq!(saved, Saved::Unknown);
    }

    #[test]
    #[ignore = "needs disposable MySQL 8.4: CLYOTE_TEST_MYSQL_DISPOSABLE=1, CLYOTE_TEST_MYSQL_PORT, CLYOTE_TEST_MYSQL_PASSWORD"]
    fn live_mysql_dynamic_discover_and_binlog_cdc() {
        assert_eq!(
            std::env::var("CLYOTE_TEST_MYSQL_DISPOSABLE").as_deref(),
            Ok("1")
        );
        let port: u16 = std::env::var("CLYOTE_TEST_MYSQL_PORT")
            .unwrap()
            .parse()
            .unwrap();
        let password = std::env::var("CLYOTE_TEST_MYSQL_PASSWORD").unwrap();
        let db = format!("clyote_cdc_{}", std::process::id());

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let admin_opts = || -> Opts {
            mysql_async::OptsBuilder::default()
                .ip_or_hostname("127.0.0.1")
                .tcp_port(port)
                .user(Some("root"))
                .pass(Some(password.clone()))
                .prefer_socket(false)
                .into()
        };
        rt.block_on(async {
            let mut c = Conn::new(admin_opts()).await.unwrap();
            c.query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                .await
                .unwrap();
            c.query_drop(format!("CREATE DATABASE `{db}`"))
                .await
                .unwrap();
            c.query_drop(format!(
                "CREATE TABLE `{db}`.`customers` (\
                   id BIGINT NOT NULL PRIMARY KEY, \
                   name VARCHAR(64) NOT NULL, \
                   active TINYINT(1) NOT NULL\
                 ) ENGINE=InnoDB"
            ))
            .await
            .unwrap();
            c.query_drop(format!(
                "INSERT INTO `{db}`.`customers` VALUES (1, 'Alice', 1), (2, 'Bob', 0)"
            ))
            .await
            .unwrap();
            c.disconnect().await.unwrap();
        });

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

        let _ = crate::register_source();
        let adapter = crate::MysqlSource;
        let source_doc = json!({ "api_version": "clyote/v1", "kind": "mysql" });
        let base_cfg = json!({
            "host": "127.0.0.1",
            "port": port,
            "database": db,
            "username": "root",
            "ssl_mode": "disable",
            "replication_method": "cdc",
            "server_id": 2026
        });
        let cfg_map = base_cfg.as_object().unwrap().clone();
        let secret_refs = BTreeMap::from([(
            "password".into(),
            clyote_core::secrets::SecretRef::from_backend("env:MYSQL_PASSWORD".into()),
        )]);
        let limits = Limits::default();

        // 1. Dynamic catalog discovery with ZERO streams anywhere!
        let discover_conn = json!({
            "config": base_cfg,
            "secrets": { "password": "env:MYSQL_PASSWORD" }
        });
        let discover_plan = adapter
            .compile_source_document(&source_doc, &discover_conn)
            .expect("dynamic discover compile");
        let mut sink = CollectSink::default();
        let discovered = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: vec![],
                adapter_plan: Some(&discover_plan.adapter_plan),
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
            .expect("dynamic discover execute");
        let cust = discovered
            .discovered_streams
            .iter()
            .find(|s| s.name == "customers")
            .expect("customers discovered");
        assert_eq!(cust.primary_key, vec![vec!["id".to_owned()]]);

        // 2. Initial consistent CDC snapshot
        let cdc_conn = json!({
            "config": base_cfg,
            "secrets": { "password": "env:MYSQL_PASSWORD" },
            "streams": [{ "name": "customers", "sync_mode": "incremental" }]
        });
        let cdc_plan = adapter
            .compile_source_document(&source_doc, &cdc_conn)
            .expect("cdc compile");
        let selected = vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: format!("[\"{db}\",\"customers\"]"),
            source_mode: SourceSyncMode::Incremental,
            primary_key_paths: vec![vec!["id".into()]],
            cursor_field: Some(CDC_CURSOR_COLUMN.into()),
        }];
        let first = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected.clone(),
                adapter_plan: Some(&cdc_plan.adapter_plan),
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
            .expect("cdc snapshot");
        assert_eq!(sink.0[&0].len(), 2);
        assert_eq!(sink.0[&0][0]["_clyote_cdc_op"], json!("r"));
        let cursor1 = first.next_cursor_states[&0].clone();

        // 3. Mutate MySQL table: INSERT, UPDATE, DELETE
        rt.block_on(async {
            let mut c = Conn::new(admin_opts()).await.unwrap();
            c.query_drop(format!(
                "INSERT INTO `{db}`.`customers` VALUES (3, 'Cara', 1)"
            ))
            .await
            .unwrap();
            c.query_drop(format!(
                "UPDATE `{db}`.`customers` SET name = 'Alice Updated' WHERE id = 1"
            ))
            .await
            .unwrap();
            c.query_drop(format!("DELETE FROM `{db}`.`customers` WHERE id = 2"))
                .await
                .unwrap();
            c.disconnect().await.unwrap();
        });

        // A sample reads the table as it is: it proposes no position, the server's binary log is
        // where it was, and the run after it reads the same changes.
        let log_position = || -> (String, u64) {
            rt.block_on(async {
                let mut c = Conn::new(admin_opts()).await.unwrap();
                let row: mysql_async::Row = c
                    .query_first("SHOW BINARY LOG STATUS")
                    .await
                    .unwrap()
                    .expect("the binary log is on");
                c.disconnect().await.unwrap();
                (row.get(0).unwrap(), row.get(1).unwrap())
            })
        };
        let before = log_position();
        let mut sample_sink = CollectSink::default();
        let sampled = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected.clone(),
                adapter_plan: Some(&cdc_plan.adapter_plan),
                committed_cursor_states: BTreeMap::new(),
                limits: &limits,
                mode: Mode::Sample { pages: 1 },
                allow_incremental: false,
                pins: &BTreeMap::new(),
                http: &mut NoHttp,
                secrets: &mut FixedSecret(password.clone()),
                clock: &mut FixedClock,
                sink: clyote_core::protect::SourceSink::new(
                    &mut sample_sink,
                    &clyote_core::protect::UNPROTECTED,
                ),
                lease_supervisor: None,
                cancellation: None,
            })
            .expect("cdc sample");
        assert_eq!(sample_sink.0[&0].len(), 2);
        assert!(sampled.next_cursor_states.is_empty());
        assert_eq!(log_position(), before);

        // 4. Incremental Binlog CDC captures c, u, d!
        let mut sink2 = CollectSink::default();
        let second = adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected.clone(),
                adapter_plan: Some(&cdc_plan.adapter_plan),
                committed_cursor_states: BTreeMap::from([(0, cursor1)]),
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
            .expect("binlog cdc");
        let events = &sink2.0[&0];
        assert_eq!(events.len(), 3, "expected INSERT+UPDATE+DELETE: {events:?}");
        assert_eq!(events[0]["_clyote_cdc_op"], json!("c"));
        assert_eq!(events[0]["id"], json!(3));
        assert_eq!(events[1]["_clyote_cdc_op"], json!("u"));
        assert_eq!(events[1]["name"], json!("Alice Updated"));
        assert_eq!(events[2]["_clyote_cdc_op"], json!("d"));
        assert_eq!(events[2]["id"], json!(2));
        assert!(!events[2]["_clyote_cdc_deleted_at"].is_null());
        let cursor2 = second.next_cursor_states[&0].clone();

        // 5. Third idle run emits 0 records
        let mut sink3 = CollectSink::default();
        adapter
            .execute(SourceRunContext {
                config: &cfg_map,
                secret_references: &secret_refs,
                selected_streams: selected,
                adapter_plan: Some(&cdc_plan.adapter_plan),
                committed_cursor_states: BTreeMap::from([(0, cursor2)]),
                limits: &limits,
                mode: Mode::Extract,
                allow_incremental: true,
                pins: &BTreeMap::new(),
                http: &mut NoHttp,
                secrets: &mut FixedSecret(password.clone()),
                clock: &mut FixedClock,
                sink: clyote_core::protect::SourceSink::new(
                    &mut sink3,
                    &clyote_core::protect::UNPROTECTED,
                ),
                lease_supervisor: None,
                cancellation: None,
            })
            .expect("cdc idle");
        assert!(!sink3.0.contains_key(&0));

        // Cleanup
        rt.block_on(async {
            let mut c = Conn::new(admin_opts()).await.unwrap();
            c.query_drop(format!("DROP DATABASE IF EXISTS `{db}`"))
                .await
                .unwrap();
            c.disconnect().await.unwrap();
        });
    }

    #[test]
    fn a_dynamic_stream_reads_by_the_kind_of_cursor_it_names() {
        let entry = json!({"name":"orders","sync_mode":"incremental","cursor_field":"updated_at","cursor_kind":"datetime"});
        let compile = |pipeline: Value, cdc| compile_dynamic_document(&pipeline, "shop", cdc);
        let plan = compile(json!({"streams":[entry]}), false).unwrap();
        assert_eq!(
            plan.streams[0].cursor_kind,
            Some(SourceCursorKind::Datetime)
        );
        assert_eq!(plan.adapter_plan["queries"][0]["cursor_kind"], "datetime");
        // Change capture reads the log, whatever the stream says about a column.
        let captured = compile(json!({"streams":[entry]}), true).unwrap();
        assert_eq!(
            captured.streams[0].cursor_kind,
            Some(SourceCursorKind::SyncToken)
        );
        let alone = json!({"streams":[{"name":"orders","cursor_kind":"datetime"}]});
        assert_eq!(
            compile(alone, false).unwrap_err().code,
            "CLY-MYSQL-CURSOR-KIND-INVALID"
        );
    }
}
