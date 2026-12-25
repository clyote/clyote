//! Why a DuckDB source was refused, told from the names of tables and columns alone: a message of
//! the engine may hold data, so none is shown.

use clyote_core::execution::{CURSOR_TYPE_CODE, ExecutionError, SourceRefusal};
use clyote_core::sources::columns::refuse_missing;
use duckdb::Connection;
use serde_json::{Map, Value};

use crate::quote_identifier;

pub(crate) fn refused_source(code: &'static str, detail: String) -> ExecutionError {
    ExecutionError::SourceRefused(SourceRefusal { code, detail })
}

/// The refusal that names `schema.table` when the database has no such table or view; `None` when
/// it has one, or when that cannot be asked. Names compare as DuckDB resolves them, without case.
pub(crate) fn absent(
    connection: &Connection,
    config: &Map<String, Value>,
    schema: &str,
    table: &str,
) -> Option<ExecutionError> {
    let found: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM information_schema.tables \
             WHERE lower(table_schema) = lower(?) AND lower(table_name) = lower(?)",
            duckdb::params![schema, table],
            |row| row.get(0),
        )
        .ok()?;
    let path = config.get("path").and_then(Value::as_str).unwrap_or("");
    (found == 0).then(|| {
        refused_source(
            "CLY-DUCKDB-SOURCE-TABLE-MISSING",
            format!("Table {schema}.{table} is not in {path}."),
        )
    })
}

/// Why the engine refused a read of `schema.table`, told from names alone: its message may hold
/// data, so it is never shown.
pub(crate) fn read_refused(
    connection: &Connection,
    config: &Map<String, Value>,
    schema: &str,
    table: &str,
    columns: Option<&[String]>,
    cursor_field: Option<&str>,
) -> ExecutionError {
    if let Some(missing) = absent(connection, config, schema, table) {
        return missing;
    }
    let name = format!("{schema}.{table}");
    if let Some(held) = column_names(connection, schema, table) {
        if let Some(missing) = columns.and_then(|columns| refuse_missing(columns, &held, &name)) {
            return missing;
        }
        if let Some(field) =
            cursor_field.filter(|field| !held.iter().any(|held| held.eq_ignore_ascii_case(field)))
        {
            return refused_source(CURSOR_TYPE_CODE, format!("Table {name}, column {field}."));
        }
    }
    query_failed(format!("Table {name}."))
}

/// Refuse `schema.table` when reading it takes another file and the source does not allow that:
/// the engine then refuses to bind it, before a row is asked for. Any other failure is left to
/// the read that meets it.
pub(crate) fn refuse_outside(
    connection: &Connection,
    schema: &str,
    table: &str,
) -> Result<(), ExecutionError> {
    let sql = format!(
        "SELECT 1 FROM {}.{} LIMIT 0",
        quote_identifier(schema),
        quote_identifier(table)
    );
    let bound = connection
        .prepare(&sql)
        .and_then(|mut statement| statement.query([]).map(|_| ()));
    match bound {
        Err(error) => outside(&error, schema, table).map_or(Ok(()), Err),
        Ok(()) => Ok(()),
    }
}

/// The refusal of a read that reaches for a file the source does not allow; `None` for any other
/// failure. The engine's message is only looked into, never shown.
pub(crate) fn outside(error: &duckdb::Error, schema: &str, table: &str) -> Option<ExecutionError> {
    error
        .to_string()
        .contains("file system operations are disabled by configuration")
        .then(|| {
            refused_source(
                "CLY-DUCKDB-SOURCE-EXTERNAL-FILE",
                format!(
                    "{schema}.{table} reads another file. If you trust this database file, set \
                     external_files: true in the source config."
                ),
            )
        })
}

pub(crate) fn query_failed(detail: String) -> ExecutionError {
    refused_source("CLY-DUCKDB-SOURCE-QUERY-FAILED", detail)
}

/// The columns of `schema.table`, or `None` when that cannot be asked.
fn column_names(connection: &Connection, schema: &str, table: &str) -> Option<Vec<String>> {
    let mut statement = connection
        .prepare(
            "SELECT column_name FROM information_schema.columns \
             WHERE lower(table_schema) = lower(?) AND lower(table_name) = lower(?)",
        )
        .ok()?;
    let rows = statement
        .query_map(duckdb::params![schema, table], |row| row.get(0))
        .ok()?;
    rows.collect::<Result<Vec<String>, _>>().ok()
}
