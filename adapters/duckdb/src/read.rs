//! The committed tables of a database, read for `query` and `export`: the file is opened read only,
//! nothing of it can reach another file, and the only statements are the ones written here over a
//! table the commit pointer names. The SQL a person writes is never given to DuckDB.
use std::collections::BTreeMap;
use std::path::Path;

use chrono::DateTime;
use clyote_core::destinations::{CommittedTables, DestinationStore};
use clyote_core::output_contract::PAYLOAD_COLUMN;
use clyote_core::product::header;
use duckdb::types::{TimeUnit, ValueRef};
use duckdb::{Connection, params};
use serde_json::{Map, Value, json};

use crate::columns::{canonical_type, decimal_of};
use crate::{DuckDbControlStore, Resources, SharedConnection, quote_identifier};

/// The row ids one page covers. Rows that were deleted leave a page short, never a row unread.
const PAGE_ROWS: i64 = 2_048;

/// How a column is read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Read {
    Boolean,
    Integer,
    Double,
    Decimal(u8, u8),
    Date,
    /// `TIMESTAMPTZ`, written as an RFC 3339 instant.
    Instant,
    /// `TIMESTAMP`, written without an offset.
    LocalTime,
    /// Every other type, read as its text.
    Text,
}

impl Read {
    fn of(data_type: &str) -> Self {
        let canonical = canonical_type(data_type);
        match canonical.as_str() {
            "BOOLEAN" => Self::Boolean,
            "TINYINT" | "SMALLINT" | "INTEGER" | "BIGINT" | "UTINYINT" | "USMALLINT"
            | "UINTEGER" => Self::Integer,
            "FLOAT" | "DOUBLE" => Self::Double,
            "DATE" => Self::Date,
            "TIMESTAMPTZ" => Self::Instant,
            "TIMESTAMP" => Self::LocalTime,
            other => decimal_of(other).map_or(Self::Text, |(precision, scale)| {
                Self::Decimal(precision, scale)
            }),
        }
    }

    /// The column in the `SELECT`.
    fn selected(self, column: &str) -> String {
        let column = quote_identifier(column);
        match self {
            Self::Text => format!("CAST({column} AS VARCHAR)"),
            _ => column,
        }
    }

    /// The column in a JSON Schema, as a `local` destination declares it.
    fn property(self) -> Value {
        match self {
            Self::Boolean => json!({"type": ["boolean", "null"]}),
            Self::Integer => json!({"type": ["integer", "null"]}),
            Self::Double => json!({"type": ["number", "null"]}),
            Self::Decimal(precision, scale) => {
                json!({"type": ["number", "null"], "format": "decimal",
                (header::DECIMAL_PRECISION): precision,
                (header::DECIMAL_SCALE): scale})
            }
            Self::Date => json!({"type": ["string", "null"], "format": "date"}),
            Self::Instant => json!({"type": ["string", "null"], "format": "date-time"}),
            Self::LocalTime | Self::Text => json!({"type": ["string", "null"]}),
        }
    }

    /// A value of the column as the rows of a `local` destination hold it.
    fn value(self, raw: ValueRef<'_>) -> Result<Value, String> {
        if let ValueRef::Timestamp(unit, at) = raw {
            let at = match unit {
                TimeUnit::Second => DateTime::from_timestamp(at, 0),
                TimeUnit::Millisecond => DateTime::from_timestamp_millis(at),
                TimeUnit::Microsecond => DateTime::from_timestamp_micros(at),
                TimeUnit::Nanosecond => Some(DateTime::from_timestamp_nanos(at)),
            };
            return Ok(at.map_or(Value::Null, |at| {
                Value::String(if self == Self::LocalTime {
                    at.naive_utc().format("%Y-%m-%dT%H:%M:%S%.f").to_string()
                } else {
                    at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true)
                })
            }));
        }
        let mut lost = false;
        crate::source::value_ref_to_json(raw, &mut lost)
            .map_err(|kind| format!("a column has the type {kind}, which cannot be read"))
    }
}

/// The sentence for a database that could not be opened. The engine's message is only looked into.
pub(crate) fn open_reason(path: &Path, message: &str) -> String {
    let message = message.to_ascii_lowercase();
    let path = path.display();
    if message.contains("lock") || message.contains("used by another process") {
        format!("{path} is open in another program. Close it there, then run the command again.")
    } else if message.contains("permission denied") || message.contains("access is denied") {
        format!("Cannot open {path}: no permission.")
    } else if message.contains("not a valid duckdb database") {
        format!("{path} is not a DuckDB database file.")
    } else {
        format!("Cannot open {path}: DuckDB refused the file.")
    }
}

/// Why the database at `path` cannot be used. A file that does not exist yet is made by the first
/// run, with its folder. Nothing is changed.
pub(crate) fn unreachable(path: &str) -> Option<String> {
    let path = Path::new(path);
    match std::fs::metadata(path) {
        Ok(found) if found.is_dir() => Some(format!(
            "{} is a folder, not a database file.",
            path.display()
        )),
        Ok(_) => {
            if let Err(error) = std::fs::OpenOptions::new().append(true).open(path)
                && error.kind() == std::io::ErrorKind::PermissionDenied
            {
                return Some(format!("Cannot write {}: no permission.", path.display()));
            }
            DuckDbControlStore::open_read_only(path)
                .err()
                .map(|error| open_reason(path, &error.to_string()))
        }
        Err(_) => path
            .parent()
            .and_then(clyote_core::destinations::folder_reason),
    }
}

/// Makes the folder of the database file, which DuckDB does not. A failure is left to the open,
/// which says why. A path from the home directory is left to DuckDB.
pub(crate) fn make_folder(path: &Path) {
    if path.starts_with("~") {
        return;
    }
    if let Some(folder) = path
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty())
    {
        let _ = std::fs::create_dir_all(folder);
    }
}

/// The committed tables of one database file.
pub(crate) struct Tables {
    store: DestinationStore,
    connection: SharedConnection,
    /// The last row id of each table being read.
    last: BTreeMap<String, i64>,
}

impl Tables {
    /// Opens the database at `path` for reading. `None` when no run wrote it.
    pub(crate) fn open(path: &str, resources: &Resources) -> Result<Option<Self>, String> {
        let file = Path::new(path);
        let store = DuckDbControlStore::open_existing_read_only(file).map_err(|error| {
            unreachable(path).unwrap_or_else(|| open_reason(file, &error.to_string()))
        })?;
        let Some(store) = store else {
            return Ok(None);
        };
        let connection = store.connection();
        {
            let held = connection
                .lock()
                .map_err(|_| "the database connection was lost".to_owned())?;
            resources
                .apply(&held)
                .and_then(|()| {
                    // A table replaced by a view reads no other file and reaches no host.
                    held.execute_batch("SET enable_external_access = false")
                })
                .map_err(|error| open_reason(file, &error.to_string()))?;
        }
        Ok(Some(Self {
            store: DestinationStore::control_only(store),
            connection,
            last: BTreeMap::new(),
        }))
    }

    fn connection(&self) -> Result<std::sync::MutexGuard<'_, Connection>, String> {
        self.connection
            .lock()
            .map_err(|_| "the database connection was lost".to_owned())
    }

    /// The columns of `table` in their order, with how each is read.
    fn columns(&self, table: &str) -> Result<Vec<(String, Read)>, String> {
        let failed = |_: duckdb::Error| format!("the columns of {table} could not be read");
        let connection = self.connection()?;
        let mut statement = connection
            .prepare(
                "SELECT column_name, data_type FROM duckdb_columns() \
                 WHERE database_name = current_database() AND schema_name = 'main' \
                 AND table_name = ? ORDER BY column_index",
            )
            .map_err(failed)?;
        let rows = statement
            .query_map(params![table], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(failed)?;
        rows.map(|row| {
            row.map(|(name, data_type)| (name, Read::of(&data_type)))
                .map_err(failed)
        })
        .collect()
    }
}

impl CommittedTables for Tables {
    fn control(&mut self) -> &mut DestinationStore {
        &mut self.store
    }

    fn schema(&mut self, table: &str) -> Result<Option<Value>, String> {
        let columns = self.columns(table)?;
        if columns.is_empty() {
            return Ok(None);
        }
        let properties: Map<String, Value> = columns
            .into_iter()
            .filter(|(name, _)| name != PAYLOAD_COLUMN)
            .map(|(name, read)| (name, read.property()))
            .collect();
        Ok(Some(json!({"type": "object", "properties": properties})))
    }

    fn rows(&mut self, table: &str) -> Result<u64, String> {
        let count: i64 = self
            .connection()?
            .query_row(
                &format!("SELECT count(*) FROM main.{}", quote_identifier(table)),
                [],
                |row| row.get(0),
            )
            .map_err(|_| format!("the rows of {table} could not be counted"))?;
        u64::try_from(count).map_err(|_| format!("the rows of {table} could not be counted"))
    }

    fn page(
        &mut self,
        table: &str,
        from: Option<i64>,
    ) -> Result<(Vec<Value>, Option<i64>), String> {
        let failed = |_: duckdb::Error| format!("the rows of {table} could not be read");
        let columns = self.columns(table)?;
        let from = match from {
            Some(from) => from,
            None => {
                let bounds: (Option<i64>, Option<i64>) = self
                    .connection()?
                    .query_row(
                        &format!(
                            "SELECT min(rowid), max(rowid) FROM main.{}",
                            quote_identifier(table)
                        ),
                        [],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .map_err(failed)?;
                let (Some(first), Some(last)) = bounds else {
                    return Ok((Vec::new(), None));
                };
                self.last.insert(table.to_owned(), last);
                first
            }
        };
        let last = self.last.get(table).copied().unwrap_or(from);
        let next = from.saturating_add(PAGE_ROWS);
        let selected: Vec<String> = columns
            .iter()
            .map(|(name, read)| read.selected(name))
            .collect();
        let mut records = Vec::new();
        {
            let connection = self.connection()?;
            let mut statement = connection
                .prepare(&format!(
                    "SELECT {} FROM main.{} WHERE rowid >= ? AND rowid < ?",
                    selected.join(", "),
                    quote_identifier(table)
                ))
                .map_err(failed)?;
            let mut rows = statement.query(params![from, next]).map_err(failed)?;
            while let Some(row) = rows.next().map_err(failed)? {
                let mut record = Map::new();
                for (index, (name, read)) in columns.iter().enumerate() {
                    let raw = row.get_ref(index).map_err(failed)?;
                    record.insert(name.clone(), read.value(raw)?);
                }
                records.push(Value::Object(record));
            }
        }
        Ok((records, (next <= last).then_some(next)))
    }
}

#[cfg(test)]
#[path = "../tests/unit/read/tests.rs"]
mod tests;
