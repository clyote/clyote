//! The committed tables of a database, read for `query` and `export`: the file is opened read only,
//! nothing of it can reach another file, and the only statements are the ones written here over a
//! table the commit pointer names. The SQL a person writes is never given to DuckDB.
use std::collections::BTreeMap;
use std::path::Path;

use chrono::DateTime;
use clyote_core::commit::MAX_OBJECT_BYTES;
use clyote_core::destinations::{CommittedTable, CommittedTables, DestinationStore};
use clyote_core::output_contract::PAYLOAD_COLUMN;
use clyote_core::product::header;
use duckdb::types::{TimeUnit, ValueRef};
use duckdb::{Connection, params};
use serde_json::{Map, Value, json};

use crate::columns::{canonical_type, decimal_of};
use crate::{DuckDbControlStore, Resources, SharedConnection, durable_schema, quote_identifier};

/// The row ids one page covers. Rows that were deleted leave a page short, never a row unread.
/// A page also ends before the row that would take it past [`MAX_OBJECT_BYTES`], the most one
/// object of a `local` destination holds; a row larger than that makes a page alone.
const PAGE_ROWS: i64 = 2_048;
/// What a value that is no text counts for in the bytes of a page.
const FIXED_VALUE_BYTES: usize = 16;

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

    /// The bytes of the column in one row, as SQL: the length of a text, a fixed number for
    /// the others.
    fn bytes(self, column: &str) -> String {
        match self {
            Self::Text => format!("coalesce(strlen({}), 0)", self.selected(column)),
            _ => FIXED_VALUE_BYTES.to_string(),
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
    let path = crate::folder::from_home(path);
    let path = Path::new(path.as_ref());
    match std::fs::metadata(path) {
        Ok(found) if found.is_dir() => Some(format!(
            "{} is a folder, not a database file.",
            path.display()
        )),
        Ok(_) => {
            if let Err(error) = std::fs::OpenOptions::new().append(true).open(path)
                && error.kind() == std::io::ErrorKind::PermissionDenied
            {
                return Some(match DuckDbControlStore::open_read_only(path) {
                    Ok(_) => format!(
                        "{} can be read, but not written (no permission): a run could not load into it.",
                        path.display()
                    ),
                    Err(error) => open_reason(path, &error.to_string()),
                });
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
/// which says why.
pub(crate) fn make_folder(path: &Path) {
    let written = path.to_str().map(crate::folder::from_home);
    let path = written.as_deref().map_or(path, Path::new);
    if let Some(folder) = path
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty())
    {
        let _ = std::fs::create_dir_all(folder);
    }
}

/// What the pages of one table are cut from.
struct Paged {
    /// The table that is read, quoted.
    source: String,
    /// Whether a column of the table is named `rowid`, the name of the row id: the pages are then
    /// cut by the position of each row, in the order the engine keeps them in.
    by_position: bool,
    /// The first and the last row id, or position.
    bounds: Option<(i64, i64)>,
}

impl Paged {
    /// The end of a `SELECT` that keeps the rows from `from` to before `next`.
    fn window(&self, from: i64, next: i64) -> String {
        if self.by_position {
            format!("LIMIT {} OFFSET {from}", next.saturating_sub(from).max(0))
        } else {
            format!("WHERE rowid >= {from} AND rowid < {next}")
        }
    }
}

/// One read of one table: where its next page starts.
struct Scan {
    table: String,
    /// The row id of the next page, `None` for the first.
    from: Option<i64>,
    done: bool,
}

/// The committed tables of one database file.
pub(crate) struct Tables {
    store: DestinationStore,
    connection: SharedConnection,
    /// The schema of the database file, quoted: `main` alone is ambiguous in a file that
    /// DuckDB names `Main`.
    schema: String,
    paged: BTreeMap<String, Paged>,
    page_bytes: usize,
    scans: BTreeMap<u64, Scan>,
    next_scan: u64,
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
        let schema = {
            let held = connection
                .lock()
                .map_err(|_| "the database connection was lost".to_owned())?;
            resources
                .apply(&held)
                .and_then(|()| {
                    // A table replaced by a view reads no other file and reaches no host, and
                    // cannot copy the proxy of the machine, password included, into its rows.
                    held.execute_batch(
                        "SET enable_external_access = false; SET http_proxy = ''; \
                         SET http_proxy_username = ''; SET http_proxy_password = ''",
                    )
                })
                .and_then(|()| durable_schema(&held))
                .map_err(|error| open_reason(file, &error.to_string()))?
        };
        Ok(Some(Self {
            store: DestinationStore::control_only(store),
            connection,
            schema,
            paged: BTreeMap::new(),
            page_bytes: MAX_OBJECT_BYTES,
            scans: BTreeMap::new(),
            next_scan: 0,
        }))
    }

    fn connection(&self) -> Result<std::sync::MutexGuard<'_, Connection>, String> {
        self.connection
            .lock()
            .map_err(|_| "the database connection was lost".to_owned())
    }

    fn qualified(&self, table: &str) -> String {
        format!("{}.{}", self.schema, quote_identifier(table))
    }

    /// Where the pages of `table` come from.
    fn source_of(&self, table: &str, columns: &[(String, Read)]) -> Result<Paged, String> {
        let failed = |_: duckdb::Error| format!("the rows of {table} could not be read");
        let by_position = columns
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("rowid"));
        let source = self.qualified(table);
        let ends = if by_position {
            "CASE WHEN count(*) > 0 THEN 0 END, CASE WHEN count(*) > 0 THEN count(*) - 1 END"
        } else {
            "min(rowid), max(rowid)"
        };
        let bounds: (Option<i64>, Option<i64>) = self
            .connection()?
            .query_row(&format!("SELECT {ends} FROM {source}"), [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .map_err(failed)?;
        Ok(Paged {
            source,
            by_position,
            bounds: bounds.0.zip(bounds.1),
        })
    }

    /// The row id before which the page from `from` ends: `next`, or the first row that would
    /// take the page past its bytes.
    fn cut(
        &self,
        paged: &Paged,
        columns: &[(String, Read)],
        from: i64,
        next: i64,
    ) -> duckdb::Result<i64> {
        let bytes: Vec<String> = columns
            .iter()
            .map(|(name, read)| read.bytes(name))
            .collect();
        let connection = self
            .connection
            .lock()
            .map_err(|_| duckdb::Error::InvalidQuery)?;
        let id = if paged.by_position { "0" } else { "rowid" };
        let mut statement = connection.prepare(&format!(
            "SELECT CAST({id} AS BIGINT), CAST({} AS BIGINT) FROM {} {}",
            bytes.join(" + "),
            paged.source,
            paged.window(from, next)
        ))?;
        let mut rows = statement
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))?
            .collect::<duckdb::Result<Vec<_>>>()?;
        if paged.by_position {
            for (position, (row, _)) in (from..).zip(rows.iter_mut()) {
                *row = position;
            }
        } else {
            rows.sort_unstable();
        }
        let mut total = 0_usize;
        for (position, (row, size)) in rows.into_iter().enumerate() {
            total = total.saturating_add(usize::try_from(size).unwrap_or(usize::MAX));
            if total > self.page_bytes && position > 0 {
                return Ok(row);
            }
        }
        Ok(next)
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

    /// Some rows of `table` as JSON objects, from `from` (`None` at the start), and where the
    /// next page starts; `None` there when no row is left. A page may be empty before the end.
    fn page_of(
        &mut self,
        table: &str,
        from: Option<i64>,
    ) -> Result<(Vec<Value>, Option<i64>), String> {
        let failed = |_: duckdb::Error| format!("the rows of {table} could not be read");
        let columns = self.columns(table)?;
        if !self.paged.contains_key(table) {
            let paged = self.source_of(table, &columns)?;
            self.paged.insert(table.to_owned(), paged);
        }
        let Some(paged) = self.paged.get(table) else {
            return Err(format!("the rows of {table} could not be read"));
        };
        let Some((first, last)) = paged.bounds else {
            return Ok((Vec::new(), None));
        };
        let from = from.unwrap_or(first);
        let next = self
            .cut(paged, &columns, from, from.saturating_add(PAGE_ROWS))
            .map_err(failed)?;
        let selected: Vec<String> = columns
            .iter()
            .map(|(name, read)| read.selected(name))
            .collect();
        let mut records = Vec::new();
        {
            let connection = self.connection()?;
            let mut statement = connection
                .prepare(&format!(
                    "SELECT {} FROM {} {}",
                    selected.join(", "),
                    paged.source,
                    paged.window(from, next)
                ))
                .map_err(failed)?;
            let mut rows = statement.query([]).map_err(failed)?;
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

impl CommittedTables for Tables {
    fn control(&mut self) -> &mut DestinationStore {
        &mut self.store
    }

    fn schema(&mut self, table: CommittedTable<'_>) -> Result<Option<Value>, String> {
        let table = table.target.table.as_str();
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

    fn rows(&mut self, table: CommittedTable<'_>) -> Result<u64, String> {
        let table = table.target.table.as_str();
        let count: i64 = self
            .connection()?
            .query_row(
                &format!("SELECT count(*) FROM {}", self.qualified(table)),
                [],
                |row| row.get(0),
            )
            .map_err(|_| format!("the rows of {table} could not be counted"))?;
        u64::try_from(count).map_err(|_| format!("the rows of {table} could not be counted"))
    }

    fn scan(&mut self, table: CommittedTable<'_>) -> Result<u64, String> {
        self.next_scan += 1;
        self.scans.insert(
            self.next_scan,
            Scan {
                table: table.target.table.clone(),
                from: None,
                done: false,
            },
        );
        Ok(self.next_scan)
    }

    fn page(&mut self, scan: u64) -> Result<Option<Vec<Value>>, String> {
        let Some(read) = self.scans.get(&scan).filter(|read| !read.done) else {
            return Ok(None);
        };
        let (table, from) = (read.table.clone(), read.from);
        let (records, next) = self.page_of(&table, from)?;
        if let Some(read) = self.scans.get_mut(&scan) {
            read.from = next;
            read.done = next.is_none();
        }
        Ok(Some(records))
    }

    fn close(&mut self, scan: u64) {
        self.scans.remove(&scan);
    }
}

#[cfg(test)]
#[path = "../tests/unit/read/tests.rs"]
mod tests;
