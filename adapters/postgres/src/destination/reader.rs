//! The committed tables of a PostgreSQL destination, read for `query` and `export`.
//!
//! The statements here are the only ones a read sends: no part of the SQL a person writes reaches
//! the server. One connection, one transaction, one snapshot: the pointer, the version records, the
//! catalog and the rows are read through it, so they are of one moment, and a connection that is
//! lost is never replaced. The connection can write nothing, and the server refuses it a table
//! whose row policy would hide rows. A table is read only when the commit pointer names it, in the
//! database and schema of the destination, and it carries the mark of the pipeline that wrote it.
//! Only its own rows are read, not those of tables that inherit from it.
use super::config::{CONTROL_TABLE, DestinationConfig};
use super::control::{Connector, read_object};
use super::sql::{ownership_marker, qualified, quote_ident};
use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use clyote_core::commit::{
    CasResult, CommitControlPort, CommitError, MAX_OBJECT_BYTES, VersionedObject,
};
use clyote_core::destinations::{
    CancelReading, CommittedTable, CommittedTables, DestinationStore, RoundedIntegers,
};
use clyote_core::mapping::value_forms::number_of_double;
use clyote_core::output_contract::PAYLOAD_COLUMN;
use clyote_core::product::header;
use postgres::config::SslMode;
use postgres::error::SqlState;
use postgres::fallible_iterator::FallibleIterator;
use postgres::types::ToSql;
use postgres::{CancelToken, Client, Row};
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{RecvTimeoutError, channel};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// The rows of the first page of a scan, before anything is known of their size.
const FIRST_PAGE_ROWS: usize = 64;
/// The most rows of one page. Later pages hold as many as [`MAX_OBJECT_BYTES`] takes of rows like
/// the ones just read, up to this.
const PAGE_ROWS: usize = 2_048;
/// The most rows one `FETCH` asks for. A page is fetched in such steps and none is asked for once
/// its bytes are full, so fewer rows than this are ever received and left for the next page.
const FETCH_ROWS: usize = 256;
/// What a value that is no text counts for in the bytes of a page.
const FIXED_VALUE_BYTES: usize = 16;
/// How long a table that a run is changing is asked for again.
const LOCK_WAIT: Duration = Duration::from_secs(2);
const LOCK_RETRY: Duration = Duration::from_millis(100);

const LOST: &str = "the connection to the database was lost; ask again";
const CHANGED: &str = "the table was changed while it was read; ask again";

/// The one connection of a reader.
struct Connection {
    client: Mutex<Client>,
    /// Set when a cancellation of a statement was begun and may still reach the server: no
    /// statement is sent after that, as it could be the one cancelled.
    given_up: AtomicBool,
}

type Shared = Arc<Connection>;

fn held(connection: &Shared) -> Result<MutexGuard<'_, Client>, String> {
    let client = connection.client.lock().map_err(|_| LOST.to_owned())?;
    if connection.given_up.load(Ordering::SeqCst) {
        return Err(LOST.to_owned());
    }
    Ok(client)
}

/// Whether the connection or the server went away, and not that the server answered with an error.
fn lost(client: &Client, error: &postgres::Error) -> bool {
    client.is_closed()
        || error
            .code()
            .is_none_or(|code| code.code().starts_with("08") || code.code().starts_with("57P"))
}

/// The sentence for a statement that failed: `what` unless the connection is gone.
fn said(client: &Client, error: &postgres::Error, what: impl FnOnce() -> String) -> String {
    if lost(client, error) {
        LOST.to_owned()
    } else {
        what()
    }
}

/// How a column is read, from the type the catalog names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Read {
    Boolean,
    Integer,
    /// A floating point type.
    Double,
    /// `numeric` with no precision, which a `local` destination holds as a double.
    Numeric,
    Decimal(u8, u8),
    Date,
    /// `timestamp with time zone`, written as an RFC 3339 instant.
    Instant,
    /// `timestamp without time zone`, written without an offset.
    LocalTime,
    /// `time without time zone`, read as its text.
    Time,
    /// `jsonb`, written as compact JSON text.
    Json,
    /// Every other type, read as its text.
    Text,
}

impl Read {
    fn of(type_name: &str) -> Self {
        match type_name {
            "boolean" => Self::Boolean,
            "smallint" | "integer" | "bigint" => Self::Integer,
            "real" | "double precision" => Self::Double,
            "numeric" => Self::Numeric,
            "date" => Self::Date,
            "timestamp with time zone" => Self::Instant,
            "timestamp without time zone" => Self::LocalTime,
            "time without time zone" => Self::Time,
            "jsonb" => Self::Json,
            other => other
                .strip_prefix("numeric(")
                .and_then(|rest| rest.strip_suffix(')'))
                .and_then(|rest| rest.split_once(','))
                .and_then(|(precision, scale)| {
                    Some(Self::Decimal(precision.parse().ok()?, scale.parse().ok()?))
                })
                .unwrap_or(Self::Text),
        }
    }

    /// The column in the `SELECT`.
    fn selected(self, column: &str) -> String {
        let column = quote_ident(column);
        match self {
            Self::Integer => format!("{column}::pg_catalog.int8"),
            Self::Double => format!("{column}::pg_catalog.float8"),
            Self::Numeric | Self::Decimal(..) | Self::Time | Self::Json | Self::Text => {
                format!("{column}::pg_catalog.text")
            }
            Self::Boolean | Self::Date | Self::Instant | Self::LocalTime => column,
        }
    }

    /// The column in a JSON Schema, as a `local` destination declares it.
    fn property(self) -> Value {
        match self {
            Self::Boolean => json!({"type": ["boolean", "null"]}),
            Self::Integer => json!({"type": ["integer", "null"]}),
            Self::Double | Self::Numeric => json!({"type": ["number", "null"]}),
            Self::Decimal(precision, scale) => {
                json!({"type": ["number", "null"], "format": "decimal",
                (header::DECIMAL_PRECISION): precision,
                (header::DECIMAL_SCALE): scale})
            }
            Self::Date => json!({"type": ["string", "null"], "format": "date"}),
            Self::Instant => json!({"type": ["string", "null"], "format": "date-time"}),
            Self::Time => json!({"type": ["string", "null"], "format": "time"}),
            Self::LocalTime | Self::Json | Self::Text => json!({"type": ["string", "null"]}),
        }
    }

    /// The value at `index` of `row`, and whether it is another whole number than the column
    /// holds. A value that cannot be given whole is an error, never a null.
    fn value(self, row: &Row, index: usize) -> Result<(Value, bool), ()> {
        fn read<'a, T: postgres::types::FromSql<'a>>(
            row: &'a Row,
            index: usize,
        ) -> Result<Option<T>, ()> {
            row.try_get(index).map_err(|_| ())
        }
        let mut changed = false;
        let value = match self {
            Self::Boolean => read::<bool>(row, index)?.map(Value::Bool),
            Self::Integer => read::<i64>(row, index)?.map(Value::from),
            Self::Double => match read::<f64>(row, index)? {
                Some(number) => Some(Value::Number(number_of_double(number).ok_or(())?)),
                None => None,
            },
            Self::Numeric => match read::<String>(row, index)? {
                Some(text) => {
                    let (number, other) = nearest_double(&text).ok_or(())?;
                    changed = other;
                    Some(Value::Number(number))
                }
                None => None,
            },
            // The number keeps the digits of the text: a double holds about 16 of them.
            Self::Decimal(..) => match read::<String>(row, index)? {
                Some(text) => Some(Value::Number(text.parse().map_err(|_| ())?)),
                None => None,
            },
            Self::Date => read::<NaiveDate>(row, index)?
                .map(|day| Value::String(day.format("%Y-%m-%d").to_string())),
            Self::Instant => read::<DateTime<Utc>>(row, index)?
                .map(|at| Value::String(at.to_rfc3339_opts(SecondsFormat::AutoSi, true))),
            Self::LocalTime => read::<NaiveDateTime>(row, index)?
                .map(|at| Value::String(at.format("%Y-%m-%dT%H:%M:%S%.f").to_string())),
            Self::Json => match read::<String>(row, index)? {
                Some(text) => Some(Value::String(
                    serde_json::from_str::<Value>(&text)
                        .map_err(|_| ())?
                        .to_string(),
                )),
                None => None,
            },
            Self::Time | Self::Text => read::<String>(row, index)?.map(Value::String),
        };
        Ok((value.unwrap_or(Value::Null), changed))
    }
}

/// The double nearest to `text`, the text of a `numeric`, and whether `text` is a whole number
/// that is not that double. `None` for a value no double holds: NaN, an infinity, or one past its
/// range on either side.
fn nearest_double(text: &str) -> Option<(serde_json::Number, bool)> {
    let value: f64 = text.parse().ok()?;
    if value == 0.0 && text.bytes().any(|digit| matches!(digit, b'1'..=b'9')) {
        return None;
    }
    let number = number_of_double(value)?;
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let changed = fraction.bytes().all(|digit| digit == b'0') && format!("{value:.0}") != whole;
    Some((number, changed))
}

/// A table that was checked and is held.
#[derive(Clone)]
struct Table {
    /// The table as a person reads it, `schema.table`.
    name: String,
    /// The table as SQL names it.
    source: String,
    columns: Vec<(String, Read)>,
}

/// One scan: a cursor of the server, and how many rows its next page asks for.
struct Cursor {
    name: String,
    columns: Vec<(String, Read)>,
    /// The whole numbers of each column this scan read as another one.
    rounded: BTreeMap<usize, u64>,
    rows: usize,
}

/// The committed tables of one destination.
pub(super) struct Reader {
    client: Shared,
    /// What stops a statement of `client`, and how to reach the server to say so.
    cancel: (CancelToken, SslMode),
    store: DestinationStore,
    database: String,
    schema: String,
    username: String,
    /// The tables already checked, by the pipeline that wrote each and its name.
    checked: BTreeMap<(String, String), Table>,
    cursors: BTreeMap<u64, Cursor>,
    /// The whole numbers read as another one, by table and column: the most one scan met.
    rounded: BTreeMap<(String, String), u64>,
    last_scan: u64,
    page_bytes: usize,
    /// The rows taken off the connection, those left for another page included.
    #[cfg(test)]
    received: usize,
}

impl Reader {
    /// Signs in and starts the one transaction. `None` when the schema holds no control table, as
    /// no run wrote there: nothing is made.
    pub(super) fn open(config: &DestinationConfig, password: &str) -> Result<Option<Self>, String> {
        let server = format!("PostgreSQL at {}:{}", config.host, config.port);
        let connector = Connector::reading(config, password);
        let mut client = connector
            .connect()
            .map_err(|()| {
                format!(
                    "{server} could not be opened (destination_connection_failed): it was not reached, or it refused the sign-in or the settings of a read-only reader."
                )
            })?;
        let failed = |_: postgres::Error| {
            format!("{server} could not be read (destination_control_unavailable).")
        };
        client
            .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .map_err(failed)?;
        // The catalog says whether the control table is there and may be read: a user without a
        // right is told which, and not that nothing was written.
        let found = client
            .query_opt(
                "SELECT pg_catalog.has_schema_privilege(n.oid, 'USAGE') AND pg_catalog.has_table_privilege(c.oid, 'SELECT') FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2",
                &[&config.target_schema, &CONTROL_TABLE],
            )
            .map_err(failed)?;
        let Some(row) = found else {
            return Ok(None);
        };
        if !row.get::<_, bool>(0) {
            return Err(format!(
                "The user {} may not read {}.{CONTROL_TABLE}: grant it USAGE on the schema and SELECT on that table.",
                config.username, config.target_schema
            ));
        }
        let cancel = (client.cancel_token(), connector.ssl_mode());
        let client = Arc::new(Connection {
            client: Mutex::new(client),
            given_up: AtomicBool::new(false),
        });
        let store = DestinationStore::control_only(ReadOnlyControl {
            client: Arc::clone(&client),
            cancel: cancel.clone(),
            objects: qualified(&config.target_schema, CONTROL_TABLE),
        });
        Ok(Some(Self {
            client,
            cancel,
            store,
            database: config.database.clone(),
            schema: config.target_schema.clone(),
            username: config.username.clone(),
            checked: BTreeMap::new(),
            cursors: BTreeMap::new(),
            rounded: BTreeMap::new(),
            last_scan: 0,
            page_bytes: MAX_OBJECT_BYTES,
            #[cfg(test)]
            received: 0,
        }))
    }

    /// The table `asked` names, checked once: where it is, who wrote it, and held so that no run
    /// can change its columns while it is read. `None` when the schema has no such table.
    fn table(&mut self, asked: CommittedTable<'_>) -> Result<Option<Table>, String> {
        let target = asked.target;
        let name = format!("{}.{}", target.dataset, target.table);
        if target.project != self.database || target.dataset != self.schema {
            return Err(format!(
                "the commit pointer names {name} in the database {}, and the destination is the schema {} of the database {}, so nothing was read",
                target.project, self.schema, self.database
            ));
        }
        let key = (asked.pipeline_id.to_owned(), target.table.clone());
        if let Some(table) = self.checked.get(&key) {
            return Ok(Some(table.clone()));
        }
        let unread = || format!("the columns of {name} could not be read");
        let mut client = held(&self.client)?;
        let found = client
            .query_opt(
                "SELECT c.oid, c.relkind::pg_catalog.text, pg_catalog.obj_description(c.oid, 'pg_class'), c.relfilenode, pg_catalog.has_table_privilege(c.oid, 'SELECT') FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1 AND c.relname = $2",
                &[&target.dataset, &target.table],
            )
            .map_err(|error| said(&client, &error, unread))?;
        let Some(row) = found else {
            return Ok(None);
        };
        let oid: u32 = row.get(0);
        let relkind: String = row.get(1);
        let comment: Option<String> = row.get(2);
        let filenode: u32 = row.get(3);
        if relkind != "r"
            || comment.as_deref() != Some(ownership_marker(asked.pipeline_id).as_str())
        {
            return Err(format!(
                "{name} is not a table that the Pipeline {} wrote, so it was not read",
                asked.pipeline_id
            ));
        }
        if !row.get::<_, bool>(4) {
            return Err(format!(
                "the user {} may not read {name}: grant it SELECT on that table",
                self.username
            ));
        }
        let columns = client
            .query(
                "SELECT a.attname::pg_catalog.text, pg_catalog.format_type(a.atttypid, a.atttypmod) FROM pg_catalog.pg_attribute a WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum",
                &[&oid],
            )
            .map_err(|error| said(&client, &error, unread))?
            .iter()
            .map(|row| {
                let column: String = row.get(0);
                let type_name: String = row.get(1);
                (column, Read::of(&type_name))
            })
            .collect();
        let source = qualified(&target.dataset, &target.table);
        hold(&mut client, &name, &source, filenode)?;
        let table = Table {
            name,
            source,
            columns,
        };
        self.checked.insert(key, table.clone());
        Ok(Some(table))
    }

    fn existing(&mut self, asked: CommittedTable<'_>) -> Result<Table, String> {
        let target = asked.target;
        self.table(asked)?.ok_or_else(|| {
            format!(
                "the database has no table {}.{}",
                target.dataset, target.table
            )
        })
    }
}

/// Locks the table until the transaction ends, so that no run changes its columns, and says when
/// one was changed since the snapshot: a statement that rewrites a table leaves it empty to an
/// older snapshot. The lock is never waited for in the queue of the server, where this reader and
/// a run could each hold what the other needs and the server end the run.
fn hold(client: &mut Client, name: &str, source: &str, filenode: u32) -> Result<(), String> {
    let unlocked = || format!("{name} could not be locked for reading");
    let started = Instant::now();
    loop {
        let locked = client.batch_execute(&format!(
            "SAVEPOINT reader_lock; LOCK TABLE ONLY {source} IN ACCESS SHARE MODE NOWAIT; RELEASE SAVEPOINT reader_lock"
        ));
        let Err(error) = locked else {
            break;
        };
        if error.code() != Some(&SqlState::LOCK_NOT_AVAILABLE) {
            return Err(said(client, &error, unlocked));
        }
        client
            .batch_execute("ROLLBACK TO SAVEPOINT reader_lock; RELEASE SAVEPOINT reader_lock")
            .map_err(|error| said(client, &error, unlocked))?;
        if started.elapsed() >= LOCK_WAIT {
            return Err(CHANGED.to_owned());
        }
        std::thread::sleep(LOCK_RETRY);
    }
    // The catalog is read as it is now here, not as the snapshot saw it.
    let now: Option<u32> = client
        .query_one(
            "SELECT pg_catalog.pg_relation_filenode(pg_catalog.to_regclass($1::pg_catalog.text))",
            &[&source],
        )
        .map_err(|error| said(client, &error, unlocked))?
        .get(0);
    if now == Some(filenode) {
        Ok(())
    } else {
        Err(CHANGED.to_owned())
    }
}

/// The sentence for a table whose row policy would hide rows from this user. The right to read
/// the table was asked for before, so the server refuses a statement over it for no other reason.
fn hidden_by_policy(error: &postgres::Error, name: &str, username: &str) -> Option<String> {
    (error.code() == Some(&SqlState::INSUFFICIENT_PRIVILEGE)).then(|| {
        format!(
            "{name} has a row policy that hides rows from the user {username}, so it was not read"
        )
    })
}

/// How many rows the next page asks for, after `rows` of them held `bytes`.
fn next_rows(rows: usize, bytes: usize, page_bytes: usize) -> usize {
    (page_bytes / (bytes / rows.max(1)).max(1)).clamp(1, PAGE_ROWS)
}

impl CommittedTables for Reader {
    fn control(&mut self) -> &mut DestinationStore {
        &mut self.store
    }

    fn canceller(&self) -> Option<CancelReading> {
        let (token, ssl_mode) = self.cancel.clone();
        Some(Box::new(move || {
            crate::connect::cancel_statement(&token, ssl_mode);
        }))
    }

    fn schema(&mut self, table: CommittedTable<'_>) -> Result<Option<Value>, String> {
        let Some(table) = self.table(table)? else {
            return Ok(None);
        };
        let properties: Map<String, Value> = table
            .columns
            .into_iter()
            .filter(|(name, _)| name != PAYLOAD_COLUMN)
            .map(|(name, read)| (name, read.property()))
            .collect();
        Ok(Some(json!({"type": "object", "properties": properties})))
    }

    fn rows(&mut self, table: CommittedTable<'_>) -> Result<u64, String> {
        let table = self.existing(table)?;
        let uncounted = || format!("the rows of {} could not be counted", table.name);
        let mut client = held(&self.client)?;
        let count: i64 = client
            .query_one(
                &format!("SELECT pg_catalog.count(*) FROM ONLY {}", table.source),
                &[],
            )
            .map_err(|error| {
                hidden_by_policy(&error, &table.name, &self.username)
                    .unwrap_or_else(|| said(&client, &error, uncounted))
            })?
            .get(0);
        u64::try_from(count).map_err(|_| uncounted())
    }

    fn scan(&mut self, table: CommittedTable<'_>) -> Result<u64, String> {
        let table = self.existing(table)?;
        // Every column, the record's JSON one included: each row of the engine holds it.
        let selected: Vec<String> = table
            .columns
            .iter()
            .map(|(name, read)| read.selected(name))
            .collect();
        self.last_scan += 1;
        let scan = self.last_scan;
        let mut client = held(&self.client)?;
        client
            .batch_execute(&format!(
                "DECLARE reader_scan_{scan} SCROLL CURSOR FOR SELECT {} FROM ONLY {}",
                selected.join(", "),
                table.source
            ))
            .map_err(|error| {
                hidden_by_policy(&error, &table.name, &self.username).unwrap_or_else(|| {
                    said(&client, &error, || {
                        format!("the rows of {} could not be read", table.name)
                    })
                })
            })?;
        self.cursors.insert(
            scan,
            Cursor {
                name: table.name,
                columns: table.columns,
                rounded: BTreeMap::new(),
                rows: FIRST_PAGE_ROWS,
            },
        );
        Ok(scan)
    }

    fn page(&mut self, scan: u64) -> Result<Option<Vec<Value>>, String> {
        let Some(cursor) = self.cursors.get_mut(&scan) else {
            return Ok(None);
        };
        let asked = cursor.rows;
        let mut client = held(&self.client)?;
        // The rows are fetched in steps and taken one at a time, and those past the bytes of a
        // page are only counted: rows much wider than the ones before are never all held, and no
        // further step is asked for. The cursor then goes back.
        let (mut given, mut bytes) = (0_usize, 0_usize);
        let mut records = Vec::new();
        let mut failed = None;
        let mut at_end = false;
        while failed.is_none() && !at_end && given < asked && bytes < self.page_bytes {
            let step = FETCH_ROWS.min(asked - given);
            let mut got = 0_usize;
            match client.query_raw(
                &format!("FETCH FORWARD {step} FROM reader_scan_{scan}"),
                std::iter::empty::<&(dyn ToSql + Sync)>(),
            ) {
                Ok(mut rows) => loop {
                    let row = match rows.next() {
                        Ok(Some(row)) => row,
                        Ok(None) => break,
                        Err(error) => {
                            failed = Some(error);
                            break;
                        }
                    };
                    got += 1;
                    if bytes >= self.page_bytes {
                        continue;
                    }
                    let mut record = Map::new();
                    for (index, (name, read)) in cursor.columns.iter().enumerate() {
                        let (value, changed) = read.value(&row, index).map_err(|()| {
                            format!(
                                "a value of the column {name} of {} cannot be read",
                                cursor.name
                            )
                        })?;
                        if changed {
                            let met = cursor.rounded.entry(index).or_default();
                            *met += 1;
                            let most = self
                                .rounded
                                .entry((cursor.name.clone(), name.clone()))
                                .or_default();
                            *most = (*most).max(*met);
                        }
                        bytes = bytes.saturating_add(match &value {
                            Value::String(text) => text.len(),
                            _ => FIXED_VALUE_BYTES,
                        });
                        record.insert(name.clone(), value);
                    }
                    records.push(Value::Object(record));
                },
                Err(error) => failed = Some(error),
            }
            given += got;
            at_end = got < step;
        }
        #[cfg(test)]
        {
            self.received += given;
        }
        let unread = || format!("the rows of {} could not be read", cursor.name);
        if let Some(error) = failed {
            return Err(said(&client, &error, unread));
        }
        if records.len() < given {
            // A cursor that gave fewer rows than asked for stands after the last one.
            let back = given - records.len() + usize::from(at_end);
            client
                .batch_execute(&format!("MOVE BACKWARD {back} FROM reader_scan_{scan}"))
                .map_err(|error| said(&client, &error, unread))?;
        }
        drop(client);
        if records.is_empty() {
            self.close(scan);
            return Ok(None);
        }
        cursor.rows = next_rows(records.len(), bytes, self.page_bytes);
        Ok(Some(records))
    }

    fn close(&mut self, scan: u64) {
        if self.cursors.remove(&scan).is_some()
            && let Ok(mut client) = held(&self.client)
        {
            // A transaction that failed takes no statement, and its end closes the cursor.
            let _ = client.batch_execute(&format!("CLOSE reader_scan_{scan}"));
        }
    }

    fn counts_cheaply(&self) -> bool {
        false
    }

    fn release(&mut self) {
        self.cursors.clear();
        if let Ok(mut client) = held(&self.client) {
            // The end of the transaction also lets go of its cursors and locks. A connection
            // that is gone holds neither.
            let _ = client.batch_execute("ROLLBACK");
        }
    }

    fn rounded(&self) -> Vec<RoundedIntegers> {
        self.rounded
            .iter()
            .map(|((table, column), values)| RoundedIntegers {
                table: table.clone(),
                column: column.clone(),
                values: *values,
            })
            .collect()
    }
}

/// The control records over the reader's connection, so that they are of its snapshot. Every
/// write is refused.
struct ReadOnlyControl {
    client: Shared,
    cancel: (CancelToken, SslMode),
    objects: String,
}

/// Runs `work`, and has the server stop the statement of `cancel` when it takes over `timeout`.
/// `None` when that cancellation was begun. The server does not say when it has acted on one, and
/// the driver does not wait for it, so it may still reach a statement sent after `work`.
fn within<T>(
    cancel: &(CancelToken, SslMode),
    timeout: Duration,
    work: impl FnOnce() -> T,
) -> Option<T> {
    let (over, heard) = channel::<()>();
    let (token, ssl_mode) = cancel.clone();
    // Taken by the first of the two: the end of `work`, or the end of its time.
    let settled = Arc::new(AtomicBool::new(false));
    let expired = Arc::clone(&settled);
    // Not joined: a server that is no longer reached would hold the caller up.
    std::thread::spawn(move || {
        if heard.recv_timeout(timeout) == Err(RecvTimeoutError::Timeout)
            && !expired.swap(true, Ordering::SeqCst)
        {
            crate::connect::cancel_statement(&token, ssl_mode);
        }
    });
    let done = work();
    let cancelled = settled.swap(true, Ordering::SeqCst);
    drop(over);
    (!cancelled).then_some(done)
}

impl CommitControlPort for ReadOnlyControl {
    fn read(
        &mut self,
        path: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        let mut client = held(&self.client).map_err(|_| CommitError::StoreFailure)?;
        within(&self.cancel, timeout, || {
            read_object(&mut *client, &self.objects, path)
        })
        .unwrap_or_else(|| {
            self.client.given_up.store(true, Ordering::SeqCst);
            Err(CommitError::StoreFailure)
        })
    }

    fn create_immutable(
        &mut self,
        _path: &str,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        _path: &str,
        _expected_generation: Option<u64>,
        _bytes: Vec<u8>,
        _timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

#[cfg(test)]
#[path = "../../tests/unit/destination/reader_tests.rs"]
mod tests;
