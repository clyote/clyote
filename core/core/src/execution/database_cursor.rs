//! The cursor of a database source: what its column may hold, why a table is not read by it, and
//! the read by a date or time column, which takes the committed instant again so that no row of
//! that instant is lost.

use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use serde_json::{Value, json};

use super::{ExecutionError, ExecutionOutcome, Result};
use crate::commit::{CursorStateKind, MAX_BOUNDARY_RECORD_DIGESTS};
use crate::digest::sha256_hex;
use crate::protect::Protection;

/// The column holds dates or times and the stream does not say `cursor_kind: datetime`.
pub const CURSOR_NEEDS_DATETIME_CODE: &str = "CLY-SOURCE-CURSOR-NEEDS-DATETIME";
/// The column holds integers and the stream says `cursor_kind: datetime`.
pub const CURSOR_NEEDS_INCREMENTING_CODE: &str = "CLY-SOURCE-CURSOR-NEEDS-INCREMENTING";
/// The table has no such column, or its type cannot be a cursor.
pub const CURSOR_TYPE_CODE: &str = "CLY-SOURCE-CURSOR-TYPE-UNSUPPORTED";
/// Rows hold NULL in the column, and no cursor ever reads them.
pub const CURSOR_NULL_CODE: &str = "CLY-SOURCE-CURSOR-NULL";

/// Why a database source refuses to read before it emits a row.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SourceRefusal {
    /// The registered diagnostic code.
    pub code: &'static str,
    /// Where and how much, from names, settings and counts: never a value of a row.
    pub detail: String,
}

impl SourceRefusal {
    /// The refusal as one line with what to do about it.
    pub fn line(&self) -> String {
        match crate::diagnostic_registry::lookup(self.code) {
            Some(entry) => format!("{self} {}", entry.action),
            None => self.to_string(),
        }
    }
}

impl std::fmt::Display for SourceRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let summary = crate::diagnostic_registry::lookup(self.code)
            .map_or("", |entry| entry.summary.as_str());
        write!(f, "{}: {summary} {}", self.code, self.detail)
    }
}

/// What the column of a cursor holds, as its server types it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorColumn {
    Integer,
    /// A date, a time stamp or a date with a time.
    Time,
    /// Another type, or no such column.
    Other,
}

/// Refuse a cursor column that the stream's `cursor_kind` does not fit. `datetime` is what the
/// stream says, and `table` and `column` name the column in the message.
pub fn check_cursor_column(
    datetime: bool,
    found: CursorColumn,
    table: &str,
    column: &str,
) -> Result<()> {
    let code = match (datetime, found) {
        (false, CursorColumn::Integer) | (true, CursorColumn::Time) => return Ok(()),
        (false, CursorColumn::Time) => CURSOR_NEEDS_DATETIME_CODE,
        (true, CursorColumn::Integer) => CURSOR_NEEDS_INCREMENTING_CODE,
        (_, CursorColumn::Other) => CURSOR_TYPE_CODE,
    };
    Err(ExecutionError::SourceRefused(SourceRefusal {
        code,
        detail: format!("Table {table}, column {column}."),
    }))
}

/// Refuse a table where `rows` rows hold NULL in the cursor column. A cursor would leave them out
/// on every run without a word.
pub fn check_cursor_nulls(rows: u64, table: &str, column: &str) -> Result<()> {
    if rows == 0 {
        return Ok(());
    }
    let held = if rows == 1 {
        "1 row holds".to_owned()
    } else {
        format!("{rows} rows hold")
    };
    Err(ExecutionError::SourceRefused(SourceRefusal {
        code: CURSOR_NULL_CODE,
        detail: format!("Table {table}, column {column}: {held} NULL."),
    }))
}

/// Whether a stream of a database Pipeline says `cursor_kind: datetime`. `None` for another word
/// than `datetime` or `incrementing`, and for the key without a `cursor_field`.
pub fn entry_cursor_is_datetime(entry: &Value) -> Option<bool> {
    match entry.get("cursor_kind") {
        None | Some(Value::Null) => Some(false),
        Some(_) if entry.get("cursor_field").and_then(Value::as_str).is_none() => None,
        Some(kind) => match kind.as_str()? {
            "datetime" => Some(true),
            "incrementing" => Some(false),
            _ => None,
        },
    }
}

/// A committed value or a row's value of a date cursor: RFC 3339, a time without a zone taken as
/// UTC, or a date taken as its midnight.
pub fn parse_cursor_time(value: &str) -> Option<DateTime<Utc>> {
    crate::time::parse_datetime(value).or_else(|| {
        NaiveDate::parse_from_str(value, "%Y-%m-%d")
            .ok()?
            .and_hms_opt(0, 0, 0)
            .map(|midnight| midnight.and_utc())
    })
}

/// The read of one stream by a date or time column. The query takes the committed instant again
/// (`>=`), and a row the last run delivered at that instant is dropped. A row is known by a digest
/// of all of it as the stream's `protect` leaves it, so one whose written columns changed without
/// its cursor moving is delivered again.
///
/// An adapter gets one from [`SourceSink::date_cursor`](crate::protect::SourceSink::date_cursor).
pub struct DateCursor {
    committed: Option<DateTime<Utc>>,
    /// The rows of the committed instant that were delivered, by digest, with their number.
    delivered: BTreeMap<String, u32>,
    /// The same as it was at the start, for a read that begins again.
    saved: BTreeMap<String, u32>,
    latest: Option<DateTime<Utc>>,
    /// The rows of `latest`, or `None` when they are too many to keep: the next run then
    /// delivers that instant again, and loses nothing.
    held: Option<BTreeMap<String, u32>>,
    /// Applied to a row before its digest: the state keeps the digests, and a plain one of a row
    /// that held a protected value could be guessed.
    protection: Protection,
    stream_index: usize,
}

impl DateCursor {
    /// `committed` is the saved value, and `delivered` what the checkpoint kept beside it.
    pub(crate) fn resume(
        committed: Option<DateTime<Utc>>,
        delivered: BTreeMap<String, u32>,
    ) -> Self {
        Self {
            committed,
            saved: delivered.clone(),
            delivered,
            latest: None,
            held: None,
            protection: Protection::none(),
            stream_index: 0,
        }
    }

    /// Digest the rows of the stream at `stream_index` as `protection` leaves them.
    pub(crate) fn protected_by(mut self, protection: &Protection, stream_index: usize) -> Self {
        self.protection = protection.clone();
        self.stream_index = stream_index;
        self
    }

    /// Whether the row whose cursor value is `at` is to be delivered: `false` for a row the last
    /// run delivered. Rows come in the order of the cursor.
    pub fn admit(&mut self, at: DateTime<Utc>, record: &Value) -> Result<bool> {
        if self.committed.is_some_and(|committed| at < committed) {
            return Err(ExecutionError::Response);
        }
        if self.latest.is_none_or(|latest| at > latest) {
            self.latest = Some(at);
            self.held = Some(BTreeMap::new());
        }
        // The exact text of the row: the canonical form of RFC 8785 rounds large numbers, so two
        // rows that differ in a long integer or a decimal would look alike in it.
        let text = if self.protection.protects(self.stream_index) {
            let guard = self.protection.guard(self.stream_index);
            serde_json::to_vec(guard.clear(record.clone())?.0.value())
        } else {
            serde_json::to_vec(record)
        };
        let digest = sha256_hex(text.map_err(|_| ExecutionError::Response)?);
        if self.latest == Some(at)
            && let Some(held) = self.held.as_mut()
        {
            if held.len() >= MAX_BOUNDARY_RECORD_DIGESTS && !held.contains_key(&digest) {
                self.held = None;
            } else {
                let count = held.entry(digest.clone()).or_default();
                *count = count.saturating_add(1);
            }
        }
        if self.committed == Some(at)
            && let Some(count) = self.delivered.get_mut(&digest)
            && *count > 0
        {
            *count -= 1;
            return Ok(false);
        }
        Ok(true)
    }

    /// Forget the rows met so far: the same statement is read again from its first row.
    pub(crate) fn restart(&mut self) {
        self.delivered.clone_from(&self.saved);
        self.latest = None;
        self.held = None;
    }

    /// Hand the position to the commit: the last instant read and the rows of it.
    pub fn finish(self, index: usize, outcome: &mut ExecutionOutcome) -> Result<()> {
        let Some(at) = self.latest.or(self.committed) else {
            return Ok(());
        };
        outcome.set_cursor_candidate(
            index,
            CursorStateKind::Datetime,
            json!(at.to_rfc3339_opts(SecondsFormat::Micros, true)),
        )?;
        if let Some(held) = self.held.filter(|held| !held.is_empty()) {
            outcome.cursor_boundary.insert(index, held);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/database_cursor/tests.rs"]
mod tests;
