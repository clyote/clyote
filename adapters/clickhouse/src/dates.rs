//! The dates and times of the rows of a run, as the server reads them.
//!
//! `Date32` before ClickHouse 26.8 and `DateTime64` before 26.7 hold the years 1900 to 2299. A year
//! outside is put at the nearest end and the server says nothing, so the run says it. Where the
//! column takes a null the value is written as one and its row names it; elsewhere it goes as it
//! is and the server stores its nearest date. The run warns with the number of each. The server is
//! asked what it does, not its version, and only for a type that a row holds such a year of.

use crate::client::ClickHouseClient;
use crate::types::{ClickHouseColumn, ClickHouseType};
use chrono::{DateTime, Datelike, Utc};
use clyote_core::execution::HttpPort;
use clyote_core::output_contract::{
    ChangeType, FieldChange, META_COLUMN, PAYLOAD_COLUMN, ReasonType, canonical_json,
};
use clyote_core::time::{parse_date, parse_instant};
use serde_json::Value;
use std::collections::BTreeMap;
use std::ops::RangeInclusive;

/// How an instant is written into a `DateTime64(6, 'UTC')` column. A server before 26.5 reads no
/// zone under its default settings, so the instant is in UTC and says none. The six decimals are
/// always there: without a fraction the server can take an instant past 2299 for a number of a
/// smaller unit.
pub(crate) const INSTANT_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.6f";

/// The years both types hold on every server.
const HELD_YEARS: RangeInclusive<i32> = 1900..=2299;

/// A day after [`HELD_YEARS`], as a server reads it into each type. A day before them would not
/// do: 26.5 and 26.6 refuse such a date-time instead of moving it.
const ASK_DATE: &str = "SELECT toString(toDate32('2500-01-01')) FORMAT TabSeparated";
const ASK_INSTANT: &str =
    "SELECT toString(toDateTime64('2500-01-01 00:00:00.000000', 6, 'UTC')) FORMAT TabSeparated";

/// The values of one column whose year the server does not hold.
pub(crate) struct Unheld {
    values: u64,
    /// Written as null, not left for the server to move to its nearest date.
    nulled: bool,
}

/// Writes every date and time of `columns` in the encoded `rows` of one stream as the server reads
/// it, and returns the columns that hold a year the server does not. Such a value is written as
/// null, and named in its row, where the column takes a null and is not one of `keys` (the primary
/// key and the cursor). A text that does not read as a date or a time goes as it is. `clamps`
/// keeps the answer of the server for each question, so a run asks it once.
///
/// # Errors
/// The code of the question when the server does not answer it.
pub(crate) fn prepare_dates(
    client: &ClickHouseClient,
    http: &mut (impl HttpPort + ?Sized),
    columns: &[ClickHouseColumn],
    keys: &[&str],
    rows: &mut [Value],
    clamps: &mut BTreeMap<&'static str, bool>,
) -> Result<BTreeMap<String, Unheld>, &'static str> {
    let mut unheld = BTreeMap::new();
    for row in rows {
        let mut changes = Vec::new();
        for column in columns {
            let (ty, nullable) = match &column.ty {
                ClickHouseType::Nullable(inner) => (&**inner, true),
                ty => (ty, false),
            };
            let Some(text) = row.get(&column.name).and_then(Value::as_str) else {
                continue;
            };
            let day = || parse_date(text).map(|day| day.year());
            let (written, year, question) = match ty {
                ClickHouseType::Date32 => (None, day(), ASK_DATE),
                ClickHouseType::DateTime64Utc => {
                    let at = parse_instant(text);
                    let year = at.map(|at| at.year()).or_else(day);
                    (at.and_then(written_instant), year, ASK_INSTANT)
                }
                _ => continue,
            };
            if let Some(written) = written {
                row[column.name.as_str()] = Value::String(written);
            }
            if year.is_none_or(|year| HELD_YEARS.contains(&year)) {
                continue;
            }
            let clamped = match clamps.get(question) {
                Some(answer) => *answer,
                None => {
                    let answer = server_clamps(client, http, question)?;
                    clamps.insert(question, answer);
                    answer
                }
            };
            if !clamped {
                continue;
            }
            let nulled = nullable && !keys.contains(&column.name.as_str());
            if nulled {
                row[column.name.as_str()] = Value::Null;
                changes.push(
                    FieldChange {
                        field_name: column.name.clone(),
                        change_type: ChangeType::Nulled,
                        reason_type: ReasonType::TypeMismatch,
                    }
                    .to_value(),
                );
            }
            unheld
                .entry(column.name.clone())
                .or_insert(Unheld { values: 0, nulled })
                .values += 1;
        }
        if !changes.is_empty() {
            list_changes(row, changes)?;
        }
    }
    Ok(unheld)
}

/// What a run warns for the values of `column` in `table`: names and a count, never a value.
pub(crate) fn unheld_warning(table: &str, column: &str, unheld: &Unheld) -> String {
    let done = if unheld.nulled {
        "written as null"
    } else {
        "stored as the server's nearest date"
    };
    format!(
        "ClickHouse table {table}, column {column}: values {done} because this server holds only the years 1900 to 2299 there: {}. `{PAYLOAD_COLUMN}` keeps what the source sent.",
        unheld.values
    )
}

/// `at` as the server reads it. None past the year 9999, which an offset can reach and four
/// digits do not write.
fn written_instant(at: DateTime<Utc>) -> Option<String> {
    (at.year() <= 9999).then(|| at.format(INSTANT_FORMAT).to_string())
}

fn server_clamps(
    client: &ClickHouseClient,
    http: &mut (impl HttpPort + ?Sized),
    question: &str,
) -> Result<bool, &'static str> {
    let answer = client
        .execute_sql(http, question, &BTreeMap::new(), None)?
        .body;
    match answer.trim() {
        day if day.starts_with("2500-") => Ok(false),
        day if day.starts_with("2299-") => Ok(true),
        _ => Err("clickhouse_response_invalid"),
    }
}

/// Adds `changes` to the `field_changes` of the row's metadata column.
fn list_changes(row: &mut Value, changes: Vec<Value>) -> Result<(), &'static str> {
    let mut meta: Value = row[META_COLUMN]
        .as_str()
        .and_then(|text| serde_json::from_str(text).ok())
        .ok_or("json_serialize_failed")?;
    meta["field_changes"]
        .as_array_mut()
        .ok_or("json_serialize_failed")?
        .extend(changes);
    let text = canonical_json(&meta).map_err(|_| "json_serialize_failed")?;
    row[META_COLUMN] = Value::String(text);
    Ok(())
}
