//! The dates and times of the rows of a run, as the server reads them.

use crate::types::{ClickHouseColumn, ClickHouseType};
use chrono::{DateTime, Datelike, Utc};
use clyote_core::time::parse_instant;
use serde_json::Value;

/// How an instant is written into a `DateTime64(6, 'UTC')` column. A server before 26.5 reads no
/// zone under its default settings, so the instant is in UTC and says none. The six decimals are
/// always there: without a fraction the server can take an instant past 2299 for a number of a
/// smaller unit.
pub(crate) const INSTANT_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.6f";

/// Writes every `date-time` value of `columns` in the encoded `rows` as [`INSTANT_FORMAT`]. A
/// text that does not read as one goes as it is.
pub(crate) fn write_instants(columns: &[ClickHouseColumn], rows: &mut [Value]) {
    for row in rows {
        for column in columns {
            let ty = match &column.ty {
                ClickHouseType::Nullable(inner) => &**inner,
                ty => ty,
            };
            if *ty != ClickHouseType::DateTime64Utc {
                continue;
            }
            let text = row.get(&column.name).and_then(Value::as_str);
            if let Some(written) = text.and_then(parse_instant).and_then(written_instant) {
                row[column.name.as_str()] = Value::String(written);
            }
        }
    }
}

/// `at` as the server reads it. None past the year 9999, which an offset can reach and four
/// digits do not write.
fn written_instant(at: DateTime<Utc>) -> Option<String> {
    (at.year() <= 9999).then(|| at.format(INSTANT_FORMAT).to_string())
}
