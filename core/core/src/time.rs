//! The time readers the crate shares: the ISO 8601 duration grammar, the offset-free timestamp
//! and time-of-day readers, and the readers of the `date`, `time` and `date-time` columns. Each
//! reader owns one rule. A caller keeps the branches around it (an offset, a date-only form, a
//! zone) and their order.
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Utc};

/// A span of time: calendar months (`isodate` years and months) and exact microseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IsoDuration {
    pub months: i64,
    pub micros: i64,
}

/// Why a text is not read as an ISO 8601 duration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsoDurationError {
    /// Not `PnYnMnWnDTnHnMnS`: a missing `P`, a number without a unit, an unknown unit, an empty
    /// part, or a text longer than 64 characters after the `P`.
    Malformed,
    /// A designator whose amount is beyond 9.0e15 microseconds.
    OutOfRange,
}

/// `isodate.parse_duration`: `PnYnMnWnDTnHnMnS`. Years and months stay calendar months; the rest
/// is an exact span in microseconds.
pub fn parse_iso_duration(text: &str) -> Result<IsoDuration, IsoDurationError> {
    let bad = IsoDurationError::Malformed;
    let body = text.strip_prefix('P').ok_or(bad)?;
    if body.is_empty() || body.len() > 64 {
        return Err(bad);
    }
    let (date, time) = match body.split_once('T') {
        Some((date, time)) if !time.is_empty() => (date, time),
        Some(_) => return Err(bad),
        None => (body, ""),
    };
    let mut dur = IsoDuration {
        months: 0,
        micros: 0,
    };
    let mut number = String::new();
    let mut seen = 0usize;
    for (section, in_time) in [(date, false), (time, true)] {
        for c in section.chars() {
            if c.is_ascii_digit() || c == '.' {
                number.push(c);
                continue;
            }
            let amount: f64 = number.parse().map_err(|_| bad)?;
            number.clear();
            seen += 1;
            let micros = |unit: f64| -> Result<i64, IsoDurationError> {
                let value = amount * unit;
                if value.abs() > 9.0e15 {
                    return Err(IsoDurationError::OutOfRange);
                }
                Ok(value.round() as i64)
            };
            match (c, in_time) {
                ('Y', false) => dur.months += micros(12.0)?,
                ('M', false) => dur.months += micros(1.0)?,
                ('W', false) => dur.micros += micros(7.0 * 86_400_000_000.0)?,
                ('D', false) => dur.micros += micros(86_400_000_000.0)?,
                ('H', true) => dur.micros += micros(3_600_000_000.0)?,
                ('M', true) => dur.micros += micros(60_000_000.0)?,
                ('S', true) => dur.micros += micros(1_000_000.0)?,
                _ => return Err(bad),
            }
        }
        if !number.is_empty() {
            return Err(bad);
        }
    }
    if seen == 0 {
        return Err(bad);
    }
    Ok(dur)
}

/// Why a text is not a fixed span: [`fixed_span`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FixedSpanError {
    /// Not a duration, or a calendar span (years or months).
    Unsupported,
    /// A fraction finer than a microsecond, or a span out of range.
    Configuration,
}

/// A fixed span: ISO 8601 weeks, days, hours, minutes and seconds, alone or together (`P1W`,
/// `PT0.001S`, `P1DT12H`). Years and months are calendar spans, not a duration.
pub(crate) fn fixed_span(s: &str, allow_zero: bool) -> Result<chrono::Duration, FixedSpanError> {
    let span = parse_iso_duration(s).map_err(|_| FixedSpanError::Unsupported)?;
    if span.months != 0 {
        return Err(FixedSpanError::Unsupported);
    }
    // A span finer than a microsecond would round, silently, to something else.
    if s.split(|c: char| !c.is_ascii_digit() && c != '.')
        .any(|number| {
            number
                .split_once('.')
                .is_some_and(|(_, fraction)| fraction.len() > 6)
        })
    {
        return Err(FixedSpanError::Configuration);
    }
    let micros = span.micros;
    if micros < i64::from(!allow_zero) || micros > 3660 * 86_400 * 1_000_000 {
        return Err(FixedSpanError::Configuration);
    }
    Ok(chrono::Duration::microseconds(micros))
}

/// Whether the year a date or a timestamp starts with is written out, with four digits or more after
/// an optional sign. `%Y` also reads `25-12-24`, as a day of the year 25, which no source means.
pub fn has_full_year(text: &str) -> bool {
    let text = text.trim_start();
    text.strip_prefix(['+', '-'])
        .unwrap_or(text)
        .bytes()
        .take_while(u8::is_ascii_digit)
        .count()
        >= 4
}

/// The formats an offset-free timestamp is read with, in the order they are tried: a `T` or a
/// space between the date and the time. `%.f` also reads a missing fraction.
pub const NAIVE_TIMESTAMP_FORMATS: [&str; 2] = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"];

/// An offset-free timestamp, read by the first of [`NAIVE_TIMESTAMP_FORMATS`] that accepts it.
/// The caller says what zone it means.
pub fn parse_naive_timestamp(text: &str) -> Option<NaiveDateTime> {
    if !has_full_year(text) {
        return None;
    }
    NAIVE_TIMESTAMP_FORMATS
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())
}

/// The time a database column is read or compared as: RFC 3339, or an offset-free `T` form taken as
/// UTC.
pub fn parse_datetime(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text)
        .ok()
        .map(|value| value.to_utc())
        .or_else(|| {
            NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f")
                .ok()
                .filter(|_| has_full_year(text))
                .map(|value| value.and_utc())
        })
}

/// A time of day with an optional fraction of a second: `%H:%M:%S%.f`.
pub fn parse_naive_time(text: &str) -> Option<NaiveTime> {
    NaiveTime::parse_from_str(text, "%H:%M:%S%.f").ok()
}

/// A date-time with an offset: RFC 3339, or the same with the offset written without its colon
/// (`+0000`).
pub fn parse_zoned_timestamp(text: &str) -> Option<DateTime<FixedOffset>> {
    if let Ok(at) = DateTime::parse_from_rfc3339(text) {
        return Some(at);
    }
    let sign = text.len().checked_sub(5)?;
    let offset = text.as_bytes().get(sign..)?;
    if !matches!(offset.first(), Some(b'+' | b'-')) || !offset[1..].iter().all(u8::is_ascii_digit) {
        return None;
    }
    // The last four bytes are ASCII digits, so the text splits between them.
    let (head, minutes) = text.split_at(text.len() - 2);
    DateTime::parse_from_rfc3339(&format!("{head}:{minutes}")).ok()
}

// What a destination writes in a `date`, `time` or `date-time` column is read by the three
// functions below. The mapper asks them which values a column cannot hold, and the file encoders
// convert with them, so the two cannot disagree.

/// The value of a `date` column: `%Y-%m-%d`, the year written out.
pub fn parse_date(text: &str) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(text, "%Y-%m-%d")
        .ok()
        .filter(|_| has_full_year(text))
}

/// The value of a `time` column: a time of day, or one with an offset, read as UTC.
pub fn parse_time_of_day(text: &str) -> Option<NaiveTime> {
    if let Some(time) = parse_naive_time(text) {
        return Some(time);
    }
    DateTime::parse_from_str(&format!("1970-01-01T{text}"), "%Y-%m-%dT%H:%M:%S%.f%:z")
        .ok()
        .map(|at| at.with_timezone(&Utc).time())
}

/// The value of a `date-time` column: [`parse_zoned_timestamp`], or a timestamp without an offset
/// (`timestamp_without_timezone`), read as UTC.
pub fn parse_instant(text: &str) -> Option<DateTime<Utc>> {
    parse_zoned_timestamp(text)
        .map(|at| at.with_timezone(&Utc))
        .or_else(|| parse_naive_timestamp(text).map(|naive| naive.and_utc()))
}

/// A `date-time` as a destination stores and returns it: UTC, microseconds, `Z`. Two texts of one
/// instant give one result. `None` for a text that does not read as a `date-time`.
pub fn stored_instant(text: &str) -> Option<String> {
    let at = parse_instant(text)?;
    DateTime::from_timestamp_micros(at.timestamp_micros())
        .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
}

/// A `time` as a destination stores and returns it: a time of day at microsecond precision.
pub fn stored_time(text: &str) -> Option<String> {
    use chrono::Timelike;
    let time = parse_time_of_day(text)?;
    time.with_nanosecond(time.nanosecond() / 1_000 * 1_000)
        .map(|time| time.to_string())
}

#[cfg(test)]
#[path = "../tests/unit/time/tests.rs"]
mod tests;
