//! Exact numeric and temporal scalar conversion shared by physical encoders.

pub(super) use clyote_core::mapping::value_forms::exact_number_as_f64;

pub(super) fn parse_date(value: &str) -> Option<i32> {
    use chrono::Datelike;
    let date = clyote_core::time::parse_date(value)?;
    date.num_days_from_ce().checked_sub(719_163)
}

pub(super) fn parse_time(value: &str) -> Option<i64> {
    use chrono::Timelike;
    let time = clyote_core::time::parse_time_of_day(value)?;
    i64::from(time.num_seconds_from_midnight())
        .checked_mul(1_000_000)?
        .checked_add(i64::from(time.nanosecond() / 1_000))
}

pub(super) fn parse_timestamp(value: &str) -> Option<i64> {
    clyote_core::time::parse_instant(value).map(|instant| instant.timestamp_micros())
}

#[cfg(test)]
#[path = "../tests/unit/scalar_encoding/tests.rs"]
mod tests;
