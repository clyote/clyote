use tiberius::numeric::Numeric;
use tiberius::time::{Date, DateTime, DateTime2, SmallDateTime, Time};

use super::*;

fn text(cell: ColumnData<'_>) -> String {
    serde_json::to_string(&column_data_to_json(cell)).unwrap()
}

#[test]
fn a_decimal_keeps_every_digit_the_server_sent() {
    for (value, scale, expected) in [
        (12_345_678_901_234_567_891, 2, "123456789012345678.91"),
        (
            1_234_567_890_123_456_789_012_345_678,
            10,
            "123456789012345678.9012345678",
        ),
        (-12, 3, "-0.012"),
        (105_000, 4, "10.5000"),
        (12_345_678_901_234_567_890, 0, "12345678901234567890"),
        (-5, 0, "-5"),
    ] {
        let cell = ColumnData::Numeric(Some(Numeric::new_with_scale(value, scale)));
        assert_eq!(text(cell), expected);
    }
    assert_eq!(text(ColumnData::Numeric(None)), "null");
}

#[test]
fn a_datetime_is_rounded_as_the_server_shows_it() {
    // Days from 1900-01-01 and ticks of a three-hundredth of a second: 12:00:00.
    let noon = 12 * 60 * 60 * 300;
    for (ticks, fraction) in [(0, "000"), (1, "003"), (2, "007"), (3, "010"), (299, "997")] {
        let cell = ColumnData::DateTime(Some(DateTime::new(46_000, noon + ticks)));
        assert_eq!(
            text(cell),
            format!("\"2025-12-11T12:00:00.{fraction}000Z\"")
        );
    }
}

#[test]
fn the_other_date_and_time_types_are_not_rounded() {
    let small = ColumnData::SmallDateTime(Some(SmallDateTime::new(46_000, 12 * 60 + 1)));
    assert_eq!(text(small), "\"2025-12-11T12:01:00.000000Z\"");
    // 2025-12-11 is day 739_595 of the calendar that starts at 0001-01-01.
    let exact = ColumnData::DateTime2(Some(DateTime2::new(
        Date::new(739_595),
        Time::new(432_000_066_667, 7),
    )));
    assert_eq!(text(exact), "\"2025-12-11T12:00:00.006666Z\"");
}

#[test]
fn money_is_asked_of_the_server_as_a_decimal() {
    assert_eq!(
        decimal_type_of_money(ColumnType::Money),
        Some("decimal(19,4)")
    );
    assert_eq!(
        decimal_type_of_money(ColumnType::Money4),
        Some("decimal(10,4)")
    );
    for kind in [ColumnType::Float8, ColumnType::Numericn, ColumnType::Int8] {
        assert_eq!(decimal_type_of_money(kind), None);
    }
}
