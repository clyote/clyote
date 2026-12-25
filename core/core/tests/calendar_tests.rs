//! The calendar of `schedule` and `schedule_time_zone`. The expected instants are written by hand
//! from the rules of the calendar.
use chrono::{DateTime, TimeDelta, Utc};
use clyote_core::calendar::{Calendar, CalendarError};
use clyote_core::interval::uniform_schedule;

fn utc(text: &str) -> DateTime<Utc> {
    text.parse().unwrap()
}

fn calendar(schedule: &str, zone: &str) -> Calendar {
    Calendar::parse(Some(schedule), Some(zone)).unwrap()
}

/// The occurrences strictly after `from` are `expected`, in order.
fn assert_next(calendar: &Calendar, from: &str, expected: &[&str]) {
    let expected: Vec<_> = expected.iter().map(|at| utc(at)).collect();
    assert_eq!(
        calendar.upcoming(utc(from), expected.len()),
        expected,
        "{} in {} after {from}",
        calendar.expression(),
        calendar.time_zone()
    );
}

#[test]
fn a_time_zone_is_an_iana_name_beside_a_schedule() {
    assert_eq!(
        Calendar::parse(None, None).unwrap().expression(),
        "*/15 * * * *"
    );
    assert_eq!(Calendar::parse(None, None).unwrap().time_zone(), "UTC");
    for (schedule, zone, error) in [
        (
            Some("0 9 * * *"),
            Some("Mars/Olympus"),
            CalendarError::UnknownTimeZone,
        ),
        (Some("0 9 * * *"), Some(""), CalendarError::UnknownTimeZone),
        (None, Some("UTC"), CalendarError::TimeZoneWithoutSchedule),
        (Some("0 9 * *"), None, CalendarError::Schedule),
        (Some("0 24 * * *"), None, CalendarError::Schedule),
        (Some("0 9 * * MON"), None, CalendarError::Schedule),
    ] {
        assert_eq!(
            Calendar::parse(schedule, zone),
            Err(error),
            "{schedule:?} {zone:?}"
        );
    }
}

#[test]
fn weekdays_at_nine_skip_the_weekend() {
    // 2026-12-25 is a Friday.
    assert_next(
        &calendar("0 9 * * 1-5", "UTC"),
        "2026-12-25T09:00:00Z",
        &[
            "2026-12-28T09:00:00Z",
            "2026-12-29T09:00:00Z",
            "2026-12-30T09:00:00Z",
            "2026-12-31T09:00:00Z",
            "2027-01-01T09:00:00Z",
            "2027-01-04T09:00:00Z",
        ],
    );
    // São Paulo is three hours behind UTC.
    assert_next(
        &calendar("0 9 * * 1-5", "America/Sao_Paulo"),
        "2026-12-25T12:00:00Z",
        &["2026-12-28T12:00:00Z", "2026-12-29T12:00:00Z"],
    );
}

#[test]
fn a_step_after_a_number_starts_there_and_goes_on() {
    // 2026-01-05 is a Monday.
    assert_next(
        &calendar("0 9/4 * * *", "UTC"),
        "2026-01-05T00:00:00Z",
        &[
            "2026-01-05T09:00:00Z",
            "2026-01-05T13:00:00Z",
            "2026-01-05T17:00:00Z",
            "2026-01-05T21:00:00Z",
            "2026-01-06T09:00:00Z",
        ],
    );
    // Monday, Wednesday and Friday: the step does not reach `7`, the other name of Sunday.
    assert_next(
        &calendar("0 9 * * 1/2", "UTC"),
        "2026-01-05T00:00:00Z",
        &[
            "2026-01-05T09:00:00Z",
            "2026-01-07T09:00:00Z",
            "2026-01-09T09:00:00Z",
            "2026-01-12T09:00:00Z",
        ],
    );
}

#[test]
fn first_of_the_month_crosses_the_year() {
    assert_next(
        &calendar("0 6 1 * *", "UTC"),
        "2026-12-01T06:00:00Z",
        &["2027-01-01T06:00:00Z", "2027-02-01T06:00:00Z"],
    );
}

#[test]
fn either_day_field_fires_when_both_are_limited() {
    // 2027-01-01 is a Friday.
    assert_next(
        &calendar("0 0 13 * 5", "UTC"),
        "2027-01-01T00:00:00Z",
        &[
            "2027-01-08T00:00:00Z",
            "2027-01-13T00:00:00Z",
            "2027-01-15T00:00:00Z",
            "2027-01-22T00:00:00Z",
        ],
    );
    // A field that lists every value is not limited.
    assert_next(
        &calendar("0 0 1-31 * 1", "UTC"),
        "2027-01-01T00:00:00Z",
        &["2027-01-04T00:00:00Z", "2027-01-11T00:00:00Z"],
    );
    assert_next(
        &calendar("0 0 13 * 0-6", "UTC"),
        "2027-01-01T00:00:00Z",
        &["2027-01-13T00:00:00Z", "2027-02-13T00:00:00Z"],
    );
    // 7 is Sunday, like 0.
    for sunday in ["0 0 * * 7", "0 0 * * 0"] {
        assert_next(
            &calendar(sunday, "UTC"),
            "2027-01-01T00:00:00Z",
            &["2027-01-03T00:00:00Z", "2027-01-10T00:00:00Z"],
        );
    }
}

#[test]
fn leap_day_is_found_across_2100() {
    let leap = calendar("0 0 29 2 *", "UTC");
    assert_next(&leap, "2096-02-29T00:00:00Z", &["2104-02-29T00:00:00Z"]);
    assert_eq!(
        leap.latest_at_or_before(utc("2104-02-28T23:59:59Z")),
        Some(utc("2096-02-29T00:00:00Z"))
    );
    assert!(leap.fires());
}

#[test]
fn a_schedule_that_never_fires_has_no_next() {
    for never in ["0 0 31 2 *", "* * 30 2 *"] {
        let never = calendar(never, "UTC");
        assert!(!never.fires());
        assert_eq!(never.next_after(utc("2027-01-01T00:00:00Z")), None);
        assert_eq!(never.latest_at_or_before(utc("2027-01-01T00:00:00Z")), None);
    }
    // With a weekday too, the Mondays of February fire.
    assert!(calendar("0 0 31 2 1", "UTC").fires());
}

#[test]
fn a_missing_hour_fires_once_at_its_end() {
    // New York goes from 02:00 to 03:00 on 2027-03-14, at 07:00 UTC.
    assert_next(
        &calendar("30 2 * * *", "America/New_York"),
        "2027-03-13T00:00:00Z",
        &[
            "2027-03-13T07:30:00Z",
            "2027-03-14T07:00:00Z",
            "2027-03-15T06:30:00Z",
        ],
    );
    // Two occurrences that land on the same instant fire once.
    assert_next(
        &calendar("15,45 2 * * *", "America/New_York"),
        "2027-03-14T00:00:00Z",
        &["2027-03-14T07:00:00Z", "2027-03-15T06:15:00Z"],
    );
    assert_next(
        &calendar("30 2,3 * * *", "America/New_York"),
        "2027-03-14T00:00:00Z",
        &["2027-03-14T07:00:00Z", "2027-03-14T07:30:00Z"],
    );
}

#[test]
fn a_repeated_hour_fires_once_for_a_fixed_hour() {
    // New York reads 01:00 to 02:00 twice on 2027-11-07.
    let nightly = calendar("30 1 * * *", "America/New_York");
    assert_next(
        &nightly,
        "2027-11-06T00:00:00Z",
        &[
            "2027-11-06T05:30:00Z",
            "2027-11-07T05:30:00Z",
            "2027-11-08T06:30:00Z",
        ],
    );
    assert_eq!(
        nightly.latest_at_or_before(utc("2027-11-07T06:30:00Z")),
        Some(utc("2027-11-07T05:30:00Z"))
    );
}

#[test]
fn every_hour_follows_real_time_over_both_changes() {
    let hourly = calendar("30 * * * *", "America/New_York");
    // 02:30 does not exist: nothing fires for it.
    assert_next(
        &hourly,
        "2027-03-14T05:00:00Z",
        &[
            "2027-03-14T05:30:00Z",
            "2027-03-14T06:30:00Z",
            "2027-03-14T07:30:00Z",
        ],
    );
    // 01:30 happens twice and fires twice.
    assert_next(
        &hourly,
        "2027-11-07T04:00:00Z",
        &[
            "2027-11-07T04:30:00Z",
            "2027-11-07T05:30:00Z",
            "2027-11-07T06:30:00Z",
            "2027-11-07T07:30:00Z",
        ],
    );
    assert_eq!(
        hourly.latest_at_or_before(utc("2027-11-07T06:45:00Z")),
        Some(utc("2027-11-07T06:30:00Z"))
    );
}

#[test]
fn half_hour_offsets() {
    assert_next(
        &calendar("0 9 * * *", "Asia/Kolkata"),
        "2027-01-01T00:00:00Z",
        &["2027-01-01T03:30:00Z", "2027-01-02T03:30:00Z"],
    );
    assert_next(
        &calendar("0 9 * * *", "Asia/Kathmandu"),
        "2027-01-01T00:00:00Z",
        &["2027-01-01T03:15:00Z", "2027-01-02T03:15:00Z"],
    );
    // 00:00 UTC is 05:30 in Kolkata.
    assert_next(
        &calendar("0 * * * *", "Asia/Kolkata"),
        "2027-01-01T00:00:00Z",
        &["2027-01-01T00:30:00Z", "2027-01-01T01:30:00Z"],
    );
}

#[test]
fn a_day_the_zone_skipped() {
    // Samoa went from 2011-12-29 23:59 (-10:00) to 2011-12-31 00:00 (+14:00), at 10:00 UTC on
    // the 30th.
    assert_next(
        &calendar("0 9 * * *", "Pacific/Apia"),
        "2011-12-29T00:00:00Z",
        &[
            "2011-12-29T19:00:00Z",
            "2011-12-30T10:00:00Z",
            "2011-12-30T19:00:00Z",
            "2011-12-31T19:00:00Z",
        ],
    );
    assert_next(
        &calendar("0 0 * * *", "Pacific/Apia"),
        "2011-12-29T00:00:00Z",
        &[
            "2011-12-29T10:00:00Z",
            "2011-12-30T10:00:00Z",
            "2011-12-31T10:00:00Z",
        ],
    );
    assert_next(
        &calendar("0 * * * *", "Pacific/Apia"),
        "2011-12-30T08:00:00Z",
        &[
            "2011-12-30T09:00:00Z",
            "2011-12-30T10:00:00Z",
            "2011-12-30T11:00:00Z",
        ],
    );
}

#[test]
fn uniform_schedules_tick_as_before() {
    let uniform = [
        None,
        Some("* * * * *"),
        Some("*/1 * * * *"),
        Some("*/2 * * * *"),
        Some("*/5 * * * *"),
        Some("0,30 * * * *"),
        Some("5,35 * * * *"),
        Some("0 * * * *"),
        Some("0 */2 * * *"),
        Some("17 */6 * * *"),
        Some("0 0 * * *"),
        Some("30 2 * * *"),
    ];
    // Instants on a tick, between ticks and across a year.
    let from = utc("2026-12-31T00:00:00Z").timestamp();
    for schedule in uniform {
        let (period, offset) = uniform_schedule(schedule).unwrap();
        let (period, offset) = (period as i64, offset as i64);
        let calendar = Calendar::parse(schedule, None).unwrap();
        assert_eq!(
            calendar.uniform(),
            Some((period as u64, offset as u64)),
            "{schedule:?}"
        );
        for step in 0..600 {
            let at = from + step * 577;
            let next = offset + ((at - offset).div_euclid(period) + 1) * period;
            assert_eq!(
                calendar
                    .next_after(DateTime::from_timestamp(at, 0).unwrap())
                    .map(|at| at.timestamp()),
                Some(next),
                "{schedule:?} after {at}"
            );
            assert_eq!(
                calendar
                    .latest_at_or_before(DateTime::from_timestamp(at, 0).unwrap())
                    .map(|at| at.timestamp()),
                Some(next - period),
                "{schedule:?} at {at}"
            );
        }
    }
    assert_eq!(calendar("0 9 * * 1-5", "UTC").uniform(), None);
    assert_eq!(calendar("0 0 * * *", "America/Sao_Paulo").uniform(), None);
}

#[test]
fn latest_at_or_before_is_the_inverse_of_next_after() {
    let zones = ["UTC", "America/New_York", "Asia/Kathmandu", "Pacific/Apia"];
    let schedules = [
        "*/15 * * * *",
        "0 9 * * 1-5",
        "30 2 * * *",
        "0 6 1 * *",
        "0,10 * * * *",
        "30 1,2 * * 0",
        "*/7 */5 * * *",
        "0 0 13 * 5",
        "45 23 28-31 * *",
        "* * * 3,11 0",
    ];
    let first = utc("2011-01-01T00:00:00Z").timestamp();
    let span = utc("2031-01-01T00:00:00Z").timestamp() - first;
    let mut seed: u64 = 0x5eed;
    for zone in zones {
        for schedule in schedules {
            let calendar = calendar(schedule, zone);
            for _ in 0..100 {
                // A linear congruential step: the same instants on every run.
                seed = seed
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                let at = DateTime::from_timestamp(first + (seed >> 16) as i64 % span, 0).unwrap();
                let said = format!("{schedule} in {zone} at {at}");
                let next = calendar.next_after(at).unwrap();
                let latest = calendar.latest_at_or_before(at).unwrap();
                let second = TimeDelta::seconds(1);
                assert!(latest <= at && at < next, "{said}: {latest} {next}");
                assert_eq!(calendar.next_after(latest), Some(next), "{said}");
                assert_eq!(calendar.next_after(latest - second), Some(latest), "{said}");
                assert_eq!(calendar.latest_at_or_before(latest), Some(latest), "{said}");
                assert_eq!(calendar.latest_at_or_before(next), Some(next), "{said}");
                assert_eq!(
                    calendar.latest_at_or_before(next - second),
                    Some(latest),
                    "{said}"
                );
            }
        }
    }
}
