//! The calendar of a Pipeline's `schedule`: when a five-field cron expression fires, read in the
//! time zone `schedule_time_zone` names. Pure: the caller gives every instant.
//!
//! - Day of month and day of week: when both are limited, a day that matches either one fires. A
//!   field that lists every value is not limited. `7` is Sunday, like `0`.
//! - When the hour field lists every hour, the schedule follows real time: each real minute whose
//!   local time matches fires.
//! - Otherwise each local occurrence fires exactly once: one in the hour that does not exist fires
//!   at the first instant after it, one in the hour that repeats fires in the first pass only.

use chrono::{
    DateTime, Datelike, Days, MappedLocalTime, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta,
    TimeZone, Timelike, Utc,
};
use chrono_tz::Tz;
use serde_json::Value;

use crate::diagnostics::{Diagnostic, diagnostic};
use crate::interval::{DEFAULT_CRON_SCHEDULE, expand_cron_field, uniform_schedule};

/// The top-level Pipeline field that names the time zone `schedule` is read in.
pub const TIME_ZONE_FIELD: &str = "schedule_time_zone";
/// The code of a `schedule_time_zone` that names no zone, or stands where no zone is read.
pub const INVALID_TIME_ZONE_CODE: &str = "CLY-SCHEDULE-TIME-ZONE-INVALID";
/// The message of a `schedule` that is not a five-field expression.
pub(crate) const SCHEDULE_MESSAGE: &str = "An optional schedule must be a five-field numeric Unix-cron expression (minute hour day-of-month month day-of-week).";

/// The days searched for an occurrence: eight years and the days around the first one, because
/// 29 February is eight years apart across 2100.
const SEARCH_DAYS: u64 = 8 * 366 + 4;
/// 2000-01-01T00:00:00Z: where [`Calendar::fires`] looks from, so that its answer never changes.
const FIRES_FROM: i64 = 946_684_800;

/// Why a `schedule` and its time zone make no calendar.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CalendarError {
    /// The schedule is not a five-field expression.
    Schedule,
    /// The time zone is not an IANA name.
    UnknownTimeZone,
    /// A time zone with no schedule to read in it.
    TimeZoneWithoutSchedule,
}

impl CalendarError {
    /// The diagnostic of this error in a Pipeline document.
    pub fn diagnostic(self) -> Diagnostic {
        let (code, path, message) = match self {
            Self::Schedule => ("CLY-SCHEDULE-INVALID", "/schedule", SCHEDULE_MESSAGE),
            Self::UnknownTimeZone => (
                INVALID_TIME_ZONE_CODE,
                "/schedule_time_zone",
                "schedule_time_zone must be the IANA name of a time zone, such as UTC or America/Sao_Paulo.",
            ),
            Self::TimeZoneWithoutSchedule => (
                INVALID_TIME_ZONE_CODE,
                "/schedule_time_zone",
                "schedule_time_zone goes with schedule: add a schedule, or remove the time zone.",
            ),
        };
        diagnostic(code, "pipeline", path, message)
    }
}

/// The occurrences of one schedule in one time zone.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Calendar {
    expression: String,
    zone: Tz,
    minutes: Vec<bool>,
    months: Vec<bool>,
    days: Vec<bool>,
    weekdays: Vec<bool>,
    /// Both day fields are limited, so a day that matches either one fires.
    either_day: bool,
    /// The hour field lists every hour, so the schedule follows real time.
    every_hour: bool,
    /// The local times of day that fire, in order. Not read when `every_hour`.
    times: Vec<NaiveTime>,
}

impl Calendar {
    /// The calendar of `schedule` (`*/15 * * * *` when absent) in the time zone `zone` (UTC when
    /// absent).
    pub fn parse(schedule: Option<&str>, zone: Option<&str>) -> Result<Self, CalendarError> {
        if zone.is_some() && schedule.is_none() {
            return Err(CalendarError::TimeZoneWithoutSchedule);
        }
        let zone: Tz = match zone {
            None => Tz::UTC,
            Some(name) => name.parse().map_err(|_| CalendarError::UnknownTimeZone)?,
        };
        let expression = schedule.unwrap_or(DEFAULT_CRON_SCHEDULE);
        let fields: Vec<_> = expression.split_ascii_whitespace().collect();
        let [minutes, hours, days, months, weekdays] = fields[..] else {
            return Err(CalendarError::Schedule);
        };
        let field =
            |text: &str, min, max| expand_cron_field(text, min, max).ok_or(CalendarError::Schedule);
        let minutes = field(minutes, 0, 59)?;
        let hours = field(hours, 0, 23)?;
        let days = field(days, 1, 31)?;
        let months = field(months, 1, 12)?;
        let weekdays = field(weekdays, 0, 7)?;

        let limited_day = !(1..=31).all(|day| days[day]);
        let limited_weekday = !((weekdays[0] || weekdays[7]) && (1..=6).all(|day| weekdays[day]));
        let every_hour = hours.iter().all(|hour| *hour);
        let times = (0..24u32)
            .filter(|hour| !every_hour && hours[*hour as usize])
            .flat_map(|hour| (0..60u32).map(move |minute| (hour, minute)))
            .filter(|(_, minute)| minutes[*minute as usize])
            .filter_map(|(hour, minute)| NaiveTime::from_hms_opt(hour, minute, 0))
            .collect();
        Ok(Self {
            expression: expression.to_owned(),
            zone,
            minutes,
            months,
            days,
            weekdays,
            either_day: limited_day && limited_weekday,
            every_hour,
            times,
        })
    }

    /// The calendar of a Pipeline document's `schedule` and `schedule_time_zone`.
    pub fn of_document(pipeline: &Value) -> Result<Self, CalendarError> {
        let text = |key: &str, refusal| match pipeline.get(key) {
            None => Ok(None),
            Some(Value::String(text)) => Ok(Some(text.as_str())),
            Some(_) => Err(refusal),
        };
        Self::parse(
            text("schedule", CalendarError::Schedule)?,
            text(TIME_ZONE_FIELD, CalendarError::UnknownTimeZone)?,
        )
    }

    /// The expression, `*/15 * * * *` when the document holds none.
    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// The name of the time zone, `UTC` when the document holds none.
    pub fn time_zone(&self) -> &'static str {
        self.zone.name()
    }

    /// The uniform period and offset, in seconds, of a schedule read in UTC that fires at a
    /// constant interval; `None` for every other.
    pub fn uniform(&self) -> Option<(u64, u64)> {
        matches!(self.zone, Tz::UTC | Tz::Etc__UTC)
            .then(|| uniform_schedule(Some(&self.expression)))
            .flatten()
    }

    /// The local date and time of `at` in the zone, as `2026-12-28 09:00`.
    pub fn local_text(&self, at: DateTime<Utc>) -> String {
        at.with_timezone(&self.zone)
            .format("%Y-%m-%d %H:%M")
            .to_string()
    }

    /// Whether the schedule has an occurrence at all: `0 0 31 2 *` has none.
    pub fn fires(&self) -> bool {
        DateTime::from_timestamp(FIRES_FROM, 0)
            .and_then(|from| self.next_after(from))
            .is_some()
    }

    /// The first occurrence strictly after `at`; `None` when the next eight years hold none.
    pub fn next_after(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if self.every_hour {
            self.real_after(at)
        } else {
            self.local_after(at)
        }
    }

    /// The last occurrence at or before `at`; `None` when the last eight years hold none.
    pub fn latest_at_or_before(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        if self.every_hour {
            self.real_at_or_before(at)
        } else {
            self.local_at_or_before(at)
        }
    }

    /// The next `count` occurrences strictly after `at`.
    pub fn upcoming(&self, at: DateTime<Utc>, count: usize) -> Vec<DateTime<Utc>> {
        std::iter::successors(self.next_after(at), |last| self.next_after(*last))
            .take(count)
            .collect()
    }

    fn matches_day(&self, date: NaiveDate) -> bool {
        if !self.months[date.month() as usize] {
            return false;
        }
        let day = self.days[date.day() as usize];
        let number = date.weekday().num_days_from_sunday() as usize;
        let weekday = self.weekdays[number] || (number == 0 && self.weekdays[7]);
        if self.either_day {
            day || weekday
        } else {
            day && weekday
        }
    }

    fn local_date(&self, at: DateTime<Utc>) -> NaiveDate {
        at.with_timezone(&self.zone).date_naive()
    }

    /// Where the local occurrence at `time` of `date` fires. Later local occurrences never fire
    /// earlier, which lets the two searches below halve a day's times.
    fn instant(&self, date: NaiveDate, time: NaiveTime) -> DateTime<Utc> {
        first_instant(self.zone, date.and_time(time))
    }

    fn local_after(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        // Two days back: an occurrence of a day the zone skipped fires on a later date.
        let start = self.local_date(at).checked_sub_days(Days::new(2))?;
        start
            .iter_days()
            .take(SEARCH_DAYS as usize)
            .filter(|date| self.matches_day(*date))
            .find_map(|date| {
                let passed = self
                    .times
                    .partition_point(|time| self.instant(date, *time) <= at);
                self.times.get(passed).map(|time| self.instant(date, *time))
            })
    }

    fn local_at_or_before(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let start = self.local_date(at).checked_add_days(Days::new(2))?;
        days_back(start)
            .take(SEARCH_DAYS as usize)
            .filter(|date| self.matches_day(*date))
            .find_map(|date| {
                let passed = self
                    .times
                    .partition_point(|time| self.instant(date, *time) <= at);
                let last = self.times.get(passed.checked_sub(1)?)?;
                Some(self.instant(date, *last))
            })
    }

    /// Real time, minute by minute through the days that match; the others are passed at once.
    fn real_after(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let minute = TimeDelta::minutes(1);
        let mut instant = whole_minute(at)? + minute;
        let last = self
            .local_date(instant)
            .checked_add_days(Days::new(SEARCH_DAYS))?;
        loop {
            let local = instant.with_timezone(&self.zone).naive_local();
            let date = local.date();
            if date > last {
                return None;
            }
            if !self.matches_day(date) {
                let next = date
                    .succ_opt()?
                    .iter_days()
                    .take_while(|day| *day <= last)
                    .find(|day| self.matches_day(*day))?;
                instant = self.instant(next, NaiveTime::MIN).max(instant + minute);
            } else if self.minutes[local.minute() as usize] {
                return Some(instant);
            } else {
                instant += minute;
            }
        }
    }

    fn real_at_or_before(&self, at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let minute = TimeDelta::minutes(1);
        let mut instant = whole_minute(at)?;
        let first = self
            .local_date(instant)
            .checked_sub_days(Days::new(SEARCH_DAYS))?;
        loop {
            let local = instant.with_timezone(&self.zone).naive_local();
            let date = local.date();
            if date < first {
                return None;
            }
            if !self.matches_day(date) {
                let previous = days_back(date.pred_opt()?)
                    .take_while(|day| *day >= first)
                    .find(|day| self.matches_day(*day))?;
                // The last minute before the day after it starts.
                let end = self.instant(previous.succ_opt()?, NaiveTime::MIN) - minute;
                instant = end.min(instant - minute);
            } else if self.minutes[local.minute() as usize] {
                return Some(instant);
            } else {
                instant -= minute;
            }
        }
    }
}

/// `date` and the days before it, the latest first.
fn days_back(date: NaiveDate) -> impl Iterator<Item = NaiveDate> {
    std::iter::successors(Some(date), |day| day.pred_opt())
}

fn whole_minute(at: DateTime<Utc>) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp(at.timestamp().div_euclid(60) * 60, 0)
}

/// The instant the clock of `zone` first reads `local`, or the first one after it when the clock
/// never does.
fn first_instant(zone: Tz, local: NaiveDateTime) -> DateTime<Utc> {
    match zone.from_local_datetime(&local) {
        MappedLocalTime::Single(at) => at.with_timezone(&Utc),
        MappedLocalTime::Ambiguous(one, other) => {
            one.with_timezone(&Utc).min(other.with_timezone(&Utc))
        }
        MappedLocalTime::None => after_gap(zone, local),
    }
}

/// The first second at which the clock of `zone` reads past the missing time `local`. No zone is
/// two days from UTC, so the answer lies between these two bounds.
fn after_gap(zone: Tz, local: NaiveDateTime) -> DateTime<Utc> {
    let around = local.and_utc().timestamp();
    let (mut before, mut after) = (around - 2 * 86_400, around + 2 * 86_400);
    while after - before > 1 {
        let middle = before + (after - before) / 2;
        let reads =
            DateTime::from_timestamp(middle, 0).map(|at| at.with_timezone(&zone).naive_local());
        if reads.is_some_and(|reads| reads < local) {
            before = middle;
        } else {
            after = middle;
        }
    }
    DateTime::from_timestamp(after, 0).unwrap_or_else(|| local.and_utc())
}

/// The `schedule_time_zone` findings of a Pipeline document. A malformed `schedule` has its own.
pub(crate) fn validate_time_zone(pipeline: &Value, errors: &mut Vec<Diagnostic>) {
    if pipeline.get(TIME_ZONE_FIELD).is_none() {
        return;
    }
    match Calendar::of_document(pipeline) {
        Err(error) if error != CalendarError::Schedule => errors.push(error.diagnostic()),
        _ => {}
    }
}
