// SPDX-License-Identifier: Apache-2.0
//! Turns the binary forms of Postgres dates and times into the values Spark reads through pgjdbc
//! (design 4.1). Java's old calendar is in the path, so some values are not the stored moment:
//! dates skip 1582-10-05..14, old zone offsets are the standard ones, and `infinity` is a date in
//! year 9999.

use krishiv_kernels::datetime::TimeZoneRules;
use krishiv_kernels::datetime_pattern::legacy::rebase_julian_days;

use crate::binary::ValueError;

mod label;

pub use label::{time_text, timestamp_ntz_nanos_text};

const DAY_SECONDS: i64 = 86_400;
const SECOND: i64 = 1_000_000;
const DAY: i64 = DAY_SECONDS * SECOND;
/// 2000-01-01, where Postgres counts from, as days since 1970-01-01.
const PG_EPOCH_DAYS: i64 = 10_957;
/// The labels 1582-10-05..1582-10-14 do not exist in Java's calendar.
const GAP: std::ops::Range<i64> = -141_437..-141_427;
/// 0001-01-01; a label before it is before Christ.
const YEAR_ONE: i64 = -719_162;
const LAST_DAY_OF_9999: i64 = 2_932_896;

/// Which Spark line's conversions to follow; 4.x reads all of these alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SparkLine {
    /// Spark 3.5.
    V3,
    /// Spark 4.x.
    V4,
}

/// Converts values as a Spark JVM whose zone is `zone` does.
#[derive(Debug, Clone, Copy)]
pub struct Clock<'z> {
    zone: &'z dyn TimeZoneRules,
    line: SparkLine,
}

impl<'z> Clock<'z> {
    /// The clock of a JVM in `zone` running the Spark `line`.
    #[must_use]
    pub fn new(zone: &'z dyn TimeZoneRules, line: SparkLine) -> Self {
        Self { zone, line }
    }

    /// A `date` (days since 2000-01-01) as days since 1970-01-01.
    ///
    /// # Errors
    /// [`ValueError::OutOfRange`] for an infinity on Spark 3.5 and for a day past `i32`.
    pub fn date(&self, pg_days: i32) -> Result<i32, ValueError> {
        let days = match pg_days {
            i32::MAX | i32::MIN if self.line == SparkLine::V3 => {
                return Err(ValueError::OutOfRange);
            }
            i32::MAX => self.infinite_date(LAST_DAY_OF_9999 * DAY_SECONDS),
            i32::MIN => self.infinite_date(YEAR_ONE * DAY_SECONDS),
            days => skip_gap(i64::from(days) + PG_EPOCH_DAYS),
        };
        i32::try_from(days).map_err(|_| ValueError::OutOfRange)
    }

    fn infinite_date(&self, instant: i64) -> i64 {
        let local = instant + i64::from(self.zone.legacy_offset_at_utc(instant));
        rebase_julian_days(local.div_euclid(DAY_SECONDS))
    }

    /// A `timestamp` (microseconds since 2000-01-01) as a TIMESTAMP, or as a `TIMESTAMP_NTZ`.
    ///
    /// # Errors
    /// [`ValueError::OutOfRange`] for an infinity read as `TIMESTAMP_NTZ`, for a date before
    /// Christ whose year without its era has no such day, and past `i64`.
    pub fn timestamp(&self, pg_micros: i64, ntz: bool) -> Result<i64, ValueError> {
        if let Some(instant) = infinity(pg_micros) {
            return if ntz {
                Err(ValueError::OutOfRange)
            } else {
                self.infinite_timestamp(instant)
            };
        }
        let label = unix(pg_micros)?;
        let skipped = label
            .checked_add((skip_gap(label.div_euclid(DAY)) - label.div_euclid(DAY)) * DAY)
            .ok_or(ValueError::OutOfRange)?;
        // A wall time that a spring-forward skips moves forward, for both types.
        // The clamped moment only picks the offset; the wall time moves by the two offsets'
        // difference, so a label next to the end of `i64` is not clamped on the way.
        let earlier = self.before_wall(skipped);
        let moved = self.offset_at(earlier) - self.local_offset(skipped);
        let wall = skipped.checked_add(moved).ok_or(ValueError::OutOfRange)?;
        if ntz {
            without_era(wall)
        } else {
            self.instant_of(wall)
        }
    }

    /// A `timestamptz` (microseconds since 2000-01-01 UTC). Spark 3.5 can read it as
    /// `TIMESTAMP_NTZ` (`ntz`); Spark 4 always reads a TIMESTAMP and ignores `ntz`.
    ///
    /// # Errors
    /// [`ValueError::OutOfRange`] for an infinity read as `TIMESTAMP_NTZ` on Spark 3.5, for a
    /// date before Christ that has no such day without its era, and past `i64`.
    pub fn timestamptz(&self, pg_micros: i64, ntz: bool) -> Result<i64, ValueError> {
        let ntz = ntz && self.line == SparkLine::V3;
        if let Some(instant) = infinity(pg_micros) {
            return if ntz {
                Err(ValueError::OutOfRange)
            } else {
                self.infinite_timestamp(instant)
            };
        }
        let instant = unix(pg_micros)?;
        let seconds = instant.div_euclid(SECOND);
        let real = i64::from(self.zone.offset_at_utc(seconds)) * SECOND;
        let legacy = i64::from(self.zone.legacy_offset_at_utc(seconds)) * SECOND;
        let label = instant.checked_add(real).ok_or(ValueError::OutOfRange)?;
        let day = label.div_euclid(DAY);
        if !ntz && legacy == real && day >= GAP.end {
            // Nothing to move, and this keeps which of two equal wall times it was.
            return Ok(instant);
        }
        let shift = legacy + (skip_gap(day) - day) * DAY;
        let wall = instant.checked_add(shift).ok_or(ValueError::OutOfRange)?;
        if ntz {
            without_era(wall)
        } else {
            self.instant_of(wall)
        }
    }

    fn infinite_timestamp(&self, instant: i64) -> Result<i64, ValueError> {
        let seconds = instant.div_euclid(SECOND);
        let local = instant + i64::from(self.zone.legacy_offset_at_utc(seconds)) * SECOND;
        let day = local.div_euclid(DAY);
        let wall = rebase_julian_days(day) * DAY + local.rem_euclid(DAY);
        self.instant_of(wall)
    }

    /// A `time` (microseconds since midnight, `24:00` included) on 1970-01-01. Spark 3.5 never
    /// reads it as `TIMESTAMP_NTZ`.
    #[must_use]
    pub fn time(&self, micros: i64, ntz: bool) -> i64 {
        let wall = self.cut_time(micros);
        if ntz && self.line == SparkLine::V4 {
            wall
        } else {
            wall - i64::from(self.zone.offset_for_local(wall.div_euclid(SECOND))) * SECOND
        }
    }

    /// A `timetz`: the time of day and its zone, in seconds west of UTC.
    #[must_use]
    pub fn timetz(&self, micros: i64, seconds_west: i32) -> i64 {
        self.cut_time(micros) + i64::from(seconds_west) * SECOND
    }

    /// Spark 4 keeps milliseconds; Spark 3.5 keeps seconds and wraps `24:00` to midnight.
    fn cut_time(&self, micros: i64) -> i64 {
        match self.line {
            SparkLine::V4 => micros - micros.rem_euclid(1_000),
            SparkLine::V3 => (micros - micros.rem_euclid(SECOND)).rem_euclid(DAY),
        }
    }

    fn offset_at(&self, instant: i64) -> i64 {
        i64::from(self.zone.offset_at_utc(instant.div_euclid(SECOND))) * SECOND
    }

    fn local_offset(&self, wall: i64) -> i64 {
        i64::from(self.zone.offset_for_local(wall.div_euclid(SECOND))) * SECOND
    }

    /// The moment `java.time` gives a wall time: the earlier of two, and past a skipped one.
    fn before_wall(&self, wall: i64) -> i64 {
        wall.saturating_sub(self.local_offset(wall))
    }

    /// The moment Java's old calendar gives a wall time: the later of two.
    fn instant_of(&self, wall: i64) -> Result<i64, ValueError> {
        let before = self.before_wall(wall);
        [-DAY, DAY]
            .into_iter()
            .map(|near| self.offset_at(before.saturating_add(near)))
            .filter_map(|offset| Some((wall.checked_sub(offset)?, offset)))
            .filter(|&(instant, offset)| self.offset_at(instant) == offset)
            .map(|(instant, _)| instant)
            .max()
            .or_else(|| wall.checked_sub(self.local_offset(wall)))
            .ok_or(ValueError::OutOfRange)
    }
}

/// The moment pgjdbc reads an infinity as, in microseconds since 1970-01-01.
fn infinity(pg_micros: i64) -> Option<i64> {
    match pg_micros {
        i64::MAX => Some((LAST_DAY_OF_9999 + 1) * DAY - 1_000),
        i64::MIN => Some(YEAR_ONE * DAY),
        _ => None,
    }
}

fn unix(pg_micros: i64) -> Result<i64, ValueError> {
    pg_micros
        .checked_add(PG_EPOCH_DAYS * DAY)
        .ok_or(ValueError::OutOfRange)
}

/// A day label Java's calendar does not have moves ten days on.
fn skip_gap(day: i64) -> i64 {
    if GAP.contains(&day) { day + 10 } else { day }
}

/// What `TIMESTAMP_NTZ` keeps of a wall time before Christ: the year of its era, as a year after.
fn without_era(wall: i64) -> Result<i64, ValueError> {
    let day = wall.div_euclid(DAY);
    if day >= YEAR_ONE {
        return Ok(wall);
    }
    let (year, month, of_month) = civil_from_days(day);
    let flipped = days_from_civil(1 - year, month, of_month);
    if civil_from_days(flipped) != (1 - year, month, of_month) {
        return Err(ValueError::OutOfRange);
    }
    Ok(flipped * DAY + wall.rem_euclid(DAY))
}

/// The proleptic Gregorian `(year, month, day)` of a day since 1970-01-01.
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let of_era = z.rem_euclid(146_097);
    let year_of_era = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted = (5 * of_year + 2) / 153;
    let day = of_year - (153 * shifted + 2) / 5 + 1;
    let month = if shifted < 10 {
        shifted + 3
    } else {
        shifted - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

pub(crate) fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year.rem_euclid(400);
    let of_year = (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + day - 1;
    let of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + of_year;
    era * 146_097 + of_era - 719_468
}

#[cfg(test)]
#[path = "clock_tests.rs"]
mod tests;
