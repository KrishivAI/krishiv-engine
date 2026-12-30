// SPDX-License-Identifier: Apache-2.0
//! The way back: the text pgjdbc sends for a date or time Spark writes (design 0.4 jdbc §2).
//!
//! Spark hands the driver a `java.sql.Date` or `java.sql.Timestamp`, read by Java's old calendar and
//! zone offsets. A timestamp goes out with its offset after it; a `TIMESTAMP_NTZ` goes out without
//! one; a date goes out as the day alone, with
//! its era (the server's statement log of a real Spark run, `postgres_golden_tests`). The server reads
//! the text by the column's type. Inside an array the driver sends `toString()`, which has neither
//! offset nor era.

use std::fmt::Write as _;

use krishiv_kernels::datetime_pattern::legacy::rebase_julian_days;

use super::{Clock, DAY, DAY_SECONDS, GAP, SECOND, YEAR_ONE, civil_from_days, skip_gap};

/// A wall time as Java's old calendar shows it, and its offset from UTC in seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Label {
    wall: i64,
    offset: i32,
}

impl Clock<'_> {
    /// A DATE (days since 1970-01-01) as a parameter.
    #[must_use]
    pub fn date_text(&self, days: i32) -> String {
        let day = rebased_day(i64::from(days));
        let mut text = String::new();
        push_day(&mut text, day);
        if day < YEAR_ONE {
            text.push_str(" BC");
        }
        text
    }

    /// A TIMESTAMP (microseconds since 1970-01-01 UTC) as a parameter.
    #[must_use]
    pub fn timestamp_text(&self, micros: i64) -> String {
        self.instant_label(micros).with_offset()
    }

    /// A `TIMESTAMP_NTZ` (microseconds of wall time) as a parameter.
    #[must_use]
    pub fn timestamp_ntz_text(&self, wall: i64) -> String {
        self.wall_label(wall).without_offset()
    }

    /// A DATE as an array's element.
    #[must_use]
    pub fn date_element(&self, days: i32) -> String {
        let mut text = String::new();
        push_day(&mut text, rebased_day(i64::from(days)));
        text
    }

    /// A TIMESTAMP as an array's element: a wall time of the session's zone.
    #[must_use]
    pub fn timestamp_element(&self, micros: i64) -> String {
        self.instant_label(micros).bare()
    }

    /// A `TIMESTAMP_NTZ` as an array's element.
    #[must_use]
    pub fn timestamp_ntz_element(&self, wall: i64) -> String {
        self.wall_label(wall).bare()
    }

    /// A `TIMESTAMP_NTZ` as Spark's dialects other than PostgreSQL's hand it to the driver
    /// (`toJavaTimestampNoRebase`): the wall time is taken as a moment of UTC, which the driver
    /// prints in the session's zone by the old calendar. So the text is off by the zone's offset.
    #[must_use]
    pub fn timestamp_ntz_shifted(&self, wall: i64) -> String {
        let offset = self.legacy_offset(wall);
        let local = wall.saturating_add(i64::from(offset) * SECOND);
        let day = rebase_julian_days(local.div_euclid(DAY));
        let wall = day * DAY + local.rem_euclid(DAY);
        Label { wall, offset }.bare()
    }

    /// A `TIMESTAMP_LTZ(p)` with `p` above 6 (nanoseconds since the epoch) as a parameter: Spark sends
    /// the session's wall time, on today's calendar and without an offset.
    #[must_use]
    pub fn timestamp_nanos_text(&self, nanos: i64) -> String {
        let wall = rounded_micros(nanos) + self.offset_at(nanos.div_euclid(1_000));
        timestamp_ntz_micros_text(wall)
    }

    fn legacy_offset(&self, instant: i64) -> i32 {
        self.zone.legacy_offset_at_utc(instant.div_euclid(SECOND))
    }

    /// Spark keeps the wall time of an instant and gives it to the old calendar.
    fn instant_label(&self, instant: i64) -> Label {
        let shown = instant.saturating_add(self.offset_at(instant));
        let day = shown.div_euclid(DAY);
        let wall = rebased_day(day) * DAY + shown.rem_euclid(DAY);
        let offset = self.legacy_offset(instant);
        if wall == shown && i64::from(offset) * SECOND == self.offset_at(instant) {
            return Label { wall, offset };
        }
        self.label_at(wall.saturating_sub(i64::from(offset) * SECOND))
    }

    /// The old calendar's moment `moment` as the driver prints it: with the offset the zone's history
    /// gives, which before 1900 is not the standard one that made the moment from a wall time.
    fn label_at(&self, moment: i64) -> Label {
        let shown = self.offset_at(moment);
        Label {
            wall: moment.saturating_add(shown),
            offset: self.zone.offset_at_utc(moment.div_euclid(SECOND)),
        }
    }

    /// `Timestamp.valueOf`: lenient, so a wall time the zone or the calendar skips moves on.
    fn wall_label(&self, wall: i64) -> Label {
        let wall = skip_gap(wall.div_euclid(DAY)) * DAY + wall.rem_euclid(DAY);
        let Ok(instant) = self.instant_of(wall) else {
            // Next to the end of `i64`: the clamped moment only picks the offset.
            let offset = self.legacy_offset(self.before_wall(wall));
            return Label { wall, offset };
        };
        let offset = self.legacy_offset(instant);
        let real = self.offset_at(instant);
        let wall = if i64::from(offset) * SECOND == real {
            instant.saturating_add(real)
        } else {
            wall
        };
        Label { wall, offset }
    }
}

/// A `TIMESTAMP_NTZ(p)` with `p` above 6 (nanoseconds of wall time) as a parameter.
#[must_use]
pub fn timestamp_ntz_nanos_text(wall: i64) -> String {
    timestamp_ntz_micros_text(rounded_micros(wall))
}

/// A `TIME` (nanoseconds since midnight) as a parameter. The last half microsecond of a day is
/// `24:00:00`, which the server takes.
#[must_use]
pub fn time_text(nanos: i64) -> String {
    let mut text = String::new();
    push_time(&mut text, rounded_micros(nanos));
    text
}

/// pgjdbc rounds to the microseconds the server keeps, half up.
fn rounded_micros(nanos: i64) -> i64 {
    nanos.div_euclid(1_000) + i64::from(nanos.rem_euclid(1_000) >= 500)
}

fn timestamp_ntz_micros_text(wall: i64) -> String {
    let mut text = String::new();
    Label { wall, offset: 0 }.push_wall(&mut text);
    text
}

/// `of_day` microseconds as a time, without the zeros that end a fraction.
fn push_time(text: &mut String, of_day: i64) {
    let seconds = of_day / SECOND;
    let _ = write!(
        text,
        "{:02}:{:02}:{:02}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    );
    if of_day % SECOND != 0 {
        let fraction = format!(".{:06}", of_day % SECOND);
        text.push_str(fraction.trim_end_matches('0'));
    }
}

impl Label {
    /// What a `TIMESTAMP_NTZ` is sent as: the wall time and its era.
    fn without_offset(self) -> String {
        let mut text = String::new();
        self.push_wall(&mut text);
        if self.wall.div_euclid(DAY) < YEAR_ONE {
            text.push_str(" BC");
        }
        text
    }

    fn with_offset(self) -> String {
        let mut text = String::new();
        self.push_wall(&mut text);
        push_offset(&mut text, self.offset);
        if self.wall.div_euclid(DAY) < YEAR_ONE {
            text.push_str(" BC");
        }
        text
    }

    /// `java.sql.Timestamp.toString`, which always has a fraction.
    fn bare(self) -> String {
        let mut text = String::new();
        self.push_wall(&mut text);
        if self.wall.rem_euclid(SECOND) == 0 {
            text.push_str(".0");
        }
        text
    }

    fn push_wall(self, text: &mut String) {
        push_day(text, self.wall.div_euclid(DAY));
        text.push(' ');
        push_time(text, self.wall.rem_euclid(DAY));
    }
}

/// Spark's rebase puts a day the old calendar skips on the first day after the gap.
fn rebased_day(day: i64) -> i64 {
    if GAP.contains(&day) { GAP.end } else { day }
}

/// `yyyy-MM-dd` with the year of its era.
fn push_day(text: &mut String, day: i64) {
    let (year, month, of_month) = civil_from_days(day);
    let year = if year > 0 { year } else { 1 - year };
    let _ = write!(text, "{year:04}-{month:02}-{of_month:02}");
}

/// `+HH`, with minutes and seconds only when there are any.
fn push_offset(text: &mut String, offset: i32) {
    let size = i64::from(offset).abs() % DAY_SECONDS;
    let (minutes, seconds) = (size / 60 % 60, size % 60);
    text.push(if offset < 0 { '-' } else { '+' });
    let _ = write!(text, "{:02}", size / 3_600);
    if minutes != 0 || seconds != 0 {
        let _ = write!(text, ":{minutes:02}");
    }
    if seconds != 0 {
        let _ = write!(text, ":{seconds:02}");
    }
}

#[cfg(test)]
#[path = "label_tests.rs"]
mod tests;
