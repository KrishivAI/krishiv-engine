// SPDX-License-Identifier: Apache-2.0
//! Where Spark's two calendars agree: dates from 1582-10-15 and timestamps
//! from 1900-01-01T00:00:00Z read the same in the legacy hybrid Julian
//! calendar and the proleptic Gregorian one, so a stored value there is read
//! as it is whatever calendar its file was written in and whatever the
//! rebase mode. Any format whose files Spark rebases asks this; the Parquet
//! rules are in `parquet/calendar.rs`.

use crate::request::ScalarValue;

/// 1582-10-15, days since the epoch: dates before it differ between the
/// calendars.
pub(crate) const SWITCH_DAY: i32 = -141_427;
/// 1900-01-01T00:00:00Z, microseconds since the epoch: Spark's last switch
/// point for timestamps.
pub(crate) const SWITCH_MICROS: i64 = -2_208_988_800_000_000;

/// Whether a value reads as it is stored whatever calendar its file is in and whatever the read mode:
/// `false` for a date or timestamp from before the calendars agree.
#[must_use]
pub fn reads_as_stored(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Date32(d) => *d >= SWITCH_DAY,
        ScalarValue::TimestampMicros(t) => *t >= SWITCH_MICROS,
        _ => true,
    }
}
