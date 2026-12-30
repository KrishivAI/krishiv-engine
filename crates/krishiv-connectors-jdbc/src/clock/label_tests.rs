// SPDX-License-Identifier: Apache-2.0
//! The texts pgjdbc 42.7.7 sends, worked out from its `TimestampUtils` and Spark's rebase rules.

use super::super::{SparkLine, days_from_civil};
use super::*;
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};

fn day(year: i64, month: i64, of_month: i64) -> i32 {
    i32::try_from(days_from_civil(year, month, of_month)).unwrap()
}

fn wall(year: i64, month: i64, of_month: i64, hour: i64, minute: i64) -> i64 {
    i64::from(day(year, month, of_month)) * DAY + (hour * 60 + minute) * 60 * SECOND
}

fn zone(name: &str) -> ZoneRef {
    resolve_zone(name).unwrap()
}

#[test]
fn dates_are_sent_as_the_day_alone() {
    let berlin = zone("Europe/Berlin");
    let clock = Clock::new(&berlin, SparkLine::V4);
    assert_eq!(clock.date_text(day(2005, 1, 1)), "2005-01-01");
    assert_eq!(clock.date_text(day(2005, 7, 1)), "2005-07-01");
    assert_eq!(clock.date_text(day(1582, 10, 4)), "1582-10-04");
    assert_eq!(clock.date_text(day(1582, 10, 7)), "1582-10-15");
    assert_eq!(clock.date_text(day(0, 3, 1)), "0001-03-01 BC");
    assert_eq!(clock.date_text(day(12_020, 3, 1)), "12020-03-01");
    assert_eq!(clock.date_element(day(2005, 7, 1)), "2005-07-01");
}

#[test]
fn a_date_whose_midnight_is_skipped_keeps_its_day() {
    let zone = zone("America/Sao_Paulo");
    let clock = Clock::new(&zone, SparkLine::V4);
    assert_eq!(clock.date_text(day(2018, 11, 4)), "2018-11-04");
}

#[test]
fn timestamps_keep_which_of_two_equal_wall_times_they_are() {
    let berlin = zone("Europe/Berlin");
    let clock = Clock::new(&berlin, SparkLine::V4);
    // 2024-10-27: 03:00 +02 becomes 02:00 +01.
    let first = wall(2024, 10, 27, 0, 30);
    assert_eq!(clock.timestamp_text(first), "2024-10-27 02:30:00+02");
    let second = first + 3_600 * SECOND;
    assert_eq!(clock.timestamp_text(second), "2024-10-27 02:30:00+01");
    assert_eq!(clock.timestamp_element(second), "2024-10-27 02:30:00.0");
}

#[test]
fn fractions_drop_their_trailing_zeros() {
    let utc = zone("UTC");
    let clock = Clock::new(&utc, SparkLine::V4);
    let base = wall(2024, 1, 2, 3, 4);
    assert_eq!(clock.timestamp_text(base), "2024-01-02 03:04:00+00");
    assert_eq!(
        clock.timestamp_text(base + 120_000),
        "2024-01-02 03:04:00.12+00"
    );
    assert_eq!(clock.timestamp_text(-1), "1969-12-31 23:59:59.999999+00");
    assert_eq!(
        clock.timestamp_element(base + 1),
        "2024-01-02 03:04:00.000001"
    );
}

#[test]
fn a_skipped_wall_time_moves_on_and_a_double_one_is_the_later() {
    let berlin = zone("Europe/Berlin");
    let clock = Clock::new(&berlin, SparkLine::V4);
    assert_eq!(
        clock.timestamp_ntz_text(wall(2024, 3, 31, 2, 30)),
        "2024-03-31 03:30:00"
    );
    assert_eq!(
        clock.timestamp_ntz_text(wall(2024, 10, 27, 2, 30)),
        "2024-10-27 02:30:00"
    );
}

#[test]
fn days_the_old_calendar_skips_move_as_spark_moves_them() {
    let utc = zone("UTC");
    let clock = Clock::new(&utc, SparkLine::V4);
    let skipped = wall(1582, 10, 7, 12, 0);
    assert_eq!(clock.timestamp_text(skipped), "1582-10-15 12:00:00+00");
    assert_eq!(clock.timestamp_ntz_text(skipped), "1582-10-17 12:00:00");
}

#[test]
fn old_wall_times_are_made_with_the_standard_offset() {
    let berlin = zone("Europe/Berlin");
    let clock = Clock::new(&berlin, SparkLine::V4);
    // Berlin was at +00:53:28 before April 1893.
    let instant = wall(1850, 1, 1, 0, 0) - (53 * 60 + 28) * SECOND;
    // As recorded for Kolkata before 1900: the standard offset (+01) makes the old calendar's
    // moment, and the offset of the zone's history prints it.
    assert_eq!(
        clock.timestamp_text(instant),
        "1849-12-31 23:53:28+00:53:28"
    );
    assert_eq!(
        clock.timestamp_ntz_text(wall(1850, 1, 1, 0, 0)),
        "1850-01-01 00:00:00"
    );
}

#[test]
fn offsets_show_only_the_parts_they_have() {
    let shown = |offset| {
        let mut text = String::new();
        push_offset(&mut text, offset);
        text
    };
    assert_eq!(shown(0), "+00");
    assert_eq!(shown(19_800), "+05:30");
    assert_eq!(shown(-12_600), "-03:30");
    assert_eq!(shown(3_208), "+00:53:28");
    assert_eq!(shown(-3_601), "-01:00:01");
}

/// Recorded from Spark 4.1 to 4.3 and MySQL Connector/J 9.4.0 with both zones Asia/Kolkata.
#[test]
fn a_shifted_wall_time_is_a_moment_of_utc() {
    let kolkata = zone("Asia/Kolkata");
    let clock = Clock::new(&kolkata, SparkLine::V4);
    let precise = wall(2024, 2, 29, 12, 34) + 56 * SECOND + 789_012;
    let old = wall(1582, 10, 10, 1, 2) + 3 * SECOND;
    let last = wall(9999, 12, 31, 23, 59) + 59 * SECOND;
    for (given, sent) in [
        (precise, "2024-02-29 18:04:56.789012"),
        (old, "1582-09-30 06:32:03.0"),
        (wall(1, 1, 1, 0, 0), "0001-01-03 05:30:00.0"),
        (last, "10000-01-01 05:29:59.0"),
    ] {
        assert_eq!(clock.timestamp_ntz_shifted(given), sent);
    }
}
