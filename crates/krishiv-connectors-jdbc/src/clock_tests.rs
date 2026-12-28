// SPDX-License-Identifier: Apache-2.0
//! Every recorded scalar date and time read, and the zone cases of `vmix.txt`.

use super::*;
use krishiv_kernels::datetime::{ZoneRef, resolve_zone};

const ROWS: &str = include_str!("clock_tests.tsv");

/// The binary form Postgres sends for a literal: days or microseconds since 2000-01-01.
fn stored(literal: &str, date: bool) -> i64 {
    match literal {
        "infinity" => return if date { i64::from(i32::MAX) } else { i64::MAX },
        "-infinity" => return if date { i64::from(i32::MIN) } else { i64::MIN },
        _ => {}
    }
    let (text, before_christ) = match literal.strip_suffix(" BC") {
        Some(text) => (text, true),
        None => (literal, false),
    };
    let text = text.strip_suffix("+00").unwrap_or(text);
    let (day, clock) = text.split_once(' ').unwrap_or((text, ""));
    let mut parts = day.split('-').map(|p| p.parse::<i64>().unwrap());
    let (mut year, month, day) = (
        parts.next().unwrap(),
        parts.next().unwrap(),
        parts.next().unwrap(),
    );
    if before_christ {
        year = 1 - year;
    }
    let days = days_from_civil(year, month, day) - PG_EPOCH_DAYS;
    if date {
        return days;
    }
    let mut micros = 0;
    if !clock.is_empty() {
        let (clock, fraction) = clock.split_once('.').unwrap_or((clock, ""));
        let mut unit = 3_600 * SECOND;
        for part in clock.split(':') {
            micros += part.parse::<i64>().unwrap() * unit;
            unit /= 60;
        }
        micros += format!("{fraction:0<6}").parse::<i64>().unwrap();
    }
    days * DAY + micros
}

/// A `timestamptz` literal without an offset is a wall time in the server session's zone.
fn stored_tz(zone: &ZoneRef, literal: &str) -> i64 {
    let micros = stored(literal, false);
    if literal.contains("+00") || literal.ends_with("infinity") {
        return micros;
    }
    let local = micros / SECOND + PG_EPOCH_DAYS * DAY_SECONDS;
    micros - i64::from(zone.offset_for_local(local)) * SECOND
}

/// A label as Spark prints it.
fn show_day(day: i64) -> String {
    let (year, month, day) = civil_from_days(day);
    let year = match year {
        10_000.. => format!("+{year}"),
        0..=9_999 => format!("{year:04}"),
        _ => format!("-{:04}", -year),
    };
    format!("{year}-{month:02}-{day:02}")
}

fn show(wall: i64) -> String {
    let of_day = wall.rem_euclid(DAY);
    let seconds = of_day / SECOND;
    let mut text = format!(
        "{} {:02}:{:02}:{:02}",
        show_day(wall.div_euclid(DAY)),
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    );
    if of_day % SECOND != 0 {
        let fraction = format!(".{:06}", of_day % SECOND);
        text.push_str(fraction.trim_end_matches('0'));
    }
    text
}

fn read(zone: &ZoneRef, line: SparkLine, ntz: bool, literal: &str, kind: &str) -> String {
    let clock = Clock::new(zone, line);
    let shown = |instant: i64| show(instant + clock.offset_at(instant));
    let value = match kind {
        "date" => {
            let days = i32::try_from(stored(literal, true)).unwrap();
            clock.date(days).map(|d| show_day(i64::from(d)))
        }
        "timestamp" => clock
            .timestamp(stored(literal, false), ntz)
            .map(|v| if ntz { show(v) } else { shown(v) }),
        _ => clock.timestamptz(stored_tz(zone, literal), ntz).map(|v| {
            if ntz && line == SparkLine::V3 {
                show(v)
            } else {
                shown(v)
            }
        }),
    };
    value.unwrap_or_else(|_| "ERR".to_owned())
}

#[test]
fn reads_every_recorded_row_as_spark_does() {
    let mut rows = 0;
    let mut wrong = Vec::new();
    for row in ROWS.lines().filter(|l| !l.starts_with('#')) {
        let cells: Vec<&str> = row.split('\t').collect();
        let [zone, line, ntz, literal, kind, expected] = cells[..] else {
            panic!("bad row: {row}");
        };
        let zone = resolve_zone(zone).unwrap();
        let line = if line == "3" {
            SparkLine::V3
        } else {
            SparkLine::V4
        };
        let got = read(&zone, line, ntz == "true", literal, kind);
        if got != expected {
            wrong.push(format!("{row} -> {got}"));
        }
        rows += 1;
    }
    assert!(rows > 1_200, "{rows} rows");
    assert!(
        wrong.is_empty(),
        "{} of {rows} differ:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[test]
fn a_jvm_in_los_angeles_picks_the_later_of_two_wall_times() {
    let zone = resolve_zone("America/Los_Angeles").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    for (literal, utc) in [
        ("2024-03-10 02:30:00.123456", "2024-03-10 10:30:00.123456"),
        ("1500-03-01 00:00:00", "1500-03-01 07:52:58"),
        ("0001-01-01 00:00:00", "0001-01-01 07:52:58"),
        ("2024-11-03 01:30:00", "2024-11-03 09:30:00"),
    ] {
        let value = clock.timestamp(stored(literal, false), false).unwrap();
        assert_eq!(show(value), utc, "{literal}");
    }
}

#[test]
fn times_of_day_fall_on_the_first_day_of_1970() {
    let zone = resolve_zone("+01:00").unwrap();
    let hour = 3_600 * SECOND;
    let time = 13 * hour + 45 * 60 * SECOND + SECOND + 123_456;
    let v4 = Clock::new(&zone, SparkLine::V4);
    assert_eq!(v4.time(time, true), time - 456);
    assert_eq!(v4.time(time, false), time - 456 - hour);
    assert_eq!(v4.time(DAY, true), DAY);
    let v3 = Clock::new(&zone, SparkLine::V3);
    assert_eq!(v3.time(time, true), time - 123_456 - hour);
    assert_eq!(v3.time(DAY, false), -hour);
    // `01:02:03+02` is two hours east, sent as -7200 seconds west.
    let at = hour + 123 * SECOND;
    assert_eq!(v4.timetz(at, -7_200), at - 2 * hour);
}

#[test]
fn refuses_values_that_do_not_fit() {
    let zone = resolve_zone("UTC").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    assert_eq!(clock.date(i32::MAX - 1), Err(ValueError::OutOfRange));
    assert_eq!(
        clock.timestamp(i64::MAX - 1, false),
        Err(ValueError::OutOfRange)
    );
    // 5 BC was a leap year, and the year 5 is not.
    let leap = stored("0005-02-29 BC", false);
    assert_eq!(clock.timestamp(leap, true), Err(ValueError::OutOfRange));
}

#[test]
fn a_wall_time_next_to_the_end_of_i64_is_not_clamped_on_the_way() {
    let zone = resolve_zone("-01:00").unwrap();
    let clock = Clock::new(&zone, SparkLine::V4);
    // 2000-01-01 is 946,684,800 seconds after 1970-01-01.
    let epoch = 946_684_800 * 1_000_000_i64;
    assert_eq!(
        clock.timestamp(i64::MAX - 1 - epoch, true),
        Ok(i64::MAX - 1)
    );
}
