// SPDX-License-Identifier: Apache-2.0
//! The JDK's `SystemV/*` zone ids (`SystemV/PST8PDT`, `SystemV/HST10`, ...): the old tzdata `systemv` file the JDK
//! still ships and `jiff`'s IANA database no longer has.
//!
//! The rules were read off a Spark 4.2.0 run (`from_utc_timestamp` once a day, 1800 to 2300): a fixed standard offset
//! before 1900; from 1900 the "ADT/CDT/EDT/MDT/PDT/YDT" ids add one hour from the last Sunday of April 02:00 to the
//! last Sunday of October 02:00 (local), forever (the 2007 US rules never apply), except 1974 (from January 6 to the last
//! Sunday of November) and 1975 (from the last Sunday of February). The ids without a DST suffix keep the standard
//! offset. A zone is built as a TZif file: the transitions of 1900 to 2037, then the POSIX rule for the years after.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "years are 1900 to 2037 and offsets within a day, far from overflow"
)]

use jiff::tz::TimeZone;

/// The id's standard offset in seconds east of UTC, abbreviations, and whether it has daylight saving time.
struct Spec {
    std_offset: i32,
    std_abbr: &'static str,
    dst_abbr: &'static str,
    dst: bool,
}

fn spec(id: &str) -> Option<Spec> {
    let (std_offset, std_abbr, dst_abbr, dst) = match id {
        "SystemV/AST4" => (-4, "AST", "", false),
        "SystemV/AST4ADT" => (-4, "AST", "ADT", true),
        "SystemV/CST6" => (-6, "CST", "", false),
        "SystemV/CST6CDT" => (-6, "CST", "CDT", true),
        "SystemV/EST5" => (-5, "EST", "", false),
        "SystemV/EST5EDT" => (-5, "EST", "EDT", true),
        "SystemV/HST10" => (-10, "HST", "", false),
        "SystemV/MST7" => (-7, "MST", "", false),
        "SystemV/MST7MDT" => (-7, "MST", "MDT", true),
        "SystemV/PST8" => (-8, "PST", "", false),
        "SystemV/PST8PDT" => (-8, "PST", "PDT", true),
        "SystemV/YST9" => (-9, "YST", "", false),
        "SystemV/YST9YDT" => (-9, "YST", "YDT", true),
        _ => return None,
    };
    Some(Spec {
        std_offset: std_offset * 3600,
        std_abbr,
        dst_abbr,
        dst,
    })
}

/// The zone `id` names, or `None` when it is not a `SystemV/*` id of the JDK.
pub(super) fn zone(id: &str) -> Option<TimeZone> {
    let spec = spec(id)?;
    TimeZone::tzif(id, &tzif(&spec)).ok()
}

/// Days since 1970-01-01 of a civil date (Howard Hinnant's `days_from_civil`).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The day (since the epoch) of the last Sunday of `month` in `year`.
fn last_sunday(year: i64, month: i64) -> i64 {
    let (ny, nm) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let last = days_from_civil(ny, nm, 1) - 1;
    // 1970-01-01 was a Thursday: day 3 of a week starting on Monday = 0; a Sunday is 6.
    let weekday = (last + 3).rem_euclid(7);
    last - (weekday + 1).rem_euclid(7)
}

fn tzif(spec: &Spec) -> Vec<u8> {
    let mut times: Vec<i64> = Vec::new();
    let mut kinds: Vec<u8> = Vec::new();
    if spec.dst {
        for year in 1900..=2037 {
            let start_day = if year == 1974 {
                days_from_civil(year, 1, 6)
            } else if year == 1975 {
                last_sunday(year, 2)
            } else {
                last_sunday(year, 4)
            };
            let end_day = if year == 1974 {
                last_sunday(year, 11)
            } else {
                last_sunday(year, 10)
            };
            // 02:00 local: standard time at the start, daylight time at the end.
            times.push(start_day * 86_400 + 7_200 - i64::from(spec.std_offset));
            kinds.push(1);
            times.push(end_day * 86_400 + 7_200 - i64::from(spec.std_offset) - 3_600);
            kinds.push(0);
        }
    }
    let mut chars = format!("{}\0", spec.std_abbr).into_bytes();
    let dst_index = chars.len();
    if spec.dst {
        chars.extend_from_slice(spec.dst_abbr.as_bytes());
        chars.push(0);
    }
    let type_count: u32 = if spec.dst { 2 } else { 1 };
    let mut types: Vec<u8> = Vec::new();
    types.extend_from_slice(&spec.std_offset.to_be_bytes());
    types.extend_from_slice(&[0, 0]);
    if spec.dst {
        types.extend_from_slice(&(spec.std_offset + 3_600).to_be_bytes());
        types.extend_from_slice(&[1, u8::try_from(dst_index).unwrap_or(0)]);
    }
    let header = |time_count: usize, type_count: u32, char_count: usize| {
        let mut h = b"TZif2".to_vec();
        h.extend_from_slice(&[0; 15]);
        for n in [
            0_u32,
            0,
            0,
            u32::try_from(time_count).unwrap_or(0),
            type_count,
            u32::try_from(char_count).unwrap_or(0),
        ] {
            h.extend_from_slice(&n.to_be_bytes());
        }
        h
    };
    // The version 1 block is empty but for the first type; readers skip it.
    let mut out = header(0, 1, spec.std_abbr.len() + 1);
    out.extend_from_slice(&spec.std_offset.to_be_bytes());
    out.extend_from_slice(&[0, 0]);
    out.extend_from_slice(spec.std_abbr.as_bytes());
    out.push(0);
    out.extend_from_slice(&header(times.len(), type_count, chars.len()));
    for t in &times {
        out.extend_from_slice(&t.to_be_bytes());
    }
    out.extend_from_slice(&kinds);
    out.extend_from_slice(&types);
    out.extend_from_slice(&chars);
    // The POSIX rule: west of Greenwich is positive; last Sunday of April to last Sunday of October at 02:00.
    let mut footer = format!("\n{}{}", spec.std_abbr, -spec.std_offset / 3600);
    if spec.dst {
        footer.push_str(spec.dst_abbr);
        footer.push_str(",M4.5.0,M10.5.0");
    }
    footer.push('\n');
    out.extend_from_slice(footer.as_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;

    fn offset(id: &str, ts: &str) -> i32 {
        let z = zone(id).unwrap();
        z.to_offset(ts.parse::<Timestamp>().unwrap()).seconds()
    }

    #[test]
    fn last_sundays() {
        // 1974-11-24 and 1975-02-23 are the rows Spark 4.2.0 showed.
        assert_eq!(last_sunday(1974, 11), days_from_civil(1974, 11, 24));
        assert_eq!(last_sunday(1975, 2), days_from_civil(1975, 2, 23));
        assert_eq!(last_sunday(2024, 4), days_from_civil(2024, 4, 28));
    }

    #[test]
    fn rules_match_spark() {
        assert_eq!(offset("SystemV/PST8PDT", "2024-07-01T12:00:00Z"), -25_200);
        assert_eq!(offset("SystemV/PST8PDT", "2024-01-01T12:00:00Z"), -28_800);
        assert_eq!(offset("SystemV/PST8PDT", "2024-03-15T12:00:00Z"), -28_800);
        assert_eq!(offset("SystemV/HST10", "2024-07-01T12:00:00Z"), -36_000);
        assert_eq!(offset("SystemV/PST8PDT", "2300-07-01T12:00:00Z"), -25_200);
        assert_eq!(offset("SystemV/PST8PDT", "1800-07-01T12:00:00Z"), -28_800);
        assert!(zone("SystemV/NOPE").is_none());
    }
}
