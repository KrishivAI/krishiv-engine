// SPDX-License-Identifier: Apache-2.0
//! Unit checks of datetime patterns; the Spark differential is
//! `krishiv-testkit/tests/datetime_pattern_differential.rs`.

use super::*;
use krishiv_common::error::ErrorClass;

use crate::cast::FixedOffset;

fn utc() -> Zone<'static> {
    Zone {
        id: "UTC",
        rules: &FixedOffset(0),
    }
}

#[test]
fn spark_write_defaults_round_trip() {
    let p = DateTimePattern::new("yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX", Purpose::Format).unwrap();
    let r = DateTimePattern::new("yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX", Purpose::Parse).unwrap();
    for m in [0, 1_577_934_245_123_456, -62_135_596_800_000_001] {
        let s = p.format_timestamp(m, utc()).unwrap();
        assert_eq!(
            r.parse_timestamp(&s, &FixedOffset(0)).unwrap(),
            Some(m),
            "{s}"
        );
    }
    assert!(p.has_zone() && p.has_time());
}

#[test]
fn dates_and_local_values() {
    let p = DateTimePattern::new("yyyy-MM-dd", Purpose::Format).unwrap();
    assert_eq!(p.format_date(18_263).unwrap(), "2020-01-02");
    assert!(!p.has_time() && !p.has_zone());
    let t = DateTimePattern::new("HH:mm", Purpose::Format).unwrap();
    assert_eq!(
        t.format_date(0).unwrap_err().error_class(),
        ErrorClass::KrishivUnsupportedFeature
    );
    let z = DateTimePattern::new("yyyy XXX", Purpose::Format).unwrap();
    assert!(z.format_local(0).is_err());
    let opt = DateTimePattern::new("yyyy[ HH]", Purpose::Format).unwrap();
    assert_eq!(opt.format_date(0).unwrap(), "1970");
    let r = DateTimePattern::new("yyyy-MM-dd HH:mm XXX", Purpose::Parse).unwrap();
    assert_eq!(
        r.parse_local("1970-01-01 01:00 +01:00", false).unwrap(),
        None
    );
    assert_eq!(
        r.parse_local("1970-01-01 01:00 +01:00", true).unwrap(),
        Some(3_600_000_000)
    );
    assert_eq!(r.parse_date("1970-01-02 01:00 Z").unwrap(), Some(1));
    assert_eq!(r.parse_date("1970-01-02").unwrap(), None);
    assert_eq!(r.pattern(), "yyyy-MM-dd HH:mm XXX");
}

#[test]
fn region_zones_resolve_against_the_bundled_database() {
    let p = DateTimePattern::new("yyyy VV", Purpose::Parse).unwrap();
    // Midnight in Los Angeles (UTC-08:00 in January) is 08:00 UTC.
    assert_eq!(
        p.parse_timestamp("2020 America/Los_Angeles", &FixedOffset(0))
            .unwrap(),
        Some(18_262 * 86_400_000_000 + 8 * 3_600_000_000)
    );
    assert_eq!(
        p.parse_local("2020 America/Los_Angeles", true).unwrap(),
        Some(18_262 * 86_400_000_000)
    );
    assert_eq!(
        p.parse_date("2020 America/Los_Angeles").unwrap(),
        Some(18_262)
    );
    // Unknown ids read as no timestamp, as in Spark's lenient readers.
    assert_eq!(
        p.parse_timestamp("2020 Foo/Bar", &FixedOffset(0)).unwrap(),
        None
    );
    assert_eq!(p.parse_local("2020 Foo/Bar", true).unwrap(), None);
    assert_eq!(p.parse_date("2020 Foo/Bar").unwrap(), None);
    assert_eq!(p.parse_local("2020 Foo/Bar", false).unwrap(), None);
    let f = DateTimePattern::new("z", Purpose::Format).unwrap();
    let la = Zone {
        id: "America/Los_Angeles",
        rules: &FixedOffset(-28_800),
    };
    assert_eq!(f.format_timestamp(0, la).unwrap(), "PST");
    assert!(DateTimePattern::new("v", Purpose::Format).is_err());
}

#[test]
fn fixed_zone_ids() {
    for (id, want) in [
        ("UTC", Some(0)),
        ("Etc/UTC", Some(0)),
        ("+05:30", Some(19_800)),
        ("-8", Some(-28_800)),
        ("UTC+01:00", Some(3600)),
        ("GMT-0530", Some(-19_800)),
        ("+05:30:15", Some(19_815)),
        ("+053015", Some(19_815)),
        ("+19", None),
        ("America/Los_Angeles", None),
        ("+5:3", None),
        ("+1é:0", None),
        ("+0é00", None),
    ] {
        assert_eq!(fixed_zone_offset(id), want, "{id}");
    }
}

fn fmt(pattern: &str, micros: i64, id: &str, offset: i32) -> String {
    DateTimePattern::new(pattern, Purpose::Format)
        .unwrap()
        .format_timestamp(
            micros,
            Zone {
                id,
                rules: &FixedOffset(offset),
            },
        )
        .unwrap()
}

#[test]
fn offsets_with_seconds_and_names() {
    let off = 19_815; // +05:30:15
    assert_eq!(fmt("XXXXX", 0, "+05:30:15", off), "+05:30:15");
    assert_eq!(fmt("XXXX", 0, "+05:30:15", off), "+053015");
    assert_eq!(fmt("OOOO", 0, "+05:30:15", off), "GMT+05:30:15");
    assert_eq!(fmt("O", 0, "+05:30:15", off), "GMT+5:30:15");
    assert_eq!(fmt("O", 0, "-05:00", -18_000), "GMT-5");
    assert_eq!(fmt("z", 0, "+05:30:15", off), "+05:30:15");
    assert_eq!(fmt("zzzz", 0, "GMT", 0), "Greenwich Mean Time");
    assert_eq!(fmt("z", 0, "Z", 0), "Z");
    assert_eq!(fmt("VV", 0, "Z", 0), "Z");
}

#[test]
fn dates_reject_time_fields() {
    for p in ["SSS", "a", "hh"] {
        let p = DateTimePattern::new(p, Purpose::Format).unwrap();
        assert!(p.format_date(0).is_err());
    }
    let p = DateTimePattern::new("yyyy[ a][ SSS]", Purpose::Format).unwrap();
    assert!(p.has_time() && !p.has_zone());
    assert_eq!(p.format_date(0).unwrap(), "1970");
    let z = DateTimePattern::new("yyyy[ XXX]", Purpose::Format).unwrap();
    assert!(z.has_zone() && !z.has_time());
}

fn parse(pattern: &str, s: &str) -> Option<i64> {
    DateTimePattern::new(pattern, Purpose::Parse)
        .unwrap()
        .parse_timestamp(s, &FixedOffset(0))
        .unwrap()
}

#[test]
fn parse_edge_cases() {
    const H: i64 = 3_600_000_000;
    // Localized offsets with seconds; a full offset needs `HH:MM`.
    assert_eq!(parse("O", "GMT+5:30:15"), Some(-19_815_000_000));
    assert_eq!(parse("O", "GMT+10"), Some(-10 * H));
    assert_eq!(parse("OOOO", "GMT+05:30:15"), Some(-19_815_000_000));
    assert_eq!(parse("OOOO", "GMT+0530"), None);
    assert_eq!(parse("OOOO", "GMT+24:00"), None);
    // java.time (and so Spark 4.2: CANNOT_PARSE_TIMESTAMP) rejects offsets
    // beyond +-18:00; the bound itself is fine.
    assert_eq!(parse("O", "GMT+20"), None);
    assert_eq!(parse("OOOO", "GMT+19:00"), None);
    assert_eq!(parse("OOOO", "GMT+18:01"), None);
    assert_eq!(parse("OOOO", "GMT+18:00"), Some(-18 * H));
    assert_eq!(parse("O", "GMT+18"), Some(-18 * H));
    // Zone ids: GMT0, UT prefixes; zone names.
    assert_eq!(parse("VV", "GMT0"), Some(0));
    assert_eq!(parse("VV", "GMT+01:00"), Some(-H));
    assert_eq!(parse("VV", "UT-01:00"), Some(H));
    assert_eq!(parse("VV", "UTC"), Some(0));
    assert_eq!(parse("VV", "+1"), None);
    assert_eq!(parse("z", "Greenwich Mean Time"), Some(0));
    // A field or zone read twice must agree.
    assert_eq!(parse("HH HH", "01 01"), Some(H));
    assert_eq!(parse("HH HH", "01 02"), None);
    assert_eq!(parse("XXX XXX", "+01:00 +02:00"), None);
    // Hours that contradict AM/PM.
    assert_eq!(parse("HH a", "13 AM"), None);
    assert_eq!(parse("HH a", "13 PM"), Some(13 * H));
    assert_eq!(parse("HH K", "13 2"), None);
    assert_eq!(parse("HH K", "13 1"), Some(13 * H));
    // Full era names; a reduced year after a variable-width field.
    assert_eq!(parse("GGGG y", "Before Christ 1"), parse("yyyy", "0000"));
    assert_eq!(parse("Dyy", "120"), parse("yyyy", "2020"));
    // Quoted literals with doubled quotes.
    assert_eq!(parse("'it''s' yyyy", "it's 2020"), parse("yyyy", "2020"));
}

#[test]
fn legacy_formatter_decides_the_error_class() {
    let class = |p: &str| {
        DateTimePattern::new(p, Purpose::Format)
            .unwrap_err()
            .error_class()
            .name()
    };
    assert_eq!(
        class("'a''b' yyyyyyy"),
        "INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION"
    );
    assert_eq!(
        class("'unterminated VV"),
        "INVALID_DATETIME_PATTERN.WITH_SUGGESTION"
    );
    assert_eq!(class("QQQQQ"), "INVALID_DATETIME_PATTERN.LENGTH");
    assert_eq!(
        class("e"),
        "INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN"
    );
    assert_eq!(class("A"), "INVALID_DATETIME_PATTERN.ILLEGAL_CHARACTER");
    // A week-based letter wins over an earlier unsupported one in the same unquoted run, not in a later run.
    for zone in ["Ae", "America/New_York", "Europe/Paris"] {
        assert_eq!(
            class(zone),
            "INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN"
        );
    }
    for p in ["A''e", "yyyy'e'A", "Asia/Kolkata"] {
        assert_eq!(
            class(p),
            "INVALID_DATETIME_PATTERN.ILLEGAL_CHARACTER",
            "{p}"
        );
    }
    assert_eq!(
        class("yyyy-MM ]"),
        "INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION"
    );
}

proptest::proptest! {
    // No failure persistence: it needs the working directory (not under Miri).
    #![proptest_config(proptest::prelude::ProptestConfig {
        failure_persistence: None,
        cases: if cfg!(miri) { 4 } else { 256 },
        ..proptest::prelude::ProptestConfig::default()
    })]
    /// Untrusted strings never panic, whatever the pattern.
    #[test]
    fn parsing_never_panics(
        s in "[0-9a-zA-Z+:.\\- 'éÉ/_]{0,24}",
        p in proptest::sample::select(vec![
            "yyyy-MM-dd'T'HH:mm:ss.SSSXXX", "yyyyMMdd", "Dyy", "G y", "hh a", "O", "OOOO",
            "VV", "z", "XXXXX", "x", "yyyy[-MM[-dd]]", "MMMM d", "y", "kk:mm",
        ]),
    ) {
        let compiled = DateTimePattern::new(p, Purpose::Parse).unwrap();
        let _ = compiled.parse_timestamp(&s, &FixedOffset(3600));
        let _ = compiled.parse_local(&s, false);
        let _ = compiled.parse_date(&s);
        let _ = fixed_zone_offset(&s);
        let _ = DateTimePattern::new(&s, Purpose::Format);
    }
}

#[test]
fn optional_section_keeps_real_errors() {
    // A zone name that is not known must surface instead of the section
    // being dropped.
    let p = DateTimePattern::new("yyyy[ z]", Purpose::Format).unwrap();
    let la = Zone {
        id: "Mars/Olympus_Mons",
        rules: &FixedOffset(-28_800),
    };
    let e = p.format_timestamp(0, la).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    // A field the value lacks still skips the section.
    assert_eq!(p.format_date(0).unwrap(), "1970");
    assert_eq!(p.format_local(0).unwrap(), "1970");
    assert_eq!(p.format_timestamp(0, utc()).unwrap(), "1970 UTC");
}

#[test]
fn every_date_formats() {
    // Past year 294247 the microsecond form overflows i64.
    let p = DateTimePattern::new("yyyy-MM-dd", Purpose::Format).unwrap();
    assert_eq!(p.format_date(i32::MAX).unwrap(), "+5881580-07-11");
    assert_eq!(p.format_date(i32::MIN).unwrap(), "-5877641-06-23");
    assert_eq!(p.format_date(106_751_992).unwrap(), "+294247-01-11");
}

#[test]
fn long_adjacent_numbers_do_not_overflow() {
    // 49 digits reserved for the first field would overflow an i128.
    let pattern = format!("y{}", "ddHHmmss".repeat(6));
    let p = DateTimePattern::new(&pattern, Purpose::Parse).unwrap();
    assert_eq!(p.parse_local(&"1".repeat(60), false).unwrap(), None);
}

#[test]
fn region_zone_names_follow_daylight_time() {
    let short = DateTimePattern::new("z", Purpose::Format).unwrap();
    let full = DateTimePattern::new("zzzz", Purpose::Format).unwrap();
    let berlin = |micros: i64, offset: i32| {
        let zone = Zone {
            id: "Europe/Berlin",
            rules: &FixedOffset(offset),
        };
        (
            short.format_timestamp(micros, zone).unwrap(),
            full.format_timestamp(micros, zone).unwrap(),
        )
    };
    // 2024-01-15 and 2024-07-15, noon UTC.
    assert_eq!(
        berlin(1_705_320_000_000_000, 3600),
        ("CET".into(), "Central European Standard Time".into())
    );
    assert_eq!(
        berlin(1_721_044_800_000_000, 7200),
        ("CEST".into(), "Central European Summer Time".into())
    );
}

#[test]
fn region_zone_names_use_historical_and_out_of_range_daylight_time() {
    let full = DateTimePattern::new("zzzz", Purpose::Format).unwrap();
    let name = |id, micros: i64, offset: i32| {
        let zone = Zone {
            id,
            rules: &FixedOffset(offset),
        };
        full.format_timestamp(micros, zone).unwrap()
    };
    // Shanghai observed daylight time in 1990 only; Berlin past year 9999 repeats its rules.
    assert_eq!(
        name("Asia/Shanghai", 648_043_200_000_000, 32400),
        "China Daylight Time"
    );
    assert_eq!(
        name("Europe/Berlin", 1_010_786_126_400_000_000, 7200),
        "Central European Summer Time"
    );
    // Java calls Windhoek's +02:00 daylight time from March 1990 (1991-07-15T12:00Z), standard before.
    assert_eq!(
        name("Africa/Windhoek", 679_579_200_000_000, 7200),
        "Western African Time"
    );
    assert_eq!(
        name("Africa/Windhoek", 15_000_000_000_000, 7200),
        "Central Africa Time"
    );
}

#[test]
fn every_field_prints_its_value_at_the_edges() {
    // (micros, expected `D Q F` / `H k K h a` / `MMM MMMM EEE EEEE` / `u yyyy`)
    let cases: [(i64, &str, &str, &str); 5] = [
        // 2020-03-05 13:07:09.123456, a Thursday.
        (
            1_583_413_629_123_456,
            "65 1 1 | 13 13 1 1 PM 7 9 | Mar March Thu Thursday",
            "|",
            "2020",
        ),
        // 2021-11-30 00:07:09, a Tuesday.
        (
            1_638_230_829_000_000,
            "334 4 5 | 0 24 0 12 AM 7 9 | Nov November Tue Tuesday",
            "|",
            "2021",
        ),
        // 2021-12-31 12:00:00, a Friday.
        (
            1_640_952_000_000_000,
            "365 4 5 | 12 12 0 12 PM 0 0 | Dec December Fri Friday",
            "|",
            "2021",
        ),
        // 2021-12-31 23:59:59.
        (
            1_640_995_199_000_000,
            "365 4 5 | 23 23 11 11 PM 59 59 | Dec December Fri Friday",
            "|",
            "2021",
        ),
        // 2020-01-05 00:00:00, a Sunday.
        (
            1_578_182_400_000_000,
            "5 1 1 | 0 24 0 12 AM 0 0 | Jan January Sun Sunday",
            "|",
            "2020",
        ),
    ];
    for (micros, want, _, year) in cases {
        let got = fmt(
            "D Q F | H k K h a m s | MMM MMMM EEE EEEE",
            micros,
            "UTC",
            0,
        );
        assert_eq!(got, want, "{micros}");
        assert_eq!(fmt("yyyy", micros, "UTC", 0), year);
    }
    // Quarter and day names in full, the day of year padded.
    assert_eq!(
        fmt("QQQ QQQQ DDD", 1_638_230_829_000_000, "UTC", 0),
        "Q4 4th quarter 334"
    );
    assert_eq!(fmt("DDD", 1_578_182_400_000_000, "UTC", 0), "005");
    // The year of era counts back from 1 BC (year 0 is 1 BC, year -1 is 2 BC).
    let y0 = -62_167_219_200_000_000; // 0000-01-01 00:00:00 -> year 0
    assert_eq!(fmt("G yyyy", y0, "UTC", 0), "BC 0001");
    assert_eq!(
        fmt("GGGG yyyy", y0 - 365 * 86_400_000_000, "UTC", 0),
        "Before Christ 0002"
    );
    assert_eq!(fmt("G yyyy", 0, "UTC", 0), "AD 1970");
}

#[test]
fn offsets_print_only_the_parts_the_style_asks_for() {
    assert_eq!(fmt("X", 0, "+05:00", 18_000), "+05");
    assert_eq!(fmt("X", 0, "+05:30", 19_800), "+0530");
    assert_eq!(fmt("XX", 0, "+05:00", 18_000), "+0500");
    assert_eq!(fmt("XXX", 0, "+05:30", 19_800), "+05:30");
    assert_eq!(fmt("XXXX", 0, "+05:30", 19_800), "+0530");
    assert_eq!(fmt("XXXX", 0, "+05:30:15", 19_815), "+053015");
    assert_eq!(fmt("XXXXX", 0, "+05:30", 19_800), "+05:30");
    assert_eq!(fmt("XXXXX", 0, "-05:30:15", -19_815), "-05:30:15");
    assert_eq!(fmt("xxx", 0, "+00:00", 0), "+00:00");
    assert_eq!(fmt("XXX", 0, "Z", 0), "Z");
    assert_eq!(fmt("ZZZZZ", 0, "+05:30", 19_800), "+05:30");
}

#[test]
fn utc_and_gmt_zone_names() {
    for id in ["UTC", "Etc/UTC"] {
        assert_eq!(fmt("z", 0, id, 0), "UTC");
        assert_eq!(fmt("zzzz", 0, id, 0), "Coordinated Universal Time");
    }
    assert_eq!(fmt("z", 0, "Etc/GMT", 0), "GMT");
    assert_eq!(fmt("z", 0, "+05:30", 19_800), "+05:30");
    assert_eq!(fmt("z", 0, "-08:00", -28_800), "-08:00");
    assert_eq!(
        fmt("z", 1_705_320_000_000_000, "Europe/Berlin", 3600),
        "CET"
    );
}

#[test]
fn aligned_week_of_month_and_quarter_change_on_the_right_day_and_month() {
    let day = |d: i64| 1_577_836_800_000_000 + (d - 1) * 86_400_000_000; // 2020-01-d
    for (d, want) in [
        (1, 1),
        (6, 1),
        (7, 1),
        (8, 2),
        (14, 2),
        (15, 3),
        (28, 4),
        (29, 5),
    ] {
        assert_eq!(fmt("F", day(d), "UTC", 0), want.to_string(), "day {d}");
    }
    // Quarters change after March, June and September.
    let first_of = |m: i64| {
        let days = [0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335]
            [usize::try_from(m - 1).unwrap()];
        1_577_836_800_000_000 + days * 86_400_000_000
    };
    for m in 1..=12 {
        assert_eq!(
            fmt("Q", first_of(m), "UTC", 0),
            ((m - 1) / 3 + 1).to_string(),
            "month {m}"
        );
    }
}

#[test]
fn localized_offsets_print_minutes_and_seconds_only_when_set() {
    assert_eq!(fmt("O", 0, "+05:30", 19_800), "GMT+5:30");
    assert_eq!(fmt("O", 0, "+05:00", 18_000), "GMT+5");
    assert_eq!(fmt("O", 0, "+00:00:15", 15), "GMT+0:00:15");
    assert_eq!(fmt("OOOO", 0, "+05:30", 19_800), "GMT+05:30");
    assert_eq!(fmt("OOOO", 0, "-08:00", -28_800), "GMT-08:00");
    assert_eq!(fmt("OOOO", 0, "Z", 0), "GMT");
}

/// A `TIME` (nanoseconds since midnight) prints its time fields at full nanosecond precision; a
/// date or zone field outside an optional section has no value (Spark 4.3.0: `DateTimeException`,
/// raised by the caller as `INVALID_PARAMETER_VALUE.PATTERN`); a legacy pattern is refused.
#[test]
fn a_time_of_day_prints_its_time_fields_only() {
    let nanos = 12 * 3_600_000_000_000 + 34 * 60_000_000_000 + 56 * 1_000_000_000 + 123_456_789;
    let time = |p: &str| {
        DateTimePattern::new(p, Purpose::FormatTime)
            .unwrap()
            .format_time_of_day(nanos)
            .unwrap()
    };
    assert_eq!(
        time("HH:mm:ss.SSSSSSSSS").as_deref(),
        Some("12:34:56.123456789")
    );
    assert_eq!(time("h:mm a, k K").as_deref(), Some("12:34 PM, 12 0"));
    assert_eq!(time("HH[ yyyy]").as_deref(), Some("12"));
    for p in ["yyyy HH", "MMM", "EEE", "HH qqq", "D", "HH Z", "HH VV"] {
        assert_eq!(time(p), None, "{p}");
    }
    let legacy = DateTimePattern::new_with("HH", Purpose::Format, true).unwrap();
    assert!(legacy.format_time_of_day(nanos).is_err());
    // A pattern the new formatter rejects is the one class, with no legacy check.
    for p in ["HH YYYY", "HHH", "HH A"] {
        let e = DateTimePattern::new(p, Purpose::FormatTime).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::InvalidDatetimePatternWithSuggestion,
            "{p}"
        );
    }
}

/// `failToParseDateTimeInNewParserError`: the text as `toSQLValue` quotes it, the conf as `toSQLConf`.
#[test]
fn the_new_parser_error_quotes_the_text() {
    let e = parse_by_new_parser(r"it's 1\2");
    assert_eq!(
        e.error_class(),
        ErrorClass::InconsistentBehaviorCrossVersionParseDatetimeByNewParser
    );
    let msg = e.to_string();
    assert!(
        msg.contains(r"Fail to parse 'it\'s 1\\2' in the new parser."),
        "{msg}"
    );
    assert!(
        msg.contains("\"spark.sql.legacy.timeParserPolicy\""),
        "{msg}"
    );
}

fn fmt_date(pattern: &str, days: i32) -> String {
    DateTimePattern::new(pattern, Purpose::Format)
        .unwrap()
        .format_date(days)
        .unwrap()
}

fn fmt_micros(pattern: &str, micros: i64) -> String {
    DateTimePattern::new(pattern, Purpose::Format)
        .unwrap()
        .format_timestamp(micros, utc())
        .unwrap()
}

/// Day of year and day of week count from the January 1 of the date's year.
#[test]
fn day_of_year_and_week_follow_the_calendar() {
    // 2020-01-01 is a Wednesday, 2020-12-31 a Thursday (day 366), 1969-12-31 a Wednesday.
    assert_eq!(fmt_date("yyyy DDD EEE", 18_262), "2020 001 Wed");
    assert_eq!(fmt_date("yyyy DDD EEE", 18_627), "2020 366 Thu");
    assert_eq!(fmt_date("yyyy DDD EEE", -1), "1969 365 Wed");
    assert_eq!(fmt_date("yyyy DDD EEE", 0), "1970 001 Thu");
}

/// Quarter and the aligned week of the month.
#[test]
fn quarter_and_aligned_week_of_month() {
    // 2020-01-01 = day 18262.
    for (days, quarter) in [(18_262, 1), (18_262 + 59, 1), (18_262 + 91, 2), (18_627, 4)] {
        assert_eq!(fmt_date("Q", days), quarter.to_string(), "{days}");
    }
    for (day, week) in [
        (1, 1),
        (7, 1),
        (8, 2),
        (14, 2),
        (15, 3),
        (28, 4),
        (29, 5),
        (31, 5),
    ] {
        assert_eq!(
            fmt_date("F", 18_262 + day - 1),
            week.to_string(),
            "day {day}"
        );
    }
}

/// With an era field, the year counts back from 1 for year 0 and below.
#[test]
fn year_of_era_for_years_before_one() {
    let ad1 = -719_162; // 0001-01-01
    let year = |days: i32| {
        fmt_date("yyyy G", days)
            .split(' ')
            .next()
            .unwrap()
            .to_owned()
    };
    assert_eq!(year(ad1), "0001");
    assert_eq!(year(ad1 - 1), "0001"); // 0000-12-31 is 1 BC
    assert_eq!(year(ad1 - 366), "0001"); // 0000-01-01
    assert_eq!(year(ad1 - 731), "0002"); // -0001-01-01 is 2 BC
    assert_eq!(fmt_date("yyyy", ad1 - 1), "0000");
}

/// Clock hours, am/pm hours and the sub-hour fields.
#[test]
fn hour_variants_and_sub_second_fields() {
    let at = |h: i64, m: i64, s: i64, us: i64| ((h * 60 + m) * 60 + s) * 1_000_000 + us;
    let p = "HH:mm:ss.SSSSSS k h K";
    assert_eq!(
        fmt_micros(p, at(13, 14, 15, 123_456)),
        "13:14:15.123456 13 1 1"
    );
    assert_eq!(fmt_micros(p, at(0, 5, 6, 7)), "00:05:06.000007 24 12 0");
    assert_eq!(fmt_micros(p, at(12, 0, 0, 0)), "12:00:00.000000 12 12 0");
    assert_eq!(
        fmt_micros(p, at(23, 59, 58, 999_999)),
        "23:59:58.999999 23 11 11"
    );
    assert_eq!(fmt_micros(p, at(1, 0, 0, 0)), "01:00:00.000000 1 1 1");
}

/// A zone name reads the saving in force at the instant's own time of day
/// (Berlin springs forward at 01:00 UTC on 2024-03-31).
#[test]
fn zone_name_follows_the_time_of_day_across_a_transition() {
    let short = DateTimePattern::new("z", Purpose::Format).unwrap();
    let at = |secs: i64, offset: i32| {
        let zone = Zone {
            id: "Europe/Berlin",
            rules: &FixedOffset(offset),
        };
        short.format_timestamp(secs * 1_000_000, zone).unwrap()
    };
    assert_eq!(at(1_711_845_000, 3600), "CET"); // 00:30 UTC
    assert_eq!(at(1_711_848_600, 7200), "CEST"); // 01:30 UTC
}
