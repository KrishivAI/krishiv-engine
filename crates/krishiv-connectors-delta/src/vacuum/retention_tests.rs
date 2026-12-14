// SPDX-License-Identifier: Apache-2.0
//! The `RETAIN` rounding, the ignore rule and the safety check against delta-spark's cases
//! (design `0.4-delta-D1.md` §3.1 item 5 table).

use krishiv_common::error::ErrorClass;

use super::retention::{
    DEFAULT_RETENTION_MS, RetentionConf, check, cut_ms, specified_ms, table_ms,
};

const H: i64 = 3_600_000;
const IGNORE: RetentionConf = RetentionConf {
    check: true,
    ignore_window: true,
};
const USE: RetentionConf = RetentionConf {
    check: true,
    ignore_window: false,
};

fn outcome(hours: f64, conf: RetentionConf) -> Result<Option<i64>, ErrorClass> {
    let s = specified_ms(Some(hours), conf);
    check(s, DEFAULT_RETENTION_MS, conf).map_err(|e| e.error_class())?;
    Ok(s)
}

#[test]
fn delta_spark_cases_with_the_window_ignored() {
    assert_eq!(outcome(-1.0, IGNORE), Ok(None));
    assert_eq!(outcome(200.0, IGNORE), Ok(None));
    assert_eq!(outcome(100.0, IGNORE), Ok(None));
    for h in [-0.5, -0.4, 0.0, 0.4] {
        assert_eq!(
            outcome(h, IGNORE),
            Err(ErrorClass::DeltaVacuumRetentionPeriodTooShort),
            "{h}"
        );
    }
    assert_eq!(specified_ms(None, IGNORE), None);
}

#[test]
fn delta_spark_cases_with_the_window_used() {
    assert_eq!(
        outcome(-1.0, USE),
        Err(ErrorClass::DeltaVacuumRetentionPeriodNegative)
    );
    // `math.round(-0.6)` is -1.
    assert_eq!(
        outcome(-0.6, USE),
        Err(ErrorClass::DeltaVacuumRetentionPeriodNegative)
    );
    assert_eq!(outcome(200.0, USE), Ok(Some(200 * H)));
    assert_eq!(outcome(168.0, USE), Ok(Some(168 * H)));
    assert_eq!(outcome(167.5, USE), Ok(Some(168 * H)));
    assert_eq!(
        outcome(100.0, USE),
        Err(ErrorClass::DeltaVacuumRetentionPeriodTooShort)
    );
}

#[test]
fn the_check_off_lets_a_short_window_through_but_not_a_negative_one() {
    let off = RetentionConf {
        check: false,
        ignore_window: false,
    };
    assert_eq!(outcome(0.0, off), Ok(Some(0)));
    assert_eq!(outcome(1.0, off), Ok(Some(H)));
    assert_eq!(
        outcome(-2.0, off),
        Err(ErrorClass::DeltaVacuumRetentionPeriodNegative)
    );
}

#[test]
fn too_short_names_the_table_hours_rounded_up() {
    let e = check(Some(0), 90 * 60_000, USE).unwrap_err();
    assert!(e.to_string().contains("at least 2 hours"), "{e}");
    let e = check(Some(0), DEFAULT_RETENTION_MS, USE).unwrap_err();
    assert!(e.to_string().contains("at least 168 hours"), "{e}");
}

#[test]
fn rounding_is_java_half_up_and_saturates() {
    let ms = |h| specified_ms(Some(h), USE);
    assert_eq!(ms(0.5), Some(H));
    assert_eq!(ms(-0.5), Some(0));
    assert_eq!(ms(2.4999), Some(2 * H));
    assert_eq!(ms(f64::NAN), Some(0));
    assert_eq!(ms(f64::INFINITY), Some(i64::MAX));
    assert_eq!(ms(f64::NEG_INFINITY), Some(i64::MIN));
    assert_eq!(ms(1e300), Some(i64::MAX));
}

#[test]
fn the_cut_is_now_less_the_window() {
    assert_eq!(cut_ms(10 * H, None, 3 * H), 7 * H);
    assert_eq!(cut_ms(10 * H, Some(0), 3 * H), 10 * H);
    assert_eq!(cut_ms(0, Some(i64::MAX), 0), -i64::MAX);
}

#[test]
fn the_table_property_is_read_by_delta_sparks_rule() {
    assert_eq!(table_ms(None).unwrap(), DEFAULT_RETENTION_MS);
    for (text, hours) in [
        ("interval 1 week", 168),
        ("interval 30 days", 720),
        // The kernel reads none of these.
        ("30 days", 720),
        ("INTERVAL 30 DAYS", 720),
        ("  Interval 30 Days ", 720),
        // The kernel stops after the first unit.
        ("interval 1 week 12 hours", 180),
        ("2 days 3 hours", 51),
        ("0 hours", 0),
    ] {
        assert_eq!(table_ms(Some(text)).unwrap(), hours * H, "{text}");
    }
    assert_eq!(table_ms(Some("interval 1500 microseconds")).unwrap(), 1);
    for text in ["", "interval", "a week", "30", "30 fortnights"] {
        let err = table_ms(Some(text)).unwrap_err();
        assert!(
            err.error_class()
                .name()
                .starts_with("INVALID_INTERVAL_FORMAT"),
            "{text}: {err}"
        );
    }
    for text in ["1 month", "interval 1 month 3 days", "-3 days"] {
        let err = table_ms(Some(text)).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{text}"
        );
    }
}
