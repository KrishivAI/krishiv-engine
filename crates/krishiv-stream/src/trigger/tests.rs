// SPDX-License-Identifier: Apache-2.0
//! S4 §1: Spark's trigger surface and the profile it maps to.

use std::collections::BTreeMap;
use std::time::Duration;

use krishiv_types::stream::ProfileKind;

use super::*;

const FLOOR: Duration = Duration::from_millis(100);

#[test]
fn no_trigger_is_processing_time_zero_as_in_spark() {
    assert_eq!(
        StreamTrigger::default(),
        StreamTrigger::ProcessingTime { interval_ms: 0 }
    );
    let p = Profile::of_trigger(StreamTrigger::default(), FLOOR);
    assert_eq!(
        p,
        Profile::EpochBatched {
            interval: Duration::ZERO
        }
    );
    assert_eq!(p.kind(), ProfileKind::EpochBatched);
}

#[test]
fn each_trigger_maps_to_its_profile() {
    let pt = Profile::of_trigger(
        StreamTrigger::ProcessingTime {
            interval_ms: 10_000,
        },
        FLOOR,
    );
    assert_eq!(
        pt,
        Profile::EpochBatched {
            interval: Duration::from_secs(10)
        }
    );
    assert_eq!(
        Profile::of_trigger(StreamTrigger::Once, FLOOR),
        Profile::Triggered(TriggeredKind::Once)
    );
    let an = Profile::of_trigger(StreamTrigger::AvailableNow, FLOOR);
    assert_eq!(an, Profile::Triggered(TriggeredKind::AvailableNow));
    assert_eq!(an.kind(), ProfileKind::Triggered);
    let rt = Profile::of_trigger(
        StreamTrigger::RealTime {
            batch_duration_ms: 5000,
        },
        FLOOR,
    );
    assert_eq!(
        rt,
        Profile::Continuous {
            epoch_interval: Duration::from_secs(5),
            checkpoint_interval: Duration::from_secs(5),
            spark: ContinuousParity::RealTime,
        }
    );
    assert_eq!(rt.kind(), ProfileKind::Continuous);
    let legacy = Profile::of_trigger(StreamTrigger::Continuous { interval_ms: 1000 }, FLOOR);
    assert_eq!(
        legacy,
        Profile::Continuous {
            epoch_interval: Duration::from_secs(1),
            checkpoint_interval: Duration::from_secs(1),
            spark: ContinuousParity::LegacyContinuous,
        }
    );
}

/// Spark's `Continuous(0)` ticks "as fast as possible"; an epoch is at least one barrier round
/// trip, so the floor is `krishiv.stream.epochInterval` (S4 §4, documented).
#[test]
fn legacy_continuous_zero_takes_the_epoch_interval_floor() {
    let p = Profile::of_trigger(StreamTrigger::Continuous { interval_ms: 0 }, FLOOR);
    assert_eq!(
        p,
        Profile::Continuous {
            epoch_interval: FLOOR,
            checkpoint_interval: FLOOR,
            spark: ContinuousParity::LegacyContinuous,
        }
    );
}

/// GOLD-S `1.realTime_argument` (Spark 4.2.0): 0 and negatives fail at `trigger()` with the
/// "should not be negative" text, even for 0; a positive duration is accepted there.
#[test]
fn real_time_refuses_a_duration_that_is_not_positive_with_sparks_text() {
    for bad in [0, -1, -1000] {
        let e = StreamTrigger::real_time(bad)
            .map(|_| ())
            .map_err(|e| e.to_string());
        let text = e.err().unwrap_or_default();
        assert_eq!(
            text,
            "[KRISHIV_STREAM_REAL_TIME_BATCH_DURATION] requirement failed: the batch duration \
             should not be negative SQLSTATE: 22023",
            "{bad}"
        );
    }
    assert_eq!(
        StreamTrigger::real_time(4999).ok(),
        Some(StreamTrigger::RealTime {
            batch_duration_ms: 4999
        })
    );
}

/// GOLD-S `1.realTime_4999ms_at_start`: 4999 ms is accepted by `trigger()` and refused by
/// `start()` with Spark's class and text; the minimum itself is accepted; other triggers pass.
#[test]
fn start_refuses_a_real_time_duration_below_the_minimum() {
    let none = BTreeMap::new();
    let e = StreamTrigger::RealTime {
        batch_duration_ms: 4999,
    }
    .check_at_start(&none)
    .map_err(|e| e.to_string());
    assert_eq!(
        e.err().as_deref(),
        Some(
            "[INVALID_STREAMING_REAL_TIME_MODE_TRIGGER_INTERVAL] The real-time trigger interval is \
             set to 4999 ms. This is less than the 5000 ms minimum specified by \
             spark.sql.streaming.realTimeMode.minBatchDuration. SQLSTATE: 22023"
        )
    );
    assert!(
        StreamTrigger::RealTime {
            batch_duration_ms: 5000
        }
        .check_at_start(&none)
        .is_ok()
    );
    let lower = BTreeMap::from([(
        "spark.sql.streaming.realTimeMode.minBatchDuration".to_owned(),
        "1s".to_owned(),
    )]);
    assert!(
        StreamTrigger::RealTime {
            batch_duration_ms: 1000
        }
        .check_at_start(&lower)
        .is_ok()
    );
    assert!(StreamTrigger::Once.check_at_start(&none).is_ok());
}

/// Spark's `timeConf` takes a negative minimum (`JavaUtils.timeStringAs`; the conf has no check), so
/// every positive duration passes; it is not the default of 5000 ms.
#[test]
fn a_negative_minimum_batch_duration_refuses_nothing() {
    let one = StreamTrigger::RealTime {
        batch_duration_ms: 1,
    };
    let minimum = |v: &str| {
        BTreeMap::from([(
            "spark.sql.streaming.realTimeMode.minBatchDuration".to_owned(),
            v.to_owned(),
        )])
    };
    assert!(one.check_at_start(&minimum("-1ms")).is_ok());
    assert!(one.check_at_start(&minimum("2ms")).is_err());
    assert!(one.check_at_start(&minimum("junk")).is_err());
}

#[test]
fn spark_time_reads_sparks_units() {
    assert_eq!(spark_time("5000"), Some(Duration::from_millis(5000)));
    assert_eq!(spark_time("5000ms"), Some(Duration::from_millis(5000)));
    assert_eq!(spark_time(" 5s "), Some(Duration::from_secs(5)));
    assert_eq!(spark_time("2min"), Some(Duration::from_secs(120)));
    assert_eq!(spark_time("1h"), Some(Duration::from_secs(3600)));
    // Whole milliseconds, truncated.
    assert_eq!(spark_time("250us"), Some(Duration::ZERO));
    assert_eq!(spark_time("1000us"), Some(Duration::from_millis(1)));
    assert_eq!(spark_time("1500us"), Some(Duration::from_millis(1)));
    assert_eq!(spark_time_ms("-1500us"), Some(-1));
    assert_eq!(spark_time_ms("-2s"), Some(-2_000));
    assert_eq!(spark_time("-1ms"), None);
    assert_eq!(spark_time("-"), None);
    assert_eq!(spark_time("--1"), None);
    assert_eq!(spark_time("+1"), None);
    assert_eq!(spark_time("five"), None);
    assert_eq!(spark_time("5 weeks"), None);
    assert_eq!(spark_time("5 s"), None);
}

#[test]
fn an_interval_text_is_milliseconds_with_days_of_24_hours() {
    for (text, ms) in [
        ("10 seconds", 10_000),
        ("interval 2 minutes", 120_000),
        ("1.5 seconds", 1_500),
        ("1 day 2 hours", 93_600_000),
        ("1999 microseconds", 1),
        ("-1 second", -1_000),
    ] {
        assert_eq!(
            StreamTrigger::parse_interval_ms(text).ok(),
            Some(ms),
            "{text}"
        );
    }
}

/// `trigger-processing-time-month` and `-unparsable` of the streaming error goldens (Spark 4.2.0 run).
#[test]
fn an_interval_with_months_or_no_interval_is_refused_as_in_spark() {
    let class = |text| {
        StreamTrigger::parse_interval_ms(text)
            .err()
            .map(|e| e.error_class().name().to_owned())
    };
    assert_eq!(class("1 month").as_deref(), Some("_LEGACY_ERROR_TEMP_3262"));
    assert_eq!(class("1 year").as_deref(), Some("_LEGACY_ERROR_TEMP_3262"));
    assert_eq!(
        class("abc").as_deref(),
        Some("INVALID_INTERVAL_FORMAT.UNRECOGNIZED_NUMBER")
    );
    let message = StreamTrigger::parse_interval_ms("1 month")
        .err()
        .map(|e| e.to_string())
        .unwrap_or_default();
    assert!(
        message.contains("Doesn't support month or year interval: 1 month"),
        "{message}"
    );
}
