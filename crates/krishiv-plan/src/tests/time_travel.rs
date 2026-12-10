// SPDX-License-Identifier: Apache-2.0
//! A read's time-travel clause through analysis (D1 part B): a version stays as written, a
//! constant `TIMESTAMP AS OF` is evaluated to micros (a cast with ANSI off in the session zone)
//! and stays on the resolved scan for the session to refuse; anything that does not fold stays
//! unevaluated. The `timestampAsOf` option text takes the same cast.

use std::collections::BTreeMap;

use krishiv_types::DataType;

use super::analyzer::run;
use super::dsl::{add, c, date, f, int, s};
use crate::analyzer::testing::context;
use crate::analyzer::{MemoryCatalog, ResolutionConf, SessionZone, TableColumn, timestamp_micros};
use crate::{
    Expr, Literal, LogicalPlan, PlanNode, ReadSource, TableVersionSpec, TimeTravel,
    TimeTravelOption,
};

/// 2024-01-01 00:00:00 UTC.
const NEW_YEAR_UTC: i64 = 1_704_067_200_000_000;
const HOUR: i64 = 3_600_000_000;

fn analyzed_travel(travel: TimeTravel, zone: SessionZone) -> Option<TimeTravel> {
    analyzed_travel_ansi(travel, zone, true)
}

fn analyzed_travel_ansi(travel: TimeTravel, zone: SessionZone, ansi: bool) -> Option<TimeTravel> {
    let catalog = MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "t",
        vec![TableColumn::new("a".to_owned(), DataType::Integer, true)],
        None,
    );
    let conf = ResolutionConf {
        session_zone: Some(zone),
        ansi,
        ..ResolutionConf::default()
    };
    let read = LogicalPlan::new(PlanNode::Read(ReadSource::Table {
        time_travel: Some(travel),
        name: vec!["t".to_owned()],
        options: BTreeMap::new(),
    }));
    let analyzed = run(read, &context(catalog, conf)).unwrap();
    let PlanNode::Scan(scan) = &analyzed.plan.root().node else {
        panic!("expected a scan, got {}", analyzed.plan.root());
    };
    let ReadSource::Table { time_travel, .. } = &scan.source else {
        panic!("expected a table scan, got {:?}", scan.source);
    };
    time_travel.clone()
}

fn timestamp(e: Expr) -> TimeTravel {
    TimeTravel::Timestamp(std::sync::Arc::new(e))
}

fn micros(m: i64) -> Option<TimeTravel> {
    Some(TimeTravel::Spec(TableVersionSpec::TimestampMicros(m)))
}

#[test]
fn a_constant_timestamp_folds_in_the_session_zone() {
    let utc = SessionZone::Fixed(0);
    let plus_one = SessionZone::Fixed(3600);
    let text = || timestamp(s("2024-01-01 00:00:00"));
    assert_eq!(analyzed_travel(text(), utc), micros(NEW_YEAR_UTC));
    assert_eq!(
        analyzed_travel(text(), plus_one),
        micros(NEW_YEAR_UTC - HOUR)
    );
    // A text with its own offset ignores the session zone.
    assert_eq!(
        analyzed_travel(timestamp(s("2024-01-01T00:00:00Z")), plus_one),
        micros(NEW_YEAR_UTC)
    );
    // A typed literal and an expression over a date (midnight in the session zone).
    assert_eq!(
        analyzed_travel(
            timestamp(s("2024-01-01 00:00:00").cast(DataType::Timestamp)),
            utc
        ),
        micros(NEW_YEAR_UTC)
    );
    // The peeled cast is applied again in the session zone.
    assert_eq!(
        analyzed_travel(
            timestamp(s("2024-01-01 00:00:00").cast(DataType::Timestamp)),
            plus_one
        ),
        micros(NEW_YEAR_UTC - HOUR)
    );
    // A number is seconds since the epoch (the ANSI cast takes numbers to timestamps).
    assert_eq!(
        analyzed_travel(timestamp(int(1_704_067_200)), plus_one),
        micros(NEW_YEAR_UTC)
    );
    assert_eq!(
        analyzed_travel(
            timestamp(f("date_sub", vec![date("2024-01-02"), int(1)])),
            plus_one
        ),
        micros(NEW_YEAR_UTC - HOUR)
    );
}

#[test]
fn what_does_not_fold_stays_unevaluated() {
    let utc = SessionZone::Fixed(0);
    for e in [
        s("not a timestamp"),
        Literal::Null(Some(DataType::String)).into(),
        // A column: no relation is in scope for the clause.
        c("a"),
        // Types the ANSI cast does not take to a timestamp: Spark's `.INPUT` (the legacy cast would
        // make `true` one microsecond).
        Literal::Boolean(true).into(),
        Literal::Binary(b"2024-01-01".to_vec()).into(),
        // Valid in Spark (`ComputeCurrentTime` makes it constant first), but this folder has no
        // query start: unevaluated, not invalid.
        f("current_timestamp", vec![]),
    ] {
        let travel = timestamp(e);
        assert_eq!(
            analyzed_travel(travel.clone(), utc),
            Some(travel.clone()),
            "{travel:?}"
        );
    }
    for travel in [
        TimeTravel::Spec(TableVersionSpec::Version("5".to_owned())),
        TimeTravel::Unlowered,
    ] {
        assert_eq!(analyzed_travel(travel.clone(), utc), Some(travel));
    }
}

#[test]
fn reader_options_map_to_the_same_spec() {
    let options =
        |pairs: &[(&str, &str)]| -> BTreeMap<String, krishiv_common::secret::OptionValue> {
            pairs
                .iter()
                .map(|(k, v)| {
                    (
                        (*k).to_owned(),
                        krishiv_common::secret::OptionValue::Plain((*v).to_owned()),
                    )
                })
                .collect()
        };
    let utc = |t: &str| timestamp_micros(t, Some(SessionZone::Fixed(0)));
    let spec = |o: &[(&str, &str)]| TableVersionSpec::from_reader_options(&options(o), utc);
    assert_eq!(spec(&[]), None);
    assert_eq!(spec(&[("path", "/x")]), None);
    assert_eq!(
        spec(&[("versionAsOf", "5")]),
        Some(TimeTravelOption::Spec(TableVersionSpec::Version(
            "5".to_owned()
        )))
    );
    assert_eq!(
        spec(&[("TIMESTAMPASOF", "2024-01-01 00:00:00")]),
        Some(TimeTravelOption::Spec(TableVersionSpec::TimestampMicros(
            NEW_YEAR_UTC
        )))
    );
    assert_eq!(
        spec(&[("timestampAsOf", "yesterday-ish")]),
        Some(TimeTravelOption::InvalidTimestamp(
            "yesterday-ish".to_owned()
        ))
    );
    assert_eq!(
        spec(&[("versionAsOf", "5"), ("timestampAsOf", "2024-01-01")]),
        Some(TimeTravelOption::Both)
    );
    assert_eq!(
        timestamp_micros("2024-01-01 00:00:00", Some(SessionZone::Fixed(3600))),
        Some(NEW_YEAR_UTC - HOUR)
    );
    assert_eq!(
        timestamp_micros("2024-01-01 00:00:00", None),
        Some(NEW_YEAR_UTC)
    );
}

#[test]
fn the_expression_folds_under_the_session_ansi_mode() {
    let utc = SessionZone::Fixed(0);
    let overflow = || timestamp(add(int(i32::MAX), int(1)));
    // ANSI on: `ARITHMETIC_OVERFLOW` in Spark; the fold fails, so the clause stays unevaluated.
    assert_eq!(
        analyzed_travel_ansi(overflow(), utc, true),
        Some(overflow())
    );
    // ANSI off: the sum wraps and the outer cast takes it.
    assert_eq!(
        analyzed_travel_ansi(overflow(), utc, false),
        micros(i64::from(i32::MIN) * 1_000_000)
    );
}
