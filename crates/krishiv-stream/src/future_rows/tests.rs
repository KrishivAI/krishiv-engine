// SPDX-License-Identifier: Apache-2.0
//! The future-row policy, the judge of one batch and the start check.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use krishiv_common::error::ErrorClass;
use krishiv_types::batch::Batch;
use krishiv_types::stream::WatermarkId;

use super::*;
use crate::late::EventTimeColumn;
use crate::sink::Delivery;

const S: i64 = 1_000_000;
/// 2099-01-01T00:00:00Z.
const YEAR_2099: i64 = 4_070_908_800 * S;
/// The epoch's timestamp, 2026-12-25T00:00:00Z.
const NOW: i64 = 1_798_156_800 * S;

fn conf(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

const AHEAD: &str = "krishiv.stream.futureRows.maxAhead";
const ACTION: &str = "krishiv.stream.futureRows.action";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true),
    ]))
}

/// Rows numbered from 0 with these event times.
fn rows(times: &[Option<i64>]) -> Batch {
    let numbers: Int64Array = (0i64..).take(times.len()).map(Some).collect();
    let times = TimestampMicrosecondArray::from(times.to_vec());
    Batch::new(RecordBatch::try_new(schema(), vec![Arc::new(numbers), Arc::new(times)]).unwrap())
}

fn numbers(batch: &Batch) -> Vec<i64> {
    batch
        .data()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}

fn guard(action: Option<FutureRowsAction>) -> EventTimeGuard {
    EventTimeGuard {
        watermark: WatermarkId(4),
        column: EventTimeColumn::Timestamp(1),
        policy: action.map(|action| FutureRowsPolicy {
            max_ahead: Duration::from_secs(60),
            action,
        }),
    }
}

/// On time, at the limit, just past it, none, and in 2099.
fn mixed() -> Batch {
    rows(&[
        Some(NOW - S),
        Some(NOW + 60 * S),
        Some(NOW + 60 * S + 1),
        None,
        Some(YEAR_2099),
    ])
}

#[test]
fn no_limit_means_no_policy_but_a_wrong_action_is_still_refused() {
    assert_eq!(FutureRowsPolicy::resolve(&conf(&[]), None).unwrap(), None);
    let only_action = conf(&[(ACTION, "cap")]);
    assert_eq!(FutureRowsPolicy::resolve(&only_action, None).unwrap(), None);
    let err = FutureRowsPolicy::resolve(&conf(&[(ACTION, "drop")]), None).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivInvalidConfigValue);
}

/// A record says "no limit" by its action alone. One without either conf, as older builds wrote it,
/// says nothing.
#[test]
fn a_record_has_the_policy_of_its_own_run() {
    let mut record = conf(&[(AHEAD, "10m"), (ACTION, "cap"), ("other", "1")]);
    let policy = recorded_policy(&record).unwrap().unwrap().unwrap();
    assert_eq!(policy.max_ahead, Duration::from_secs(600));
    assert_eq!(policy.action, FutureRowsAction::Cap);

    record_policy(&mut record, &conf(&[]));
    assert_eq!(record, conf(&[(ACTION, "ignore"), ("other", "1")]));
    assert_eq!(recorded_policy(&record).unwrap(), Some(None));

    let session = conf(&[(AHEAD, "5m"), (ACTION, "cap")]);
    record_policy(&mut record, &session);
    assert_eq!(
        recorded_policy(&record).unwrap(),
        Some(FutureRowsPolicy::resolve(&session, None).unwrap())
    );
    assert_eq!(recorded_policy(&conf(&[("other", "1")])).unwrap(), None);
}

#[test]
fn the_action_is_ignore_unless_set() {
    for (set, expected) in [
        (None, FutureRowsAction::Ignore),
        (Some("ignore"), FutureRowsAction::Ignore),
        (Some("cap"), FutureRowsAction::Cap),
        (Some("side_output"), FutureRowsAction::SideOutput),
    ] {
        let mut c = conf(&[(AHEAD, "10m")]);
        if let Some(action) = set {
            c.insert(ACTION.to_owned(), action.to_owned());
        }
        assert_eq!(
            FutureRowsPolicy::resolve(&c, None).unwrap(),
            Some(FutureRowsPolicy {
                max_ahead: Duration::from_secs(600),
                action: expected,
            }),
            "{set:?}"
        );
    }
}

#[test]
fn a_continuous_query_takes_no_limit_below_its_longest_epoch() {
    let c = conf(&[(AHEAD, "10s")]);
    let longest = |s| Some(Duration::from_secs(s));
    let err = FutureRowsPolicy::resolve(&c, longest(11)).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivInvalidConfigValue);
    assert!(err.to_string().contains("epochs last up to 11s"), "{err}");
    assert!(
        FutureRowsPolicy::resolve(&c, longest(10))
            .unwrap()
            .is_some()
    );
}

#[test]
fn the_limit_stops_at_the_largest_time() {
    let policy = FutureRowsPolicy {
        max_ahead: Duration::MAX,
        action: FutureRowsAction::Cap,
    };
    assert_eq!(policy.limit_us(NOW), i64::MAX);
}

#[test]
fn without_a_policy_every_time_counts() {
    let judged = guard(None).judge(mixed(), NOW).unwrap();
    assert_eq!(numbers(&judged.rows), [0, 1, 2, 3, 4]);
    assert_eq!((judged.stats.max_us, judged.stats.count), (YEAR_2099, 4));
    assert!(judged.future.is_none());
}

#[test]
fn ignored_rows_stay_in_the_query_and_out_of_the_watermark() {
    let judged = guard(Some(FutureRowsAction::Ignore))
        .judge(mixed(), NOW)
        .unwrap();
    assert_eq!(numbers(&judged.rows), [0, 1, 2, 3, 4]);
    assert_eq!(
        (judged.stats.max_us, judged.stats.count),
        (NOW + 60 * S, 2),
        "a time at the limit counts"
    );
    let future = judged.future.unwrap();
    assert_eq!((future.watermark, future.rows), (WatermarkId(4), 2));
    assert!(future.batch.is_none());
}

#[test]
fn capped_rows_move_the_watermark_to_the_limit_and_keep_their_time() {
    let judged = guard(Some(FutureRowsAction::Cap))
        .judge(rows(&[Some(NOW), Some(YEAR_2099)]), NOW)
        .unwrap();
    assert_eq!((judged.stats.max_us, judged.stats.count), (NOW + 60 * S, 2));
    let times = judged
        .rows
        .data()
        .column(1)
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(times.values().to_vec(), [NOW, YEAR_2099]);
    assert_eq!(judged.future.unwrap().rows, 1);
}

#[test]
fn side_output_takes_only_the_future_rows_out() {
    let judged = guard(Some(FutureRowsAction::SideOutput))
        .judge(mixed(), NOW)
        .unwrap();
    assert_eq!(numbers(&judged.rows), [0, 1, 3], "a null time is no future");
    assert_eq!((judged.stats.max_us, judged.stats.count), (NOW + 60 * S, 2));
    let future = judged.future.unwrap();
    assert_eq!((future.rows, future.limit_us), (2, NOW + 60 * S));
    assert_eq!(numbers(&future.batch.unwrap()), [2, 4]);
}

#[test]
fn a_batch_on_time_is_left_alone() {
    for action in [
        FutureRowsAction::Ignore,
        FutureRowsAction::Cap,
        FutureRowsAction::SideOutput,
    ] {
        let judged = guard(Some(action))
            .judge(rows(&[Some(NOW), None]), NOW)
            .unwrap();
        assert_eq!(numbers(&judged.rows), [0, 1]);
        assert_eq!(judged.stats.count, 1);
        assert!(judged.future.is_none());
    }
}

#[test]
fn a_column_without_event_times_is_an_error() {
    let guard = EventTimeGuard {
        column: EventTimeColumn::Timestamp(0),
        ..guard(None)
    };
    let err = guard.judge(mixed(), NOW).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
}

#[test]
fn the_table_has_the_columns_of_the_query_and_three_more() {
    assert_eq!(future_rows_table("db.clicks"), "db.clicks__future");
    let table = future_rows_schema(&schema()).unwrap();
    let names: Vec<&str> = table.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["v", "ts", "_epoch", "_watermark", "_limit_us"]);
    let clash = Schema::new(vec![Field::new("_limit_us", DataType::Int64, true)]);
    let err = future_rows_schema(&clash).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::ColumnAlreadyExists);
}

#[test]
fn side_output_needs_two_exactly_once_sinks_and_one_schema() {
    use Delivery::{AtLeastOnceBatch, ExactlyOnce, Idempotent};
    let policy = |action| FutureRowsPolicy {
        max_ahead: Duration::from_secs(60),
        action,
    };
    let side = policy(FutureRowsAction::SideOutput);
    let other: SchemaRef = Arc::new(Schema::new(vec![Field::new("w", DataType::Int64, true)]));
    let one = [schema()];
    let two = [schema(), other];
    let check = |main, table, inputs: &[SchemaRef]| {
        check_future_rows(Some(&side), "t", main, table, inputs)
            .map_err(|e| (e.error_class(), e.to_string()))
    };
    assert_eq!(check(ExactlyOnce, Some(ExactlyOnce), &one), Ok(()));
    for (main, table, inputs, says) in [
        (
            AtLeastOnceBatch,
            Some(ExactlyOnce),
            &one[..],
            "exactly-once",
        ),
        (ExactlyOnce, Some(Idempotent), &one[..], "t__future"),
        (ExactlyOnce, None, &one[..], "t__future"),
        (
            ExactlyOnce,
            Some(ExactlyOnce),
            &two[..],
            "different columns",
        ),
    ] {
        let (class, text) = check(main, table, inputs).unwrap_err();
        assert_eq!(class, ErrorClass::KrishivInvalidConfigValue);
        assert!(text.contains(says) && text.contains(ACTION), "{text}");
    }
    for action in [FutureRowsAction::Ignore, FutureRowsAction::Cap] {
        let p = policy(action);
        assert!(check_future_rows(Some(&p), "t", Idempotent, None, &two).is_ok());
    }
    assert!(check_future_rows(None, "t", Idempotent, None, &two).is_ok());
}
