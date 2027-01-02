// SPDX-License-Identifier: Apache-2.0
//! The late-row filter, and its drop counts against Spark 4.2.0's `numRowsDroppedByWatermark`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, Int64Array, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Fields, Schema, TimeUnit};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{WatermarkId, WatermarkView};
use serde_json::Value;

use super::{EventTimeColumn, late_filter};
use crate::ack::EventTimeStats;
use crate::watermark::tests::{delay_ms, parse_ts, stats, watermark_goldens};
use crate::watermark::{WatermarkPolicy, WatermarkTracker};

const SEC: i64 = 1_000_000;
const WINDOW: i64 = 10 * SEC;

fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn ts_batch(times: &[Option<i64>]) -> Batch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("ts", ts_type(), true),
    ]));
    let keys: Vec<i64> = (0..times.len() as i64).collect();
    let data = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(keys)),
            Arc::new(TimestampMicrosecondArray::from(times.to_vec()).with_timezone("UTC")),
        ],
    )
    .unwrap();
    Batch::new(data)
}

fn window_struct(ends: &[Option<i64>], nulls: Option<NullBuffer>) -> StructArray {
    let fields = Fields::from(vec![
        Field::new("start", ts_type(), true),
        Field::new("end", ts_type(), true),
    ]);
    let starts: Vec<Option<i64>> = ends.iter().map(|e| e.map(|e| e - WINDOW)).collect();
    StructArray::new(
        fields,
        vec![
            Arc::new(TimestampMicrosecondArray::from(starts).with_timezone("UTC")) as ArrayRef,
            Arc::new(TimestampMicrosecondArray::from(ends.to_vec()).with_timezone("UTC")),
        ],
        nulls,
    )
}

fn window_batch(window: StructArray) -> Batch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "window",
        window.data_type().clone(),
        true,
    )]));
    Batch::new(RecordBatch::try_new(schema, vec![Arc::new(window)]).unwrap())
}

fn keys(batch: &Batch) -> Vec<i64> {
    batch
        .data()
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[test]
fn rows_at_or_below_the_late_value_are_dropped_and_nulls_kept() {
    let batch = ts_batch(&[
        Some(9 * SEC),
        Some(10 * SEC),
        None,
        Some(10 * SEC + 1),
        Some(-5),
    ]);
    let view = WatermarkView {
        for_late_events_us: 10 * SEC,
        for_eviction_us: 20 * SEC,
    };
    let out = late_filter(&batch, view, EventTimeColumn::Timestamp(1)).unwrap();
    assert_eq!(out.dropped, 3);
    assert_eq!(keys(&out.kept), vec![2, 3]);
}

#[test]
fn nothing_late_returns_the_input() {
    let batch = ts_batch(&[Some(SEC), None]);
    let out = late_filter(
        &batch,
        WatermarkView::both(0),
        EventTimeColumn::Timestamp(1),
    )
    .unwrap();
    assert_eq!(out.dropped, 0);
    assert_eq!(out.kept.data(), batch.data());
}

#[test]
fn a_time_zone_free_timestamp_is_filtered_too() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "ts",
        DataType::Timestamp(TimeUnit::Microsecond, None),
        false,
    )]));
    let data = RecordBatch::try_new(
        schema,
        vec![Arc::new(TimestampMicrosecondArray::from(vec![1, 2, 3]))],
    )
    .unwrap();
    let out = late_filter(
        &Batch::new(data),
        WatermarkView::both(2),
        EventTimeColumn::Timestamp(0),
    )
    .unwrap();
    assert_eq!(out.dropped, 2);
    let want: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![3]));
    assert_eq!(out.kept.data().column(0), &want);
}

#[test]
fn a_window_is_late_by_its_end_and_a_null_window_is_kept() {
    // Window ends 10 s, 20 s, (null window), 20 s with a null end.
    let window = window_struct(
        &[Some(10 * SEC), Some(20 * SEC), Some(10 * SEC), None],
        Some(NullBuffer::from(vec![true, true, false, true])),
    );
    let out = late_filter(
        &window_batch(window),
        WatermarkView::both(10 * SEC),
        EventTimeColumn::WindowEnd(0),
    )
    .unwrap();
    assert_eq!(out.dropped, 1);
    let want: ArrayRef = Arc::new(window_struct(
        &[Some(20 * SEC), Some(10 * SEC), None],
        Some(NullBuffer::from(vec![true, false, true])),
    ));
    assert_eq!(out.kept.data().column(0), &want);
}

/// The analyzer takes any struct with a timestamp `end`, as Spark does: the field is found by its name everywhere.
#[test]
fn the_end_of_a_window_is_found_by_its_name() {
    let (fields, columns, nulls) =
        window_struct(&[Some(10 * SEC), Some(20 * SEC)], None).into_parts();
    let fields: Fields = [&fields[1], &fields[0]].into_iter().cloned().collect();
    let columns = vec![Arc::clone(&columns[1]), Arc::clone(&columns[0])];
    let batch = window_batch(StructArray::new(fields, columns, nulls));
    let column = EventTimeColumn::WindowEnd(0);
    let out = late_filter(&batch, WatermarkView::both(10 * SEC), column).unwrap();
    assert_eq!(out.dropped, 1);
    let read = crate::columns::event_times(batch.data(), 0, true).unwrap();
    let late = super::event_times(&batch, column).unwrap();
    assert_eq!(read, late.iter().collect::<Vec<_>>());
}

/// Any struct with a timestamp `end` can be the event time, wherever the field is.
#[test]
fn the_end_of_a_struct_is_found_by_its_name() {
    let times = |us: [i64; 2]| {
        Arc::new(TimestampMicrosecondArray::from(us.to_vec()).with_timezone("UTC")) as ArrayRef
    };
    let fields = ["end", "start"].map(|name| Field::new(name, ts_type(), true));
    let turned = StructArray::new(
        Fields::from(fields.to_vec()),
        vec![times([10 * SEC, 30 * SEC]), times([90 * SEC, 0])],
        None,
    );
    let out = late_filter(
        &window_batch(turned),
        WatermarkView::both(20 * SEC),
        EventTimeColumn::WindowEnd(0),
    )
    .unwrap();
    assert_eq!(out.dropped, 1);
    let kept = out.kept.data().column(0).as_struct();
    assert_eq!(kept.column(0), &times([30 * SEC, 0]).slice(0, 1));
}

#[test]
fn weights_follow_the_kept_rows() {
    let batch = ts_batch(&[Some(SEC), Some(3 * SEC), Some(5 * SEC)]);
    let batch = Batch::with_weights(
        batch.data().clone(),
        Weights::Column(Int64Array::from(vec![1, -1, 2])),
    )
    .unwrap();
    let out = late_filter(
        &batch,
        WatermarkView::both(SEC),
        EventTimeColumn::Timestamp(1),
    )
    .unwrap();
    assert_eq!(out.dropped, 1);
    assert_eq!(
        out.kept.weights(),
        &Weights::Column(Int64Array::from(vec![-1, 2]))
    );
}

#[test]
fn a_wrong_column_is_an_internal_error() {
    let batch = ts_batch(&[Some(SEC)]);
    for column in [
        EventTimeColumn::Timestamp(0),
        EventTimeColumn::Timestamp(7),
        EventTimeColumn::WindowEnd(1),
    ] {
        let err = late_filter(&batch, WatermarkView::both(0), column).unwrap_err();
        assert!(err.to_string().contains("event-time column"), "{err}");
    }
    let names = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let data = RecordBatch::try_new(names, vec![Arc::new(StringArray::from(vec!["x"]))]).unwrap();
    let err = late_filter(
        &Batch::new(data),
        WatermarkView::both(0),
        EventTimeColumn::Timestamp(0),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("not a microsecond timestamp"),
        "{err}"
    );
    let one_field = StructArray::new(
        Fields::from(vec![Field::new("start", ts_type(), true)]),
        vec![Arc::new(TimestampMicrosecondArray::from(vec![1]).with_timezone("UTC")) as ArrayRef],
        None,
    );
    let err = late_filter(
        &window_batch(one_field),
        WatermarkView::both(0),
        EventTimeColumn::WindowEnd(0),
    )
    .unwrap_err();
    assert!(err.to_string().contains("without an end"), "{err}");
}

// ---- Spark goldens --------------------------------------------------------------------------

/// The end of the 10-second tumbling window holding `us`.
fn window_end(us: i64) -> i64 {
    us.div_euclid(WINDOW) * WINDOW + WINDOW
}

/// Every scripted run with a stateful operator outside complete mode: each step's data batch
/// filtered with the tracker's late value gives Spark's `numRowsDroppedByWatermark` of the first
/// stateful operator (the innermost: Spark lists it last). Rows reach a window aggregate after
/// partial aggregation, one per window (golden rule 6), and a deduplication one per input row.
#[test]
fn drop_counts_match_spark() {
    for (version, golden) in watermark_goldens() {
        println!("Spark {version}");
        check_drop_counts(&golden);
    }
}

fn check_drop_counts(golden: &Value) {
    let mut checked = BTreeMap::new();
    for run in golden["runs"].as_array().unwrap() {
        let id = run["id"].as_str().unwrap();
        let shape = run["shape"].as_str().unwrap();
        if run["observed"]["kind"] != "steps" || run["mode"] == "complete" || shape == "select_wm" {
            continue;
        }
        let delays: Vec<i64> = if shape == "union_window_count_wm" {
            vec![10_000, 5_000]
        } else {
            vec![delay_ms(
                run["shape_args"]["delay"].as_str().unwrap_or("10 seconds"),
            )]
        };
        let policy = run["conf"]["spark.sql.streaming.multipleWatermarkPolicy"]
            .as_str()
            .map_or(WatermarkPolicy::Min, |p| {
                WatermarkPolicy::from_conf(p).unwrap()
            });
        let ops = || (0..delays.len()).map(|i| (WatermarkId(u32::try_from(i).unwrap()), delays[i]));
        let mut t = WatermarkTracker::new(policy, ops());
        for (n, step) in run["observed"]["steps"]
            .as_array()
            .unwrap()
            .iter()
            .enumerate()
        {
            t = WatermarkTracker::restore(policy, ops(), t.global_us());
            let view = t.next_view();
            let mut epoch: Vec<(WatermarkId, EventTimeStats)> = Vec::new();
            let mut all = Vec::new();
            for (stream, rows) in step["input"].as_array().unwrap().iter().enumerate() {
                let times: Vec<i64> = rows
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|r| parse_ts(r["ts"].as_str().unwrap()))
                    .collect();
                epoch.push((WatermarkId(u32::try_from(stream).unwrap()), stats(&times)));
                all.extend(times);
            }
            let out = if shape == "dedup_wm" {
                let rows: Vec<Option<i64>> = all.iter().copied().map(Some).collect();
                late_filter(&ts_batch(&rows), view, EventTimeColumn::Timestamp(1)).unwrap()
            } else {
                let ends: BTreeSet<i64> = all.iter().map(|t| window_end(*t)).collect();
                let ends: Vec<Option<i64>> = ends.into_iter().map(Some).collect();
                let batch = window_batch(window_struct(&ends, None));
                late_filter(&batch, view, EventTimeColumn::WindowEnd(0)).unwrap()
            };
            let first = &step["batches"][0];
            let spark = first["stateOperators"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()["numRowsDroppedByWatermark"]
                .as_u64()
                .unwrap();
            assert_eq!(out.dropped, spark, "{id} step {n}");
            *checked.entry(id.to_owned()).or_insert(0) += 1;
            t.observe(&epoch).unwrap();
        }
    }
    assert_eq!(checked.len(), 12, "{checked:?}");
}
