// SPDX-License-Identifier: Apache-2.0
//! The late-row policy, the side output and the coordinator tally.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use krishiv_common::error::ErrorClass;
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::{EpochId, WatermarkView};

use super::*;
use crate::late::{EventTimeColumn, late_filter, late_split};

pub(super) fn conf(value: Option<&str>) -> BTreeMap<String, String> {
    value
        .map(|v| BTreeMap::from([("krishiv.stream.lateRows".to_owned(), v.to_owned())]))
        .unwrap_or_default()
}

#[test]
fn auto_depends_on_the_surface_and_an_explicit_value_wins() {
    use LateRowsPolicy::{Drop, SideOutput};
    use QuerySurface::{Pipeline, SparkApi};
    let cases = [
        (None, SparkApi, Drop),
        (None, Pipeline, SideOutput),
        (Some("auto"), SparkApi, Drop),
        (Some("AUTO"), Pipeline, SideOutput),
        (Some("side_output"), SparkApi, SideOutput),
        (Some("Drop"), Pipeline, Drop),
    ];
    for (value, surface, want) in cases {
        assert_eq!(
            LateRowsPolicy::resolve(&conf(value), surface).unwrap(),
            want,
            "{value:?} {surface:?}"
        );
    }
    let err = LateRowsPolicy::resolve(&conf(Some("keep")), QuerySurface::Pipeline).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::KrishivInvalidConfigValue);
}

#[test]
fn the_side_output_table_is_beside_the_target() {
    assert_eq!(side_output_table("db.sales"), "db.sales__late");
}

pub(super) fn ts_batch(times: &[Option<i64>], weights: Weights) -> Batch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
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
    Batch::with_weights(data, weights).unwrap()
}

pub(super) fn ints(batch: &Batch, name: &str) -> Vec<i64> {
    let i = batch.schema().index_of(name).unwrap();
    batch
        .data()
        .column(i)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[test]
fn late_split_returns_the_late_rows_with_their_weights() {
    let view = WatermarkView {
        for_late_events_us: 10,
        for_eviction_us: 10,
    };
    let batch = ts_batch(
        &[Some(5), Some(11), None, Some(10)],
        Weights::Column(Int64Array::from(vec![1, 2, 3, -1])),
    );
    let split = late_split(&batch, view, EventTimeColumn::Timestamp(1)).unwrap();
    assert_eq!(ints(&split.kept, "k"), vec![1, 2]);
    let late = split.late.unwrap();
    assert_eq!(ints(&late, "k"), vec![0, 3]);
    assert_eq!(
        late.weights(),
        &Weights::Column(Int64Array::from(vec![1, -1]))
    );
    assert_eq!(
        late_filter(&batch, view, EventTimeColumn::Timestamp(1))
            .unwrap()
            .dropped,
        2
    );

    let none = late_split(
        &batch,
        WatermarkView::default(),
        EventTimeColumn::Timestamp(1),
    )
    .unwrap();
    assert!(none.late.is_none());
    assert_eq!(none.kept, batch);
}

#[test]
fn side_output_rows_append_epoch_operator_and_watermark() {
    let late = ts_batch(&[Some(1), Some(2)], Weights::Const(1));
    let out = side_output_rows(late, EpochId(7), 3, 10).unwrap();
    let schema = out.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["k", "ts", "_epoch", "_operator", "_watermark_us"]);
    assert_eq!(ints(&out, "k"), vec![0, 1]);
    assert_eq!(ints(&out, "_epoch"), vec![7, 7]);
    assert_eq!(ints(&out, "_operator"), vec![3, 3]);
    assert_eq!(ints(&out, "_watermark_us"), vec![10, 10]);
    assert_eq!(out.weights(), &Weights::Const(1));
}

#[test]
fn side_output_refuses_a_column_it_would_add() {
    let schema = Schema::new(vec![Field::new("_Epoch", DataType::Int64, false)]);
    let err = side_output_schema(&schema).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::ColumnAlreadyExists);

    let late = ts_batch(&[Some(1)], Weights::Const(1));
    let err = side_output_rows(late, EpochId(u64::MAX), 0, 0).unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
}

#[test]
fn the_tally_sums_acks_per_operator_and_alerts_per_epoch() {
    let mut tally = LateRowsTally::new();
    tally.record(EpochId(1), &[(0, 2), (1, 0)]);
    tally.record(EpochId(1), &[(0, 3), (1, 4)]);
    tally.record(EpochId(2), &[(0, 0)]);
    tally.record(EpochId(3), &[(1, 9)]);

    let alert = tally.end_epoch(EpochId(1)).unwrap();
    assert_eq!(alert.per_operator, BTreeMap::from([(0, 5), (1, 4)]));
    assert_eq!(alert.total, 9);
    assert_eq!(tally.end_epoch(EpochId(1)), None, "an epoch ends once");
    assert_eq!(
        tally.end_epoch(EpochId(2)),
        None,
        "nothing dropped, no alert"
    );

    tally.abandon_epoch(EpochId(3));
    assert_eq!(tally.end_epoch(EpochId(3)), None);
    assert_eq!(tally.operator_total(0), 5);
    assert_eq!(tally.operator_total(1), 4);
    assert_eq!(tally.operator_total(2), 0);
    assert_eq!(tally.per_operator(), &BTreeMap::from([(0, 5), (1, 4)]));
    assert_eq!(tally.total(), 9);
}
