// SPDX-License-Identifier: Apache-2.0
//! `FinalizeProject`: the final step over one row's states equals the
//! accumulator's own result; weights other than 1 are refused; a refused
//! reservation keeps nothing; the reservation is empty after a batch.

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use krishiv_types::batch::{Batch, Weights};

use super::{FinalizeCall, FinalizeItem, FinalizeProject};
use crate::aggregate::accumulator::Accumulator;
use crate::aggregate::{AggregateExpr, AggregateFunction};
use crate::error::Result;
use crate::operators::{ProjectItem, ScalarExpr};

/// Input column `0.0` of type `0.1`.
#[derive(Debug)]
struct Col(usize, DataType);

impl ScalarExpr for Col {
    fn data_type(&self) -> DataType {
        self.1.clone()
    }

    fn nullable(&self) -> bool {
        true
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ArrayRef> {
        Ok(Arc::clone(batch.column(self.0)))
    }
}

/// `sum(v)` per key over `rows` (`(group, v)`): the states of each group in
/// group order, and the results the accumulator gives for them.
fn sum_states(
    rows: &[(u32, Option<i64>)],
    groups: u32,
) -> (AggregateExpr, Vec<ArrayRef>, ArrayRef) {
    let raw = AggregateExpr::new(AggregateFunction::Sum, 0, DataType::Int64, "s");
    let mut acc = Accumulator::new(&raw, false).unwrap();
    acc.resize(groups as usize);
    let ids: Vec<u32> = rows.iter().map(|r| r.0).collect();
    let values: ArrayRef = Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.1)));
    acc.update(&ids, &[values], &Weights::Const(1)).unwrap();
    let all: Vec<u32> = (0..groups).collect();
    (
        raw.merging(0),
        acc.state(&all).unwrap(),
        acc.evaluate(&all).unwrap(),
    )
}

/// The finalising projection of `sum` over `states`, beside a passed column
/// `0` (the key), and the input schema.
fn project(expr: AggregateExpr, states: &[ArrayRef]) -> (Arc<FinalizeProject>, SchemaRef) {
    let mut fields = vec![Field::new("k", DataType::Int64, false)];
    fields.extend(
        states
            .iter()
            .enumerate()
            .map(|(i, s)| Field::new(format!("s{i}"), s.data_type().clone(), true)),
    );
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let cols = states
        .iter()
        .enumerate()
        .map(|(i, s)| Arc::new(Col(i + 1, s.data_type().clone())) as Arc<dyn ScalarExpr>)
        .collect();
    let call = FinalizeCall::try_new(
        "sum",
        cols,
        expr,
        false,
        crate::aggregate::MomentRules {
            legacy_nan: false,
            spark_4_3: false,
        },
        true,
    )
    .unwrap();
    let items = vec![
        FinalizeItem::Plain(ProjectItem::column(0)),
        FinalizeItem::Finalize(Box::new(call)),
    ];
    (
        FinalizeProject::try_new(&schema, items, None).unwrap(),
        schema,
    )
}

fn batch(schema: &SchemaRef, states: &[ArrayRef]) -> RecordBatch {
    let n = states.first().map_or(0, arrow_array::Array::len);
    let mut cols: Vec<ArrayRef> = vec![Arc::new(Int64Array::from_iter_values(
        (0..n).map(|i| i as i64),
    ))];
    cols.extend(states.iter().cloned());
    RecordBatch::try_new(Arc::clone(schema), cols).unwrap()
}

fn reservation(limit: usize) -> Reservation {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 1,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    let q = root.child("q", None);
    let id = q.register("finalize", None);
    Reservation::new(q as Arc<dyn MemoryPool>, id)
}

#[test]
fn each_row_is_finalized_as_the_final_phase_would() {
    let rows = [
        (0, Some(3)),
        (1, None),
        (0, Some(4)),
        (2, Some(-1)),
        (2, Some(1)),
    ];
    let (merge, states, want) = sum_states(&rows, 4);
    let (p, schema) = project(merge, &states);
    let mut r = reservation(1 << 30);
    let out = p
        .project(&Batch::new(batch(&schema, &states)), 0, &mut r)
        .unwrap()
        .unwrap();
    assert_eq!(out.data().column(1).as_ref(), want.as_ref());
    assert_eq!(out.data().column(0).len(), 4);
    assert_eq!(r.size(), 0, "nothing stays reserved after the batch");
}

#[test]
fn weights_other_than_one_are_refused() {
    let (merge, states, _) = sum_states(&[(0, Some(1)), (1, Some(2))], 2);
    let (p, schema) = project(merge, &states);
    let weighted = Batch::with_weights(
        batch(&schema, &states),
        Weights::Column(Int64Array::from(vec![1, -1])),
    )
    .unwrap();
    let err = p
        .project(&weighted, 0, &mut reservation(1 << 30))
        .unwrap_err();
    assert_eq!(err.error_class().name(), "INTERNAL_ERROR", "{err}");
}

#[test]
fn a_refused_reservation_keeps_nothing() {
    let (merge, states, _) = sum_states(&[(0, Some(1)), (1, Some(2))], 2);
    let (p, schema) = project(merge, &states);
    let mut r = reservation(8);
    let refused = p
        .project(&Batch::new(batch(&schema, &states)), 0, &mut r)
        .unwrap();
    assert!(matches!(refused, Err(bytes) if bytes > 8), "{refused:?}");
    assert_eq!(r.size(), 0);
}
