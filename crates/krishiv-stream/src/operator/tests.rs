// SPDX-License-Identifier: Apache-2.0
//! The sliced-batch contract of S0 §3.2, driven the way a task drives it: a probe whose matches
//! for one batch, and for one row, pass the budget.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::InternalError;

use super::*;

/// The bytes one stored match counts for.
const MATCH_BYTES: usize = 8;

/// Joins each input value `k` with the stored values `0..k`, so a row of value `k` has `k`
/// matches; the state is the function, the cursor is what the contract is about.
struct Probe {
    schema: SchemaRef,
}

/// Where the probe stands in the batch, and the slice pinned for the next `process`.
#[derive(Default)]
struct Cursor {
    row: usize,
    matched: i64,
    pinned: Vec<i64>,
    /// `process` refuses this many times before it takes a slice.
    refusals: usize,
}

fn cursor(local: &mut LocalState) -> Result<&mut Cursor> {
    local.downcast_mut::<Cursor>().ok_or_else(|| {
        InternalError {
            message: "not the probe's state".into(),
        }
        .into()
    })
}

impl StreamStateOp for Probe {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn local_state<'a>(&'a self, _: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async { Ok(Box::<Cursor>::default() as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        _input: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async move {
            let at = cursor(local)?;
            let keys = batch.data().column(0).as_primitive::<Int64Type>();
            while at.row < keys.len() {
                if at.matched == keys.value(at.row) {
                    at.row += 1;
                    at.matched = 0;
                    continue;
                }
                if !at.pinned.is_empty() && (at.pinned.len() + 1) * MATCH_BYTES > budget {
                    return Ok(PrefetchStep::More);
                }
                at.pinned.push(at.matched);
                at.matched += 1;
            }
            at.row = 0;
            Ok(PrefetchStep::Ready)
        })
    }

    fn process(&self, _: u32, _: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let at = cursor(local)?;
        if at.refusals > 0 {
            at.refusals -= 1;
            return Ok(OperatorOutput::NeedMemory { bytes: MATCH_BYTES });
        }
        let slice = Int64Array::from(std::mem::take(&mut at.pinned));
        let out = RecordBatch::try_new(self.schema(), vec![Arc::new(slice)]).map_err(|e| {
            InternalError {
                message: e.to_string(),
            }
        })?;
        Ok(OperatorOutput::NeedMoreInput(Some(Batch::new(out))))
    }

    fn emit<'a>(
        &'a self,
        _: &'a EmitTrigger,
        _: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async { Ok(EmitStep::Done(None)) })
    }

    fn spill<'a>(
        &'a self,
        _: &'a StreamTaskContext,
        _: usize,
        _: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}

fn ints(values: Vec<i64>) -> Batch {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int64, false)]));
    let column = Arc::new(Int64Array::from(values));
    Batch::new(RecordBatch::try_new(schema, vec![column]).expect("one int column"))
}

/// One batch through `op` as the contract says; the slices `process` returned.
async fn drive(
    op: &dyn StreamStateOp,
    batch: &Batch,
    budget: usize,
    local: &mut LocalState,
) -> Vec<Vec<i64>> {
    let mut slices = Vec::new();
    loop {
        let step = op
            .prefetch(0, batch, budget, local)
            .await
            .expect("prefetch");
        let out = loop {
            match op.process(0, batch, local).expect("process") {
                OperatorOutput::NeedMemory { .. } => {}
                OperatorOutput::NeedMoreInput(out) => break out,
                other => panic!("the probe does not return {other:?}"),
            }
        };
        let out = out.expect("a slice");
        slices.push(
            out.data()
                .column(0)
                .as_primitive::<Int64Type>()
                .values()
                .to_vec(),
        );
        if step == PrefetchStep::Ready {
            return slices;
        }
    }
}

fn probe() -> Probe {
    Probe {
        schema: ints(vec![]).schema(),
    }
}

#[tokio::test]
async fn a_batch_over_the_budget_is_processed_in_slices() {
    let mut local: LocalState = Box::<Cursor>::default();
    // Two matches a slice; the third row's five matches span slices.
    let slices = drive(&probe(), &ints(vec![1, 0, 5]), 2 * MATCH_BYTES, &mut local).await;
    assert_eq!(slices, [vec![0, 0], vec![1, 2], vec![3, 4]]);
    // The cursor is back at the start for the next batch, which fits.
    let slices = drive(&probe(), &ints(vec![2]), 2 * MATCH_BYTES, &mut local).await;
    assert_eq!(slices, [vec![0, 1]]);
}

#[tokio::test]
async fn a_prefetch_always_advances_even_with_no_budget() {
    let mut local: LocalState = Box::<Cursor>::default();
    let slices = drive(&probe(), &ints(vec![3]), 0, &mut local).await;
    assert_eq!(slices, [[0], [1], [2]]);
}

#[tokio::test]
async fn need_memory_moves_neither_the_slice_nor_the_cursor() {
    let mut local: LocalState = Box::new(Cursor {
        refusals: 2,
        ..Cursor::default()
    });
    let slices = drive(&probe(), &ints(vec![4]), 3 * MATCH_BYTES, &mut local).await;
    assert_eq!(slices, [vec![0, 1, 2], vec![3]]);
}
