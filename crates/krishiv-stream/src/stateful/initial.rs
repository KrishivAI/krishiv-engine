// SPDX-License-Identifier: Apache-2.0
//! The initial state of a streaming `transformWithState`: a batch plan of its own, read once, when a new query
//! opens its state. A query that restores its state does not read it.

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use arrow_select::filter::filter_record_batch;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_exec::physical::{PhysicalPlan, PythonFrameSide, WorkerContext};
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_exec::{QueryContext, QueryRunner, Result, Scheduler};

use super::layout::internal;
use super::lower::{Recarry, frame_schema};
use crate::context::StreamTaskContext;

/// Where a [`StatefulOperator`](super::StatefulOperator) reads the rows of its initial state.
pub trait InitialRows: Send + Sync {
    /// All rows, with the columns of the processor's `initial_state_schema`. Each task of the operator reads them
    /// and keeps those of its key groups.
    fn read<'a>(
        &'a self,
        ctx: &'a StreamTaskContext,
    ) -> BoxFuture<'a, Result<BoxStream<'static, Result<RecordBatch>>>>;
}

/// The rows of a plan.
pub(super) struct InitialPlan {
    plan: PhysicalPlan,
    worker: WorkerContext,
    frame: Arc<Recarry>,
    schema: SchemaRef,
}

impl InitialPlan {
    /// The columns `side` of `plan`, of which the first `keys` are the grouping columns.
    pub(super) fn new(
        plan: PhysicalPlan,
        worker: &WorkerContext,
        side: &PythonFrameSide,
        keys: usize,
    ) -> Self {
        let schema = frame_schema(&side.names, &side.types, keys);
        let frame = Recarry::new("InitialState", side.columns.clone(), Arc::clone(&schema));
        Self {
            plan,
            worker: worker.clone().with_execution_reads(Arc::default()),
            frame: Arc::new(frame),
            schema,
        }
    }

    pub(super) fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

impl InitialRows for InitialPlan {
    fn read<'a>(
        &'a self,
        ctx: &'a StreamTaskContext,
    ) -> BoxFuture<'a, Result<BoxStream<'static, Result<RecordBatch>>>> {
        Box::pin(async move {
            // A context of its own: its end is not the end of the streaming query. Dropping the rows cancels it.
            let stream = ctx.exec.query();
            let query = QueryContext::new(
                stream.id(),
                stream.class(),
                stream.config().clone(),
                stream.pool().child("initial-state", None),
            );
            let rows = QueryRunner::new(Arc::clone(ctx.exec.executor()))
                .submit(self.plan.clone(), self.worker.clone(), query)
                .await?;
            let frame = Arc::clone(&self.frame);
            Ok(rows
                .map(move |batch| {
                    let batch = frame.rows(&batch?)?;
                    if !batch.is_unweighted() {
                        return Err(internal("the initial state has weighted rows"));
                    }
                    Ok(batch.into_parts().0)
                })
                .boxed())
        })
    }
}

/// The rows of `data` whose key, in `columns`, is in `groups`.
pub(super) fn of_groups(
    data: RecordBatch,
    columns: &[ArrayRef],
    encoder: &NormKeyEncoder,
    groups: &Range<u32>,
) -> Result<RecordBatch> {
    let own: BooleanArray = encoder
        .key_groups(columns, data.num_rows())?
        .into_iter()
        .map(|group| Some(groups.contains(&u32::from(group))))
        .collect();
    if own.true_count() == data.num_rows() {
        return Ok(data);
    }
    filter_record_batch(&data, &own)
        .map_err(|error| internal(format!("initial rows cannot be split: {error}")))
}
