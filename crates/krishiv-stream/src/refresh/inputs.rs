// SPDX-License-Identifier: Apache-2.0
//! An operator whose task reads one of its inputs over several edges: the inputs of a `UNION ALL` below it.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_types::batch::Batch;
use krishiv_types::stream::NoDataEpoch;

use crate::context::StreamTaskContext;
use crate::ivm_state::internal;
use crate::key_load::KeyLoad;
use crate::late_rows::LateRows;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

/// Gives `operator` a batch of an edge as one of the input the edge belongs to.
pub(super) struct InputsOfEdges {
    operator: Arc<dyn StreamStateOp>,
    /// The operator's input by the edge's place among those its task reads.
    input_of: Vec<u32>,
}

impl InputsOfEdges {
    /// `operator` itself when each of its inputs has one edge.
    pub(super) fn over(
        operator: Arc<dyn StreamStateOp>,
        input_of: Vec<u32>,
    ) -> Arc<dyn StreamStateOp> {
        if (0..).zip(&input_of).all(|(edge, input)| edge == *input) {
            return operator;
        }
        Arc::new(Self { operator, input_of })
    }

    fn input(&self, edge: u32) -> Result<u32> {
        usize::try_from(edge)
            .ok()
            .and_then(|edge| self.input_of.get(edge).copied())
            .ok_or_else(|| internal(format!("a refresh's operator has no edge {edge}")))
    }
}

impl StreamStateOp for InputsOfEdges {
    fn schema(&self) -> SchemaRef {
        self.operator.schema()
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        self.operator.local_state(ctx)
    }

    fn prefetch<'a>(
        &'a self,
        input: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        match self.input(input) {
            Ok(input) => self.operator.prefetch(input, batch, budget, local),
            Err(e) => Box::pin(async { Err(e) }),
        }
    }

    fn process(&self, input: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        self.operator.process(self.input(input)?, batch, local)
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        self.operator.emit(trigger, local)
    }

    fn spill<'a>(
        &'a self,
        ctx: &'a StreamTaskContext,
        target: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        self.operator.spill(ctx, target, local)
    }

    fn no_data_epoch(&self) -> NoDataEpoch {
        self.operator.no_data_epoch()
    }

    fn take_late(&self, local: &mut LocalState) -> Vec<LateRows> {
        self.operator.take_late(local)
    }

    fn take_key_load(&self, local: &mut LocalState) -> Vec<KeyLoad> {
        self.operator.take_key_load(local)
    }
}
