// SPDX-License-Identifier: Apache-2.0
//! The stage of a stream-static join: an operator of the streaming kind that keeps no state.

use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{
    PhysicalPlan, StreamStaticJoinPlan, WorkerContext, stream_static_join,
};

use super::{Bind, LoweredQuery, OutputMode, StagePlan, lower_chain};
use crate::operator::StreamStateOp;
use crate::static_join::{EveryEpoch, StaticQuery, StaticSide, StreamStaticJoinOp};

#[cfg(test)]
mod tests;

/// The join before a run makes its operator. A run has its own, so none takes the table another one read.
#[derive(Clone)]
pub(super) struct StaticStage {
    side: Arc<dyn StaticSide>,
    plan: Arc<StreamStaticJoinPlan>,
    input: SchemaRef,
    schema: SchemaRef,
}

impl fmt::Debug for StaticStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticStage")
            .field("side", &self.side)
            .finish_non_exhaustive()
    }
}

impl StaticStage {
    pub(super) fn operator(&self) -> Arc<dyn StreamStateOp> {
        let (side, input) = (Arc::clone(&self.side), Arc::clone(&self.input));
        Arc::new(StreamStaticJoinOp::new(
            side,
            input,
            Arc::clone(&self.schema),
        ))
    }
}

/// The query of `join`'s stream with the join above it, which reads its table in every epoch until
/// [`LoweredQuery::follow_static`] says otherwise.
pub(super) fn lower_static(
    plan: &PhysicalPlan,
    join: &StreamStaticJoinPlan,
    worker: &WorkerContext,
    mode: Option<OutputMode>,
    bind: &mut Bind<'_>,
) -> Result<LoweredQuery, KrishivError> {
    let mut lowered = lower_chain(plan, &join.join.probe, worker, mode, bind)?;
    let input = Arc::clone(&lowered.schema);
    let ready = stream_static_join(plan, join, &input, worker)?;
    let definition = (lowered.defined()?).static_join(&join.join, &ready.columns)?;
    let join = Arc::new(join.clone());
    let side = Arc::new(EveryEpoch(StaticQuery {
        plan: Arc::new(plan.clone()),
        join: Arc::clone(&join),
        worker: worker.clone(),
    }));
    lowered.schema = ready.join.schema();
    lowered.definition = Some(definition);
    lowered.stages.push(StagePlan::Static(StaticStage {
        side,
        plan: join,
        input,
        schema: Arc::clone(&lowered.schema),
    }));
    Ok(lowered)
}

impl LoweredQuery {
    /// Gives each stream-static join what follows its tables. `side` gets the join's number, in the order of
    /// the query's stages from its sources (the fragments below a stream-stream join first), and its plan.
    ///
    /// # Errors
    /// Those of `side`.
    pub fn follow_static(
        &mut self,
        mut side: impl FnMut(
            usize,
            &Arc<StreamStaticJoinPlan>,
        ) -> Result<Arc<dyn StaticSide>, KrishivError>,
    ) -> Result<(), KrishivError> {
        let feeds = self.feeds.iter_mut().map(|feed| &mut feed.stages);
        let stages = feeds.chain([&mut self.stages]).flatten();
        let joins = stages.filter_map(|stage| match stage {
            StagePlan::Static(join) => Some(join),
            _ => None,
        });
        for (at, join) in joins.enumerate() {
            join.side = side(at, &join.plan)?;
        }
        Ok(())
    }
}
