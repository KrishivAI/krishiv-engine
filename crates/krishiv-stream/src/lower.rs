// SPDX-License-Identifier: Apache-2.0
//! From a physical plan to the tasks of a stateless streaming query (0.4 DS-2 design §2): the
//! source it reads and the operators each source task runs between the source and the sink.
//!
//! Every task runs the same chain. Which splits a task reads is the coordinator's choice per epoch,
//! so the number of tasks is the caller's and does not follow the number of splits.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::physical::{
    PhysNode, PhysicalPlan, StreamSourcePlan, WorkerContext, stream_operators,
};
use krishiv_exec::{
    Executor, LocalState, Operator, OperatorId, OperatorOutput, QueryContext, TaskContext,
};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, TaskId};

use crate::checkpoint_file::WriterId;
use crate::context::StreamTaskContext;
use crate::local::LocalTask;
use crate::released::ReleasedThrough;
use crate::source::StreamSource;
use crate::task::{EpochContexts, Stage};

/// The source a plan's leaf reads.
#[derive(Debug, Clone)]
pub struct SourceBinding {
    /// The source.
    pub source: Arc<dyn StreamSource>,
    /// The leaf's columns, in its order, as positions in the source's schema.
    pub columns: Vec<usize>,
}

/// A stateless streaming query, ready to be cut into tasks.
#[derive(Clone)]
pub struct LoweredQuery {
    source: Arc<dyn StreamSource>,
    /// Source side first; never empty.
    operators: Vec<Arc<dyn Operator>>,
    schema: SchemaRef,
}

impl fmt::Debug for LoweredQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self.operators.iter().map(|o| o.name()).collect();
        f.debug_struct("LoweredQuery")
            .field("source", &self.source)
            .field("operators", &names)
            .finish_non_exhaustive()
    }
}

/// What the tasks of one run share.
#[derive(Clone)]
pub struct TaskRun {
    /// How far the run's epochs are released; every task reads this one cell.
    pub released: ReleasedThrough,
    /// The first epoch the run can write ([`StreamTaskContext::first_epoch`]).
    pub first_epoch: EpochId,
    /// The query id of the checkpoint.
    pub query_id: QueryId,
    /// The run's restore generation.
    pub generation: u32,
    /// The writer that holds the run's start entry.
    pub writer: WriterId,
    /// The confs fixed for the run.
    pub conf: Arc<BTreeMap<String, String>>,
    /// Memory, cancellation and metrics of the run.
    pub query: Arc<QueryContext>,
    /// The engine's executor.
    pub executor: Arc<dyn Executor>,
}

impl fmt::Debug for TaskRun {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskRun")
            .field("query_id", &self.query_id)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// Lowers `plan`: filters and projections over one streaming source. `bind` answers the source of
/// that leaf.
///
/// # Errors
/// Those of `bind`; `UNSUPPORTED_FEATURE` for any other node, naming it, and for an expression a
/// stream cannot evaluate (see [`stream_operators`]); `INTERNAL_ERROR` when a bound column is not in the source's schema.
pub fn lower(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    bind: impl FnOnce(&StreamSourcePlan) -> Result<SourceBinding, KrishivError>,
) -> Result<LoweredQuery, KrishivError> {
    let mut bound = None;
    let chain = stream_operators(plan, worker, |node| {
        let PhysNode::StreamSource(leaf) = node else {
            return Err(KrishivUnsupportedFeature {
                feature: format!("the operator {} in a streaming query", node_name(node)),
            }
            .into());
        };
        let SourceBinding { source, columns } = bind(leaf)?;
        let select = Select::new(&source.schema(), columns)?;
        let schema = Arc::clone(&select.schema);
        bound = Some((source, select));
        Ok(schema)
    })?;
    let (source, select) = bound.ok_or_else(|| {
        KrishivError::from(InternalError {
            message: "a streaming plan was lowered without its source".to_owned(),
        })
    })?;
    let schema = (chain.operators.last()).map_or_else(|| select.schema(), |last| last.schema());
    let mut operators: Vec<Arc<dyn Operator>> = vec![Arc::new(select)];
    operators.extend(chain.operators);
    Ok(LoweredQuery {
        source,
        operators,
        schema,
    })
}

impl LoweredQuery {
    /// The source every task reads.
    #[must_use]
    pub fn source(&self) -> &Arc<dyn StreamSource> {
        &self.source
    }

    /// The rows the sink gets.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The query's tasks: partitions `0..count` of fragment 0.
    #[must_use]
    pub fn tasks(&self, run: &TaskRun, count: u32) -> Vec<LocalTask> {
        (0..count)
            .map(|partition| {
                let task = TaskId {
                    fragment: 0,
                    partition,
                };
                self.task(run, task)
            })
            .collect()
    }

    fn task(&self, run: &TaskRun, task: TaskId) -> LocalTask {
        let context = |op, name| {
            let (query, executor) = (Arc::clone(&run.query), Arc::clone(&run.executor));
            TaskContext::for_stream(query, executor, OperatorId(op), name)
        };
        LocalTask {
            ctx: StreamTaskContext {
                query: run.query_id,
                task,
                generation: run.generation,
                writer: run.writer,
                conf: Arc::clone(&run.conf),
                // No stage keeps state, so the task owns no key group.
                key_groups: 0..0,
                exec: Arc::new(context(0, "StreamTask")),
                released: run.released.clone(),
                first_epoch: run.first_epoch,
            },
            stages: (self.operators.iter())
                .map(|op| Stage::Stateless(Arc::clone(op)))
                .collect(),
            contexts: self.contexts(run.clone()),
        }
    }

    /// Each stage's context for one epoch, whose batch time is the clock of the stage's
    /// expressions. Operator 0 is the task itself.
    fn contexts(&self, run: TaskRun) -> EpochContexts {
        let names: Vec<&'static str> = self.operators.iter().map(|o| o.name()).collect();
        Box::new(move |epoch, stage| {
            let name = names.get(stage).copied();
            let op = u32::try_from(stage).ok().and_then(|s| s.checked_add(1));
            let (Some(name), Some(op)) = (name, op) else {
                return Err(InternalError {
                    message: format!("a streaming task has no stage {stage}"),
                }
                .into());
            };
            let (query, executor) = (Arc::clone(&run.query), Arc::clone(&run.executor));
            let ctx = TaskContext::for_stream(query, executor, OperatorId(op), name);
            Ok(Arc::new(ctx.with_epoch_time(epoch.batch_timestamp_us)))
        })
    }
}

/// The node's name as its `Debug` form starts.
fn node_name(node: &PhysNode) -> String {
    let text = format!("{node:?}");
    let end = text.find(|c: char| !c.is_alphanumeric());
    text[..end.unwrap_or(text.len())].to_owned()
}

/// The first stage of every chain: the leaf's columns out of the source's.
struct Select {
    columns: Vec<usize>,
    schema: SchemaRef,
}

impl Select {
    fn new(source: &SchemaRef, columns: Vec<usize>) -> Result<Self, KrishivError> {
        let schema = source.project(&columns).map_err(|e| InternalError {
            message: format!("a streaming plan reads a column its source does not have: {e}"),
        })?;
        Ok(Self {
            columns,
            schema: Arc::new(schema),
        })
    }
}

impl Operator for Select {
    fn name(&self) -> &'static str {
        "StreamSource"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn keeps_partitioning(&self) -> bool {
        true
    }

    fn stream_safe(&self) -> bool {
        true
    }

    fn local_state(&self, _ctx: &TaskContext) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(()))
    }

    fn execute(
        &self,
        input: &Batch,
        _local: &mut LocalState,
    ) -> krishiv_exec::Result<OperatorOutput> {
        // Keeps the row count when no column is left.
        Ok(OperatorOutput::NeedMoreInput(Some(
            input.project(&self.columns)?,
        )))
    }
}

#[cfg(test)]
pub(crate) mod tests;
