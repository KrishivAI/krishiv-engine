// SPDX-License-Identifier: Apache-2.0
//! From the physical plan of an incremental refresh to the tasks that run it.
//!
//! The plan is cut into fragments below each stateful operator: an operator's inputs come over an exchange that
//! hashes them by the operator's key, so each key has one task and one state. The filters and projections above
//! an operator, or above a change scan, run in its fragment. The root's fragment writes to the view.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::change_source::ChangeSource;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::{
    DeltaJoinInput, OperatorId, PhysNode, PhysicalPlan, StreamDeltaScanPlan, StreamExchangePlan,
    WorkerContext, stream_operators_over,
};
use krishiv_exec::{Result, TaskContext};
use krishiv_kernels::hash::routing::{KEY_GROUPS, key_group_range};
use krishiv_plan::TableVersion;
use krishiv_state::StateBackend;
use krishiv_types::stream::{EdgeId, SourceId, TaskId};

use super::state::{Input, Rows, describe};
use crate::aggregate::lower::StreamAggregateEval;
use crate::context::StreamTaskContext;
use crate::delta_scan::delta_scan;
use crate::ivm::{IvmEnv, ivm_operator, ivm_state_names};
use crate::ivm_state::internal;
use crate::local::{LocalInput, LocalOutput, LocalTask};
use crate::lower::{Select, TaskRun, node_name, stage_contexts};
use crate::plan_check::OperatorDescriptor;
use crate::source::StreamSource;
use crate::state_layout::{OperatorLayout, RestoreFrom};
use crate::task::Stage;

#[cfg(test)]
pub(super) mod tests;

/// The versions of a table one refresh reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceRange {
    /// The version the view already holds; `None` reads the whole table at `to`.
    pub from: Option<TableVersion>,
    /// The version the view holds after the refresh.
    pub to: TableVersion,
}

/// The change source of a plan's scan.
#[derive(Debug, Clone)]
pub struct ChangeBinding {
    /// The scan's id in the checkpoint; two scans of one table have two.
    pub id: SourceId,
    /// Reads the changes, with the columns and the filter of the scan.
    pub source: Arc<dyn ChangeSource>,
    /// What to read of them.
    pub range: SourceRange,
}

/// How the stateful operators of a refresh are built.
#[derive(Debug, Clone)]
pub struct RefreshState {
    /// Where state is kept.
    pub backend: Arc<dyn StateBackend>,
    /// The checkpoint each operator starts from; empty for a refresh that reads its tables whole.
    pub restore: BTreeMap<OperatorId, RestoreFrom>,
    /// The slots of each operator's states. Empty for a plan without a checkpoint: its states then take the first
    /// slots, in the order the operators are built.
    pub layouts: BTreeMap<OperatorId, OperatorLayout>,
    /// How aggregates are evaluated.
    pub eval: StreamAggregateEval,
}

/// A refresh, ready to be cut into tasks.
#[derive(Clone)]
pub struct LoweredRefresh {
    sources: Vec<Arc<dyn StreamSource>>,
    /// Numbered by their place: a fragment comes after the ones it reads, the root's is the last.
    fragments: Vec<Fragment>,
    operators: Vec<(OperatorId, OperatorDescriptor)>,
    schema: SchemaRef,
}

#[derive(Clone)]
struct Fragment {
    input: LocalInput,
    output: LocalOutput,
    stages: Vec<(&'static str, Stage)>,
}

impl fmt::Debug for LoweredRefresh {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoweredRefresh")
            .field("sources", &self.sources)
            .field("fragments", &self.fragments)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for Fragment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self.stages.iter().map(|(name, _)| name).collect();
        f.debug_struct("Fragment")
            .field("input", &self.input)
            .field("output", &self.output)
            .field("stages", &names)
            .finish()
    }
}

/// Lowers `plan`, whose leaves are change scans; `bind` answers the source of each, left to right.
///
/// # Errors
/// Those of `bind`; `KRISHIV_UNSUPPORTED_FEATURE` for a node that is neither stateless, a change scan nor an
/// incremental operator, and for an expression a stream cannot evaluate; `INTERNAL_ERROR` when a source does not
/// have its scan's columns or when the plan does not fit together.
pub fn lower_refresh(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    state: &RefreshState,
    bind: impl FnMut(&StreamDeltaScanPlan) -> Result<ChangeBinding>,
) -> Result<LoweredRefresh> {
    let env = IvmEnv {
        expr: plan.env(),
        worker,
        // The view would be wrong from here on: the refresh fails, and the next one is full.
        late: LateRetraction::Error,
        eval: state.eval.clone(),
        backend: Arc::clone(&state.backend),
        restore: state.restore.clone(),
        layouts: state.layouts.clone(),
    };
    let mut cut = Cut {
        new_slot: state.layouts.is_empty().then_some(0),
        env,
        bind,
        sources: Vec::new(),
        fragments: Vec::new(),
        operators: Vec::new(),
        edges: 0,
    };
    let root = cut.fragment(plan.root())?;
    let schema = Arc::clone(&root.schema);
    cut.close(root, LocalOutput::Sink);
    let operators = (cut.operators.into_iter())
        .map(|operator| operator.ok_or_else(|| internal("a refresh's operator has no descriptor")))
        .collect::<Result<_>>()?;
    Ok(LoweredRefresh {
        operators,
        sources: cut.sources,
        fragments: cut.fragments,
        schema,
    })
}

/// A fragment whose output is not decided.
struct Open {
    input: LocalInput,
    stages: Vec<(&'static str, Stage)>,
    schema: SchemaRef,
    rows: Rows,
}

struct Cut<'a, B> {
    env: IvmEnv<'a>,
    /// The next slot of a plan whose layouts are made here.
    new_slot: Option<u32>,
    bind: B,
    sources: Vec<Arc<dyn StreamSource>>,
    fragments: Vec<Fragment>,
    /// The stateful operators, each before those it reads: its place is taken before its inputs are lowered.
    operators: Vec<Option<(OperatorId, OperatorDescriptor)>>,
    edges: u32,
}

impl<B: FnMut(&StreamDeltaScanPlan) -> Result<ChangeBinding>> Cut<'_, B> {
    /// The fragment that ends with `node`; the ones it reads are closed.
    fn fragment(&mut self, node: &PhysNode) -> Result<Open> {
        let (expr, worker) = (self.env.expr, self.env.worker);
        let mut start = None;
        let chain = stream_operators_over(node, expr, worker, |node| {
            let open = self.start(node)?;
            let schema = Arc::clone(&open.schema);
            start = Some(open);
            Ok(schema)
        })?;
        let mut open =
            start.ok_or_else(|| internal("a refresh fragment was lowered without its start"))?;
        for operator in chain.operators {
            open.schema = operator.schema();
            open.stages
                .push((operator.name(), Stage::Stateless(operator)));
        }
        open.rows = open.rows.above(node)?;
        Ok(open)
    }

    /// The fragment that starts with `node`.
    fn start(&mut self, node: &PhysNode) -> Result<Open> {
        let (id, inputs): (OperatorId, Vec<(&PhysNode, &[usize])>) = match node {
            PhysNode::StreamDeltaScan(scan) => return self.scan(scan),
            PhysNode::StreamDeltaJoin(join) => (join.operator_id, sides(&join.inputs)),
            PhysNode::StreamMatchJoin(join) => (join.operator_id, sides(&join.inputs)),
            PhysNode::StreamIncAggregate(plan) | PhysNode::StreamRecomputeGroups(plan) => {
                let input = (&*plan.input, &plan.aggregate.group_by[..]);
                (plan.operator_id, vec![input])
            }
            // The rows of one key are one group of a distinct aggregate, whose arguments follow its keys: a task
            // has all of them, as the aggregate above it needs.
            PhysNode::StreamDistinct(plan) => {
                (plan.operator_id, vec![(&*plan.input, &plan.keys[..])])
            }
            other => {
                return Err(unsupported(&format!(
                    "the operator {} in an incremental refresh",
                    node_name(other)
                )));
            }
        };
        let at = self.operators.len();
        self.operators.push(None);
        let mut edges = Vec::with_capacity(inputs.len());
        let mut read = Vec::with_capacity(inputs.len());
        let mut schemas = Vec::with_capacity(inputs.len());
        for (input, keys) in inputs {
            let open = self.fragment(input)?;
            let edge = EdgeId(self.edges);
            self.edges += 1;
            let schema = Arc::clone(&open.schema);
            if let Some(key) = keys.iter().find(|key| **key >= schema.fields().len()) {
                return Err(internal(format!(
                    "a refresh routes rows by column {key} of {}",
                    schema.fields().len()
                )));
            }
            let exchange = StreamExchangePlan {
                edge,
                // The fragment's stages are the input; nothing reads this one.
                input: Box::new(PhysNode::OneRow),
                keys: keys.to_vec(),
                schema: Arc::clone(&schema),
            };
            read.push(Input {
                rows: open.rows.clone(),
                schema: Arc::clone(&schema),
            });
            self.close(open, LocalOutput::Exchange(Arc::new(exchange)));
            edges.push(edge);
            schemas.push(schema);
        }
        if let Some(next) = &mut self.new_slot {
            let names = ivm_state_names(node, &schemas)?;
            let names = names.iter().map(String::as_str);
            let layout = OperatorLayout::assign(names, &BTreeMap::new(), next)?;
            self.env.layouts.insert(id, layout);
        }
        let operator = ivm_operator(node, schemas, &self.env)?;
        let (descriptor, rows) = describe(node, &read, &operator.schema())?;
        let places = self.env.layouts.get(&id).map(|layout| &layout.states);
        if !places.is_some_and(|places| places.keys().eq(descriptor.states.keys())) {
            return Err(internal(format!(
                "the descriptor of the {} {} does not name the states it writes",
                node_name(node),
                id.0
            )));
        }
        if let Some(place) = self.operators.get_mut(at) {
            *place = Some((id, descriptor));
        }
        Ok(Open {
            rows,
            input: LocalInput::Edges(edges),
            schema: operator.schema(),
            stages: vec![(stage_name(node), Stage::Stateful(operator))],
        })
    }

    fn scan(&mut self, plan: &StreamDeltaScanPlan) -> Result<Open> {
        let ChangeBinding { id, source, range } = (self.bind)(plan)?;
        let plan = StreamDeltaScanPlan {
            scan: plan.scan.clone(),
            from: range.from,
            to: Some(range.to),
        };
        let source: Arc<dyn StreamSource> = Arc::new(delta_scan(&plan, id, source)?);
        // A task needs a stage, and a scan may have none above it.
        let all = (0..source.schema().fields().len()).collect();
        let select = Select::new(&source.schema(), all)?;
        self.sources.push(Arc::clone(&source));
        Ok(Open {
            rows: Rows::scan(&plan.scan, &source.schema())?,
            input: LocalInput::Source(id),
            schema: source.schema(),
            stages: vec![("StreamDeltaScan", Stage::Stateless(Arc::new(select)))],
        })
    }

    fn close(&mut self, open: Open, output: LocalOutput) {
        self.fragments.push(Fragment {
            input: open.input,
            output,
            stages: open.stages,
        });
    }
}

fn sides(inputs: &[DeltaJoinInput]) -> Vec<(&PhysNode, &[usize])> {
    (inputs.iter())
        .map(|side| (&side.input, &side.keys[..]))
        .collect()
}

const fn stage_name(node: &PhysNode) -> &'static str {
    match node {
        PhysNode::StreamDeltaJoin(_) => "StreamDeltaJoin",
        PhysNode::StreamMatchJoin(_) => "StreamMatchJoin",
        PhysNode::StreamIncAggregate(_) => "StreamIncAggregate",
        PhysNode::StreamRecomputeGroups(_) => "StreamRecomputeGroups",
        _ => "StreamDistinct",
    }
}

impl LoweredRefresh {
    /// The change scans, left to right.
    #[must_use]
    pub fn sources(&self) -> &[Arc<dyn StreamSource>] {
        &self.sources
    }

    /// The stateful operators with the ids they have in the plan, the one nearest the view first: what a
    /// [`StatePlan`](crate::recovery::StatePlan) takes and a checkpoint keeps.
    #[must_use]
    pub fn operators(&self) -> &[(OperatorId, OperatorDescriptor)] {
        &self.operators
    }

    /// The changed rows of the view.
    #[must_use]
    pub const fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The refresh's tasks, `count` of each fragment.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when there are no tasks, or more than key groups.
    pub fn tasks(&self, run: &TaskRun, count: u32) -> Result<Vec<LocalTask>> {
        if count == 0 || count > KEY_GROUPS {
            return Err(internal(format!("a refresh cannot run in {count} tasks")));
        }
        let mut tasks = Vec::new();
        for (fragment, parts) in (0..).zip(&self.fragments) {
            for partition in 0..count {
                tasks.push(parts.task(
                    run,
                    TaskId {
                        fragment,
                        partition,
                    },
                    count,
                ));
            }
        }
        Ok(tasks)
    }
}

impl Fragment {
    fn task(&self, run: &TaskRun, task: TaskId, count: u32) -> LocalTask {
        let stateful = (self.stages.iter()).any(|(_, stage)| matches!(stage, Stage::Stateful(_)));
        let exec = TaskContext::for_stream(
            Arc::clone(&run.query),
            Arc::clone(&run.executor),
            krishiv_exec::OperatorId(0),
            "StreamTask",
        );
        LocalTask {
            ctx: StreamTaskContext {
                query: run.query_id,
                task,
                generation: run.generation,
                writer: run.writer,
                conf: Arc::clone(&run.conf),
                key_groups: if stateful {
                    key_group_range(task.partition, count)
                } else {
                    0..0
                },
                exec: Arc::new(exec),
                released: run.released.clone(),
                first_epoch: run.first_epoch,
            },
            input: self.input.clone(),
            output: self.output.clone(),
            stages: self.stages.iter().map(|(_, stage)| stage.clone()).collect(),
            guards: Vec::new(),
            contexts: stage_contexts(
                self.stages.iter().map(|(name, _)| *name).collect(),
                run.clone(),
            ),
        }
    }
}

pub(super) fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}
