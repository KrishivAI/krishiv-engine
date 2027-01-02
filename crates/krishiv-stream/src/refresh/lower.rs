// SPDX-License-Identifier: Apache-2.0
//! From the physical plan of an incremental refresh to the tasks that run it.
//!
//! The plan is cut into fragments below each stateful operator: an operator's inputs come over an exchange that
//! hashes them by the operator's key, so each key has one task and one state. The stateless nodes above an operator,
//! or above a change scan or a constant relation, run in its fragment. The root's fragment writes to the view.
//!
//! A `UNION ALL` has no fragment: each of its inputs runs the nodes above the union itself. So an operator can read
//! one input over several edges, and several fragments can write to the view.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::change_source::ChangeSource;
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::{
    DeltaJoinInput, OperatorId, PhysNode, PhysicalPlan, StreamDeltaScanPlan, StreamExchangePlan,
    WorkerContext, change_operators_over, union_relabel,
};
use krishiv_exec::{Operator, Result, TaskContext};
use krishiv_kernels::hash::routing::{KEY_GROUPS, key_group_range};
use krishiv_plan::TableVersion;
use krishiv_state::StateBackend;
use krishiv_types::stream::{EdgeId, SourceId, TaskId};

use super::constant::Constant;
use super::inputs::InputsOfEdges;
use super::state::{Input, Rows, below_stateless, describe, describe_loop};
use crate::aggregate::lower::StreamAggregateEval;
use crate::context::StreamTaskContext;
use crate::delta_scan::{StreamDeltaScan, delta_scan};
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

/// The change source of a plan's scan or constant relation.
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
    /// The slots of each operator's states. One that is not here gets slots of its own, which no checkpoint knows:
    /// for a plan that is only described.
    pub layouts: BTreeMap<OperatorId, OperatorLayout>,
    /// How aggregates are evaluated.
    pub eval: StreamAggregateEval,
    /// What a retraction the state does not hold does.
    pub late: LateRetraction,
}

/// A refresh, ready to be cut into tasks.
#[derive(Clone)]
pub struct LoweredRefresh {
    sources: Vec<Arc<dyn StreamSource>>,
    /// Numbered by their place: a fragment comes after the ones it reads, those that write to the view are the last.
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

/// Lowers `plan`, whose leaves are change scans and constant relations; `bind` answers the source of each, left to
/// right.
///
/// # Errors
/// Those of `bind`; `KRISHIV_UNSUPPORTED_FEATURE` for a node that is neither stateless, a change scan, a
/// constant relation nor an incremental operator, and for an expression a stream cannot evaluate; `INTERNAL_ERROR` when a source does not
/// have its scan's columns or when the plan does not fit together.
pub fn lower_refresh(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    state: &RefreshState,
    bind: impl FnMut(&PhysNode) -> Result<ChangeBinding>,
) -> Result<LoweredRefresh> {
    let env = IvmEnv {
        expr: plan.env(),
        worker,
        late: state.late,
        eval: state.eval.clone(),
        backend: Arc::clone(&state.backend),
        restore: state.restore.clone(),
        layouts: state.layouts.clone(),
    };
    let mut cut = Cut {
        env,
        bind,
        sources: Vec::new(),
        fragments: Vec::new(),
        operators: Vec::new(),
        edges: 0,
    };
    let root = cut.branches(plan.root())?;
    let schema = Arc::clone(&root.schema);
    for open in root.open {
        cut.close(open, LocalOutput::Sink);
    }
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
}

impl Open {
    fn then(&mut self, operator: Arc<dyn Operator>) {
        self.schema = operator.schema();
        let stage = (operator.name(), Stage::Stateless(operator));
        self.stages.push(stage);
    }
}

/// The fragments that give the rows of one node together: several when a union is below it.
struct Branches {
    open: Vec<Open>,
    /// The columns each of them has.
    schema: SchemaRef,
    rows: Rows,
}

struct Cut<'a, B> {
    env: IvmEnv<'a>,
    bind: B,
    sources: Vec<Arc<dyn StreamSource>>,
    fragments: Vec<Fragment>,
    /// The stateful operators, each before those it reads: its place is taken before its inputs are lowered.
    operators: Vec<Option<(OperatorId, OperatorDescriptor)>>,
    edges: u32,
}

impl<B: FnMut(&PhysNode) -> Result<ChangeBinding>> Cut<'_, B> {
    /// The fragments that end with `node`; the ones they read are closed.
    fn branches(&mut self, node: &PhysNode) -> Result<Branches> {
        let start = below_stateless(node);
        let mut branches = match start {
            PhysNode::Union { inputs } => self.union(inputs)?,
            start => self.start(start)?,
        };
        let mut above = None;
        for open in &mut branches.open {
            // Every fragment has its own operators: they keep what they compiled for an epoch.
            let schema = Arc::clone(&open.schema);
            let chain =
                change_operators_over(node, self.env.expr, self.env.worker, |_| Ok(schema))?;
            let widths = chain.operators.iter().map(|o| o.schema().fields().len());
            above.get_or_insert_with(|| widths.collect::<Vec<_>>());
            for operator in chain.operators {
                open.then(operator);
            }
            branches.schema = Arc::clone(&open.schema);
        }
        branches.rows = branches.rows.above(node, &above.unwrap_or_default())?;
        Ok(branches)
    }

    /// The fragments of every input of a union, with the columns of the first.
    fn union(&mut self, inputs: &[PhysNode]) -> Result<Branches> {
        let mut open = Vec::with_capacity(inputs.len());
        let mut rows = Vec::with_capacity(inputs.len());
        let mut schema: Option<SchemaRef> = None;
        for input in inputs {
            let branches = self.branches(input)?;
            let schema = schema.get_or_insert_with(|| Arc::clone(&branches.schema));
            for mut branch in branches.open {
                if let Some(relabel) = union_relabel(schema, &branch.schema)? {
                    branch.then(relabel);
                }
                open.push(branch);
            }
            rows.push(branches.rows);
        }
        Ok(Branches {
            open,
            schema: schema.ok_or_else(|| internal("a refresh's union has no input"))?,
            rows: Rows::union(&rows)?,
        })
    }

    /// The fragment that starts with `node`.
    fn start(&mut self, node: &PhysNode) -> Result<Branches> {
        let partition: Vec<usize> = match node {
            PhysNode::StreamWindow(plan) => {
                plan.partition_by.iter().map(|key| key.column).collect()
            }
            PhysNode::StreamTopN(plan) => plan.partition_by.iter().map(|key| key.column).collect(),
            _ => Vec::new(),
        };
        if let Some(constant) = Constant::of(node) {
            return self.constant(node, constant);
        }
        let (id, inputs): (OperatorId, Vec<(&PhysNode, &[usize])>) = match node {
            PhysNode::StreamDeltaScan(scan) => return self.scan(node, scan),
            PhysNode::StreamDeltaJoin(join) => (join.operator_id, sides(&join.inputs)),
            PhysNode::StreamMatchJoin(join) => (join.operator_id, sides(&join.inputs)),
            PhysNode::StreamAsOfJoin(join) => (join.operator_id, sides(&join.inputs)),
            // A level's joins need the rows of every other task's level before it, so one task has all of them.
            PhysNode::StreamDeltaLoop(plan) => {
                let inputs = plan.inputs.iter().map(|input| (input, &[][..]));
                (plan.operator_id, inputs.collect())
            }
            PhysNode::StreamIncAggregate(plan) | PhysNode::StreamRecomputeGroups(plan) => {
                let input = (&*plan.input, &plan.aggregate.group_by[..]);
                (plan.operator_id, vec![input])
            }
            // The rows of one key are one group of a distinct aggregate, whose arguments follow its keys: a task
            // has all of them, as the aggregate above it needs.
            PhysNode::StreamDistinct(plan) => {
                (plan.operator_id, vec![(&*plan.input, &plan.keys[..])])
            }
            PhysNode::StreamWindow(plan) => {
                (plan.operator_id, vec![(&*plan.input, &partition[..])])
            }
            PhysNode::StreamTopN(plan) => (plan.operator_id, vec![(&*plan.input, &partition[..])]),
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
        // The input of the operator that each edge has rows of.
        let mut input_of = Vec::with_capacity(inputs.len());
        let mut read = Vec::with_capacity(inputs.len());
        let mut schemas = Vec::with_capacity(inputs.len());
        for (at, (input, keys)) in (0..).zip(inputs) {
            let Branches { open, schema, rows } = self.branches(input)?;
            if let Some(key) = keys.iter().find(|key| **key >= schema.fields().len()) {
                return Err(internal(format!(
                    "a refresh routes rows by column {key} of {}",
                    schema.fields().len()
                )));
            }
            for open in open {
                let edge = EdgeId(self.edges);
                self.edges += 1;
                let exchange = StreamExchangePlan {
                    edge,
                    // The fragment's stages are the input; nothing reads this one.
                    input: Box::new(PhysNode::OneRow),
                    keys: keys.to_vec(),
                    schema: Arc::clone(&schema),
                };
                self.close(open, LocalOutput::Exchange(Arc::new(exchange)));
                edges.push(edge);
                input_of.push(at);
            }
            read.push(Input {
                rows,
                schema: Arc::clone(&schema),
            });
            schemas.push(schema);
        }
        let mut names = ivm_state_names(node, &schemas, &self.env)?;
        if let Entry::Vacant(layout) = self.env.layouts.entry(id) {
            let names = names.iter().map(String::as_str);
            layout.insert(OperatorLayout::assign(names, &BTreeMap::new(), &mut 0)?);
        }
        let operator = InputsOfEdges::over(ivm_operator(node, schemas, &self.env)?, input_of);
        let (descriptor, rows) = match node {
            PhysNode::StreamDeltaLoop(plan) => describe_loop(plan, &read, &self.env)?,
            _ => describe(node, &read, &operator.schema())?,
        };
        // The slots of the next refresh are given by the names of the descriptor.
        names.sort_unstable();
        if !descriptor.states.keys().eq(&names) {
            return Err(internal(format!(
                "the operator {} keeps the states {names:?}, and its descriptor names others",
                stage_name(node)
            )));
        }
        if let Some(place) = self.operators.get_mut(at) {
            *place = Some((id, descriptor));
        }
        let schema = operator.schema();
        let open = Open {
            input: LocalInput::Edges(edges),
            schema: Arc::clone(&schema),
            stages: vec![(stage_name(node), Stage::Stateful(operator))],
        };
        Ok(Branches {
            open: vec![open],
            schema,
            rows,
        })
    }

    fn constant(&mut self, node: &PhysNode, constant: Constant) -> Result<Branches> {
        let ChangeBinding { id, source, range } = (self.bind)(node)?;
        let source = StreamDeltaScan::new(id, source, range.from, range.to);
        let rows = Rows::constant(constant, source.schema().fields().len());
        let source: Arc<dyn StreamSource> = Arc::new(source);
        self.source(id, &source, stage_name(node), rows)
    }

    fn scan(&mut self, node: &PhysNode, plan: &StreamDeltaScanPlan) -> Result<Branches> {
        let ChangeBinding { id, source, range } = (self.bind)(node)?;
        let plan = StreamDeltaScanPlan {
            scan: plan.scan.clone(),
            from: range.from,
            to: Some(range.to),
        };
        let source = delta_scan(&plan, id, source)?;
        let rows = Rows::scan(&plan.scan, &source.schema())?;
        let source: Arc<dyn StreamSource> = Arc::new(source);
        self.source(id, &source, "StreamDeltaScan", rows)
    }

    /// The fragment that reads `source`, whose rows are `rows`.
    fn source(
        &mut self,
        id: SourceId,
        source: &Arc<dyn StreamSource>,
        name: &'static str,
        rows: Rows,
    ) -> Result<Branches> {
        // A task needs a stage, and a scan may have none above it.
        let all = (0..source.schema().fields().len()).collect();
        let select = Select::new(&source.schema(), all)?;
        self.sources.push(Arc::clone(source));
        let open = Open {
            input: LocalInput::Source(id),
            schema: source.schema(),
            stages: vec![(name, Stage::Stateless(Arc::new(select)))],
        };
        Ok(Branches {
            open: vec![open],
            schema: source.schema(),
            rows,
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
        PhysNode::StreamAsOfJoin(_) => "StreamAsOfJoin",
        PhysNode::StreamDeltaLoop(_) => "StreamDeltaLoop",
        PhysNode::StreamIncAggregate(_) => "StreamIncAggregate",
        PhysNode::StreamRecomputeGroups(_) => "StreamRecomputeGroups",
        PhysNode::StreamWindow(_) => "StreamWindow",
        PhysNode::StreamTopN(_) => "StreamTopN",
        PhysNode::OneRow => "OneRow",
        PhysNode::Range(_) => "Range",
        _ => "StreamDistinct",
    }
}

impl LoweredRefresh {
    /// The change scans and constant relations, left to right.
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
