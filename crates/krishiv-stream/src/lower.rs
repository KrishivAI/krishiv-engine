// SPDX-License-Identifier: Apache-2.0
//! From a physical plan to the tasks of a streaming query (0.4 DS-2 design §2): the source it reads
//! and the stages each source task runs between the source and the sink.
//!
//! Every task runs the same chain. Which splits a task reads is the coordinator's choice per epoch,
//! so the number of tasks is the caller's and does not follow the number of splits. A chain with a
//! [`StatefulStage`] runs as one task that owns every key group: nothing sends a row to the task of
//! its key yet. A streaming aggregate is such a stage; the filters, projections and generators above
//! it run in the same task. The two inputs of a stream-stream join are fragments of their own (`lower/join.rs`),
//! each with its source; the join's task reads them over exchange edges.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivStreamKeysEmpty, KrishivUnsupportedFeature,
};
use krishiv_exec::aggregate::keyed_state::KeyedAggregate;
use krishiv_exec::physical::{
    PhysNode, PhysicalPlan, StreamAggregatePlan, StreamDedupKind, StreamDedupPlan,
    StreamExchangePlan, StreamSourcePlan, StreamWatermarkPlan, WorkerContext,
    stream_aggregate_rules, stream_operators_over,
};
use krishiv_exec::{
    Executor, LocalState, Operator, OperatorId, OperatorOutput, QueryContext, TaskContext,
};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_state::{StateBackend, StateOperatorId};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{QueryId, TaskId, WatermarkId};
use krishiv_types::{DataType, StructField};

use crate::aggregate::lower::{StreamAggregateEval, aggregate_parts, aggregate_time};
use crate::aggregate::{StreamAggregate, StreamAggregateOutput, StreamAggregateSpec};
use crate::checkpoint_file::WriterId;
use crate::context::StreamTaskContext;
use crate::dedup::StreamDedup;
use crate::dedup::lower::{dedup_spec, dedup_state_names};
use crate::definition::Definition;
use crate::future_rows::{EventTimeGuard, FutureRowsPolicy, refuse_side_output};
use crate::late::EventTimeColumn;
use crate::local::{LocalInput, LocalOutput, LocalTask};
use crate::operator::StreamStateOp;
use crate::plan_check::{OperatorDescriptor, OperatorKind, StateSchemas};
use crate::recovery::StateAssignment;
use crate::released::ReleasedThrough;
use crate::sinks::memory::OutputMode;
use crate::source::StreamSource;
use crate::state_layout::{OperatorLayout, RestoreFrom};
use crate::task::{EpochContexts, Stage};

mod join;
mod static_join;

use static_join::StaticStage;

/// The source a plan's leaf reads.
#[derive(Debug, Clone)]
pub struct SourceBinding {
    /// The source.
    pub source: Arc<dyn StreamSource>,
    /// The leaf's columns, in its order, as positions in the source's schema.
    pub columns: Vec<usize>,
}

/// What a stage that keeps state is built from, once the run's start has read the checkpoint.
#[derive(Debug, Clone)]
pub struct StageState {
    /// The operator's id, the one its snapshots are filed under.
    pub operator: StateOperatorId,
    /// Where its state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The slots of its states.
    pub layout: OperatorLayout,
    /// The checkpoint it goes on from; `None` without one.
    pub restore: Option<RestoreFrom>,
    /// The confs fixed for the run.
    pub conf: Arc<BTreeMap<String, String>>,
}

/// Makes a stage's operator, which opens its own state from what it is given.
pub type StageFactory =
    Arc<dyn Fn(StageState) -> Result<Arc<dyn StreamStateOp>, KrishivError> + Send + Sync>;

/// A stage that keeps state.
#[derive(Clone)]
pub struct StatefulStage {
    /// The operator's name in metrics and errors.
    pub name: &'static str,
    /// Its kind and state schemas, which a restart checks against the checkpoint's.
    pub descriptor: OperatorDescriptor,
    /// Makes the operator, once per run.
    pub build: StageFactory,
}

impl fmt::Debug for StatefulStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StatefulStage")
            .field("name", &self.name)
            .field("descriptor", &self.descriptor)
            .finish_non_exhaustive()
    }
}

/// One stage of the chain, before a run gives it its state.
#[derive(Clone)]
enum StagePlan {
    Stateless(Arc<dyn Operator>),
    Stateful(StatefulStage),
    /// A join with a table, which keeps no state.
    Static(StaticStage),
}

impl StagePlan {
    fn name(&self) -> &'static str {
        match self {
            Self::Stateless(op) => op.name(),
            Self::Stateful(stage) => stage.name,
            Self::Static(_) => "StreamStaticJoin",
        }
    }
}

/// A fragment below a join: what it reads and the edge its rows go to.
#[derive(Clone)]
struct Feed {
    input: LocalInput,
    /// Source side first; never empty.
    stages: Vec<StagePlan>,
    guards: Vec<(usize, EventTimeGuard)>,
    exchange: Arc<StreamExchangePlan>,
}

/// Answers the source of a plan's leaf.
type Bind<'a> = dyn FnMut(&StreamSourcePlan) -> Result<SourceBinding, KrishivError> + 'a;

/// A streaming query, ready to be cut into tasks: the fragments below its joins, then the last one, which writes to
/// the sink. A fragment's number is its place.
#[derive(Clone)]
pub struct LoweredQuery {
    /// In plan order: a join's left input before its right one.
    sources: Vec<Arc<dyn StreamSource>>,
    /// Each before the fragment that reads it.
    feeds: Vec<Feed>,
    /// What the last fragment reads.
    input: LocalInput,
    /// Source side first; never empty.
    stages: Vec<StagePlan>,
    schema: SchemaRef,
    /// What the rows after the last stage are; `None` after a stage added by [`Self::then`].
    definition: Option<Definition>,
    /// The watermarks, each with the stage whose input its event times are read from; at most one
    /// per stage. They have no future-row policy here: that is a conf of the run ([`Self::tasks`]).
    guards: Vec<(usize, EventTimeGuard)>,
    /// Each watermark's delay in milliseconds.
    delays_ms: BTreeMap<WatermarkId, i64>,
}

impl fmt::Debug for LoweredQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<_> = self.stages.iter().map(StagePlan::name).collect();
        f.debug_struct("LoweredQuery")
            .field("sources", &self.sources)
            .field("feeds", &self.feeds.len())
            .field("stages", &names)
            .field("watermarks", &self.guards)
            .finish_non_exhaustive()
    }
}

/// What the tasks of one run share.
#[derive(Clone)]
pub struct TaskRun {
    /// How far the run's epochs are released; every task reads this one cell.
    pub released: ReleasedThrough,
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

/// Lowers `plan`: filters, projections, watermarks and deduplications over one streaming source or a join of two such
/// inputs, with at most one streaming aggregate above them, whose rows follow `mode`. `bind` answers the source of
/// each leaf, left to right.
///
/// # Errors
/// Those of `bind`; `UNSUPPORTED_FEATURE` for any other node, naming it, for an aggregate in
/// append mode, and for an expression a stream cannot evaluate (see [`stream_operators_over`]);
/// `INTERNAL_ERROR` when a bound column is not in the source's schema.
pub fn lower(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    mode: OutputMode,
    mut bind: impl FnMut(&StreamSourcePlan) -> Result<SourceBinding, KrishivError>,
) -> Result<LoweredQuery, KrishivError> {
    let mut lowered = lower_chain(plan, plan.root(), worker, Some(mode), &mut bind)?;
    lowered.read_event_times()?;
    Ok(lowered)
}

/// The query from `node` down to its sources. `mode` is the output mode of an aggregate among them,
/// `None` below one, where a second aggregate is refused.
fn lower_chain(
    plan: &PhysicalPlan,
    node: &PhysNode,
    worker: &WorkerContext,
    mode: Option<OutputMode>,
    bind: &mut Bind<'_>,
) -> Result<LoweredQuery, KrishivError> {
    let mut below = None;
    let chain = stream_operators_over(node, plan.env(), worker, |node| {
        let lowered = match (node, mode) {
            (PhysNode::StreamIncAggregate(aggregate), Some(mode)) => {
                let input = lower_chain(plan, &aggregate.input, worker, None, bind)?;
                input.no_join_below("a streaming aggregation")?;
                let (stage, schema, definition) =
                    aggregate_stage(plan, aggregate, worker, mode, &input)?;
                LoweredQuery {
                    definition: Some(definition),
                    ..input.then(stage, schema)
                }
            }
            (PhysNode::StreamDedup(dedup), _) if dedup.keys.is_empty() => {
                let mut input = lower_chain(plan, &dedup.input, worker, mode, bind)?;
                input.no_join_below("streaming deduplication")?;
                let fails = NoKeys(Arc::clone(input.schema()));
                input.stages.push(StagePlan::Stateless(Arc::new(fails)));
                input
            }
            (PhysNode::StreamDedup(dedup), _) => {
                let input = lower_chain(plan, &dedup.input, worker, mode, bind)?;
                input.no_join_below("streaming deduplication")?;
                let (stage, definition) = dedup_stage(dedup, &input)?;
                let schema = Arc::clone(input.schema());
                LoweredQuery {
                    definition: Some(definition),
                    ..input.then(stage, schema)
                }
            }
            (PhysNode::StreamWatermark(watermark), _) => {
                lower_chain(plan, &watermark.input, worker, mode, bind)?.watermark(watermark)?
            }
            (PhysNode::StreamSymmetricJoin(join), _) => join::lower_join(plan, join, worker, bind)?,
            (PhysNode::StreamStaticJoin(join), _) => {
                static_join::lower_static(plan, join, worker, mode, bind)?
            }
            (node, _) => lower_source(node, bind)?,
        };
        let schema = Arc::clone(&lowered.schema);
        below = Some(lowered);
        Ok(schema)
    })?;
    above(below, node, chain.operators)
}

/// `below` with `operators`, lowered from the filters, projections and generators at `top`, between it and
/// the sink.
fn above(
    below: Option<LoweredQuery>,
    top: &PhysNode,
    operators: Vec<Arc<dyn Operator>>,
) -> Result<LoweredQuery, KrishivError> {
    let mut lowered = below.ok_or_else(|| {
        KrishivError::from(InternalError {
            message: "a streaming plan was lowered without its source".to_owned(),
        })
    })?;
    if let Some(last) = operators.last() {
        lowered.schema = last.schema();
    }
    if let Some(definition) = &lowered.definition {
        lowered.definition = Some(definition.above(top)?);
    }
    lowered
        .stages
        .extend(operators.into_iter().map(StagePlan::Stateless));
    Ok(lowered)
}

/// The leaf `node` alone, which must be a streaming source.
fn lower_source(node: &PhysNode, bind: &mut Bind<'_>) -> Result<LoweredQuery, KrishivError> {
    let PhysNode::StreamSource(leaf) = node else {
        return Err(unsupported(format!(
            "the operator {} in a streaming query",
            node_name(node)
        )));
    };
    let SourceBinding { source, columns } = bind(leaf)?;
    let select = Select::new(&source.schema(), columns)?;
    let schema = Arc::clone(&select.schema);
    let definition = Definition::source(source.id(), &schema)?;
    Ok(LoweredQuery {
        input: LocalInput::Source(source.id()),
        sources: vec![source],
        feeds: Vec::new(),
        stages: vec![StagePlan::Stateless(Arc::new(select))],
        schema,
        definition: Some(definition),
        guards: Vec::new(),
        delays_ms: BTreeMap::new(),
    })
}

/// The stage of the aggregate `node` over `input`, and the columns of its rows.
fn aggregate_stage(
    plan: &PhysicalPlan,
    node: &StreamAggregatePlan,
    worker: &WorkerContext,
    mode: OutputMode,
    input: &LoweredQuery,
) -> Result<(StatefulStage, SchemaRef, Definition), KrishivError> {
    let (hashes, definition) = input.defined()?.aggregate(&node.aggregate)?;
    let time = aggregate_time(node)?;
    let output = match mode {
        OutputMode::Update => StreamAggregateOutput::Update,
        OutputMode::Complete => StreamAggregateOutput::Complete,
        OutputMode::Append if time.is_some() => StreamAggregateOutput::Append,
        OutputMode::Append => {
            return Err(unsupported(
                "a streaming aggregate without a watermark in append output mode".to_owned(),
            ));
        }
    };
    let (moments, udafs) = stream_aggregate_rules(plan, worker);
    let eval = StreamAggregateEval {
        ansi: plan.env().ansi,
        moments,
        udafs,
    };
    let (aggregate, key_types) = aggregate_parts(node, Arc::clone(input.schema()), eval)?;
    let keyed = KeyedAggregate::new(aggregate.clone())?;
    let mut key = Vec::new();
    let mut value = Vec::new();
    for (at, field) in keyed.state_schema().fields().iter().enumerate() {
        let data_type = DataType::from_arrow_field(field)?;
        let column = StructField::new(field.name(), data_type, field.is_nullable());
        if at < keyed.keys() {
            key.push(column);
        } else {
            value.push(column);
        }
    }
    let schema = Arc::clone(keyed.output_schema());
    let state_name = StreamAggregate::state_name(&key_types, time)?;
    let stage = StatefulStage {
        name: "StreamIncAggregate",
        descriptor: OperatorDescriptor::new(OperatorKind::StateStoreSave, key, value)
            .with_state_name(state_name)
            .with_lineage(hashes.lineage)
            .with_detail(hashes.detail),
        build: Arc::new(move |state: StageState| {
            let operator = StreamAggregate::new(StreamAggregateSpec {
                operator: state.operator,
                aggregate: aggregate.clone(),
                key_types: key_types.clone(),
                time,
                output,
                backend: state.backend,
                layout: state.layout,
                restore: state.restore,
            })?;
            Ok(Arc::new(operator) as Arc<dyn StreamStateOp>)
        }),
    };
    Ok((stage, schema, definition))
}

/// The stage of the deduplication `node` over `input`; its rows have the input's columns.
fn dedup_stage(
    node: &StreamDedupPlan,
    input: &LoweredQuery,
) -> Result<(StatefulStage, Definition), KrishivError> {
    if let Some(fault) = node.fault() {
        return Err(InternalError {
            message: fault.to_owned(),
        }
        .into());
    }
    let (hashes, definition) = input.defined()?.dedup(node)?;
    let schema = Arc::clone(input.schema());
    let mut key = Vec::with_capacity(node.keys.len());
    for part in &node.keys {
        let field = schema.field(part.column);
        // A window's part goes by the names of both, as `window.start`.
        let name = match (part.field, field.data_type()) {
            (Some(at), arrow_schema::DataType::Struct(ends)) => {
                let end = ends.get(at).map_or("", |end| end.name());
                format!("{}.{end}", field.name())
            }
            _ => field.name().clone(),
        };
        let nullable = field.is_nullable();
        key.push(StructField::new(name, part.data_type.clone(), nullable));
    }
    let names = dedup_state_names(node)?;
    let mut names = names.into_iter();
    let unnamed = || InternalError {
        message: "a stream deduplication has a state without a name".to_owned(),
    };
    let state_name = names.next().ok_or_else(unnamed)?;
    let (kind, value, index) = match node.kind {
        StreamDedupKind::Keys => (OperatorKind::Dedupe, Vec::new(), None),
        StreamDedupKind::WithinWatermark { .. } => {
            // Spark's name for the value.
            let expires = StructField::new("expiresAtMicros", DataType::Long, false);
            let index = StateSchemas {
                key: std::iter::once(&expires).chain(&key).cloned().collect(),
                value: Vec::new(),
                value_encoding_version: 1,
            };
            let index = (names.next().ok_or_else(unnamed)?, index);
            (
                OperatorKind::DedupeWithinWatermark,
                vec![expires],
                Some(index),
            )
        }
    };
    let mut descriptor = OperatorDescriptor::new(kind, key, value)
        .with_state_name(state_name)
        .with_lineage(hashes.lineage)
        .with_detail(hashes.detail);
    descriptor.states.extend(index);
    let node = node.clone();
    let stage = StatefulStage {
        name: "StreamDedup",
        descriptor,
        build: Arc::new(move |state: StageState| {
            let schema = Arc::clone(&schema);
            let mut spec = dedup_spec(&node, schema, state.backend, state.layout, state.restore)?;
            spec.operator = state.operator;
            Ok(Arc::new(StreamDedup::new(spec)?) as Arc<dyn StreamStateOp>)
        }),
    };
    Ok((stage, definition))
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

impl LoweredQuery {
    /// What the rows are, for the hashes of a stateful operator over them.
    fn defined(&self) -> Result<&Definition, KrishivError> {
        self.definition.as_ref().ok_or_else(|| {
            InternalError {
                message: "a stateful streaming operator over rows without a definition".to_owned(),
            }
            .into()
        })
    }

    /// The delay of every watermark of the query, in milliseconds.
    #[must_use]
    pub fn delays_ms(&self) -> &BTreeMap<WatermarkId, i64> {
        &self.delays_ms
    }

    /// What the query's watermarks do with rows too far in the future, by the run's fixed confs
    /// `conf`: `None` without a limit or without a watermark.
    fn future_rows(
        &self,
        conf: &BTreeMap<String, String>,
    ) -> Result<Option<FutureRowsPolicy>, KrishivError> {
        if self.guards.is_empty() && self.feeds.iter().all(|feed| feed.guards.is_empty()) {
            return Ok(None);
        }
        // `run_query` refuses the continuous profile, the only one with a lowest limit.
        let policy = FutureRowsPolicy::resolve(conf, None)?;
        refuse_side_output(policy.as_ref())?;
        Ok(policy)
    }

    /// Checks the confs the query's watermarks read, before a checkpoint is touched. [`Self::tasks`]
    /// checks them again.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` for a future-row limit or action that is not valid, and for
    /// `side_output` with a limit: no query has a future-row table yet.
    pub fn check_at_start(&self, conf: &BTreeMap<String, String>) -> Result<(), KrishivError> {
        self.future_rows(conf).map(|_| ())
    }

    /// Gives a watermark on the last stage's rows a stage to be read at: event times are read from a stage's input.
    fn read_event_times(&mut self) -> Result<(), KrishivError> {
        if self.guards.iter().any(|(at, _)| *at == self.stages.len()) {
            self.pass_through()?;
        }
        Ok(())
    }

    /// The query with the watermark `node` on its rows: the next stage reads the event times.
    fn watermark(mut self, node: &StreamWatermarkPlan) -> Result<Self, KrishivError> {
        self.read_event_times()?;
        let field = self.schema.fields().get(node.column).ok_or_else(|| {
            KrishivError::from(InternalError {
                message: format!("a watermark on column {} its rows do not have", node.column),
            })
        })?;
        let column = match field.data_type() {
            arrow_schema::DataType::Struct(_) => EventTimeColumn::WindowEnd(node.column),
            _ => EventTimeColumn::Timestamp(node.column),
        };
        let guard = EventTimeGuard {
            watermark: node.id,
            column,
            policy: None,
        };
        self.guards.push((self.stages.len(), guard));
        if (self.delays_ms.insert(node.id, node.delay_us / 1000)).is_some() {
            return Err(InternalError {
                message: format!("two watermarks with the id {}", node.id.0),
            }
            .into());
        }
        Ok(self)
    }

    /// Adds a stage that hands every row on as it is.
    fn pass_through(&mut self) -> Result<(), KrishivError> {
        let all = Select::new(&self.schema, (0..self.schema.fields().len()).collect())?;
        self.stages.push(StagePlan::Stateless(Arc::new(all)));
        Ok(())
    }

    /// The sources, in plan order.
    #[must_use]
    pub fn sources(&self) -> &[Arc<dyn StreamSource>] {
        &self.sources
    }

    /// The rows the sink gets.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The query with `stage` between its last stage and the sink, which then gets rows of `schema`.
    #[must_use]
    pub fn then(mut self, stage: StatefulStage, schema: SchemaRef) -> Self {
        self.stages.push(StagePlan::Stateful(stage));
        self.schema = schema;
        self.definition = None;
        self
    }

    /// The operators that keep state, the one nearest the sink first: the order of
    /// [`StatePlan::operators`](crate::recovery::StatePlan).
    #[must_use]
    pub fn stateful(&self) -> Vec<OperatorDescriptor> {
        let below = self.feeds.iter().rev().flat_map(|f| f.stages.iter().rev());
        (self.stages.iter().rev().chain(below))
            .filter_map(|stage| match stage {
                StagePlan::Stateless(_) | StagePlan::Static(_) => None,
                StagePlan::Stateful(stage) => Some(stage.descriptor.clone()),
            })
            .collect()
    }

    /// The query's tasks: partitions `0..count` of each fragment, whose stateful stages go on from what
    /// `state` gave them.
    ///
    /// # Errors
    /// Those of a stage's factory; `UNSUPPORTED_FEATURE` for a query with state in more than one
    /// task or over more than one state partition; `INTERNAL_ERROR` when `state` is not of this
    /// query; those of [`Self::check_at_start`] for the run's confs.
    pub fn tasks(
        &self,
        run: &TaskRun,
        count: u32,
        state: &StateAssignment,
    ) -> Result<Vec<LocalTask>, KrishivError> {
        let mut built = self.build(run, state)?;
        let last = built.pop().unwrap_or_default();
        let stateful = !state.operators.is_empty();
        if stateful && (count != 1 || state.partitions != 1) {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "a streaming query with state in {count} tasks and {} state partitions",
                    state.partitions
                ),
            }
            .into());
        }
        let policy = self.future_rows(&run.conf)?;
        let mut tasks = Vec::new();
        for ((fragment, feed), stages) in (0..).zip(&self.feeds).zip(built) {
            let output = LocalOutput::Exchange(Arc::clone(&feed.exchange));
            let parts = (
                &feed.input,
                &feed.stages[..],
                &guarded(&feed.guards, policy),
            );
            tasks.extend(fragment_tasks(
                run, fragment, count, parts, &stages, &output,
            ));
        }
        let fragment = u32::try_from(self.feeds.len())
            .map_err(|_| internal("a streaming query of too many fragments".to_owned()))?;
        let parts = (
            &self.input,
            &self.stages[..],
            &guarded(&self.guards, policy),
        );
        let output = LocalOutput::Sink;
        tasks.extend(fragment_tasks(run, fragment, count, parts, &last, &output));
        Ok(tasks)
    }

    /// The stages of every fragment, source side first, each stateful one built from its entry in `state`, whose
    /// operators are listed from the sink.
    fn build(
        &self,
        run: &TaskRun,
        state: &StateAssignment,
    ) -> Result<Vec<Vec<Stage>>, KrishivError> {
        let other = || {
            internal(format!(
                "{} operators were given state in a streaming query that keeps it in {}",
                state.operators.len(),
                self.stateful().len()
            ))
        };
        let mut assigned = state.operators.iter().rev();
        let mut build = |stage: &StagePlan| match stage {
            StagePlan::Stateless(op) => Ok(Stage::Stateless(Arc::clone(op))),
            StagePlan::Static(join) => Ok(Stage::Stateful(join.operator())),
            StagePlan::Stateful(stage) => {
                let given = assigned.next().filter(|a| a.descriptor == stage.descriptor);
                let (Some(given), Some(backend)) = (given, &state.backend) else {
                    return Err(other());
                };
                let operator = (stage.build)(StageState {
                    operator: given.id,
                    backend: Arc::clone(backend),
                    layout: given.layout.clone(),
                    restore: given.restore.clone(),
                    conf: Arc::clone(&run.conf),
                })?;
                Ok(Stage::Stateful(operator))
            }
        };
        let fragments = (self.feeds.iter().map(|feed| &feed.stages)).chain([&self.stages]);
        let built = fragments
            .map(|stages| stages.iter().map(&mut build).collect())
            .collect::<Result<_, _>>()?;
        match assigned.next() {
            Some(_) => Err(other()),
            None => Ok(built),
        }
    }
}

/// `guards` with the run's future-row `policy`.
fn guarded(
    guards: &[(usize, EventTimeGuard)],
    policy: Option<FutureRowsPolicy>,
) -> Vec<(usize, EventTimeGuard)> {
    (guards.iter())
        .map(|&(at, guard)| (at, EventTimeGuard { policy, ..guard }))
        .collect()
}

/// Partitions `0..count` of `fragment`, which reads, runs and guards `parts`; `stages` are its operators.
fn fragment_tasks(
    run: &TaskRun,
    fragment: u32,
    count: u32,
    parts: (&LocalInput, &[StagePlan], &Vec<(usize, EventTimeGuard)>),
    stages: &[Stage],
    output: &LocalOutput,
) -> Vec<LocalTask> {
    let (input, plans, guards) = parts;
    // A task without state owns no key group; the one task with state owns them all.
    let stateful = plans.iter().any(|s| matches!(s, StagePlan::Stateful(_)));
    let key_groups = if stateful { 0..KEY_GROUPS } else { 0..0 };
    let task = |partition| {
        let (query, executor) = (Arc::clone(&run.query), Arc::clone(&run.executor));
        let exec = TaskContext::for_stream(query, executor, OperatorId(0), "StreamTask");
        LocalTask {
            ctx: StreamTaskContext {
                query: run.query_id,
                task: TaskId {
                    fragment,
                    partition,
                },
                generation: run.generation,
                writer: run.writer,
                conf: Arc::clone(&run.conf),
                key_groups: key_groups.clone(),
                exec: Arc::new(exec),
                released: run.released.clone(),
            },
            input: input.clone(),
            output: output.clone(),
            stages: stages.to_vec(),
            guards: guards.clone(),
            contexts: stage_contexts(plans.iter().map(StagePlan::name).collect(), run.clone()),
        }
    };
    (0..count).map(task).collect()
}

/// The context of each stage, by its name, for one epoch, whose batch time is the clock of the stage's
/// expressions. Operator 0 is the task itself.
pub(crate) fn stage_contexts(names: Vec<&'static str>, run: TaskRun) -> EpochContexts {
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

/// The node's name as its `Debug` form starts.
pub(crate) fn node_name(node: &PhysNode) -> String {
    let text = format!("{node:?}");
    let end = text.find(|c: char| !c.is_alphanumeric());
    text[..end.unwrap_or(text.len())].to_owned()
}

/// The first stage of every chain: the leaf's columns out of the source's.
pub(crate) struct Select {
    columns: Vec<usize>,
    schema: SchemaRef,
}

impl Select {
    pub(crate) fn new(source: &SchemaRef, columns: Vec<usize>) -> Result<Self, KrishivError> {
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

/// The stage of a deduplication by no columns (`dropDuplicates([])`). As in Spark the query starts, and
/// its first batch with rows fails.
struct NoKeys(SchemaRef);

impl Operator for NoKeys {
    fn name(&self) -> &'static str {
        "StreamDedup"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0)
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
        _input: &Batch,
        _local: &mut LocalState,
    ) -> krishiv_exec::Result<OperatorOutput> {
        Err(KrishivStreamKeysEmpty {}.into())
    }
}

#[cfg(test)]
pub(crate) mod tests;
