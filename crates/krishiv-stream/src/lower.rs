// SPDX-License-Identifier: Apache-2.0
//! From a physical plan to the tasks of a streaming query (0.4 DS-2 design §2): the source it reads
//! and the stages each source task runs between the source and the sink.
//!
//! Every task runs the same chain. Which splits a task reads is the coordinator's choice per epoch,
//! so the number of tasks is the caller's and does not follow the number of splits. A chain with a
//! [`StatefulStage`] runs as one task that owns every key group: nothing sends a row to the task of
//! its key yet. A streaming aggregate is such a stage; the filters, projections and generators above
//! it run in the same task.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivStreamKeysEmpty, KrishivUnsupportedFeature,
    LegacyErrorTemp3076,
};
use krishiv_exec::aggregate::keyed_state::KeyedAggregate;
use krishiv_exec::physical::{
    PhysNode, PhysicalPlan, StreamAggregatePlan, StreamDedupKind, StreamDedupPlan,
    StreamSessionPlan, StreamSourcePlan, StreamWatermarkPlan, WorkerContext,
    stream_aggregate_rules, stream_operators_over,
};
use krishiv_exec::rows::norm_key::NormKeyEncoder;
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
use crate::session::{SessionAggregate, SessionAggregateSpec, SessionOutput, session_state_names};
use crate::sinks::memory::OutputMode;
use crate::source::StreamSource;
use crate::state_layout::{OperatorLayout, RestoreFrom};
use crate::task::{EpochContexts, Stage};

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
}

impl StagePlan {
    fn name(&self) -> &'static str {
        match self {
            Self::Stateless(op) => op.name(),
            Self::Stateful(stage) => stage.name,
        }
    }
}

/// A streaming query, ready to be cut into tasks.
#[derive(Clone)]
pub struct LoweredQuery {
    source: Arc<dyn StreamSource>,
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
            .field("source", &self.source)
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

/// Lowers `plan`: filters, projections, watermarks and deduplications over one streaming source, with
/// streaming aggregates among them, whose rows follow `mode`: any number in append mode, else at most one. `bind`
/// answers the source of the plan's leaf.
///
/// # Errors
/// Those of `bind`; `UNSUPPORTED_FEATURE` for any other node, naming it, for an aggregate in
/// append mode without a watermark on a grouping key, for a session window in update mode, and for an
/// expression a stream cannot evaluate (see [`stream_operators_over`]); `_LEGACY_ERROR_TEMP_3076` for a
/// watermark above an aggregate that has another one below it;
/// `INTERNAL_ERROR` when a bound column is not in the source's schema.
pub fn lower(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    mode: OutputMode,
    bind: impl FnOnce(&StreamSourcePlan) -> Result<SourceBinding, KrishivError>,
) -> Result<LoweredQuery, KrishivError> {
    let mut lowered = lower_chain(plan, plan.root(), worker, Some(mode), None, bind)?;
    lowered.one_watermark()?;
    // Event times are read from a stage's input, so a watermark on the query's result needs one.
    if lowered
        .guards
        .iter()
        .any(|(at, _)| *at == lowered.stages.len())
    {
        lowered.pass_through()?;
    }
    Ok(lowered)
}

/// The mode of the aggregates below one in `mode`: its rows are final only in append mode, so only then can another
/// aggregate read them.
fn below(mode: OutputMode) -> Option<OutputMode> {
    Some(mode).filter(|mode| *mode == OutputMode::Append)
}

/// The stages from `node` down to the source. `mode` is the output mode of an aggregate among them,
/// `None` below one in update and complete mode, where a second aggregate is refused. `session` is the column of
/// these stages' rows that holds each row's own session window, for the aggregate by session that reads them.
fn lower_chain<B>(
    plan: &PhysicalPlan,
    node: &PhysNode,
    worker: &WorkerContext,
    mode: Option<OutputMode>,
    session: Option<usize>,
    bind: B,
) -> Result<LoweredQuery, KrishivError>
where
    B: FnOnce(&StreamSourcePlan) -> Result<SourceBinding, KrishivError>,
{
    let mut under = None;
    let chain = stream_operators_over(node, plan.env(), worker, |node| {
        let lowered = match (node, mode) {
            (PhysNode::StreamIncAggregate(aggregate), Some(mode)) => {
                let input = lower_chain(plan, &aggregate.input, worker, below(mode), None, bind)?;
                let (stage, schema, definition) =
                    aggregate_stage(plan, aggregate, worker, mode, &input)?;
                LoweredQuery {
                    definition: Some(definition),
                    ..input.then(stage, schema)
                }
            }
            (PhysNode::StreamSessionAggregate(node), Some(mode)) => {
                let window = Some(node.session);
                let input = lower_chain(plan, &node.input, worker, below(mode), window, bind)?;
                let (stage, schema, definition) = session_stage(plan, node, worker, mode, &input)?;
                LoweredQuery {
                    definition: Some(definition),
                    ..input.then(stage, schema)
                }
            }
            (PhysNode::StreamDedup(dedup), _) if dedup.keys.is_empty() => {
                let mut input = lower_chain(plan, &dedup.input, worker, mode, None, bind)?;
                let fails = NoKeys(Arc::clone(input.schema()));
                input.stages.push(StagePlan::Stateless(Arc::new(fails)));
                input
            }
            (PhysNode::StreamDedup(dedup), _) => {
                let input = lower_chain(plan, &dedup.input, worker, mode, None, bind)?;
                let (stage, definition) = dedup_stage(dedup, &input)?;
                let schema = Arc::clone(input.schema());
                LoweredQuery {
                    definition: Some(definition),
                    ..input.then(stage, schema)
                }
            }
            (PhysNode::StreamWatermark(watermark), _) => {
                lower_chain(plan, &watermark.input, worker, mode, None, bind)?
                    .watermark(watermark)?
            }
            (node, _) => lower_source(node, bind)?,
        };
        let schema = Arc::clone(&lowered.schema);
        under = Some(lowered);
        Ok(schema)
    })?;
    above(under, node, session, chain.operators)
}

/// `below` with `operators`, lowered from the filters, projections and generators at `top`, between it and
/// the sink or the aggregate that reads the window in the column `session`.
fn above(
    below: Option<LoweredQuery>,
    top: &PhysNode,
    session: Option<usize>,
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
        lowered.definition = Some(definition.above(top, session)?);
    }
    lowered
        .stages
        .extend(operators.into_iter().map(StagePlan::Stateless));
    Ok(lowered)
}

/// The leaf `node` alone, which must be a streaming source.
fn lower_source(
    node: &PhysNode,
    bind: impl FnOnce(&StreamSourcePlan) -> Result<SourceBinding, KrishivError>,
) -> Result<LoweredQuery, KrishivError> {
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
        source,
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
    let (aggregate, key_types) = aggregate_parts(
        &node.aggregate,
        Arc::clone(input.schema()),
        aggregate_eval(plan, worker),
    )?;
    let keyed = KeyedAggregate::new(aggregate.clone())?;
    let (key, value) = state_columns(&keyed)?;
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

/// How the query of `plan` evaluates its aggregate functions.
fn aggregate_eval(plan: &PhysicalPlan, worker: &WorkerContext) -> StreamAggregateEval {
    let (moments, udafs) = stream_aggregate_rules(plan, worker);
    StreamAggregateEval {
        ansi: plan.env().ansi,
        moments,
        udafs,
    }
}

/// The columns of an aggregate's state: its grouping keys, and what its functions keep.
fn state_columns(
    keyed: &KeyedAggregate,
) -> Result<(Vec<StructField>, Vec<StructField>), KrishivError> {
    let mut key = (keyed.state_schema().fields().iter())
        .map(|field| {
            let data_type = DataType::from_arrow_field(field)?;
            Ok(StructField::new(
                field.name(),
                data_type,
                field.is_nullable(),
            ))
        })
        .collect::<Result<Vec<_>, KrishivError>>()?;
    let value = key.split_off(keyed.keys().min(key.len()));
    Ok((key, value))
}

/// The stage of the aggregate by session `node` over `input`, and the columns of its rows.
fn session_stage(
    plan: &PhysicalPlan,
    node: &StreamSessionPlan,
    worker: &WorkerContext,
    mode: OutputMode,
    input: &LoweredQuery,
) -> Result<(StatefulStage, SchemaRef, Definition), KrishivError> {
    if let Some(fault) = node.fault() {
        return Err(InternalError {
            message: fault.to_owned(),
        }
        .into());
    }
    let output = match mode {
        OutputMode::Complete => SessionOutput::Complete,
        OutputMode::Append if node.watermark => SessionOutput::Append,
        // `output_mode.rs` refuses both with Spark's error before a plan is lowered.
        OutputMode::Append => {
            return Err(unsupported(
                "a streaming aggregate without a watermark in append output mode".to_owned(),
            ));
        }
        OutputMode::Update => {
            return Err(unsupported(
                "a session window in update output mode".to_owned(),
            ));
        }
    };
    let (hashes, definition) = input.defined()?.aggregate(&node.aggregate)?;
    let (aggregate, key_types) = aggregate_parts(
        &node.aggregate,
        Arc::clone(input.schema()),
        aggregate_eval(plan, worker),
    )?;
    let session = (aggregate.group_by.iter())
        .position(|&column| column == node.session)
        .ok_or_else(|| {
            KrishivError::from(InternalError {
                message: "the session of a stream aggregate is no grouping key".to_owned(),
            })
        })?;
    let keyed = KeyedAggregate::new(aggregate.clone())?;
    let (key, value) = state_columns(&keyed)?;
    let mut others = key_types.clone();
    others.remove(session);
    let watermark = node.watermark;
    let [sessions, index] = session_state_names(&NormKeyEncoder::new(&others)?);
    let index_schemas = StateSchemas {
        key: key.clone(),
        value: Vec::new(),
        value_encoding_version: 1,
    };
    let mut descriptor =
        OperatorDescriptor::new(OperatorKind::SessionWindowStateStoreSave, key, value)
            .with_state_name(sessions)
            .with_lineage(hashes.lineage)
            .with_detail(hashes.detail);
    descriptor.states.insert(index, index_schemas);
    let schema = Arc::clone(keyed.output_schema());
    let stage = StatefulStage {
        name: "StreamSessionAggregate",
        descriptor,
        build: Arc::new(move |state: StageState| {
            let operator = SessionAggregate::new(SessionAggregateSpec {
                operator: state.operator,
                aggregate: aggregate.clone(),
                key_types: key_types.clone(),
                session,
                output,
                watermark,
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

    /// Refuses a watermark set above an aggregate that has another watermark below it, whether a second aggregate or
    /// the sink reads the rows. Spark refuses it once its watermark first advances; with the `min` policy and no
    /// aggregate above, it emits nothing instead. Neither watermark says which rows are late.
    fn one_watermark(&self) -> Result<(), KrishivError> {
        let aggregate = self.stages.iter().position(|stage| {
            matches!(stage, StagePlan::Stateful(s)
                if matches!(s.name, "StreamIncAggregate" | "StreamSessionAggregate"))
        });
        let above = |at: usize| self.guards.iter().any(|(guard, _)| *guard > at);
        if self.delays_ms.len() > 1 && aggregate.is_some_and(above) {
            return Err(LegacyErrorTemp3076 {
                config: "spark.sql.streaming.statefulOperator.allowMultiple".to_owned(),
            }
            .into());
        }
        Ok(())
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
        if self.guards.is_empty() {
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

    /// The query with the watermark `node` on its rows: the next stage reads the event times.
    fn watermark(mut self, node: &StreamWatermarkPlan) -> Result<Self, KrishivError> {
        if self.guards.iter().any(|(at, _)| *at == self.stages.len()) {
            self.pass_through()?;
        }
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
        (self.stages.iter().rev())
            .filter_map(|stage| match stage {
                StagePlan::Stateless(_) => None,
                StagePlan::Stateful(stage) => Some(stage.descriptor.clone()),
            })
            .collect()
    }

    /// The query's tasks: partitions `0..count` of fragment 0, whose stateful stages go on from what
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
        let stages = self.build(state)?;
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
        let guards: Vec<_> = (self.guards.iter())
            .map(|&(at, guard)| (at, EventTimeGuard { policy, ..guard }))
            .collect();
        // A task without state owns no key group; the one task with state owns them all.
        let key_groups = if stateful { 0..KEY_GROUPS } else { 0..0 };
        let task = |partition| {
            let task = TaskId {
                fragment: 0,
                partition,
            };
            let (query, executor) = (Arc::clone(&run.query), Arc::clone(&run.executor));
            let exec = TaskContext::for_stream(query, executor, OperatorId(0), "StreamTask");
            LocalTask {
                ctx: StreamTaskContext {
                    query: run.query_id,
                    task,
                    generation: run.generation,
                    writer: run.writer,
                    conf: Arc::clone(&run.conf),
                    key_groups: key_groups.clone(),
                    exec: Arc::new(exec),
                    released: run.released.clone(),
                },
                input: LocalInput::Source(self.source.id()),
                output: LocalOutput::Sink,
                stages: stages.clone(),
                guards: guards.clone(),
                contexts: stage_contexts(
                    self.stages.iter().map(StagePlan::name).collect(),
                    run.clone(),
                ),
            }
        };
        Ok((0..count).map(task).collect())
    }

    /// The stages, source side first, each stateful one built from its entry in `state`, whose
    /// operators are listed from the sink.
    fn build(&self, state: &StateAssignment) -> Result<Vec<Stage>, KrishivError> {
        let other = || InternalError {
            message: format!(
                "{} operators were given state in a streaming query that keeps it in {}",
                state.operators.len(),
                self.stateful().len()
            ),
        };
        let mut assigned = state.operators.iter().rev();
        let mut stages = Vec::with_capacity(self.stages.len());
        for stage in &self.stages {
            stages.push(match stage {
                StagePlan::Stateless(op) => Stage::Stateless(Arc::clone(op)),
                StagePlan::Stateful(stage) => {
                    let given = assigned.next().filter(|a| a.descriptor == stage.descriptor);
                    let (Some(given), Some(backend)) = (given, &state.backend) else {
                        return Err(other().into());
                    };
                    Stage::Stateful((stage.build)(StageState {
                        operator: given.id,
                        backend: Arc::clone(backend),
                        layout: given.layout.clone(),
                        restore: given.restore.clone(),
                    })?)
                }
            });
        }
        match assigned.next() {
            Some(_) => Err(other().into()),
            None => Ok(stages),
        }
    }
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
