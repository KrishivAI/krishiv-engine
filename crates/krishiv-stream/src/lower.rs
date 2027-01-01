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
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::aggregate::keyed_state::KeyedAggregate;
use krishiv_exec::aggregate::observes_order;
use krishiv_exec::physical::{
    PhysNode, PhysicalPlan, StreamAggregatePlan, StreamDedupKind, StreamDedupPlan,
    StreamExchangePlan, StreamSourcePlan, StreamWatermarkPlan, WorkerContext,
    stream_aggregate_rules, stream_operators_over,
};
use krishiv_exec::{
    Executor, LocalState, Operator, OperatorId, OperatorOutput, QueryContext, TaskContext,
};
use krishiv_kernels::hash::routing::key_group_range;
use krishiv_state::{StateBackend, StateOperatorId};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, QueryId, TaskId, WatermarkId};
use krishiv_types::{DataType, StructField};

use crate::aggregate::lower::{StreamAggregateEval, aggregate_parts};
use crate::aggregate::{StreamAggregate, StreamAggregateOutput, StreamAggregateSpec};
use crate::checkpoint_file::WriterId;
use crate::context::StreamTaskContext;
use crate::dedup::StreamDedup;
use crate::dedup::lower::{dedup_spec, dedup_state_names};
use crate::definition::Definition;
use crate::future_rows::EventTimeGuard;
use crate::late::EventTimeColumn;
use crate::local::{LocalInput, LocalOutput, LocalTask};
use crate::operator::StreamStateOp;
use crate::plan_check::{OperatorDescriptor, OperatorKind, StateSchemas};
use crate::recovery::{FallBackFacts, StateAssignment};
use crate::released::ReleasedThrough;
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
    /// What in it can give other rows, or keep other state, when the same rows come in another
    /// order; `None` when nothing does.
    pub order_dependent: Option<String>,
    /// The columns of its input whose hash is the key group of a row's state, in hash order; empty
    /// when every row has the same one. `None` when no whole columns give it, so the rows cannot be
    /// sent to several partitions.
    pub keys: Option<Vec<usize>>,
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
    /// With the columns of its input.
    Stateful(StatefulStage, SchemaRef),
}

impl StagePlan {
    fn name(&self) -> &'static str {
        match self {
            Self::Stateless(op) => op.name(),
            Self::Stateful(stage, _) => stage.name,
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
    /// per stage.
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
/// at most one streaming aggregate among them, whose rows follow `mode`. `bind` answers the source of the plan's
/// leaf.
///
/// # Errors
/// Those of `bind`; `UNSUPPORTED_FEATURE` for any other node, naming it, for an aggregate in
/// append mode, and for an expression a stream cannot evaluate (see [`stream_operators_over`]);
/// `INTERNAL_ERROR` when a bound column is not in the source's schema.
pub fn lower(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    mode: OutputMode,
    bind: impl FnOnce(&StreamSourcePlan) -> Result<SourceBinding, KrishivError>,
) -> Result<LoweredQuery, KrishivError> {
    let mut lowered = lower_chain(plan, plan.root(), worker, Some(mode), bind)?;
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

/// The stages from `node` down to the source. `mode` is the output mode of an aggregate among them,
/// `None` below one, where a second aggregate is refused.
fn lower_chain<B>(
    plan: &PhysicalPlan,
    node: &PhysNode,
    worker: &WorkerContext,
    mode: Option<OutputMode>,
    bind: B,
) -> Result<LoweredQuery, KrishivError>
where
    B: FnOnce(&StreamSourcePlan) -> Result<SourceBinding, KrishivError>,
{
    let mut below = None;
    let chain = stream_operators_over(node, plan.env(), worker, |node| {
        let lowered = match (node, mode) {
            (PhysNode::StreamIncAggregate(aggregate), Some(mode)) => {
                let input = lower_chain(plan, &aggregate.input, worker, None, bind)?;
                let (stage, schema, definition) =
                    aggregate_stage(plan, aggregate, worker, mode, &input)?;
                LoweredQuery {
                    definition: Some(definition),
                    ..input.then(stage, schema)
                }
            }
            (PhysNode::StreamDedup(dedup), _) => {
                let input = lower_chain(plan, &dedup.input, worker, mode, bind)?;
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
    let output = match mode {
        OutputMode::Update => StreamAggregateOutput::Update,
        OutputMode::Complete => StreamAggregateOutput::Complete,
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
    let order_dependent = (aggregate.aggregates.iter())
        .find(|a| observes_order(a))
        .map(|a| a.name.clone());
    let state_name = StreamAggregate::state_name(&key_types)?;
    let stage = StatefulStage {
        name: "StreamIncAggregate",
        descriptor: OperatorDescriptor::new(OperatorKind::StateStoreSave, key, value)
            .with_state_name(state_name)
            .with_lineage(hashes.lineage)
            .with_detail(hashes.detail),
        order_dependent,
        keys: Some(node.aggregate.group_by.clone()),
        build: Arc::new(move |state: StageState| {
            let operator = StreamAggregate::new(StreamAggregateSpec {
                operator: state.operator,
                aggregate: aggregate.clone(),
                key_types: key_types.clone(),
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
    // The first row of a key passes and the others do not, which only shows when they differ.
    let whole_row = (0..schema.fields().len()).all(|at| {
        (node.keys.iter())
            .any(|k| k.column == at && k.field.is_none() && equal_is_identical(&k.data_type))
    });
    let order_dependent = (!whole_row).then(|| {
        match node.kind {
            StreamDedupKind::Keys => "dropDuplicates",
            StreamDedupKind::WithinWatermark { .. } => "dropDuplicatesWithinWatermark",
        }
        .to_owned()
    });
    let keys = (node.keys.iter())
        .map(|k| k.field.is_none().then_some(k.column))
        .collect();
    let node = node.clone();
    let stage = StatefulStage {
        name: "StreamDedup",
        descriptor,
        order_dependent,
        // A window's part is hashed by itself, which an exchange by whole columns cannot do.
        keys,
        build: Arc::new(move |state: StageState| {
            let schema = Arc::clone(&schema);
            let mut spec = dedup_spec(&node, schema, state.backend, state.layout, state.restore)?;
            spec.operator = state.operator;
            Ok(Arc::new(StreamDedup::new(spec)?) as Arc<dyn StreamStateOp>)
        }),
    };
    Ok((stage, definition))
}

/// Whether two equal values of the type are the same bytes. Not so for the two zeros and the NaNs of
/// a float, nor for strings under a collation; a type not listed here counts as unknown.
fn equal_is_identical(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Decimal(_)
            | DataType::Date
            | DataType::Timestamp
            | DataType::TimestampNtz
            | DataType::String
            | DataType::Binary
    )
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

    /// The delay of every watermark of the query, in milliseconds.
    #[must_use]
    pub fn delays_ms(&self) -> &BTreeMap<WatermarkId, i64> {
        &self.delays_ms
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
        let input = std::mem::replace(&mut self.schema, schema);
        self.stages.push(StagePlan::Stateful(stage, input));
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
                StagePlan::Stateful(stage, _) => Some(stage.descriptor.clone()),
            })
            .collect()
    }

    /// What a start needs to know of the query before it falls back to an older checkpoint and runs
    /// epochs again. `source` is what messages call the source. The filters, projections and
    /// generators are deterministic: [`lower`] refuses others.
    #[must_use]
    pub fn fall_back_facts(&self, source: &str) -> FallBackFacts {
        let order_dependent = (self.stages.iter()).find_map(|stage| match stage {
            StagePlan::Stateless(_) => None,
            StagePlan::Stateful(stage, _) => stage.order_dependent.clone(),
        });
        let read = &self.source;
        let named = |yes: bool| yes.then(|| source.to_owned());
        FallBackFacts {
            non_deterministic: named(!read.replayable()).or(order_dependent),
            destructive_sources: named(read.committed_is_destructive()).into_iter().collect(),
            lossy_sources: named(read.may_lose())
                .map(|name| (name, read.loss_option().to_owned()))
                .into_iter()
                .collect(),
        }
    }

    /// The query's tasks. `count` tasks read the source, and without state they run every stage.
    /// State in one partition is kept by the one task that reads the source. State in more
    /// partitions cuts the stages before each stateful one: a fragment per piece, with a task per
    /// state partition from the first stateful stage on, each getting the rows of its key groups
    /// over an exchange. The stateful stages go on from what `state` gave them.
    ///
    /// # Errors
    /// Those of a stage's factory; `UNSUPPORTED_FEATURE` for a query with state whose source is read
    /// by more than one task, or whose state is in several partitions that its rows cannot be sent
    /// to by whole columns; `INTERNAL_ERROR` when `state` is not of this query.
    pub fn tasks(
        &self,
        run: &TaskRun,
        count: u32,
        state: &StateAssignment,
    ) -> Result<Vec<LocalTask>, KrishivError> {
        let stages = self.build(state)?;
        let stateful = !state.operators.is_empty();
        if stateful && count != 1 {
            return Err(unsupported(format!(
                "a streaming query with state whose source is read by {count} tasks"
            )));
        }
        let cuts = if stateful && state.partitions != 1 {
            self.cuts()?
        } else {
            Vec::new()
        };
        let mut tasks = Vec::new();
        let mut from = 0;
        for fragment in 0..=cuts.len() {
            let cut = cuts.get(fragment);
            let to = cut.map_or(stages.len(), |(at, _)| *at);
            // The first fragment's tasks read the source; each later one reads the edge before it.
            let edge = fragment.checked_sub(1).map(edge_id).transpose()?;
            let partitions = if edge.is_some() {
                state.partitions
            } else {
                count
            };
            for partition in 0..partitions {
                let task = TaskId {
                    fragment: edge_id(fragment)?.0,
                    partition,
                };
                let keeps_state = edge.is_some() || (stateful && cuts.is_empty());
                let (query, executor) = (Arc::clone(&run.query), Arc::clone(&run.executor));
                let exec = TaskContext::for_stream(query, executor, OperatorId(0), "StreamTask");
                tasks.push(LocalTask {
                    ctx: StreamTaskContext {
                        query: run.query_id,
                        task,
                        generation: run.generation,
                        writer: run.writer,
                        conf: Arc::clone(&run.conf),
                        // A task without state owns no key group.
                        key_groups: if keeps_state {
                            key_group_range(partition, partitions)
                        } else {
                            0..0
                        },
                        exec: Arc::new(exec),
                        released: run.released.clone(),
                    },
                    input: edge.map_or_else(
                        || LocalInput::Source(self.source.id()),
                        |edge| LocalInput::Edges(vec![edge]),
                    ),
                    output: cut.map_or(LocalOutput::Sink, |(_, exchange)| {
                        LocalOutput::Exchange(Arc::clone(exchange))
                    }),
                    stages: stages.get(from..to).unwrap_or_default().to_vec(),
                    guards: (self.guards.iter())
                        .filter(|(at, _)| (from..to).contains(at))
                        .map(|(at, guard)| (at - from, *guard))
                        .collect(),
                    contexts: stage_contexts(
                        (self.stages.iter().map(StagePlan::name))
                            .skip(from)
                            .take(to - from)
                            .collect(),
                        run.clone(),
                    ),
                });
            }
            from = to;
        }
        Ok(tasks)
    }

    /// Where the stages are cut when the state is in several partitions: each stateful stage, and
    /// the exchange that brings its rows. The first stage reads the source, so no piece is empty.
    fn cuts(&self) -> Result<Vec<(usize, Arc<StreamExchangePlan>)>, KrishivError> {
        let mut cuts = Vec::new();
        for (at, stage) in self.stages.iter().enumerate() {
            let StagePlan::Stateful(stage, input) = stage else {
                continue;
            };
            let keys = stage.keys.clone().ok_or_else(|| {
                unsupported(format!(
                    "the operator {} with a part of a column as key, in several state partitions",
                    stage.name
                ))
            })?;
            let exchange = StreamExchangePlan {
                edge: edge_id(cuts.len())?,
                // The stages before the cut are the input; nothing reads this one.
                input: Box::new(PhysNode::OneRow),
                keys,
                schema: Arc::clone(input),
            };
            cuts.push((at, Arc::new(exchange)));
        }
        Ok(cuts)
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
                StagePlan::Stateful(stage, _) => {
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

/// The edge after the fragment `at`, which has the same number.
fn edge_id(at: usize) -> Result<EdgeId, KrishivError> {
    u32::try_from(at).map(EdgeId).map_err(|_| {
        InternalError {
            message: format!("a streaming query of {at} fragments"),
        }
        .into()
    })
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

#[cfg(test)]
pub(crate) mod tests;
