// SPDX-License-Identifier: Apache-2.0
//! From [`PhysNode::PythonStateful`](krishiv_exec::physical::PhysNode::PythonStateful) to three stages of a
//! streaming query: the frame the user's code reads, [`StatefulOperator`], and its result in the engine's types.

use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_common::error::{KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::carrier::recarried_array;
use krishiv_exec::physical::{
    PhysicalPlan, PythonFrameSide, PythonInitialState, PythonStatefulPlan, WorkerContext,
    stream_stateful_callers,
};
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_exec::{LocalState, Operator, OperatorOutput, TaskContext};
use krishiv_plan::StatefulKind;
use krishiv_types::arrow::client_arrow_type;
use krishiv_types::batch::Batch;
use krishiv_types::{DataType, StructField};

use super::initial::{InitialPlan, InitialRows};
use super::layout::{STATE_NAME, internal};
use super::{
    GroupStateTimeout, ProcessorKind, ProcessorSpec, SharedCallerFactory, StatefulOperator,
    StatefulOperatorSpec, TimeMode,
};
use crate::lower::{LoweredQuery, StageState, StatefulStage};
use crate::operator::StreamStateOp;
use crate::plan_check::{OperatorDescriptor, OperatorKind};

/// A call of the user's code ends with the key that brings it to so many rows.
const MAX_ROWS_PER_CALL: usize = 10_000;

/// `input` and the stages of `plan`, a node of `query`, over it.
pub(crate) fn stateful_stages(
    query: &PhysicalPlan,
    plan: &PythonStatefulPlan,
    input: LoweredQuery,
    worker: &WorkerContext,
) -> Result<LoweredQuery, KrishivError> {
    let (hashes, definition) = input.defined()?.stateful(plan)?;
    let (first, side) = match (&plan.initial_state, plan.udf.sides.as_slice()) {
        (None, [side]) => (None, side),
        (Some(PythonInitialState::Apart { keys, .. }), [first, side]) => {
            (Some((keys, first)), side)
        }
        _ => {
            return Err(internal(
                "a stateful Python call whose sides are not its inputs",
            ));
        }
    };
    let keys = plan.keys.len();
    check_grouping(side, &plan.keys)?;
    let initial = match (first, query.initial_state(plan)) {
        (Some((columns, side)), Some(state)) => {
            check_grouping(side, columns)?;
            Some(Arc::new(InitialPlan::new(state, worker, side, keys)))
        }
        _ => None,
    };
    let key_types = side.types[..keys].to_vec();
    let event_time = match plan.event_time {
        None => None,
        Some(column) => {
            let at = side.columns[keys..].iter().position(|&own| own == column);
            Some(keys + at.ok_or_else(|| internal("the event time is no column of the input"))?)
        }
    };
    let framed = frame_schema(&side.names, &side.types, keys);
    let frame = Recarry::new("StatefulInput", side.columns.clone(), Arc::clone(&framed));

    let kind = processor_kind(&plan.kind);
    let (operator_kind, value) = match &plan.kind {
        StatefulKind::TransformWithState(_) => (OperatorKind::TransformWithState, Vec::new()),
        StatefulKind::GroupState { state, .. } => {
            let DataType::Struct(state) = state else {
                return Err(internal("a group state that is no struct"));
            };
            let fields = state.fields().to_vec();
            (OperatorKind::FlatMapGroupsWithState, fields)
        }
    };
    let key = (side.names.iter().zip(&key_types))
        .map(|(name, t)| StructField::new(name.clone(), t.clone(), true))
        .collect();
    let state_name = NormKeyEncoder::new(&key_types)?.state_name(STATE_NAME);
    let descriptor = OperatorDescriptor::new(operator_kind, key, value)
        .with_state_name(state_name)
        .with_lineage(hashes.lineage)
        .with_detail(hashes.detail);

    let result = |carrier: fn(ArrowType) -> ArrowType| -> SchemaRef {
        let fields = plan.udf.output.iter().map(|column| {
            let data_type = carrier(column.data_type.to_arrow());
            Field::new(&column.name, data_type, column.nullable)
        });
        Arc::new(Schema::new(fields.collect::<Vec<_>>()))
    };
    let client = result(|t| client_arrow_type(&t));
    let canonical = result(|t| t);
    let processor = ProcessorSpec {
        kind,
        event_time_ttl: worker.event_time_ttl(),
        output_mode: plan.output_mode,
        key_fields: framed.fields().iter().take(keys).cloned().collect(),
        input_schema: Arc::clone(&framed),
        output_schema: Arc::clone(&client),
        initial_state_schema: initial.as_ref().map(|initial| initial.schema()),
    };
    let callers = stream_stateful_callers(plan, worker, input.has_watermark())?
        .downcast::<SharedCallerFactory>()
        .map_err(|_| internal("the Python runtime gave no callers of stateful code"))?;
    let stage = StatefulStage {
        name: plan.kind.name(),
        descriptor,
        build: Arc::new(move |state: StageState| {
            let operator = StatefulOperator::new(StatefulOperatorSpec {
                operator: state.operator,
                layout: state.layout,
                processor: processor.clone(),
                key_ordinals: (0..keys).collect(),
                key_types: key_types.clone(),
                initial_state_key_ordinals: (0..initial.as_ref().map_or(0, |_| keys)).collect(),
                event_time,
                backend: state.backend,
                restore: state.restore,
                callers: Arc::clone(&callers),
                max_rows_per_call: MAX_ROWS_PER_CALL,
            })?;
            let operator = match &initial {
                Some(rows) => {
                    operator.with_initial_rows(Arc::clone(rows) as Arc<dyn InitialRows>)?
                }
                None => operator,
            };
            Ok(Arc::new(operator) as Arc<dyn StreamStateOp>)
        }),
    };
    let every = (0..client.fields().len()).collect();
    let result = Recarry::new("StatefulResult", every, Arc::clone(&canonical));
    Ok(input
        .then_operator(Arc::new(frame), framed)
        .then(stage, client)
        .then_operator(Arc::new(result), canonical)
        .with_definition(definition))
}

/// Checks that `keys`, the columns that group the rows, are the first columns of the frame.
fn check_grouping(side: &PythonFrameSide, keys: &[usize]) -> Result<(), KrishivError> {
    if side.columns.get(..keys.len()) == Some(keys) {
        return Ok(());
    }
    // Another column groups the rows, so the operator would need both for its state.
    Err(KrishivUnsupportedFeature {
        feature: "a collated grouping column of a stateful Python function in a streaming query"
            .to_owned(),
    }
    .into())
}

/// The columns of a frame side: the keys as the engine stores them, for the state, and the other columns as the
/// user's code reads them.
pub(super) fn frame_schema(names: &[String], types: &[DataType], keys: usize) -> SchemaRef {
    let fields = names.iter().zip(types).enumerate().map(|(at, (name, t))| {
        let arrow = t.to_arrow();
        let arrow = if at < keys {
            arrow
        } else {
            client_arrow_type(&arrow)
        };
        Field::new(name, arrow, true)
    });
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

fn processor_kind(kind: &StatefulKind) -> ProcessorKind {
    match kind {
        StatefulKind::TransformWithState(mode) => ProcessorKind::TransformWithState(match mode {
            krishiv_plan::TimeMode::None => TimeMode::None,
            krishiv_plan::TimeMode::ProcessingTime => TimeMode::ProcessingTime,
            krishiv_plan::TimeMode::EventTime => TimeMode::EventTime,
        }),
        StatefulKind::GroupState { timeout, .. } => ProcessorKind::GroupState(match timeout {
            krishiv_plan::GroupStateTimeout::None => GroupStateTimeout::None,
            krishiv_plan::GroupStateTimeout::ProcessingTime => GroupStateTimeout::ProcessingTime,
            krishiv_plan::GroupStateTimeout::EventTime => GroupStateTimeout::EventTime,
        }),
    }
}

/// Picks columns and gives them the Arrow types of `schema`, which holds the same values.
pub(super) struct Recarry {
    name: &'static str,
    columns: Vec<usize>,
    schema: SchemaRef,
}

impl Recarry {
    pub(super) fn new(name: &'static str, columns: Vec<usize>, schema: SchemaRef) -> Self {
        Self {
            name,
            columns,
            schema,
        }
    }

    pub(super) fn rows(&self, input: &Batch) -> krishiv_exec::Result<Batch> {
        let rows = input.project(&self.columns)?;
        let columns = (rows.data().columns().iter())
            .zip(self.schema.fields())
            .map(|(column, field)| recarried_array(column, field.data_type()))
            .collect::<krishiv_exec::Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
        let data = RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)
            .map_err(|e| internal(format!("rows of a stateful Python stage: {e}")))?;
        let (_, weights) = rows.into_parts();
        Batch::with_weights(data, weights)
    }
}

impl Operator for Recarry {
    fn name(&self) -> &'static str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn keeps_partitioning(&self) -> bool {
        false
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
        Ok(OperatorOutput::NeedMoreInput(Some(self.rows(input)?)))
    }
}
