// SPDX-License-Identifier: Apache-2.0
//! The stream-stream join of a lowered query (S13): its two inputs become fragments of their own, whose rows reach the
//! join's task over an exchange edge each.

use std::sync::Arc;

use arrow_schema::{Field, SchemaRef};
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{
    PhysNode, PhysicalPlan, StreamExchangePlan, StreamJoinConditions, StreamJoinPredicates,
    StreamJoinSide, StreamSymmetricJoinPlan, WorkerContext,
};
use krishiv_exec::rows::norm_key::NormKeyEncoder;
use krishiv_types::stream::EdgeId;
use krishiv_types::{DataType, StructField};

use super::{
    Bind, Feed, LoweredQuery, StagePlan, StageState, StatefulStage, internal, lower_chain,
    unsupported,
};
use crate::definition::Definition;
use crate::join::bounds::JoinSide;
use crate::join::lower::{JoinState, check_time_key, join_spec, state_expiry};
use crate::join::symmetric::{META, SymmetricJoin, expiry_state, output_schema, rows_state};
use crate::local::LocalInput;
use crate::operator::StreamStateOp;
use crate::plan_check::{OperatorDescriptor, OperatorKind, StateSchemas};

/// The query that ends with the join `node`; its inputs are lowered left first.
pub(super) fn lower_join(
    plan: &PhysicalPlan,
    node: &StreamSymmetricJoinPlan,
    worker: &WorkerContext,
    bind: &mut Bind<'_>,
) -> Result<LoweredQuery, KrishivError> {
    if let Some(fault) = node.fault() {
        return Err(internal(fault.to_owned()));
    }
    // Spark joins two streams in append mode only, so an aggregate below is as refused as below an aggregate.
    let left = lower_chain(plan, &node.left.input, worker, None, bind)?;
    left.no_join_below("a join of two streams")?;
    let right = lower_chain(plan, &node.right.input, worker, None, bind)?;
    right.no_join_below("a join of two streams")?;
    let (stage, definition) = join_stage(plan, node, worker, &left, &right)?;
    let schema = output_schema(node.join_type, left.schema(), right.schema());

    let mut joined = LoweredQuery {
        sources: Vec::new(),
        feeds: Vec::new(),
        input: LocalInput::Edges(Vec::new()),
        stages: vec![StagePlan::Stateful(stage)],
        schema,
        definition: Some(definition),
        guards: Vec::new(),
        delays_ms: std::collections::BTreeMap::new(),
    };
    let left = joined.feed(left)?;
    let right = joined.feed(right)?;
    joined.input = LocalInput::Edges(vec![left, right]);
    Ok(joined)
}

impl LoweredQuery {
    /// Refuses a join of two streams among the input of `what`: what a join returns late, when its rows expire, is
    /// behind the watermark the operator above already has.
    pub(super) fn no_join_below(&self, what: &str) -> Result<(), KrishivError> {
        if self.feeds.is_empty() {
            return Ok(());
        }
        Err(unsupported(format!("{what} above a join of two streams")))
    }

    /// Adds all of `below` as fragments of this query. Returns the edge its rows come over, which has the number of
    /// the fragment that writes it.
    fn feed(&mut self, mut below: Self) -> Result<EdgeId, KrishivError> {
        below.read_event_times()?;
        let shift = u32::try_from(self.feeds.len())
            .map_err(|_| internal("a streaming query of too many fragments".to_owned()))?;
        let shifted = |input: LocalInput| match input {
            LocalInput::Source(id) => LocalInput::Source(id),
            LocalInput::Edges(edges) => {
                LocalInput::Edges(edges.into_iter().map(|e| EdgeId(e.0 + shift)).collect())
            }
        };
        self.sources.extend(below.sources);
        for (id, delay) in below.delays_ms {
            if self.delays_ms.insert(id, delay).is_some() {
                return Err(internal(format!("two watermarks with the id {}", id.0)));
            }
        }
        for feed in below.feeds {
            let exchange = StreamExchangePlan {
                edge: EdgeId(feed.exchange.edge.0 + shift),
                ..feed.exchange.as_ref().clone()
            };
            self.feeds.push(Feed {
                input: shifted(feed.input),
                exchange: Arc::new(exchange),
                ..feed
            });
        }
        let edge = u32::try_from(self.feeds.len())
            .map(EdgeId)
            .map_err(|_| internal("a streaming query of too many fragments".to_owned()))?;
        self.feeds.push(Feed {
            input: shifted(below.input),
            stages: below.stages,
            guards: below.guards,
            exchange: Arc::new(StreamExchangePlan {
                edge,
                // The fragment's stages are the input; nothing reads this one.
                input: Box::new(PhysNode::OneRow),
                // The one task of the join owns every key group.
                keys: Vec::new(),
                schema: below.schema,
            }),
        });
        Ok(edge)
    }
}

/// The stage of the join `node` over `left` and `right`.
fn join_stage(
    plan: &PhysicalPlan,
    node: &StreamSymmetricJoinPlan,
    worker: &WorkerContext,
    left: &LoweredQuery,
    right: &LoweredQuery,
) -> Result<(StatefulStage, Definition), KrishivError> {
    // Before the query has touched anything.
    check_time_key(node, left.schema(), right.schema())?;
    let (hashes, definition) = Definition::join(left.defined()?, right.defined()?, node)?;
    let (left, right) = (Arc::clone(left.schema()), Arc::clone(right.schema()));
    let types: Vec<DataType> = node.keys.iter().map(|k| k.data_type.clone()).collect();
    let encoder = NormKeyEncoder::new(&types)?;
    // Spark's names for the key's columns.
    let key: Vec<_> = (types.into_iter().enumerate())
        .map(|(at, data_type)| StructField::new(format!("field{at}"), data_type, true))
        .collect();
    let rows = |side, plan: &StreamJoinSide, schema: &SchemaRef| {
        let schemas = StateSchemas {
            key: key.clone(),
            value: stored_columns(plan, schema)?,
            value_encoding_version: 1,
        };
        Ok::<_, KrishivError>((rows_state(&encoder, side), schemas))
    };
    let (left_state, left_schemas) = rows(JoinSide::Left, &node.left, &left)?;
    let right_state = rows(JoinSide::Right, &node.right, &right)?;
    let mut descriptor = OperatorDescriptor::new(
        OperatorKind::SymmetricHashJoin,
        left_schemas.key,
        left_schemas.value,
    )
    .with_state_name(left_state)
    .with_lineage(hashes.lineage)
    .with_detail(hashes.detail);
    // A restart restores the declared states only. The operator checks the bytes of its own record.
    let meta = StateSchemas {
        key: Vec::new(),
        value: Vec::new(),
        value_encoding_version: 1,
    };
    descriptor
        .states
        .extend([right_state, (META.to_owned(), meta.clone())]);
    let expiring = [JoinSide::Left, JoinSide::Right]
        .into_iter()
        .zip(state_expiry(node)?);
    descriptor.states.extend(
        expiring
            .filter(|(_, offset)| offset.is_some())
            .map(|(side, _)| (expiry_state(&encoder, side), meta.clone())),
    );
    let spill = worker.spill_scope_if_available();

    let conditions = StreamJoinConditions::new(node, &left, &right, plan.env(), worker)?;
    let mut node = node.clone();
    // The operator is made once per run and does not read its inputs' plans.
    node.left.input = Box::new(PhysNode::OneRow);
    node.right.input = Box::new(PhysNode::OneRow);
    let stage = StatefulStage {
        name: "StreamSymmetricJoin",
        descriptor,
        build: Arc::new(move |state: StageState| {
            let mut spec = join_spec(
                &node,
                Arc::clone(&left),
                Arc::clone(&right),
                StreamJoinPredicates::default(),
                &state.conf,
                JoinState {
                    backend: state.backend,
                    layout: state.layout,
                    restore: state.restore,
                    spill: spill.clone(),
                },
            )?;
            spec.operator = state.operator;
            spec.conditions = Some(conditions.clone());
            Ok(Arc::new(SymmetricJoin::new(spec)?) as Arc<dyn StreamStateOp>)
        }),
    };
    Ok((stage, definition))
}

/// Spark's value schema for a side's rows: its columns, then whether the row found a match. A watermarked event time
/// is not nullable where the join filters its NULLs out, as Spark's plan has it: a restart that needs those rows, such
/// as one as an outer join, does not fit the state.
fn stored_columns(
    side: &StreamJoinSide,
    schema: &SchemaRef,
) -> Result<Vec<StructField>, KrishivError> {
    let never_null = (side.time)
        .filter(|time| time.late && !time.keep_null)
        .map(|time| time.column);
    let column = |(at, field): (usize, &Arc<Field>)| {
        let nullable = field.is_nullable() && never_null != Some(at);
        let data_type = DataType::from_arrow_field(field)?;
        Ok::<_, KrishivError>(StructField::new(field.name(), data_type, nullable))
    };
    let mut columns = (schema.fields().iter().enumerate())
        .map(column)
        .collect::<Result<Vec<_>, _>>()?;
    columns.push(StructField::new("matched", DataType::Boolean, true));
    Ok(columns)
}

#[cfg(test)]
mod tests;
