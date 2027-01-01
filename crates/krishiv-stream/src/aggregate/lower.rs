// SPDX-License-Identifier: Apache-2.0
//! From a stream aggregate's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_exec::Result;
use krishiv_exec::aggregate::{AggregateOutput, AggregateSpec, MomentRules, UdafEnv};
use krishiv_exec::physical::StreamAggregatePlan;
use krishiv_state::{StateBackend, StateOperatorId};
use krishiv_types::DataType;

use super::{StreamAggregate, StreamAggregateOutput, StreamAggregateSpec, internal};
use crate::state_layout::{OperatorLayout, RestoreFrom};
use crate::ttl::TtlStart;

/// How a query evaluates its aggregate functions: what the plan node does not carry.
#[derive(Debug, Clone, Default)]
pub struct StreamAggregateEval {
    /// Whether an overflow is an error (`spark.sql.ansi.enabled`).
    pub ansi: bool,
    /// The rules of the variance family.
    pub moments: MomentRules,
    /// The query's user-defined aggregate functions.
    pub udafs: Option<UdafEnv>,
}

/// The types of the grouping columns of `plan` over `input`.
fn key_types(plan: &StreamAggregatePlan, input: &Schema) -> Result<Vec<DataType>> {
    plan.aggregate
        .group_by
        .iter()
        .map(|&ordinal| {
            let field = input.fields().get(ordinal).ok_or_else(|| {
                internal(format!(
                    "grouping key {ordinal} of a stream aggregate is not a column of its input"
                ))
            })?;
            DataType::from_arrow_field(field)
        })
        .collect()
}

/// The name of the state of `plan` over `input`.
///
/// # Errors
/// As [`aggregate_spec`]; the errors of [`StreamAggregate::state_name`].
pub fn aggregate_state_name(plan: &StreamAggregatePlan, input: &Schema) -> Result<String> {
    StreamAggregate::state_name(&key_types(plan, input)?)
}

/// The spec of the aggregate `plan` over rows of the schema `input`.
///
/// # Errors
/// An internal error for a plan the planner must not make: a DISTINCT aggregate, a partial output, or a grouping
/// key that is not a column of the input. An error when a key's type has no Spark type.
pub fn aggregate_spec(
    plan: &StreamAggregatePlan,
    input: SchemaRef,
    output: StreamAggregateOutput,
    eval: StreamAggregateEval,
    backend: Arc<dyn StateBackend>,
    layout: OperatorLayout,
    restore: Option<RestoreFrom>,
) -> Result<StreamAggregateSpec> {
    let (aggregate, key_types) = aggregate_parts(plan, input, eval)?;
    Ok(StreamAggregateSpec {
        operator: StateOperatorId(plan.operator_id.0),
        aggregate,
        key_types,
        output,
        backend,
        layout,
        restore,
        event_time: None,
        ttl: TtlStart::default(),
    })
}

/// What the plan alone says of [`aggregate_spec`]: the aggregate and the types of its grouping keys, known before
/// a run opens any state.
///
/// # Errors
/// Those of [`aggregate_spec`].
pub fn aggregate_parts(
    plan: &StreamAggregatePlan,
    input: SchemaRef,
    eval: StreamAggregateEval,
) -> Result<(AggregateSpec, Vec<DataType>)> {
    let aggregate = &plan.aggregate;
    if aggregate.distinct.contains(&true) {
        return Err(internal("a stream aggregate has no DISTINCT functions"));
    }
    if !matches!(aggregate.output, AggregateOutput::Final) {
        return Err(internal("a stream aggregate returns final values"));
    }
    let key_types = key_types(plan, &input)?;
    Ok((
        AggregateSpec {
            input,
            group_by: aggregate.group_by.clone(),
            aggregates: aggregate.aggregates.clone(),
            output: AggregateOutput::Final,
            ansi: eval.ansi,
            spill: None,
            require_unit_weights: false,
            moments: eval.moments,
            unsorted_map_keys_from: aggregate.unsorted_map_keys_from.unwrap_or(usize::MAX),
            udafs: eval.udafs,
        },
        key_types,
    ))
}

#[cfg(test)]
mod tests;
