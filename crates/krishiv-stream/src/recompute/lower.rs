// SPDX-License-Identifier: Apache-2.0
//! From a stream recompute's plan node to the operator's spec.

use std::sync::Arc;

use arrow_schema::{Schema, SchemaRef};
use krishiv_exec::Result;
use krishiv_exec::aggregate::{AggregateOutput, AggregateSpec};
use krishiv_exec::ivm::weighted::LateRetraction;
use krishiv_exec::physical::StreamAggregatePlan;
use krishiv_state::{StateBackend, StateOperatorId};
use krishiv_types::DataType;

use super::{StreamRecomputeGroups, StreamRecomputeSpec, internal};
use crate::aggregate::lower::StreamAggregateEval;
use crate::state_layout::{OperatorLayout, RestoreFrom};

/// The spec of `plan` over `input`.
///
/// # Errors
/// `INTERNAL_ERROR` for a DISTINCT aggregate, an output that is not final or a grouping column the input does not
/// have; the error of a grouping column whose type has no Krishiv type.
pub fn recompute_spec(
    plan: &StreamAggregatePlan,
    input: SchemaRef,
    late: LateRetraction,
    eval: StreamAggregateEval,
    backend: Arc<dyn StateBackend>,
    layout: OperatorLayout,
    restore: Option<RestoreFrom>,
) -> Result<StreamRecomputeSpec> {
    let aggregate = &plan.aggregate;
    if aggregate.distinct.contains(&true) {
        return Err(internal(
            "a DISTINCT aggregate reached a stream recompute without its distinct step",
        ));
    }
    if !matches!(aggregate.output, AggregateOutput::Final) {
        return Err(internal("a stream recompute's aggregate is not final"));
    }
    let key_types = key_types(plan, &input)?;
    Ok(StreamRecomputeSpec {
        operator: StateOperatorId(plan.operator_id.0),
        aggregate: AggregateSpec {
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
        late,
        backend,
        layout,
        restore,
    })
}

/// The types of the grouping columns of `plan` over `input`.
fn key_types(plan: &StreamAggregatePlan, input: &Schema) -> Result<Vec<DataType>> {
    plan.aggregate
        .group_by
        .iter()
        .map(|&ordinal| {
            let field = input.fields().get(ordinal).ok_or_else(|| {
                internal(format!(
                    "a stream recompute groups by column {ordinal}, which its input does not have"
                ))
            })?;
            DataType::from_arrow_field(field)
        })
        .collect()
}

/// The names of the states of `plan` over `input`.
///
/// # Errors
/// As [`recompute_spec`]; the errors of [`StreamRecomputeGroups::state_names`].
pub fn recompute_state_names(plan: &StreamAggregatePlan, input: &Schema) -> Result<[String; 2]> {
    let operator = StateOperatorId(plan.operator_id.0);
    StreamRecomputeGroups::state_names(operator, &key_types(plan, input)?)
}
