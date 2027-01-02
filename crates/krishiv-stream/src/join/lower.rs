// SPDX-License-Identifier: Apache-2.0
//! From a stream join's plan node to the operator's spec.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType as ArrowType, SchemaRef};
use krishiv_exec::Result;
use krishiv_exec::physical::{
    StreamJoinBound, StreamJoinColumn, StreamJoinEnd, StreamJoinKey, StreamJoinPredicates,
    StreamJoinRange, StreamJoinSide, StreamSymmetricJoinPlan,
};
use krishiv_memory::SpillScope;
use krishiv_state::{StateBackend, StateOperatorId};
use krishiv_types::DataType;

use super::bounds::{JoinStateBounds, SideBound, TimeEnd, key_first_expiry};
use super::config::state_bucket_us;
use super::symmetric::{
    JoinKeyPart, JoinSideSpec, NullTime, SideTime, SymmetricJoin, SymmetricJoinSpec, internal,
};
use crate::state_layout::{OperatorLayout, RestoreFrom};

/// The state a join's task opens.
#[derive(Debug, Clone)]
pub struct JoinState {
    /// The store.
    pub backend: Arc<dyn StateBackend>,
    /// The places of the join's states ([`join_state_names`]).
    pub layout: OperatorLayout,
    /// The checkpoint to start from; `None` for new state.
    pub restore: Option<RestoreFrom>,
    /// Where a join that stores its rows key first puts an epoch's writes when memory runs out.
    pub spill: Option<SpillScope>,
}

/// The names of the states of the operator that runs `plan`.
///
/// # Errors
/// A key type that has no key encoding, and an internal error for a key whose position does not fit 32 bits.
pub fn join_state_names(plan: &StreamSymmetricJoinPlan) -> Result<Vec<String>> {
    let keys: Vec<DataType> = plan.keys.iter().map(|key| key.data_type.clone()).collect();
    SymmetricJoin::state_names(&keys, state_expiry(plan)?)
}

/// The offset from a row's event time to its expiry for the sides of `plan` that are stored key first and expire, left
/// then right.
///
/// # Errors
/// As [`state_bounds`].
pub(crate) fn state_expiry(plan: &StreamSymmetricJoinPlan) -> Result<[Option<i64>; 2]> {
    let late = |side: &StreamJoinSide| side.time.is_some_and(|time| time.late);
    let both_late = late(&plan.left) && late(&plan.right);
    Ok(key_first_expiry(&state_bounds(plan)?, both_late).unwrap_or_default())
}

/// The spec of the operator that runs `plan`, whose inputs have the schemas `left` and `right`. `predicates` are its
/// conditions (`krishiv_exec::physical::StreamJoinConditions`) and `conf` the run's fixed confs.
///
/// # Errors
/// An internal error for a plan that is no join ([`StreamSymmetricJoinPlan::fault`]) or is bounded by a
/// key that is not both sides' event time; `KRISHIV_INVALID_CONFIG_VALUE` for a bad `stateBucketMs`.
pub fn join_spec(
    plan: &StreamSymmetricJoinPlan,
    left: SchemaRef,
    right: SchemaRef,
    predicates: StreamJoinPredicates,
    conf: &BTreeMap<String, String>,
    state: JoinState,
) -> Result<SymmetricJoinSpec> {
    if let Some(fault) = plan.fault() {
        return Err(internal(fault));
    }
    check_time_key(plan, &left, &right)?;
    let bounds = state_bounds(plan)?;
    Ok(SymmetricJoinSpec {
        join_type: plan.join_type,
        operator: StateOperatorId(plan.operator_id.0),
        left: JoinSideSpec {
            schema: left,
            keys: key_parts(&plan.keys, |key| key.left),
            time: side_time(&plan.left),
            predicate: predicates.left,
        },
        right: JoinSideSpec {
            schema: right,
            keys: key_parts(&plan.keys, |key| key.right),
            time: side_time(&plan.right),
            predicate: predicates.right,
        },
        bounds,
        residual: predicates.residual,
        conditions: None,
        bucket_us: state_bucket_us(conf)?,
        spill: state.spill,
        backend: state.backend,
        layout: state.layout,
        restore: state.restore,
    })
}

/// Which rows of each side a row of the other one reads, and with that how long the state of `plan` is kept.
///
/// # Errors
/// An internal error for a key whose position does not fit 32 bits.
pub(crate) fn state_bounds(plan: &StreamSymmetricJoinPlan) -> Result<JoinStateBounds> {
    Ok(match plan.bound {
        StreamJoinBound::Key(ordinal) => {
            let ordinal = u32::try_from(ordinal)
                .map_err(|_| internal("a stream join's key position does not fit 32 bits"))?;
            let bound = SideBound::KeyWatermark { ordinal };
            JoinStateBounds {
                left: bound,
                right: bound,
            }
        }
        StreamJoinBound::Time { left, right } => JoinStateBounds {
            left: side_bound(left),
            right: side_bound(right),
        },
    })
}

/// State bounded by a key is laid out and evicted by each side's event time, which is right only when the key is that
/// time: a window's start alone is not, as windows of two lengths can share it. A window's event time is its field
/// `end`, at whatever position, as the operator reads it.
///
/// # Errors
/// An internal error for a plan that is bounded by a key that is not both sides' event time.
pub(crate) fn check_time_key(
    plan: &StreamSymmetricJoinPlan,
    left: &SchemaRef,
    right: &SchemaRef,
) -> Result<()> {
    let StreamJoinBound::Key(ordinal) = plan.bound else {
        return Ok(());
    };
    let key = plan.keys.get(ordinal);
    let is_time = |side: &StreamJoinSide, schema: &SchemaRef, column: StreamJoinColumn| {
        side.time.is_some_and(|time| {
            let end = || match schema.fields().get(time.column)?.data_type() {
                ArrowType::Struct(fields) => fields.iter().position(|f| f.name() == "end"),
                _ => None,
            };
            time.column == column.column
                && if time.window {
                    column.field.is_some() && column.field == end()
                } else {
                    column.field.is_none()
                }
        })
    };
    let timestamp = |t: &DataType| matches!(t, DataType::Timestamp | DataType::TimestampNtz);
    match key {
        Some(key)
            if timestamp(&key.data_type)
                && is_time(&plan.left, left, key.left)
                && is_time(&plan.right, right, key.right) =>
        {
            Ok(())
        }
        _ => Err(internal(format!(
            "a stream join is bounded by key {ordinal}, which is not the event time of both sides"
        ))),
    }
}

fn key_parts(
    keys: &[StreamJoinKey],
    side: impl Fn(&StreamJoinKey) -> StreamJoinColumn,
) -> Vec<JoinKeyPart> {
    keys.iter()
        .map(|key| {
            let StreamJoinColumn { column, field } = side(key);
            JoinKeyPart {
                ordinal: column,
                field,
                data_type: key.data_type.clone(),
                null_safe: key.null_safe,
            }
        })
        .collect()
}

fn side_time(side: &StreamJoinSide) -> Option<SideTime> {
    side.time.map(|time| SideTime {
        ordinal: time.column,
        window: time.window,
        late: time.late,
        null: if time.keep_null {
            NullTime::Keep
        } else {
            NullTime::Drop
        },
    })
}

fn side_bound(range: StreamJoinRange) -> SideBound {
    let end = |end: StreamJoinEnd| TimeEnd {
        offset_us: end.offset_us,
        strict: end.strict,
    };
    match (range.lower.map(end), range.upper.map(end)) {
        (Some(lower), Some(upper)) => SideBound::Interval { lower, upper },
        (Some(lower), None) => SideBound::LowerOnly { lower },
        (None, Some(upper)) => SideBound::UpperOnly { upper },
        (None, None) => SideBound::None,
    }
}

#[cfg(test)]
mod tests;
