// SPDX-License-Identifier: Apache-2.0
//! The stream nodes of an incremental plan (0.4 M1 design §8, S0 §1.4 "Plan type"): the physical form of ΔQ's
//! stateful and change-feed operators, encoded by krishiv-plan-codec under the `ivm_v1` feature.
//!
//! Each stateful node carries its stable operator id (S0 §4 `StateNamespace` = (query id, operator id, state
//! name)); a plan change that renumbers them is refused at restore. Batch lowering refuses every stream node with an
//! internal error ([`instantiate`](super::instantiate)); stream lowering in krishiv-stream builds the operators.
//! The rows between stream nodes are weighted changes (design §2); the plan holds no weight column of its own.
//!
//! [`StreamSourcePlan`] is the leaf of a streaming query instead (design 0.4-DS-2), under the codec feature
//! `stream_source`: its rows are appended ones, and krishiv-stream's `lower` binds it to a running source.

use krishiv_plan::{BoundColumn, ReadSource, TableVersion};

use super::data::plan_data;
use super::{AggregatePlan, PhysNode, Residual, ScanNode};

/// The stable id of a stateful stream operator in its query (S0 §4), assigned by the incrementalization pass
/// (`krishiv_plan::ivm` numbers operators from 1; 0 is the serving-index slot).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OperatorId(pub u32);

/// A streaming query's source: what `readStream` named and the columns it gives. The plan holds no offsets: a
/// checkpoint's epoch records do.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamSourcePlan {
    /// The source as `readStream` was given it: a format with its options and paths, or a table.
    pub source: ReadSource,
    /// The source's columns, in its schema's order.
    pub output: Vec<BoundColumn>,
}

/// The change feed of a source table between two versions, `(from, to]` (Delta CDF, Iceberg diff).
#[derive(Debug, Clone, PartialEq)]
pub struct StreamDeltaScanPlan {
    /// The source scan: table, projected columns and pushed filter, as a batch scan has them.
    pub scan: ScanNode,
    /// The last version already folded into the view (exclusive); `None` reads the whole table at `to` as
    /// insertions (epoch 0).
    pub from: Option<TableVersion>,
    /// The version this refresh reads up to (inclusive); `None` reads up to the latest version. The refresher pins
    /// `to` before the plan goes to workers (design 0.4-M1 §4), so that every worker reads the same end version.
    pub to: Option<TableVersion>,
}

/// One arranged input of a [`StreamDeltaJoinPlan`].
#[derive(Debug, Clone, PartialEq)]
pub struct DeltaJoinInput {
    /// The input's change stream.
    pub input: PhysNode,
    /// The input columns of the join key, in the join's key order (the same count for every input).
    pub keys: Vec<usize>,
    /// The input columns the arrangement stores and the join emits (pruned to what the plan reads above it).
    pub projection: Vec<usize>,
}

/// The n-way inner equi-join delta rule on one key tuple (design §2 "Delta join"). Input `i` is arranged in state
/// `arr_<i>_0` under the join's operator id; the output is each input's projection in input order. A chain over
/// two key tuples is a join whose input is another join.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamDeltaJoinPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The arranged inputs, at least two.
    pub inputs: Vec<DeltaJoinInput>,
    /// Per key position, whether it compares with `<=>` (NULL equals NULL).
    pub null_safe: Vec<bool>,
    /// Conjuncts over the joined output applied before emit, if any.
    pub residual: Option<Residual>,
}

/// An aggregate maintained per touched group: invertible accumulators for
/// [`PhysNode::StreamIncAggregate`], the stored input multiset for [`PhysNode::StreamRecomputeGroups`].
#[derive(Debug, Clone, PartialEq)]
pub struct StreamAggregatePlan {
    /// The input change stream.
    pub input: Box<PhysNode>,
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// Keys and aggregates, as the batch aggregate has them.
    pub aggregate: AggregatePlan,
}

/// Weight counts per distinct row, emitting on zero crossings (`SELECT DISTINCT`, `UNION`, DISTINCT aggregate
/// arguments as `(group key, arguments)`).
#[derive(Debug, Clone, PartialEq)]
pub struct StreamDistinctPlan {
    /// The input change stream.
    pub input: Box<PhysNode>,
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The group-key columns (floats normalized on emit); every column for `SELECT DISTINCT`.
    pub keys: Vec<usize>,
    /// The distinct argument columns of a distinct aggregate, after the keys; empty for `SELECT DISTINCT`.
    pub args: Vec<usize>,
}

plan_data!(tuple OperatorId(id));
plan_data!(struct StreamSourcePlan { source, output });
plan_data!(struct StreamDeltaScanPlan { scan, from, to });
plan_data!(struct DeltaJoinInput { input, keys, projection });
plan_data!(struct StreamDeltaJoinPlan { operator_id, inputs, null_safe, residual });
plan_data!(struct StreamAggregatePlan { input, operator_id, aggregate });
plan_data!(struct StreamDistinctPlan { input, operator_id, keys, args });
