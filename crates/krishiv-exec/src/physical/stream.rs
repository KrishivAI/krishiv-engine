// SPDX-License-Identifier: Apache-2.0
//! The stream nodes of an incremental plan (0.4 M1 design §8, S0 §1.4 "Plan type"): the physical form of ΔQ's
//! stateful and change-feed operators, encoded by krishiv-plan-codec under the `ivm_v1` feature.
//!
//! Each stateful node carries its stable operator id (S0 §4 `StateNamespace` = (query id, operator id, state
//! name)); a plan change that renumbers them is refused at restore. Batch lowering refuses every stream node with an
//! internal error ([`instantiate`](super::instantiate)); stream lowering in krishiv-stream builds the operators.
//! The rows between stream nodes are weighted changes (design §2); the plan holds no weight column of its own.
//!
//! [`StreamLookupJoinPlan`] (0.4 S18 part B, codec feature `lookup_join_v1`) is a stream node too: a
//! processing-time join of each input row with the rows an external lookup source answers for its key.

use arrow_schema::SchemaRef;
use krishiv_plan::TableVersion;

use super::data::plan_data;
use super::{AggregatePlan, PhysNode, Residual, ScanNode};

/// The stable id of a stateful stream operator in its query (S0 §4), assigned by the incrementalization pass
/// (`krishiv_plan::ivm` numbers operators from 1; 0 is the serving-index slot).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OperatorId(pub u32);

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

/// Which input rows a lookup join keeps (design 0.4-S18 §3 L1: inner and left outer only).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupJoinType {
    /// Rows with at least one match.
    Inner,
    /// Every row; one with no match or a NULL key gets NULLs for the source's columns.
    LeftOuter,
}

/// The order a lookup join emits rows in (the `LOOKUP` hint's `output-mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupOutputMode {
    /// Input order.
    Ordered,
    /// As the calls complete; rows never pass a watermark, a barrier or the end.
    Unordered,
}

/// A lookup join's per-task cache of answers (design 0.4-S18 §3 L2): LRU by bytes under the operator's
/// reservation, never spilled.
#[derive(Debug, Clone, PartialEq)]
pub struct LookupCachePlan {
    /// How long after its call started an answer may be used, in milliseconds; `None` while it stays cached.
    pub ttl_ms: Option<u64>,
    /// The most bytes the cache holds.
    pub max_bytes: u64,
    /// Cache keys the source has no row for, too.
    pub missing_keys: bool,
}

/// Joins each input row with the rows a lookup source answers for its key, at processing time (design 0.4-S18
/// §3 L2). Its output is the input's columns, then `source_schema`'s. It holds no state: a barrier waits for the
/// calls in flight, and the cache is not checkpointed. The source is resolved by `relation` on the worker.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamLookupJoinPlan {
    /// The input stream.
    pub input: Box<PhysNode>,
    /// The lookup source's name, as the query names it.
    pub relation: String,
    /// Inner or left outer.
    pub join_type: LookupJoinType,
    /// Ordered or unordered.
    pub output_mode: LookupOutputMode,
    /// The input's key columns, one per column of the source's lookup key, in that order.
    pub left_keys: Vec<usize>,
    /// The most keys of unemitted rows before the input is no longer read; at least 1.
    pub capacity: u64,
    /// One call's time limit in milliseconds, from its first attempt to the end of its last.
    pub timeout_ms: u64,
    /// Attempts per call before the query fails; at least 1.
    pub max_attempts: u32,
    /// The wait between an attempt and the next, in milliseconds.
    pub retry_delay_ms: u64,
    /// Ask again, within `max_attempts` and `timeout_ms`, for keys the source has no row for.
    pub retry_on_miss: bool,
    /// The answer cache; `None` asks the source for every key.
    pub cache: Option<LookupCachePlan>,
    /// The source's columns, appended to the input's.
    pub source_schema: SchemaRef,
}

plan_data!(tuple OperatorId(id));
plan_data!(struct StreamDeltaScanPlan { scan, from, to });
plan_data!(struct DeltaJoinInput { input, keys, projection });
plan_data!(struct StreamDeltaJoinPlan { operator_id, inputs, null_safe, residual });
plan_data!(struct StreamAggregatePlan { input, operator_id, aggregate });
plan_data!(struct StreamDistinctPlan { input, operator_id, keys, args });
plan_data!(
    enum LookupJoinType {
        Inner,
        LeftOuter,
    }
);
plan_data!(
    enum LookupOutputMode {
        Ordered,
        Unordered,
    }
);
plan_data!(struct LookupCachePlan { ttl_ms, max_bytes, missing_keys });
plan_data!(struct StreamLookupJoinPlan {
    input,
    relation,
    join_type,
    output_mode,
    left_keys,
    capacity,
    timeout_ms,
    max_attempts,
    retry_delay_ms,
    retry_on_miss,
    cache,
    source_schema
});
