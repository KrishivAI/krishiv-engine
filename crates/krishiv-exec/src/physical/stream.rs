// SPDX-License-Identifier: Apache-2.0
//! The stream nodes of an incremental plan (0.4 M1 design §8, S0 §1.4 "Plan type"): the physical form of ΔQ's
//! stateful and change-feed operators, encoded by krishiv-plan-codec under the `ivm_v1` feature.
//!
//! Each stateful node carries its stable operator id (S0 §4 `StateNamespace` = (query id, operator id, state
//! name)); a plan change that renumbers them is refused at restore. Batch lowering refuses every stream node with an
//! internal error ([`instantiate`](super::instantiate)); stream lowering in krishiv-stream builds the operators.
//! The rows between those nodes are weighted changes (design §2); the plan holds no weight column of its own.
//!
//! [`StreamMatchJoinPlan`] is the outer, semi, anti or existence join of two change streams, under `ivm_match_join_v1`.
//! [`StreamAsOfJoinPlan`] is the as-of join of two change streams, under `ivm_asof_join_v1`.
//! [`StreamDeltaLoopPlan`] is a recursive common table expression over change streams, under `ivm_loop_v1`.
//! [`StreamSourcePlan`] is the leaf of a streaming query instead (design 0.4-DS-2), under the codec feature
//! `stream_source`: its rows are appended ones, and krishiv-stream's `lower` binds it to a running source.
//!
//! [`StreamSymmetricJoinPlan`] is the join of two append-only streams (S13), under the `stream_join_v1` feature.
//! [`StreamDedupPlan`] is the deduplication of one (P4-T032), under the `stream_dedup_v1` feature.
//! [`StreamLimitPlan`] is the `LIMIT` of one (P4-T034), under `stream_limit_v1`, and [`StreamTopNPlan`] the top rows of
//! each partition of a stream, which may take rows back, under `stream_topn_v1`. [`StreamWindowPlan`] is every other
//! window function over the partitions of a stream (P4-T034), under `stream_window_v1`.
//!
//! [`StreamWatermarkPlan`] is the `withWatermark` of a stream (0.4 S1), under `stream_watermark_v1`.
//!
//! [`StreamLookupJoinPlan`] (0.4 S18 part B, codec feature `lookup_join_v1`) is a stream node too: a
//! processing-time join of each input row with the rows an external lookup source answers for its key.

use arrow_schema::SchemaRef;
use krishiv_plan::{AttrId, BoundColumn, ReadSource, TableVersion};
use krishiv_types::DataType;
use krishiv_types::stream::WatermarkId;

use super::data::plan_data;
use super::{AggregatePlan, LoopLimits, PhysNode, Residual, ScanNode};
use crate::SortKey;
use crate::join::JoinType;
use crate::window::{RankLike, WindowFunction, WindowFunctionPlan};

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

/// A two-way equi-join that keeps the unmatched rows of a side, or only one side's rows: outer, semi, anti and
/// existence joins (design §2 "Outer, semi and anti joins"). Inputs are arranged as in [`StreamDeltaJoinPlan`]; with a
/// residual, each preserved input also keeps its rows' match counts in state `mc_<input>`. The output is both
/// projections for an outer join, else the left one, plus the flag of an existence join.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamMatchJoinPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The left and the right input: exactly two.
    pub inputs: Vec<DeltaJoinInput>,
    /// A type [`Self::preserves`] accepts.
    pub join_type: JoinType,
    /// Per key position, whether it compares with `<=>`. No key at all is a join on the residual alone.
    pub null_safe: Vec<bool>,
    /// Conjuncts of the join condition over both projections, left first; they decide what a match is.
    pub residual: Option<Residual>,
}

impl StreamMatchJoinPlan {
    /// The inputs whose rows the output depends on through their match count, or `None` for a type this node does
    /// not run: an inner join is a [`StreamDeltaJoinPlan`], and the lowering builds every semi join on the left.
    #[must_use]
    pub const fn preserves(join_type: JoinType) -> Option<&'static [usize]> {
        match join_type {
            JoinType::LeftOuter | JoinType::LeftSemi | JoinType::LeftAnti | JoinType::Existence => {
                Some(&[0])
            }
            JoinType::RightOuter => Some(&[1]),
            JoinType::FullOuter => Some(&[0, 1]),
            JoinType::Inner
            | JoinType::NullAwareAnti
            | JoinType::RightSemi
            | JoinType::RightAnti => None,
        }
    }
}

/// The as-of join of two change streams: each left row with the nearest right row of its key, in one direction
/// (design §2 "As-of join"). The states `asof_left` and `asof_right` hold each input's projection by key and as-of
/// value. Keys compare with `=`; a null-safe equality is part of the residual. The output is both projections, left
/// first.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamAsOfJoinPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The left and the right input: exactly two, whose keys may be empty.
    pub inputs: Vec<DeltaJoinInput>,
    /// The left input's column that holds the as-of value.
    pub left_value: usize,
    /// The right input's column that holds the as-of value, of the left one's type.
    pub right_value: usize,
    /// The right input's columns that order the right rows of one value, ascending with NULLs first: the last row
    /// going backward and the first going forward is the match.
    pub ties: Vec<usize>,
    /// The least right value at or after the left one instead of the greatest at or before it.
    pub forward: bool,
    /// Whether equal values match.
    pub allow_exact: bool,
    /// Whether a left row without a match is kept, with NULLs.
    pub left_outer: bool,
    /// Conjuncts of the join condition over both projections, left first; a right row that fails them is passed over.
    pub residual: Option<Residual>,
}

/// A recursive common table expression over change streams: the change of the sum of its levels (design §2
/// "Recursion", codec feature `ivm_loop_v1`). Level 0 is the anchor, and the term makes each next level from the one
/// before it. The term is plan data that the operator runs itself, once per level: stateless nodes, unions and
/// [`StreamDeltaJoinPlan`]s, whose state is kept under this operator's id.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamDeltaLoopPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The anchor, then the relations the term reads that do not read the loop.
    pub inputs: Vec<PhysNode>,
    /// The recursive term. Its [`PhysNode::LoopRef`]s read the previous level (id 0) or the input of that place.
    pub term: Box<PhysNode>,
    /// The attribute of each output column.
    pub layout: Vec<AttrId>,
    /// Whether each output column may be null (the anchor's or the term's may be).
    pub nullable: Vec<bool>,
    /// The bounds of the recursion, without a pushed limit.
    pub limits: LoopLimits,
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
    /// The event time among the grouping keys, if the input has a watermark on one of them: the watermark closes the
    /// groups. Always absent in an incremental refresh.
    pub time: Option<StreamDedupTime>,
}

impl StreamAggregatePlan {
    /// Why the plan is no aggregate an operator can run, if it is not: its event time is no grouping key. The plan
    /// codec refuses such a plan both ways.
    #[must_use]
    pub fn fault(&self) -> Option<&'static str> {
        self.time
            .is_some_and(|time| !self.aggregate.group_by.contains(&time.column))
            .then_some("a stream aggregate whose event time is no grouping key")
    }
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

/// Which rows a [`StreamSymmetricJoinPlan`] emits. Neither side is a build side, so this is Spark's join type and not
/// [`JoinType`](crate::join::JoinType).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamJoinType {
    /// Matching pairs.
    Inner,
    /// Matching pairs, and each left row that can no longer match with NULL right columns.
    LeftOuter,
    /// Matching pairs, and each right row that can no longer match with NULL left columns.
    RightOuter,
    /// Both sides preserved.
    FullOuter,
    /// Each left row once, when its first match is found; the output is the left columns.
    LeftSemi,
}

/// One side's part of a join key: a column, or a field of a struct column (a window's start or end).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamJoinColumn {
    /// The input column.
    pub column: usize,
    /// The field of the struct column, if the key is one.
    pub field: Option<usize>,
}

/// One equality of a stream join. A window key is two of them, its start and its end, as the exchanges in front of
/// the join are keyed (the key-group hash takes no struct).
#[derive(Debug, Clone, PartialEq)]
pub struct StreamJoinKey {
    /// The left side's column.
    pub left: StreamJoinColumn,
    /// The right side's column.
    pub right: StreamJoinColumn,
    /// The Spark type both sides have.
    pub data_type: DataType,
    /// Whether it compares with `<=>` (NULL equals NULL).
    pub null_safe: bool,
}

/// The event time of one side of a stream join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamJoinTime {
    /// The input column.
    pub column: usize,
    /// Whether the column is a window, whose end is the event time.
    pub window: bool,
    /// Whether the side declares a watermark, so that its late rows are dropped.
    pub late: bool,
    /// Whether a row with a NULL event time is kept (it can still match, or the side is preserved). Not for a column
    /// that `window()` made over the side itself: Spark filters its NULL times out before the join.
    pub keep_null: bool,
}

/// One end of a time range: an offset from the other side's event time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamJoinEnd {
    /// The offset in microseconds.
    pub offset_us: i64,
    /// Whether the end itself is outside the range (`<`, `>`).
    pub strict: bool,
}

/// The event times of one side that a row of the other side can match; an absent end is unbounded. Without a lower
/// end the side's state never expires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamJoinRange {
    /// The earliest event time that matches.
    pub lower: Option<StreamJoinEnd>,
    /// The latest event time that matches.
    pub upper: Option<StreamJoinEnd>,
}

/// What bounds the state of a stream join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamJoinBound {
    /// The key at this position is the event time of both sides (a raw event time, or a window's end).
    Key(usize),
    /// A range of event times per side.
    Time {
        /// The left rows a right row can match.
        left: StreamJoinRange,
        /// The right rows a left row can match.
        right: StreamJoinRange,
    },
}

/// One input of a [`StreamSymmetricJoinPlan`].
#[derive(Debug, Clone, PartialEq)]
pub struct StreamJoinSide {
    /// The input stream: append-only, exchanged by the join key.
    pub input: Box<PhysNode>,
    /// The side's event time, if it has one the join uses.
    pub time: Option<StreamJoinTime>,
    /// The `ON` conjuncts over this side alone. A row that fails them matches nothing.
    pub predicate: Option<Residual>,
}

/// The join of two append-only streams, each side's rows kept in state for the other side's later ones (S13). The
/// output is the left columns, then the right columns (the left ones alone for [`StreamJoinType::LeftSemi`]).
#[derive(Debug, Clone, PartialEq)]
pub struct StreamSymmetricJoinPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// Which rows it emits.
    pub join_type: StreamJoinType,
    /// The left input (input 0).
    pub left: StreamJoinSide,
    /// The right input (input 1).
    pub right: StreamJoinSide,
    /// The equalities, at least one.
    pub keys: Vec<StreamJoinKey>,
    /// What bounds the state.
    pub bound: StreamJoinBound,
    /// Conjuncts over the joined columns, both sides' whatever the join type, if any.
    pub residual: Option<Residual>,
}

impl StreamSymmetricJoinPlan {
    /// Why the plan is no join an operator can run, if it is not: it has no key, its bound names a key it does not
    /// have, or its bound reads an event time a side lacks. The plan codec refuses such a plan both ways.
    #[must_use]
    pub fn fault(&self) -> Option<&'static str> {
        if self.keys.is_empty() {
            return Some("a stream join without a key");
        }
        let timed = match self.bound {
            StreamJoinBound::Key(key) if key >= self.keys.len() => {
                return Some("a stream join bounded by a key it does not have");
            }
            StreamJoinBound::Key(_) => true,
            StreamJoinBound::Time { left, right } => {
                [left.lower, left.upper, right.lower, right.upper]
                    .iter()
                    .any(Option::is_some)
            }
        };
        (timed && (self.left.time.is_none() || self.right.time.is_none()))
            .then_some("a stream join bounded by an event time a side does not have")
    }
}

/// One column of a stream deduplication's key. A window key is two of them, its start and its end, as the exchange in
/// front of the operator is keyed.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamDedupKey {
    /// The input column.
    pub column: usize,
    /// The field of the struct column, if the key is one.
    pub field: Option<usize>,
    /// The key's Spark type (the field's, if the key is one).
    pub data_type: DataType,
}

/// The event time of the input of a stream deduplication or a stream aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamDedupTime {
    /// The input column.
    pub column: usize,
    /// Whether the column is a window (`struct<start, end>`), whose end is the event time.
    pub window: bool,
}

/// How long a stream deduplication remembers a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamDedupKind {
    /// `dropDuplicates`: until the watermark reaches the event time in the key, or for ever if the key has none.
    Keys,
    /// `dropDuplicatesWithinWatermark`: until the watermark reaches the first row's event time plus the delay.
    WithinWatermark {
        /// The watermark's delay in microseconds.
        delay_us: i64,
    },
}

/// The first row of each key of an append-only stream (P4-T032). The output is the input's columns.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamDedupPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The input stream: append-only, exchanged by the key.
    pub input: Box<PhysNode>,
    /// The key, at least one column. NULL equals NULL.
    pub keys: Vec<StreamDedupKey>,
    /// The input's event time, if it has a watermark.
    pub time: Option<StreamDedupTime>,
    /// How long a key is remembered.
    pub kind: StreamDedupKind,
}

impl StreamDedupPlan {
    /// Why the plan is no deduplication an operator can run, if it is not: it has no key, or it is within the
    /// watermark and has no event time or a negative delay. The plan codec refuses such a plan both ways. The planner
    /// makes the one without a key for `dropDuplicates([])`, whose query fails in its first batch.
    #[must_use]
    pub fn fault(&self) -> Option<&'static str> {
        if self.keys.is_empty() {
            return Some("a stream deduplication without a key");
        }
        match self.kind {
            StreamDedupKind::WithinWatermark { .. } if self.time.is_none() => {
                Some("a deduplication within the watermark without an event time")
            }
            StreamDedupKind::WithinWatermark { delay_us } if delay_us < 0 => {
                Some("a deduplication within the watermark with a negative delay")
            }
            StreamDedupKind::Keys | StreamDedupKind::WithinWatermark { .. } => None,
        }
    }
}

/// The event time of a stream and how late its rows may come (`withWatermark`, 0.4 S1). The rows pass unchanged; the
/// task keeps the greatest event time it saw, from which the driver moves the watermark between epochs.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamWatermarkPlan {
    /// Which of the query's watermarks it is: they are numbered from 0 in plan order.
    pub id: WatermarkId,
    /// The input stream.
    pub input: Box<PhysNode>,
    /// The event-time column's position in the input: a timestamp, or a window whose end is the event time.
    pub column: usize,
    /// How far the watermark stays behind the greatest event time, in microseconds.
    pub delay_us: i64,
}

impl StreamWatermarkPlan {
    /// Why the plan is no watermark a task can keep, if it is not. The plan codec refuses such a plan both ways.
    #[must_use]
    pub fn fault(&self) -> Option<&'static str> {
        (self.delay_us < 0).then_some("a watermark with a negative delay")
    }
}

/// The first `limit` rows of an append-only stream to arrive over the query's life (P4-T034). The output is the
/// input's columns.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamLimitPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The input stream: append-only, all of it on one task.
    pub input: Box<PhysNode>,
    /// How many rows pass.
    pub limit: u64,
}

/// What a stream top-N emits at a barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTopNOutput {
    /// The changes since the last barrier, as weighted rows.
    Changelog,
    /// Every partition's rows, whole.
    Complete,
    /// A partition's rows once, when the watermark closes it.
    Append,
}

/// The rows of each partition of a stream whose rank is at most `limit` (P4-T034): `ORDER BY … LIMIT n`, and a filter
/// on `row_number`, `rank` or `dense_rank`. The output is the input's columns.
///
/// `limit` bounds the rows of a partition for `row_number` only. `rank` and `dense_rank` keep every tie, in the output
/// and in the state, so a partition that never closes can grow without limit.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamTopNPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The input stream, exchanged by the partition.
    pub input: Box<PhysNode>,
    /// The partition's columns; empty for one partition of the whole input. NULL equals NULL.
    pub partition_by: Vec<StreamDedupKey>,
    /// The order within a partition, at least one column.
    pub order_by: Vec<SortKey>,
    /// How a row is ranked.
    pub function: RankLike,
    /// The highest rank that is kept, at least 1: a number of rows for `row_number`, not for the other two.
    pub limit: u64,
    /// Whether the input takes rows back.
    pub retracts: bool,
    /// The partition column whose event time closes a partition; `None` if none does.
    pub time: Option<StreamDedupTime>,
    /// What is emitted.
    pub output: StreamTopNOutput,
}

impl StreamTopNPlan {
    /// Why the plan is no top-N an operator can run, if it is not. The plan codec refuses such a plan both ways.
    /// Input that takes rows back keeps every row in state, so a streaming query's partitions must close; the refresh
    /// of a view has no event time, keeps its input and sends changes.
    #[must_use]
    pub fn fault(&self) -> Option<&'static str> {
        if self.limit == 0 {
            return Some("a stream top-N of no rows");
        }
        if self.order_by.is_empty() {
            return Some("a stream top-N without an order");
        }
        match self.time {
            None if self.retracts && self.output != StreamTopNOutput::Changelog => {
                Some("a stream top-N over input that takes rows back, without an event time")
            }
            None if self.output == StreamTopNOutput::Append => {
                Some("a stream top-N in append mode without an event time")
            }
            Some(time) if !self.partition_by.iter().any(|k| k.column == time.column) => {
                Some("a stream top-N whose event time is not a partition column")
            }
            Some(time)
                if time.window
                    && !self
                        .partition_by
                        .iter()
                        .any(|k| k.column == time.column && matches!(k.field, None | Some(1))) =>
            {
                Some("a stream top-N keyed by its window without the window end")
            }
            None | Some(_) => None,
        }
    }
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

/// What a stream window emits at a barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamWindowOutput {
    /// The changes since the last barrier, as weighted rows.
    Changelog,
    /// A partition's rows once, when the watermark closes it.
    Append,
}

/// Window functions over the partitions of a stream (P4-T034): each partition a barrier finds changed is computed again
/// from its rows in state. The output is the input's columns, then one column per function.
///
/// Every row of a partition stays in state until the watermark closes the partition, so a streaming query needs `time`.
/// The refresh of a view has none: it keeps its input, and sends changes of an input that takes rows back.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamWindowPlan {
    /// The operator's stable id.
    pub operator_id: OperatorId,
    /// The input stream, exchanged by the partition.
    pub input: Box<PhysNode>,
    /// The partition's columns. NULL equals NULL.
    pub partition_by: Vec<StreamDedupKey>,
    /// The order within a partition; empty if the functions need none.
    pub order_by: Vec<SortKey>,
    /// The functions and their frames, at least one.
    pub functions: Vec<WindowFunctionPlan>,
    /// Whether the input takes rows back.
    pub retracts: bool,
    /// The partition column whose event time closes a partition; `None` only in the refresh of a view.
    pub time: Option<StreamDedupTime>,
    /// What is emitted.
    pub output: StreamWindowOutput,
}

impl StreamWindowPlan {
    /// Why the plan is no window an operator can run, if it is not. The plan codec refuses such a plan both ways.
    #[must_use]
    pub fn fault(&self) -> Option<&'static str> {
        if self.functions.is_empty() {
            return Some("a stream window without a function");
        }
        for f in &self.functions {
            match f.function {
                WindowFunction::Ntile(n) if n <= 0 => {
                    return Some("a stream window with ntile of no buckets");
                }
                WindowFunction::NthValue { n, .. } if n <= 0 => {
                    return Some("a stream window with nth_value of a row before the first");
                }
                _ => {}
            }
        }
        match self.time {
            None if !self.retracts || self.output != StreamWindowOutput::Changelog => {
                Some("a stream window without an event time")
            }
            Some(time) if !self.partition_by.iter().any(|k| k.column == time.column) => {
                Some("a stream window whose event time is not a partition column")
            }
            // The window operator partitions by whole columns, so the state key must too.
            None | Some(_)
                if self.partition_by.iter().any(|k| {
                    k.field.is_some()
                        && ![0, 1].iter().all(|&part| {
                            self.partition_by
                                .iter()
                                .any(|o| o.column == k.column && o.field.is_none_or(|f| f == part))
                        })
                }) =>
            {
                Some("a stream window partitioned by a part of a window column")
            }
            None | Some(_) => None,
        }
    }
}

plan_data!(tuple OperatorId(id));
plan_data!(struct StreamSourcePlan { source, output });
plan_data!(struct StreamDeltaScanPlan { scan, from, to });
plan_data!(struct DeltaJoinInput { input, keys, projection });
plan_data!(struct StreamDeltaJoinPlan { operator_id, inputs, null_safe, residual });
plan_data!(struct StreamMatchJoinPlan { operator_id, inputs, join_type, null_safe, residual });
plan_data!(struct StreamAsOfJoinPlan {
    operator_id, inputs, left_value, right_value, ties, forward, allow_exact, left_outer, residual
});
plan_data!(struct StreamDeltaLoopPlan { operator_id, inputs, term, layout, nullable, limits });
plan_data!(struct StreamAggregatePlan { input, operator_id, aggregate, time });
plan_data!(struct StreamDistinctPlan { input, operator_id, keys, args });
plan_data!(
    enum StreamJoinType {
        Inner,
        LeftOuter,
        RightOuter,
        FullOuter,
        LeftSemi,
    }
);
plan_data!(struct StreamJoinColumn { column, field });
plan_data!(struct StreamJoinKey { left, right, data_type, null_safe });
plan_data!(struct StreamJoinTime { column, window, late, keep_null });
plan_data!(struct StreamJoinEnd { offset_us, strict });
plan_data!(struct StreamJoinRange { lower, upper });
plan_data!(enum StreamJoinBound { Key(key), Time { left, right } });
plan_data!(struct StreamJoinSide { input, time, predicate });
plan_data!(struct StreamSymmetricJoinPlan { operator_id, join_type, left, right, keys, bound, residual });
plan_data!(struct StreamDedupKey { column, field, data_type });
plan_data!(struct StreamDedupTime { column, window });
plan_data!(enum StreamDedupKind { Keys, WithinWatermark { delay_us } });
plan_data!(struct StreamWatermarkPlan { id, input, column, delay_us });
plan_data!(struct StreamDedupPlan { operator_id, input, keys, time, kind });
plan_data!(struct StreamLimitPlan { operator_id, input, limit });
plan_data!(
    enum StreamTopNOutput {
        Changelog,
        Complete,
        Append,
    }
);
plan_data!(struct StreamTopNPlan {
    operator_id, input, partition_by, order_by, function, limit, retracts, time, output
});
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
plan_data!(
    enum StreamWindowOutput {
        Changelog,
        Append,
    }
);
plan_data!(struct StreamWindowPlan {
    operator_id, input, partition_by, order_by, functions, retracts, time, output
});
