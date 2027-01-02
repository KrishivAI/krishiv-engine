// SPDX-License-Identifier: Apache-2.0
//! The stream nodes from their wire forms, checked on decode: an incremental plan (feature `ivm_v1`, 0.4 M1 design
//! §8) with its outer, as-of and recursive operators (`ivm_match_join_v1`, `ivm_asof_join_v1`, `ivm_loop_v1`), a stream join (`stream_join_v1`), a streaming query's source (`stream_source`), a stream deduplication
//! (`stream_dedup_v1`), a stream limit (`stream_limit_v1`), a stream top-N (`stream_topn_v1`), a lookup join
//! (`lookup_join_v1`, 0.4 S18 part B) and a stream window (`stream_window_v1`). Kept out of `decode.rs`, which is
//! near the file-size cap.

use krishiv_exec::aggregate::AggregateOutput;
use krishiv_exec::physical::{
    AggregatePlan, DeltaJoinInput, LookupCachePlan, LookupJoinType, LookupOutputMode, LoopLimits,
    OperatorId, PhysNode, StreamAggregatePlan, StreamAsOfJoinPlan, StreamDedupKey, StreamDedupKind,
    StreamDedupPlan, StreamDedupTime, StreamDeltaJoinPlan, StreamDeltaLoopPlan,
    StreamDeltaScanPlan, StreamDistinctPlan, StreamJoinBound, StreamJoinColumn, StreamJoinEnd,
    StreamJoinKey, StreamJoinRange, StreamJoinSide, StreamJoinTime, StreamJoinType,
    StreamLimitPlan, StreamLookupJoinPlan, StreamMatchJoinPlan, StreamSourcePlan,
    StreamSymmetricJoinPlan, StreamTopNOutput, StreamTopNPlan, StreamWatermarkPlan,
    StreamWindowOutput, StreamWindowPlan,
};
use krishiv_plan::TableVersion;
use krishiv_types::stream::WatermarkId;

use crate::arrow::schema_from;
use crate::decode::{
    Decoder, aggregate, bound_column, enum_map, layout, required, sort_keys, spark_type, usizes,
};
use crate::decode_join::join_type;
use crate::decode_window::{rank_like, window_function};
use crate::error::{Result, corrupt};
use crate::proto as pb;
use crate::secrets::SecretSlots;
use crate::source::decode_read_source;

/// The key columns of a stream deduplication, or the partition columns of a stream top-N.
fn stream_keys(keys: &[pb::StreamDedupKey]) -> Result<Vec<StreamDedupKey>> {
    keys.iter()
        .map(|k| {
            let data_type = required(&k.data_type, "a stream key's type")?;
            Ok(StreamDedupKey {
                column: position(k.column)?,
                field: k.field.map(position).transpose()?,
                data_type: spark_type(data_type)?,
            })
        })
        .collect()
}

fn stream_time(time: Option<&pb::StreamDedupTime>) -> Result<Option<StreamDedupTime>> {
    time.map(|t| {
        Ok(StreamDedupTime {
            column: position(t.column)?,
            window: t.window,
        })
    })
    .transpose()
}

/// What no plan of a match-count join holds; the encoder refuses it and the decoder calls it corrupt.
pub(crate) fn match_join_problem(j: &StreamMatchJoinPlan) -> Option<&'static str> {
    if j.inputs.len() != 2 {
        return Some("a match join of other than two inputs");
    }
    if j.inputs.iter().any(|i| i.keys.len() != j.null_safe.len()) {
        return Some("a match join whose key lists differ in length");
    }
    if StreamMatchJoinPlan::preserves(j.join_type).is_none() {
        return Some("a match join of a type that keeps no match count");
    }
    None
}

/// What no plan of an as-of join of change streams holds; the encoder refuses it and the decoder calls it corrupt.
pub(crate) fn as_of_join_problem(j: &StreamAsOfJoinPlan) -> Option<&'static str> {
    let [left, right] = j.inputs.as_slice() else {
        return Some("a stream as-of join of other than two inputs");
    };
    (left.keys.len() != right.keys.len())
        .then_some("a stream as-of join whose key lists differ in length")
}

/// What no plan of a recursive CTE over change streams holds; the encoder refuses it and the decoder calls it corrupt.
pub(crate) fn delta_loop_problem(l: &StreamDeltaLoopPlan) -> Option<&'static str> {
    if l.inputs.is_empty() {
        Some("a stream delta loop without an anchor")
    } else if l.layout.len() != l.nullable.len() {
        Some("a stream delta loop whose column lists differ in length")
    } else if l.limits.pushed_limit.is_some() {
        Some("a stream delta loop with a limit on its rows")
    } else {
        None
    }
}

/// What makes a lookup join's settings invalid, if anything: no key column, a capacity of 0 or no attempt. The
/// operator needs at least one of each, so the encoder and the decoder both refuse them.
pub(crate) fn lookup_join_problem(
    keys: usize,
    capacity: u64,
    max_attempts: u32,
) -> Option<&'static str> {
    if keys == 0 {
        Some("no key column")
    } else if capacity == 0 {
        Some("a capacity of 0")
    } else if max_attempts == 0 {
        Some("no attempt")
    } else {
        None
    }
}

/// The batch-only setting of a stream aggregate's [`AggregatePlan`], if it has one: partial output, unique keys
/// (a change stream repeats a key in its retraction) or a sorted-runs key. None means anything to the incremental or
/// recompute-per-group aggregate, so the encoder and the decoder both refuse them.
pub(crate) fn batch_only_setting(a: &AggregatePlan) -> Option<&'static str> {
    if a.output != AggregateOutput::Final {
        Some("partial output")
    } else if a.unique_keys {
        Some("unique keys")
    } else if a.sorted_key.is_some() {
        Some("a sorted-runs key")
    } else {
        None
    }
}

/// A stateful operator's id: the incrementalization pass numbers them from 1 (0 is the serving-index slot).
fn operator_id(id: u32) -> Result<OperatorId> {
    if id == 0 {
        return Err(corrupt("a stream operator with id 0"));
    }
    Ok(OperatorId(id))
}

/// A streaming query's source.
pub(crate) fn stream_source(
    s: &pb::StreamSourceNode,
    secrets: &SecretSlots<'_>,
) -> Result<PhysNode> {
    Ok(PhysNode::StreamSource(StreamSourcePlan {
        source: decode_read_source(required(&s.source, "a streaming source")?, secrets)?,
        output: s.output.iter().map(bound_column).collect::<Result<_>>()?,
    }))
}

fn position(value: u64) -> Result<usize> {
    usize::try_from(value).map_err(|_| corrupt("a stream join column past the address space"))
}

fn join_column(c: Option<&pb::StreamJoinColumn>) -> Result<StreamJoinColumn> {
    let c = c.ok_or_else(|| corrupt("a stream join key without a column"))?;
    Ok(StreamJoinColumn {
        column: position(c.column)?,
        field: c.field.map(position).transpose()?,
    })
}

fn join_range(r: Option<&pb::StreamJoinRange>) -> Result<StreamJoinRange> {
    let r = r.ok_or_else(|| corrupt("a stream join's time bound without a side"))?;
    let end = |e: &pb::StreamJoinEnd| StreamJoinEnd {
        offset_us: e.offset_us,
        strict: e.strict,
    };
    Ok(StreamJoinRange {
        lower: r.lower.as_ref().map(end),
        upper: r.upper.as_ref().map(end),
    })
}

impl Decoder<'_> {
    /// A change feed: a scan that is not a row-id scan. `from` and `to` are not compared: a version is an Iceberg
    /// snapshot id or a Delta table version, and Iceberg snapshot ids are not ordered (the change reader knows the
    /// source's order).
    pub(crate) fn stream_delta_scan(&self, s: &pb::StreamDeltaScanNode) -> Result<PhysNode> {
        let scan = self.scan(required(&s.scan, "a change feed's scan")?)?;
        if scan.row_id {
            return Err(corrupt("a row-id scan in a change feed"));
        }
        Ok(PhysNode::StreamDeltaScan(Box::new(StreamDeltaScanPlan {
            scan,
            from: s.from_version.map(TableVersion),
            to: s.to_version.map(TableVersion),
        })))
    }

    /// A delta join: at least two inputs, each with one key per `null_safe` entry.
    pub(crate) fn stream_delta_join(&mut self, j: &pb::StreamDeltaJoinNode) -> Result<PhysNode> {
        let operator_id = operator_id(j.operator_id)?;
        if j.inputs.len() < 2 {
            return Err(corrupt("a delta join of fewer than two inputs"));
        }
        let inputs = self.arranged_inputs(&j.inputs)?;
        if inputs.iter().any(|i| i.keys.len() != j.null_safe.len()) {
            return Err(corrupt("a delta join whose key lists differ in length"));
        }
        Ok(PhysNode::StreamDeltaJoin(StreamDeltaJoinPlan {
            operator_id,
            inputs,
            null_safe: j.null_safe.clone(),
            residual: self.residual(j.residual.as_ref())?,
        }))
    }

    /// An outer, semi, anti or existence join of two change streams, unless [`match_join_problem`] finds a problem.
    pub(crate) fn stream_match_join(&mut self, j: &pb::StreamMatchJoinNode) -> Result<PhysNode> {
        let plan = StreamMatchJoinPlan {
            operator_id: operator_id(j.operator_id)?,
            inputs: self.arranged_inputs(&j.inputs)?,
            join_type: join_type(j.join_type)?,
            null_safe: j.null_safe.clone(),
            residual: self.residual(j.residual.as_ref())?,
        };
        match match_join_problem(&plan) {
            Some(problem) => Err(corrupt(problem)),
            None => Ok(PhysNode::StreamMatchJoin(plan)),
        }
    }

    /// An as-of join of two change streams, unless [`as_of_join_problem`] finds a problem.
    pub(crate) fn stream_as_of_join(&mut self, j: &pb::StreamAsOfJoinNode) -> Result<PhysNode> {
        let plan = StreamAsOfJoinPlan {
            operator_id: operator_id(j.operator_id)?,
            inputs: self.arranged_inputs(&j.inputs)?,
            left_value: position(j.left_value)?,
            right_value: position(j.right_value)?,
            ties: usizes(&j.ties)?,
            forward: j.forward,
            allow_exact: j.allow_exact,
            left_outer: j.left_outer,
            residual: self.residual(j.residual.as_ref())?,
        };
        match as_of_join_problem(&plan) {
            Some(problem) => Err(corrupt(problem)),
            None => Ok(PhysNode::StreamAsOfJoin(plan)),
        }
    }

    /// A recursive CTE over change streams, unless [`delta_loop_problem`] finds a problem.
    pub(crate) fn stream_delta_loop(&mut self, l: &pb::StreamDeltaLoopNode) -> Result<PhysNode> {
        let limits = required(&l.limits, "a stream delta loop's limits")?;
        let plan = StreamDeltaLoopPlan {
            operator_id: operator_id(l.operator_id)?,
            inputs: (l.inputs.iter())
                .map(|&input| Ok(*self.boxed(input)?))
                .collect::<Result<_>>()?,
            term: self.boxed(l.term)?,
            layout: layout(&l.layout),
            nullable: l.nullable.clone(),
            limits: LoopLimits {
                level: limits.level,
                rows: limits.rows,
                pushed_limit: limits.pushed_limit,
            },
        };
        match delta_loop_problem(&plan) {
            Some(problem) => Err(corrupt(problem)),
            None => Ok(PhysNode::StreamDeltaLoop(plan)),
        }
    }

    fn arranged_inputs(&mut self, inputs: &[pb::DeltaJoinInput]) -> Result<Vec<DeltaJoinInput>> {
        inputs
            .iter()
            .map(|i| {
                Ok(DeltaJoinInput {
                    input: *self.boxed(i.input)?,
                    keys: usizes(&i.keys)?,
                    projection: usizes(&i.projection)?,
                })
            })
            .collect()
    }

    /// An incremental or recompute-per-group aggregate over the aggregate's input.
    pub(crate) fn stream_aggregate(
        &mut self,
        a: &pb::StreamAggregateNode,
    ) -> Result<StreamAggregatePlan> {
        let operator_id = operator_id(a.operator_id)?;
        let node = required(&a.aggregate, "a stream aggregate's aggregate")?;
        let aggregate = aggregate(node)?;
        if let Some(setting) = batch_only_setting(&aggregate) {
            return Err(corrupt(format!("a stream aggregate with {setting}")));
        }
        let plan = StreamAggregatePlan {
            input: self.boxed(node.input)?,
            operator_id,
            aggregate,
            time: stream_time(a.time.as_ref())?,
        };
        match plan.fault() {
            Some(fault) => Err(corrupt(fault.to_owned())),
            None => Ok(plan),
        }
    }

    /// A distinct weight counter.
    pub(crate) fn stream_distinct(&mut self, d: &pb::StreamDistinctNode) -> Result<PhysNode> {
        Ok(PhysNode::StreamDistinct(StreamDistinctPlan {
            operator_id: operator_id(d.operator_id)?,
            input: self.boxed(d.input)?,
            keys: usizes(&d.keys)?,
            args: usizes(&d.args)?,
        }))
    }

    /// A stream deduplication ([`StreamDedupPlan::fault`] says which are corrupt).
    pub(crate) fn stream_dedup(&mut self, d: &pb::StreamDedupNode) -> Result<PhysNode> {
        let plan = StreamDedupPlan {
            operator_id: operator_id(d.operator_id)?,
            input: self.boxed(d.input)?,
            keys: stream_keys(&d.keys)?,
            time: stream_time(d.time.as_ref())?,
            kind: match d.within_watermark_us {
                None => StreamDedupKind::Keys,
                Some(delay_us) => StreamDedupKind::WithinWatermark { delay_us },
            },
        };
        if let Some(fault) = plan.fault() {
            return Err(corrupt(fault));
        }
        Ok(PhysNode::StreamDedup(plan))
    }

    /// A stream limit.
    pub(crate) fn stream_limit(&mut self, l: &pb::StreamLimitNode) -> Result<PhysNode> {
        Ok(PhysNode::StreamLimit(StreamLimitPlan {
            operator_id: operator_id(l.operator_id)?,
            input: self.boxed(l.input)?,
            limit: l.limit,
        }))
    }

    /// A stream's watermark ([`StreamWatermarkPlan::fault`] says which are corrupt).
    pub(crate) fn stream_watermark(&mut self, w: &pb::StreamWatermarkNode) -> Result<PhysNode> {
        let plan = StreamWatermarkPlan {
            id: WatermarkId(w.id),
            input: self.boxed(w.input)?,
            column: position(w.column)?,
            delay_us: w.delay_us,
        };
        match plan.fault() {
            Some(fault) => Err(corrupt(fault)),
            None => Ok(PhysNode::StreamWatermark(plan)),
        }
    }

    /// A stream top-N ([`StreamTopNPlan::fault`] says which are corrupt).
    pub(crate) fn stream_top_n(&mut self, t: &pb::StreamTopNNode) -> Result<PhysNode> {
        let plan = StreamTopNPlan {
            operator_id: operator_id(t.operator_id)?,
            input: self.boxed(t.input)?,
            partition_by: stream_keys(&t.partition_by)?,
            order_by: sort_keys(&t.order_by)?,
            function: rank_like(t.function)?,
            limit: t.limit,
            retracts: t.retracts,
            time: stream_time(t.time.as_ref())?,
            output: enum_map!(pb::StreamTopNOutput, t.output, "stream top-N output", {
                Changelog => StreamTopNOutput::Changelog,
                Complete => StreamTopNOutput::Complete,
                Append => StreamTopNOutput::Append,
            })?,
        };
        if let Some(fault) = plan.fault() {
            return Err(corrupt(fault));
        }
        Ok(PhysNode::StreamTopN(plan))
    }

    /// A stream window ([`StreamWindowPlan::fault`] says which are corrupt).
    pub(crate) fn stream_window(&mut self, w: &pb::StreamWindowNode) -> Result<PhysNode> {
        let plan = StreamWindowPlan {
            operator_id: operator_id(w.operator_id)?,
            input: self.boxed(w.input)?,
            partition_by: stream_keys(&w.partition_by)?,
            order_by: sort_keys(&w.order_by)?,
            functions: w
                .functions
                .iter()
                .map(window_function)
                .collect::<Result<_>>()?,
            retracts: w.retracts,
            time: stream_time(w.time.as_ref())?,
            output: enum_map!(pb::StreamWindowOutput, w.output, "stream window output", {
                Changelog => StreamWindowOutput::Changelog,
                Append => StreamWindowOutput::Append,
            })?,
        };
        if let Some(fault) = plan.fault() {
            return Err(corrupt(fault));
        }
        Ok(PhysNode::StreamWindow(plan))
    }

    /// A stream join ([`StreamSymmetricJoinPlan::fault`] says which are corrupt).
    pub(crate) fn stream_symmetric_join(
        &mut self,
        j: &pb::StreamSymmetricJoinNode,
    ) -> Result<PhysNode> {
        let keys = j
            .keys
            .iter()
            .map(|k| {
                Ok(StreamJoinKey {
                    left: join_column(k.left.as_ref())?,
                    right: join_column(k.right.as_ref())?,
                    data_type: spark_type(required(&k.data_type, "a stream join key's type")?)?,
                    null_safe: k.null_safe,
                })
            })
            .collect::<Result<_>>()?;
        let bound = match required(&j.bound, "a stream join's bound")? {
            pb::stream_symmetric_join_node::Bound::Key(key) => {
                StreamJoinBound::Key(position(*key)?)
            }
            pb::stream_symmetric_join_node::Bound::Time(t) => StreamJoinBound::Time {
                left: join_range(t.left.as_ref())?,
                right: join_range(t.right.as_ref())?,
            },
        };
        let plan = StreamSymmetricJoinPlan {
            operator_id: operator_id(j.operator_id)?,
            join_type: enum_map!(pb::StreamJoinType, j.join_type, "stream join type", {
                Inner => StreamJoinType::Inner,
                LeftOuter => StreamJoinType::LeftOuter,
                RightOuter => StreamJoinType::RightOuter,
                FullOuter => StreamJoinType::FullOuter,
                LeftSemi => StreamJoinType::LeftSemi,
            })?,
            left: self.stream_join_side(required(&j.left, "a stream join's left side")?)?,
            right: self.stream_join_side(required(&j.right, "a stream join's right side")?)?,
            keys,
            bound,
            residual: self.residual(j.residual.as_ref())?,
        };
        if let Some(fault) = plan.fault() {
            return Err(corrupt(fault));
        }
        Ok(PhysNode::StreamSymmetricJoin(Box::new(plan)))
    }

    fn stream_join_side(&mut self, side: &pb::StreamJoinSide) -> Result<StreamJoinSide> {
        let time = side
            .time
            .as_ref()
            .map(|t| {
                Ok(StreamJoinTime {
                    column: position(t.column)?,
                    window: t.window,
                    late: t.late,
                    keep_null: t.keep_null,
                })
            })
            .transpose()?;
        Ok(StreamJoinSide {
            input: self.boxed(side.input)?,
            time,
            predicate: self.residual(side.predicate.as_ref())?,
        })
    }

    /// A lookup join.
    pub(crate) fn stream_lookup_join(&mut self, j: &pb::StreamLookupJoinNode) -> Result<PhysNode> {
        if let Some(problem) = lookup_join_problem(j.left_keys.len(), j.capacity, j.max_attempts) {
            return Err(corrupt(format!("a lookup join with {problem}")));
        }
        if j.relation.is_empty() {
            return Err(corrupt("a lookup join without a relation"));
        }
        let source_schema = schema_from(&j.source_schema)?;
        if source_schema.fields().is_empty() {
            return Err(corrupt("a lookup join whose source has no column"));
        }
        let join_type = match pb::LookupJoinType::try_from(j.join_type) {
            Ok(pb::LookupJoinType::Inner) => LookupJoinType::Inner,
            Ok(pb::LookupJoinType::LeftOuter) => LookupJoinType::LeftOuter,
            Ok(pb::LookupJoinType::Unspecified) | Err(_) => {
                return Err(corrupt("an unknown lookup join type"));
            }
        };
        let output_mode = match pb::LookupOutputMode::try_from(j.output_mode) {
            Ok(pb::LookupOutputMode::Ordered) => LookupOutputMode::Ordered,
            Ok(pb::LookupOutputMode::Unordered) => LookupOutputMode::Unordered,
            Ok(pb::LookupOutputMode::Unspecified) | Err(_) => {
                return Err(corrupt("an unknown lookup output mode"));
            }
        };
        Ok(PhysNode::StreamLookupJoin(Box::new(StreamLookupJoinPlan {
            input: self.boxed(j.input)?,
            relation: j.relation.clone(),
            join_type,
            output_mode,
            left_keys: usizes(&j.left_keys)?,
            capacity: j.capacity,
            timeout_ms: j.timeout_ms,
            max_attempts: j.max_attempts,
            retry_delay_ms: j.retry_delay_ms,
            retry_on_miss: j.retry_on_miss,
            cache: j.cache.as_ref().map(|c| LookupCachePlan {
                ttl_ms: c.ttl_ms,
                max_bytes: c.max_bytes,
                missing_keys: c.missing_keys,
            }),
            source_schema,
        })))
    }
}
