// SPDX-License-Identifier: Apache-2.0
//! The wire forms of the stream nodes: an incremental plan (feature `ivm_v1`, 0.4 M1 design §8) with its
//! outer, as-of and recursive operators (`ivm_match_join_v1`, `ivm_asof_join_v1`, `ivm_loop_v1`), a stream join
//! (`stream_join_v1`), a streaming query's source (`stream_source`), a stream deduplication (`stream_dedup_v1`), a
//! stream limit (`stream_limit_v1`), a stream top-N (`stream_topn_v1`), a lookup join (`lookup_join_v1`, 0.4 S18
//! part B) and a stream window (`stream_window_v1`). Kept out of `encode.rs`, which is near the file-size cap.

use crate::decode_stream::{
    as_of_join_problem, batch_only_setting, delta_loop_problem, lookup_join_problem,
    match_join_problem,
};
use crate::encode::{
    Encoder, flagged_schema_bytes, indexes, join_type, rank_like, sort_key, spark_type,
};
use crate::encode_window::window_function;
use crate::error::{CodecError, Result};
use crate::proto as pb;
use crate::source::read_source;
use crate::write_base::bound_column;
use krishiv_exec::physical::{
    DeltaJoinInput, LookupJoinType, LookupOutputMode, OperatorId, StreamAggregatePlan,
    StreamAsOfJoinPlan, StreamDedupKey, StreamDedupKind, StreamDedupPlan, StreamDedupTime,
    StreamDeltaJoinPlan, StreamDeltaLoopPlan, StreamDeltaScanPlan, StreamDistinctPlan,
    StreamJoinBound, StreamJoinColumn, StreamJoinEnd, StreamJoinRange, StreamJoinSide,
    StreamJoinType, StreamLimitPlan, StreamLookupJoinPlan, StreamMatchJoinPlan, StreamSourcePlan,
    StreamSymmetricJoinPlan, StreamTopNOutput, StreamTopNPlan, StreamWatermarkPlan,
    StreamWindowOutput, StreamWindowPlan,
};

fn stream_time(time: StreamDedupTime) -> pb::StreamDedupTime {
    pb::StreamDedupTime {
        column: time.column as u64,
        window: time.window,
    }
}

/// A stateful operator's id on the wire. 0 is the serving-index slot, which the decoder refuses, so it is refused
/// here too.
fn operator_id(id: OperatorId) -> Result<u32> {
    if id.0 == 0 {
        return Err(CodecError::Unsupported(
            "a stream operator with id 0 (the serving-index slot)".to_owned(),
        ));
    }
    Ok(id.0)
}

fn join_column(c: StreamJoinColumn) -> pb::StreamJoinColumn {
    pb::StreamJoinColumn {
        column: c.column as u64,
        field: c.field.map(|f| f as u64),
    }
}

fn join_range(r: &StreamJoinRange) -> pb::StreamJoinRange {
    let end = |e: StreamJoinEnd| pb::StreamJoinEnd {
        offset_us: e.offset_us,
        strict: e.strict,
    };
    pb::StreamJoinRange {
        lower: r.lower.map(end),
        upper: r.upper.map(end),
    }
}

impl Encoder {
    /// A streaming query's source: what it reads and the columns it gives.
    pub(crate) fn stream_source(&self, s: &StreamSourcePlan) -> Result<pb::StreamSourceNode> {
        Ok(pb::StreamSourceNode {
            source: Some(read_source(&s.source, &self.nested, &self.secrets)?),
            output: s
                .output
                .iter()
                .map(|c| bound_column(c, &self.nested))
                .collect::<Result<_>>()?,
        })
    }

    /// A change feed: the source scan as a batch scan writes it, and its version bounds. A row-id scan is
    /// refused (no stream plan fetches rows late).
    pub(crate) fn stream_delta_scan(
        &mut self,
        s: &StreamDeltaScanPlan,
    ) -> Result<pb::StreamDeltaScanNode> {
        if s.scan.row_id {
            return Err(CodecError::Unsupported(
                "a row-id scan in a change feed".to_owned(),
            ));
        }
        Ok(pb::StreamDeltaScanNode {
            scan: Some(self.scan(&s.scan)?),
            from_version: s.from.map(|v| v.0),
            to_version: s.to.map(|v| v.0),
        })
    }

    /// A delta join: its operator id, each arranged input with its keys and projection, and the residual. A join
    /// of fewer than two inputs, or an input whose key list is not one key per `null_safe` entry, is refused (the
    /// decoder calls those bytes corrupt).
    pub(crate) fn stream_delta_join(
        &mut self,
        j: &StreamDeltaJoinPlan,
    ) -> Result<pb::StreamDeltaJoinNode> {
        if j.inputs.len() < 2 {
            return Err(CodecError::Unsupported(
                "a delta join of fewer than two inputs".to_owned(),
            ));
        }
        if j.inputs.iter().any(|i| i.keys.len() != j.null_safe.len()) {
            return Err(CodecError::Unsupported(
                "a delta join whose key lists differ in length".to_owned(),
            ));
        }
        Ok(pb::StreamDeltaJoinNode {
            operator_id: operator_id(j.operator_id)?,
            inputs: self.arranged_inputs(&j.inputs)?,
            null_safe: j.null_safe.clone(),
            residual: self.residual(j.residual.as_ref())?,
        })
    }

    /// An outer, semi, anti or existence join of two change streams. What [`match_join_problem`] names is refused, on
    /// both sides.
    pub(crate) fn stream_match_join(
        &mut self,
        j: &StreamMatchJoinPlan,
    ) -> Result<pb::StreamMatchJoinNode> {
        if let Some(problem) = match_join_problem(j) {
            return Err(CodecError::Unsupported(problem.to_owned()));
        }
        Ok(pb::StreamMatchJoinNode {
            operator_id: operator_id(j.operator_id)?,
            inputs: self.arranged_inputs(&j.inputs)?,
            join_type: join_type(j.join_type) as i32,
            null_safe: j.null_safe.clone(),
            residual: self.residual(j.residual.as_ref())?,
        })
    }

    /// An as-of join of two change streams. What [`as_of_join_problem`] names is refused, on both sides.
    pub(crate) fn stream_as_of_join(
        &mut self,
        j: &StreamAsOfJoinPlan,
    ) -> Result<pb::StreamAsOfJoinNode> {
        if let Some(problem) = as_of_join_problem(j) {
            return Err(CodecError::Unsupported(problem.to_owned()));
        }
        Ok(pb::StreamAsOfJoinNode {
            operator_id: operator_id(j.operator_id)?,
            inputs: self.arranged_inputs(&j.inputs)?,
            left_value: j.left_value as u64,
            right_value: j.right_value as u64,
            ties: j.ties.iter().map(|&column| column as u64).collect(),
            forward: j.forward,
            allow_exact: j.allow_exact,
            left_outer: j.left_outer,
            residual: self.residual(j.residual.as_ref())?,
        })
    }

    /// A recursive CTE over change streams. What [`delta_loop_problem`] names is refused, on both sides.
    pub(crate) fn stream_delta_loop(
        &self,
        l: &StreamDeltaLoopPlan,
    ) -> Result<pb::StreamDeltaLoopNode> {
        if let Some(problem) = delta_loop_problem(l) {
            return Err(CodecError::Unsupported(problem.to_owned()));
        }
        Ok(pb::StreamDeltaLoopNode {
            operator_id: operator_id(l.operator_id)?,
            inputs: (l.inputs.iter())
                .map(|input| self.node_index(input))
                .collect::<Result<_>>()?,
            term: self.node_index(&l.term)?,
            layout: l.layout.iter().map(|a| a.0).collect(),
            nullable: l.nullable.clone(),
            limits: Some(pb::LoopLimits {
                level: l.limits.level,
                rows: l.limits.rows,
                pushed_limit: l.limits.pushed_limit,
            }),
        })
    }

    fn arranged_inputs(&self, inputs: &[DeltaJoinInput]) -> Result<Vec<pb::DeltaJoinInput>> {
        inputs
            .iter()
            .map(|i| {
                Ok(pb::DeltaJoinInput {
                    input: self.node_index(&i.input)?,
                    keys: indexes(&i.keys),
                    projection: indexes(&i.projection),
                })
            })
            .collect()
    }

    /// An incremental or recompute-per-group aggregate: its operator id and the batch aggregate over its input. A
    /// batch-only setting (partial output, unique keys, a sorted-runs key) is refused.
    pub(crate) fn stream_aggregate(
        &self,
        a: &StreamAggregatePlan,
    ) -> Result<pb::StreamAggregateNode> {
        if let Some(setting) = batch_only_setting(&a.aggregate) {
            return Err(CodecError::Unsupported(format!(
                "a stream aggregate with {setting}"
            )));
        }
        if let Some(fault) = a.fault() {
            return Err(CodecError::Unsupported(fault.to_owned()));
        }
        Ok(pb::StreamAggregateNode {
            operator_id: operator_id(a.operator_id)?,
            aggregate: Some(self.aggregate(&a.input, &a.aggregate)?),
            time: a.time.map(stream_time),
        })
    }

    /// A distinct weight counter: its input, operator id, key and argument columns.
    pub(crate) fn stream_distinct(&self, d: &StreamDistinctPlan) -> Result<pb::StreamDistinctNode> {
        Ok(pb::StreamDistinctNode {
            input: self.node_index(&d.input)?,
            operator_id: operator_id(d.operator_id)?,
            keys: indexes(&d.keys),
            args: indexes(&d.args),
        })
    }

    /// A stream deduplication. One the decoder would call corrupt ([`StreamDedupPlan::fault`]) is refused.
    pub(crate) fn stream_dedup(&mut self, d: &StreamDedupPlan) -> Result<pb::StreamDedupNode> {
        if let Some(fault) = d.fault() {
            return Err(CodecError::Unsupported(fault.to_owned()));
        }
        Ok(pb::StreamDedupNode {
            operator_id: operator_id(d.operator_id)?,
            input: self.node_index(&d.input)?,
            keys: self.stream_keys(&d.keys)?,
            time: d.time.map(stream_time),
            within_watermark_us: match d.kind {
                StreamDedupKind::Keys => None,
                StreamDedupKind::WithinWatermark { delay_us } => Some(delay_us),
            },
        })
    }

    /// The key columns of a stream deduplication, or the partition columns of a stream top-N.
    fn stream_keys(&self, keys: &[StreamDedupKey]) -> Result<Vec<pb::StreamDedupKey>> {
        keys.iter()
            .map(|k| {
                Ok(pb::StreamDedupKey {
                    column: k.column as u64,
                    field: k.field.map(|f| f as u64),
                    data_type: Some(spark_type(&k.data_type, &self.nested)?),
                })
            })
            .collect()
    }

    /// A stream limit.
    pub(crate) fn stream_limit(&mut self, l: &StreamLimitPlan) -> Result<pb::StreamLimitNode> {
        Ok(pb::StreamLimitNode {
            operator_id: operator_id(l.operator_id)?,
            input: self.node_index(&l.input)?,
            limit: l.limit,
        })
    }

    /// A stream's watermark. One the decoder would call corrupt ([`StreamWatermarkPlan::fault`]) is refused.
    pub(crate) fn stream_watermark(
        &mut self,
        w: &StreamWatermarkPlan,
    ) -> Result<pb::StreamWatermarkNode> {
        if let Some(fault) = w.fault() {
            return Err(CodecError::Unsupported(fault.to_owned()));
        }
        Ok(pb::StreamWatermarkNode {
            id: w.id.0,
            input: self.node_index(&w.input)?,
            column: w.column as u64,
            delay_us: w.delay_us,
        })
    }

    /// A stream top-N. One the decoder would call corrupt ([`StreamTopNPlan::fault`]) is refused.
    pub(crate) fn stream_top_n(&mut self, t: &StreamTopNPlan) -> Result<pb::StreamTopNNode> {
        if let Some(fault) = t.fault() {
            return Err(CodecError::Unsupported(fault.to_owned()));
        }
        Ok(pb::StreamTopNNode {
            operator_id: operator_id(t.operator_id)?,
            input: self.node_index(&t.input)?,
            partition_by: self.stream_keys(&t.partition_by)?,
            order_by: t.order_by.iter().map(sort_key).collect(),
            function: rank_like(t.function).into(),
            limit: t.limit,
            retracts: t.retracts,
            time: t.time.map(stream_time),
            output: match t.output {
                StreamTopNOutput::Changelog => pb::StreamTopNOutput::Changelog,
                StreamTopNOutput::Complete => pb::StreamTopNOutput::Complete,
                StreamTopNOutput::Append => pb::StreamTopNOutput::Append,
            }
            .into(),
        })
    }

    /// A stream window. One the decoder would call corrupt ([`StreamWindowPlan::fault`]) is refused.
    pub(crate) fn stream_window(&mut self, w: &StreamWindowPlan) -> Result<pb::StreamWindowNode> {
        if let Some(fault) = w.fault() {
            return Err(CodecError::Unsupported(fault.to_owned()));
        }
        Ok(pb::StreamWindowNode {
            operator_id: operator_id(w.operator_id)?,
            input: self.node_index(&w.input)?,
            partition_by: self.stream_keys(&w.partition_by)?,
            order_by: w.order_by.iter().map(sort_key).collect(),
            functions: w
                .functions
                .iter()
                .map(|f| window_function(f, &self.nested))
                .collect::<Result<_>>()?,
            retracts: w.retracts,
            time: w.time.map(stream_time),
            output: match w.output {
                StreamWindowOutput::Changelog => pb::StreamWindowOutput::Changelog,
                StreamWindowOutput::Append => pb::StreamWindowOutput::Append,
            }
            .into(),
        })
    }

    /// A stream join. One the decoder would call corrupt ([`StreamSymmetricJoinPlan::fault`]) is refused.
    pub(crate) fn stream_symmetric_join(
        &mut self,
        j: &StreamSymmetricJoinPlan,
    ) -> Result<pb::StreamSymmetricJoinNode> {
        if let Some(fault) = j.fault() {
            return Err(CodecError::Unsupported(fault.to_owned()));
        }
        let keys = j
            .keys
            .iter()
            .map(|k| {
                Ok(pb::StreamJoinKey {
                    left: Some(join_column(k.left)),
                    right: Some(join_column(k.right)),
                    data_type: Some(spark_type(&k.data_type, &self.nested)?),
                    null_safe: k.null_safe,
                })
            })
            .collect::<Result<_>>()?;
        let join_type = match j.join_type {
            StreamJoinType::Inner => pb::StreamJoinType::Inner,
            StreamJoinType::LeftOuter => pb::StreamJoinType::LeftOuter,
            StreamJoinType::RightOuter => pb::StreamJoinType::RightOuter,
            StreamJoinType::FullOuter => pb::StreamJoinType::FullOuter,
            StreamJoinType::LeftSemi => pb::StreamJoinType::LeftSemi,
        };
        let bound = match &j.bound {
            StreamJoinBound::Key(key) => pb::stream_symmetric_join_node::Bound::Key(*key as u64),
            StreamJoinBound::Time { left, right } => {
                pb::stream_symmetric_join_node::Bound::Time(pb::StreamJoinTimeBound {
                    left: Some(join_range(left)),
                    right: Some(join_range(right)),
                })
            }
        };
        Ok(pb::StreamSymmetricJoinNode {
            operator_id: operator_id(j.operator_id)?,
            join_type: join_type as i32,
            left: Some(self.stream_join_side(&j.left)?),
            right: Some(self.stream_join_side(&j.right)?),
            keys,
            bound: Some(bound),
            residual: self.residual(j.residual.as_ref())?,
        })
    }

    fn stream_join_side(&mut self, side: &StreamJoinSide) -> Result<pb::StreamJoinSide> {
        Ok(pb::StreamJoinSide {
            input: self.node_index(&side.input)?,
            time: side.time.map(|t| pb::StreamJoinTime {
                column: t.column as u64,
                window: t.window,
                late: t.late,
                keep_null: t.keep_null,
            }),
            predicate: self.residual(side.predicate.as_ref())?,
        })
    }

    /// A lookup join: its input, source, settings and the source's columns. Settings the decoder refuses
    /// (no key, a capacity or attempt count of 0) are refused here too.
    pub(crate) fn stream_lookup_join(
        &self,
        j: &StreamLookupJoinPlan,
    ) -> Result<pb::StreamLookupJoinNode> {
        if let Some(problem) = lookup_join_problem(j.left_keys.len(), j.capacity, j.max_attempts) {
            return Err(CodecError::Unsupported(format!(
                "a lookup join with {problem}"
            )));
        }
        if j.relation.is_empty() || j.source_schema.fields().is_empty() {
            return Err(CodecError::Unsupported(
                "a lookup join without a relation or a source column".to_owned(),
            ));
        }
        Ok(pb::StreamLookupJoinNode {
            input: self.node_index(&j.input)?,
            relation: j.relation.clone(),
            join_type: match j.join_type {
                LookupJoinType::Inner => pb::LookupJoinType::Inner,
                LookupJoinType::LeftOuter => pb::LookupJoinType::LeftOuter,
            }
            .into(),
            output_mode: match j.output_mode {
                LookupOutputMode::Ordered => pb::LookupOutputMode::Ordered,
                LookupOutputMode::Unordered => pb::LookupOutputMode::Unordered,
            }
            .into(),
            left_keys: indexes(&j.left_keys),
            capacity: j.capacity,
            timeout_ms: j.timeout_ms,
            max_attempts: j.max_attempts,
            retry_delay_ms: j.retry_delay_ms,
            retry_on_miss: j.retry_on_miss,
            cache: j.cache.as_ref().map(|c| pb::LookupCache {
                ttl_ms: c.ttl_ms,
                max_bytes: c.max_bytes,
                missing_keys: c.missing_keys,
            }),
            source_schema: flagged_schema_bytes(&j.source_schema, &self.nested),
        })
    }
}
