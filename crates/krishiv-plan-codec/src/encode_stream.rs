// SPDX-License-Identifier: Apache-2.0
//! The wire forms of the stream nodes of an incremental plan (feature `ivm_v1`, 0.4 M1 design §8) of a stream join
//! (`stream_join_v1`) and of a stream deduplication (`stream_dedup_v1`), kept out of `encode.rs`, which is near the file-size cap.

use krishiv_exec::physical::{
    OperatorId, StreamAggregatePlan, StreamDedupKind, StreamDedupPlan, StreamDeltaJoinPlan,
    StreamDeltaScanPlan, StreamDistinctPlan, StreamJoinBound, StreamJoinColumn, StreamJoinEnd,
    StreamJoinRange, StreamJoinSide, StreamJoinType, StreamSymmetricJoinPlan,
};

use crate::decode_stream::batch_only_setting;
use crate::encode::{Encoder, indexes, spark_type};
use crate::error::{CodecError, Result};
use crate::proto as pb;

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
        let inputs = j
            .inputs
            .iter()
            .map(|i| {
                Ok(pb::DeltaJoinInput {
                    input: self.node_index(&i.input)?,
                    keys: indexes(&i.keys),
                    projection: indexes(&i.projection),
                })
            })
            .collect::<Result<_>>()?;
        Ok(pb::StreamDeltaJoinNode {
            operator_id: operator_id(j.operator_id)?,
            inputs,
            null_safe: j.null_safe.clone(),
            residual: self.residual(j.residual.as_ref())?,
        })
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
        Ok(pb::StreamAggregateNode {
            operator_id: operator_id(a.operator_id)?,
            aggregate: Some(self.aggregate(&a.input, &a.aggregate)?),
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
        let keys = d
            .keys
            .iter()
            .map(|k| {
                Ok(pb::StreamDedupKey {
                    column: k.column as u64,
                    field: k.field.map(|f| f as u64),
                    data_type: Some(spark_type(&k.data_type, &self.nested)?),
                })
            })
            .collect::<Result<_>>()?;
        Ok(pb::StreamDedupNode {
            operator_id: operator_id(d.operator_id)?,
            input: self.node_index(&d.input)?,
            keys,
            time: d.time.map(|t| pb::StreamDedupTime {
                column: t.column as u64,
                window: t.window,
            }),
            within_watermark_us: match d.kind {
                StreamDedupKind::Keys => None,
                StreamDedupKind::WithinWatermark { delay_us } => Some(delay_us),
            },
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
}
