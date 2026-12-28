// SPDX-License-Identifier: Apache-2.0
//! The wire forms of the stream nodes of an incremental plan (feature `ivm_v1`, 0.4 M1 design §8) and of a
//! streaming query's source (feature `stream_source`), kept out of `encode.rs`, which is near the file-size cap.

use krishiv_exec::physical::{
    OperatorId, StreamAggregatePlan, StreamDeltaJoinPlan, StreamDeltaScanPlan, StreamDistinctPlan,
    StreamSourcePlan,
};

use crate::decode_stream::batch_only_setting;
use crate::encode::{Encoder, indexes, read_source};
use crate::error::{CodecError, Result};
use crate::proto as pb;
use crate::write_base::bound_column;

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

impl Encoder {
    /// A streaming query's source: what it reads and the columns it gives.
    pub(crate) fn stream_source(&self, s: &StreamSourcePlan) -> Result<pb::StreamSourceNode> {
        Ok(pb::StreamSourceNode {
            source: Some(read_source(&s.source, &self.nested)?),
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
}
