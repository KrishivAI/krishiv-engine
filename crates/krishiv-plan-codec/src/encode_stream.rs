// SPDX-License-Identifier: Apache-2.0
//! The wire forms of the stream nodes of an incremental plan (feature `ivm_v1`, 0.4 M1 design §8) and of the
//! lookup join (feature `lookup_join_v1`, 0.4 S18 part B), kept out of `encode.rs`, which is near the file-size cap.

use krishiv_exec::physical::{
    LookupJoinType, LookupOutputMode, OperatorId, StreamAggregatePlan, StreamDeltaJoinPlan,
    StreamDeltaScanPlan, StreamDistinctPlan, StreamLookupJoinPlan,
};

use crate::decode_stream::{batch_only_setting, lookup_join_problem};
use crate::encode::{Encoder, flagged_schema_bytes, indexes};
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
