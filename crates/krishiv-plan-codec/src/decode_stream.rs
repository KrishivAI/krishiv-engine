// SPDX-License-Identifier: Apache-2.0
//! The stream nodes of an incremental plan (feature `ivm_v1`, 0.4 M1 design §8) and the lookup join (feature
//! `lookup_join_v1`, 0.4 S18 part B) from their wire forms, checked on decode (kept out of `decode.rs`, which is
//! near the file-size cap).

use krishiv_exec::aggregate::AggregateOutput;
use krishiv_exec::physical::{
    AggregatePlan, DeltaJoinInput, LookupCachePlan, LookupJoinType, LookupOutputMode, OperatorId,
    PhysNode, StreamAggregatePlan, StreamDeltaJoinPlan, StreamDeltaScanPlan, StreamDistinctPlan,
    StreamLookupJoinPlan,
};
use krishiv_plan::TableVersion;

use crate::arrow::schema_from;
use crate::decode::{Decoder, aggregate, required, usizes};
use crate::error::{Result, corrupt};
use crate::proto as pb;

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

impl Decoder {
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
        let inputs = j
            .inputs
            .iter()
            .map(|i| {
                let keys = usizes(&i.keys)?;
                if keys.len() != j.null_safe.len() {
                    return Err(corrupt("a delta join whose key lists differ in length"));
                }
                Ok(DeltaJoinInput {
                    input: *self.boxed(i.input)?,
                    keys,
                    projection: usizes(&i.projection)?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(PhysNode::StreamDeltaJoin(StreamDeltaJoinPlan {
            operator_id,
            inputs,
            null_safe: j.null_safe.clone(),
            residual: self.residual(j.residual.as_ref())?,
        }))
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
        Ok(StreamAggregatePlan {
            input: self.boxed(node.input)?,
            operator_id,
            aggregate,
        })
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

    /// A lookup join.
    pub(crate) fn stream_lookup_join(&mut self, j: &pb::StreamLookupJoinNode) -> Result<PhysNode> {
        if let Some(problem) = lookup_join_problem(j.left_keys.len(), j.capacity, j.max_attempts) {
            return Err(corrupt(format!("a lookup join with {problem}")));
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
            source_schema: schema_from(&j.source_schema)?,
        })))
    }
}
