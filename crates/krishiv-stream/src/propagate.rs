// SPDX-License-Identifier: Apache-2.0
//! Each stateful operator's input watermark (0.4 S5 step B): Spark 4.2.0's
//! `PropagateWatermarkSimulator` (`runtime/WatermarkPropagator.scala:127-327`), the propagator of
//! `spark.sql.streaming.statefulOperator.allowMultiple=true` (the 4.x default and the only one
//! Krishiv has).
//!
//! The global watermark is pushed up the plan children first:
//! - a watermark node (`withWatermark`) outputs the global value; a watermark node above another
//!   one is refused (`_LEGACY_ERROR_TEMP_3076`);
//! - any other node's input is the min over the children that have a value (none: no value);
//! - a stateless node outputs its input; a stateful node outputs its input or nothing
//!   ([`OutputWatermark`]), and its input value is what it filters and evicts with, as
//!   `max(value or 0, 0)`.
//!
//! A global value of 0 is not propagated: every operator gets 0 and nothing is refused
//! (`propagate`, l.259-279). Late rows use the previous epoch's global value pushed through the
//! *current* plan, eviction the current one (`IncrementalExecution.scala:566-575`), so
//! [`operator_views`] takes the tracker's [`WatermarkView`] and returns one per operator.

use std::collections::BTreeMap;

use krishiv_common::error::{KrishivError, LegacyErrorTemp3076};
use krishiv_types::stream::WatermarkView;

/// A stateful operator's id in its query (Spark's `StatefulOperatorStateInfo.operatorId`).
pub type StatefulOpId = u32;

/// What watermark a stateful operator passes on, given its input watermark
/// (Spark's `StateStoreWriter.produceOutputWatermark`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputWatermark {
    /// Its input watermark (aggregates, deduplication, session windows: Spark's default).
    Input,
    /// None: operators above it see no watermark from it (`flatMapGroupsWithState`,
    /// processing-time `transformWithState`).
    Nothing,
}

/// The plan as the propagation sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PropNode {
    /// A watermark node over its children (normally one).
    Watermark(Vec<Self>),
    /// A stateful operator.
    Stateful {
        /// Its id.
        id: StatefulOpId,
        /// What it passes on.
        output: OutputWatermark,
        /// Its children.
        children: Vec<Self>,
    },
    /// Any other node (project, filter, union, a source leaf with no children, ...).
    Pass(Vec<Self>),
}

/// Each stateful operator's view for the epoch whose global view is `global`.
///
/// # Errors
/// `_LEGACY_ERROR_TEMP_3076` when a watermark node is above another one and the global value
/// being pushed is not 0.
pub fn operator_views(
    plan: &PropNode,
    global: WatermarkView,
) -> Result<BTreeMap<StatefulOpId, WatermarkView>, KrishivError> {
    let late = input_watermarks(plan, global.for_late_events_us)?;
    let eviction = input_watermarks(plan, global.for_eviction_us)?;
    let mut ids = Vec::new();
    collect_ids(plan, &mut ids);
    Ok(ids
        .into_iter()
        .map(|id| {
            let value = |m: &Option<BTreeMap<StatefulOpId, Option<i64>>>| {
                m.as_ref()
                    .and_then(|m| m.get(&id).copied().flatten())
                    .unwrap_or(0)
                    .max(0)
            };
            (
                id,
                WatermarkView {
                    for_late_events_us: value(&late),
                    for_eviction_us: value(&eviction),
                },
            )
        })
        .collect())
}

/// The simulation for one global value; `None` when it is 0 (not propagated: every operator 0).
fn input_watermarks(
    plan: &PropNode,
    origin_us: i64,
) -> Result<Option<BTreeMap<StatefulOpId, Option<i64>>>, KrishivError> {
    if origin_us == 0 {
        return Ok(None);
    }
    let mut inputs = BTreeMap::new();
    simulate(plan, origin_us, &mut inputs)?;
    Ok(Some(inputs))
}

/// Returns the node's output watermark and records each stateful operator's input.
fn simulate(
    node: &PropNode,
    origin_us: i64,
    inputs: &mut BTreeMap<StatefulOpId, Option<i64>>,
) -> Result<Option<i64>, KrishivError> {
    let children = match node {
        PropNode::Watermark(c) | PropNode::Pass(c) | PropNode::Stateful { children: c, .. } => c,
    };
    let mut input: Option<i64> = None;
    for child in children {
        if let Some(v) = simulate(child, origin_us, inputs)? {
            input = Some(input.map_or(v, |m| m.min(v)));
        }
    }
    match node {
        PropNode::Watermark(_) => {
            if input.is_some() {
                return Err(LegacyErrorTemp3076 {
                    config: "spark.sql.streaming.statefulOperator.allowMultiple".to_owned(),
                }
                .into());
            }
            Ok(Some(origin_us))
        }
        PropNode::Stateful { id, output, .. } => {
            inputs.insert(*id, input);
            Ok(match output {
                OutputWatermark::Input => input,
                OutputWatermark::Nothing => None,
            })
        }
        PropNode::Pass(_) => Ok(input),
    }
}

fn collect_ids(node: &PropNode, ids: &mut Vec<StatefulOpId>) {
    match node {
        PropNode::Watermark(c) | PropNode::Pass(c) => c.iter().for_each(|n| collect_ids(n, ids)),
        PropNode::Stateful { id, children, .. } => {
            ids.push(*id);
            children.iter().for_each(|n| collect_ids(n, ids));
        }
    }
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{OutputWatermark, PropNode, StatefulOpId, operator_views};
}

#[cfg(test)]
mod tests;
