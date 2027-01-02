// SPDX-License-Identifier: Apache-2.0
//! Which operators of a query get its state time-to-live, with what each was checkpointed with, and
//! the plan feature that keeps an older build away from the state (design S14).
//!
//! A start goes through this in three steps: [`QueryTtl::new`] before the checkpoint is read,
//! [`QueryTtl::starts`] once its operators are paired with the plan's, and
//! [`add_ttl_feature`] for every manifest the run writes.

use std::collections::BTreeSet;

use krishiv_common::config::{Config, STREAM_STATE_TTL};
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::physical::{StreamDedupKind, StreamDedupPlan};

use super::{StateTtl, TtlClock, TtlQuery, TtlStart};
use crate::manifest::STATE_TTL_FEATURE;

/// What removes old entries from an operator's state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateBound {
    /// The watermark, a fixed size, or the user's own code. `krishiv.stream.stateTtl` has no effect on it.
    Bounded,
    /// Nothing but a state TTL, which the operator applies.
    Ttl,
    /// Nothing, and the operator applies no state TTL. A query with one is refused when the conf is set, never run
    /// with state that grows for ever.
    Unbounded,
}

impl StateBound {
    /// What bounds a deduplication: the watermark within the watermark or with the event time in the key, which is
    /// when [`StreamDedup`](crate::dedup::StreamDedup) evicts by it.
    #[must_use]
    pub fn of_dedup(plan: &StreamDedupPlan) -> Self {
        let timed = plan
            .time
            .is_some_and(|time| plan.keys.iter().any(|key| key.column == time.column));
        match plan.kind {
            StreamDedupKind::WithinWatermark { .. } => Self::Bounded,
            StreamDedupKind::Keys if timed => Self::Bounded,
            StreamDedupKind::Keys => Self::Ttl,
        }
    }
}

/// A stateful operator as the TTL sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TtlOperator {
    /// Its name in an error.
    pub name: String,
    /// What bounds its state.
    pub bound: StateBound,
    /// Whether the event time is a column of its input.
    pub event_time: bool,
}

/// The state TTL of a query and the operators it applies to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryTtl {
    ttl: Option<StateTtl>,
    operators: Vec<TtlOperator>,
}

impl QueryTtl {
    /// The TTL the confs give a query with `operators`; `query.has_unbounded_state` is set from them.
    ///
    /// # Errors
    /// - Everything [`StateTtl::of_query`] refuses.
    /// - `KRISHIV_UNSUPPORTED_FEATURE`: the conf is set and an operator with unbounded state applies no TTL, or would
    ///   measure it on the event clock without an event time in its rows.
    pub fn new(
        config: &Config,
        mut query: TtlQuery,
        operators: Vec<TtlOperator>,
    ) -> Result<Self, KrishivError> {
        query.has_unbounded_state = operators.iter().any(|op| op.bound != StateBound::Bounded);
        let ttl = StateTtl::of_query(config, &query)?;
        if ttl.is_some()
            && let Some(op) = operators
                .iter()
                .find(|op| op.bound == StateBound::Unbounded)
        {
            return Err(KrishivUnsupportedFeature {
                feature: format!("`{}` with the operator {}", STREAM_STATE_TTL.key, op.name),
            }
            .into());
        }
        if ttl.is_some_and(|ttl| ttl.clock == TtlClock::Event)
            && let Some(op) = operators
                .iter()
                .find(|op| op.bound == StateBound::Ttl && !op.event_time)
        {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "`{}` on the event clock with the operator {}, whose input does not have the event-time column",
                    STREAM_STATE_TTL.key, op.name
                ),
            }
            .into());
        }
        Ok(Self { ttl, operators })
    }

    /// The TTL each operator starts with, in the order of the operators. `previous` has the TTL the checkpoint records
    /// for each, `None` for one without and for a new query.
    ///
    /// To be called before the run writes anything: what it refuses must leave the checkpoint as it was.
    ///
    /// # Errors
    /// - `KRISHIV_STATE_TTL_CLOCK_CHANGED`: the checkpoint's stamps are of the other clock.
    /// - `KRISHIV_UNSUPPORTED_FEATURE`: an operator whose state has stamps applies no TTL in this plan, so it would
    ///   read them as part of its values.
    /// - `INTERNAL_ERROR`: `previous` is not one per operator.
    pub fn starts(&self, previous: &[Option<StateTtl>]) -> Result<Vec<TtlStart>, KrishivError> {
        if previous.len() != self.operators.len() {
            return Err(InternalError {
                message: format!(
                    "{} stateful operators with {} recorded state TTLs",
                    self.operators.len(),
                    previous.len()
                ),
            }
            .into());
        }
        self.operators
            .iter()
            .zip(previous)
            .map(|(op, &previous)| {
                if op.bound != StateBound::Ttl {
                    if previous.is_some() {
                        return Err(KrishivUnsupportedFeature {
                            feature: format!(
                                "a restart where the operator {} no longer applies the state TTL its checkpoint was \
                                 written with",
                                op.name
                            ),
                        }
                        .into());
                    }
                    return Ok(TtlStart::default());
                }
                let start = TtlStart {
                    ttl: self.ttl,
                    previous,
                };
                start.check_clock()?;
                Ok(start)
            })
            .collect()
    }
}

/// Adds the plan feature `state-ttl` to what a manifest of this run records, when an operator has a TTL or `restored`,
/// the features of the checkpoint the run started from, has it: stamped values stay in the state after the TTL is
/// turned off, and a build that does not know them must refuse the checkpoint.
pub fn add_ttl_feature(
    features: &mut BTreeSet<String>,
    starts: &[TtlStart],
    restored: &BTreeSet<String>,
) {
    if starts.iter().any(|start| start.ttl.is_some()) || restored.contains(STATE_TTL_FEATURE) {
        features.insert(STATE_TTL_FEATURE.to_owned());
    }
}

#[cfg(test)]
mod tests;
