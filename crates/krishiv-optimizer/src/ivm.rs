// SPDX-License-Identifier: Apache-2.0
//! Incremental view maintenance (P4-T040, design `0.4-M1-incrementalization.md`): whether a
//! materialized view's query refreshes incrementally ([`classify`]), its rewrite to ΔQ
//! ([`incrementalize`], over the total orders of [`total_order`]), the keys of its output
//! ([`unique_keys`], [`output_key`]), the bounds of a filter over the clock ([`temporal_filter`]), whose
//! lost state may be computed again ([`state_is_rebuildable`]), the join order that keeps the least state
//! ([`order_joins`]), the arrangements of a ΔQ that hold the same rows ([`arrangements`]) and whether the
//! changes are so many that a full refresh is cheaper ([`refresh_cost`]).

mod arrangements;
mod classify;
mod cost;
mod join_condition;
mod join_order;
mod keys;
mod ordered;
mod rebuild;
mod rewrite;
mod scalar;
mod temporal;

pub use arrangements::{Arrangement, ArrangementIdentity, arrangements};
pub use classify::{
    AnnotatedNode, Classification, classify, classify_with, refresh_reasons, refresh_reasons_with,
};
pub use cost::{CostEstimate, CostThresholds, SourceDelta, refresh_cost};
pub use join_condition::{MaintainedJoinCondition, maintained_join_condition};
pub use join_order::order_joins;
pub use keys::{output_key, unique_keys};
pub use ordered::{as_of_ties, total_order};
pub use rebuild::state_is_rebuildable;
pub use rewrite::{IncrementalPlan, IvmOptions, Rewrite, incrementalize};
pub use temporal::{BoundUnit, TemporalBound, TemporalFilter, temporal_filter};
