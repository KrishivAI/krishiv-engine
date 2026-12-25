// SPDX-License-Identifier: Apache-2.0
//! Incremental view maintenance (P4-T040, design `0.4-M1-incrementalization.md`): whether a
//! materialized view's query refreshes incrementally ([`classify`]), its rewrite to ΔQ
//! ([`incrementalize`], over the total orders of [`total_order`]) and the keys of its output ([`unique_keys`], [`output_key`]).

mod classify;
mod keys;
mod ordered;
mod rewrite;
mod scalar;

pub use classify::{AnnotatedNode, Classification, classify, refresh_reasons};
pub use keys::{output_key, unique_keys};
pub use ordered::total_order;
pub use rewrite::{IncrementalPlan, IvmOptions, Rewrite, incrementalize};
