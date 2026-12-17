// SPDX-License-Identifier: Apache-2.0
//! Incremental view maintenance (P4-T040, design `0.4-M1-incrementalization.md`): whether a
//! materialized view's query refreshes incrementally ([`classify`]), its rewrite to ΔQ
//! ([`incrementalize`]) and the keys of its output ([`unique_keys`], [`output_key`]).

mod classify;
mod keys;
mod rewrite;

pub use classify::{AnnotatedNode, Classification, classify, refresh_reasons};
pub use keys::{output_key, unique_keys};
pub use rewrite::{IncrementalPlan, IvmOptions, Rewrite, incrementalize};
