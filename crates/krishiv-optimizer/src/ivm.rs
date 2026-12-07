// SPDX-License-Identifier: Apache-2.0
//! Incremental view maintenance (P4-T040, design `0.4-M1-incrementalization.md`): whether a
//! materialized view's query refreshes incrementally ([`classify`]), and later the rewrite to ΔQ.

mod classify;

pub use classify::{AnnotatedNode, Classification, classify};
