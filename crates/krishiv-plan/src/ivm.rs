// SPDX-License-Identifier: Apache-2.0
//! Incremental view maintenance shared types (0.4 bundle M1, design `0.4-M1-incrementalization.md`).
//!
//! The reason types live here, below the optimizer, so the SQL front end (`EXPLAIN INCREMENTAL`), the session
//! (refresh history, `mv_freshness`) and Spark Connect reach them without the rewrite's internals.

mod node;
pub mod reason;

pub use node::{IvmOp, IvmPlan, SERVE_INDEX_ID, counts_matches, is_constant_relation, is_linear};
