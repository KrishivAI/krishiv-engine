// SPDX-License-Identifier: Apache-2.0
//! Incremental view maintenance state that krishiv-exec owns (0.4 M1, design `0.4-M1-incrementalization` §1).
//!
//! The IVM operators live in krishiv-stream (`ivm/`); the pieces here are pure (no state backend, no
//! epochs) and sit beside the batch aggregate code whose Spark rules they reuse:
//! [`agg_state`], the invertible SUM / `try_sum` / AVG / `try_avg` / COUNT state of `IncAggregateOp`, and
//! [`arrangement`], the per (input, key) join arrangement of `DeltaJoinOp` with its check before emit and the
//! 2-way delta-join terms.

pub mod agg_state;
pub mod arrangement;
