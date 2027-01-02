// SPDX-License-Identifier: Apache-2.0
//! Incremental view maintenance state that krishiv-exec owns (0.4 M1, design `0.4-M1-incrementalization` §1).
//!
//! The IVM operators live in krishiv-stream (`ivm/`); the pieces here are pure (no state backend, no
//! epochs) and sit beside the batch aggregate code whose Spark rules they reuse:
//! [`agg_state`], the invertible SUM / `try_sum` / AVG / `try_avg` / COUNT state of `IncAggregateOp`;
//! [`distinct`], the `distinct` / `distinct_rep` state of `DistinctOp` (zero crossings, representatives);
//! [`variants`], a key's variants and its emitted representative (R1), under `distinct` and `agg_keys`;
//! [`weighted`], the weighted multiset under the per-row states with its check before emit;
//! [`copied_rows`], the rows a copy-on-write commit only copied, cancelled before the operators see them;
//! [`arrangement`], the per (input, key) join arrangement of `DeltaJoinOp` and the n-way delta-join terms;
//! [`temporal`], the pending and live rows of `TemporalFilterOp` (a filter on the clock);
//! [`recompute`], the `groups` / `out` state of `RecomputeGroupsOp` (float and order-dependent aggregates);
//! [`partitions`], the same recompute for operators with several rows per key (window partitions);
//! [`match_count`], which rows of a join input have a match (outer, semi and anti joins);
//! [`ordered`], the states kept in sort order: top-N ([`ordered::TopN`]), as-of joins ([`ordered::AsOf`])
//! and joins with no equality ([`ordered::ThetaJoin`]);
//! [`fixpoint`], the levels of a recursive CTE and the joins inside its recursive term; and
//! [`serve_index`], the `pk` rows of `ServeIndexOp` (0.4 M5) with its state-mismatch check.

pub mod agg_state;
pub mod arrangement;
pub mod copied_rows;
pub mod distinct;
pub mod fixpoint;
pub mod match_count;
pub mod ordered;
pub mod partitions;
pub mod recompute;
pub mod serve_index;
pub mod temporal;
pub mod variants;
pub mod weighted;

#[cfg(test)]
mod testing;
