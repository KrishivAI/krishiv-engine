// SPDX-License-Identifier: Apache-2.0
//! Optimizer tests over resolved plans: TPC-H and per-rule snapshots,
//! results against unoptimised plans, and properties of random queries.

#![expect(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers sit outside #[test] fns"
)]

mod as_of;
mod barrier;
mod cartesian;
mod cse;
mod dependent_keys;
mod derived_keys;
mod dpp;
mod eager_correlated;
mod eager_null_filter;
mod event_time_watermark;
mod group_code;
mod ivm_arrangements;
mod ivm_classify;
mod ivm_cost;
mod ivm_join_order;
mod ivm_rebuild;
mod ivm_rewrite;
mod ivm_temporal;
mod join_cost;
mod join_enumerator;
mod join_order;
mod late_payload;
mod oracle;
mod payload_above;
mod plan_stats;
mod pre_expand;
mod preserved_side;
mod props;
mod prune_first;
mod python_relations;
mod qerror;
mod rollup_chain;
mod rule_differential;
mod rules;
mod semi_order;
mod semi_through_join;
mod share_literal;
mod share_scan;
mod share_subtree;
mod stream_dedup;
mod sum_rewrite;
mod support;
mod topn_below_project;
mod tpcds;
mod tpch;
mod udf;
mod win_magic;
