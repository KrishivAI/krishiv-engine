// SPDX-License-Identifier: Apache-2.0
//! The IVM oracle (P4-T047, design `0.4-M1-incrementalization` §6): random weighted change sequences go
//! through the incremental side, and after every epoch `consolidate(Σ outputs)` must equal `Q(Σ inputs)` run
//! by the batch executor. Exact for non-FP columns; errors must be the same class at the same epoch.
//!
//! CI runs the fixed seed list in [`changes::seeds`]; the nightly job sets `IVM_ORACLE_SEEDS=random`
//! (or a comma list of seeds to replay a failure). Every test prints its seed list to stderr as
//! `IVM_ORACLE_SEEDS=<list>`, which libtest shows for a failed test, so any failure can be replayed.
//! That the edge cases were reached is asserted for the fixed list only ([`changes::fixed_seeds`]).

#![expect(
    clippy::expect_used,
    clippy::panic,
    reason = "oracle helpers sit outside #[test] fns; a failure names its seed and epoch"
)]

mod agg;
mod agg_keys;
mod changes;
mod distinct;
mod join;
mod random_queries;
mod recompute;
mod reference;
mod refresh;
