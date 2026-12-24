// SPDX-License-Identifier: Apache-2.0
//! `OPTIMIZE`, `ZORDER BY`, liquid clustering and `REORG … APPLY (PURGE)`: the files a table's
//! layout statements rewrite.

#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the curves of `ZORDER BY` and clustering, refused for now"
    )
)]
mod curve;
pub(crate) mod files;
pub(crate) mod metrics;
pub(crate) mod plan;
mod run;

pub use run::{BinWrite, Optimize, OptimizeBatch, OptimizeSpec};
