// SPDX-License-Identifier: Apache-2.0
//! Scheduler (layer L5): the fragmenter, which cuts a physical plan into
//! stages at its exchanges ([`fragment()`]), and [`StageRunner`], which runs
//! the stages as tasks in this process over a local shuffle (design
//! P2-T176 unit 1). The coordinator across simulated and real hosts, AQE
//! and fault tolerance build on these (P2-T176 unit 2, P5). What a cluster
//! remembers when its leader is replaced is in [`metadata`].

#![forbid(unsafe_code)]

mod deal;
mod fragment;
pub mod metadata;
pub mod recovery;
mod split;
mod stages;
pub mod workload;

pub use deal::{ScanDealer, TableDealer};
pub use fragment::{Stage, StageInput, fragment, streaming_scans};
pub use split::{plan_data_schemas, published_marks, split_nested_loops};
pub use stages::{
    Partials, StageRunner, StageSplits, StageValues, merge_partials, produced, stage_tasks,
};

#[cfg(test)]
mod tests;
