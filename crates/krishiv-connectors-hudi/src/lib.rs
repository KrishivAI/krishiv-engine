// SPDX-License-Identifier: Apache-2.0
//! Apache Hudi tables for Krishiv (layer L5), on a fork of hudi-rs' `hudi-core`.
//!
//! The library reads the table's metadata: its properties, timeline, file listing and log blocks. The rows
//! go through the engine: [`HudiTable`] reads base files without log files with the engine's Parquet scan,
//! and the versions in base and log files are merged by the planner's keyed merge (ADR 0079), which sorts
//! and spills as any sort does. What that merge has no rule for (partial updates, custom merge classes) is
//! merged by the library, one file slice at a time.
//!
//! A write collects its rows and the library encodes and commits them, one writer at a time per table
//! (the crate's `lock` module).
//!
//! Every request goes through the query's [`IoContext`](krishiv_io::IoContext), and only below the table's
//! folder.

#![forbid(unsafe_code)]
#![cfg(feature = "library")]

mod address;
mod archive;
#[cfg(test)]
mod commit_tests;
mod error;
mod fence;
mod lock;
mod options;
mod partitions;
mod row_level;
mod scan;
mod sink;
mod store;
mod table;
mod target;
mod write_options;

pub use options::{HudiQuery, HudiReadOptions};
pub use table::{HudiOpen, HudiTable};
pub use target::{
    HudiCreate, IF_EXISTS, IF_EXISTS_IGNORE, META, NewHudiTable, ONE_PARTITION, WritableHudiTable,
    WriteTasks,
};
pub use write_options::HudiWriteOptions;
