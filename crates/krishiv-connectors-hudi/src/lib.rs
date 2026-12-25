// SPDX-License-Identifier: Apache-2.0
//! Apache Hudi tables for Krishiv (layer L5), on a fork of hudi-rs' `hudi-core`.
//!
//! The library reads the table's metadata: its properties, timeline, file listing and log blocks. The rows
//! go through the engine: [`HudiTable`] reads base files without log files with the engine's Parquet scan,
//! and the versions in base and log files are merged by the planner's keyed merge (ADR 0079), which sorts
//! and spills as any sort does. What that merge has no rule for (partial updates, custom merge classes) is
//! merged by the library, one file slice at a time.
//!
//! Every request goes through the query's [`IoContext`](krishiv_io::IoContext), and only below the table's
//! folder.

#![forbid(unsafe_code)]
#![cfg(feature = "library")]

mod error;
mod options;
mod partitions;
mod scan;
mod store;
mod table;

pub use options::{HudiQuery, HudiReadOptions};
pub use table::{HudiOpen, HudiTable};
