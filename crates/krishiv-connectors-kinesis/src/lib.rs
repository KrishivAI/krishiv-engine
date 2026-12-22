// SPDX-License-Identifier: Apache-2.0
//! Amazon Kinesis Data Streams connector (layer L5).

#![forbid(unsafe_code)]

pub mod aggregation;
pub mod api;
pub mod client;
pub mod error;
#[cfg(test)]
mod fake;
mod offset;
mod options;
mod reader;
pub mod sequence;
pub mod shards;
mod sink;
mod source;
mod subscription;
mod table;

pub use sink::KinesisSink;
pub use source::KinesisSource;
pub use table::KinesisTable;
