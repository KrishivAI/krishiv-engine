// SPDX-License-Identifier: Apache-2.0
//! Apache Fluss connector (layer L5).
#![forbid(unsafe_code)]

mod bucket;
mod client;
mod connect;
mod connection;
mod error;
#[cfg(test)]
mod fake;
mod log;
mod offset;
mod options;
mod proto;
mod reader;
mod schema;
mod sink;
mod source;
mod table;

pub use sink::FlussSink;
pub use source::FlussSource;
pub use table::FlussTable;
