// SPDX-License-Identifier: Apache-2.0
//! NATS JetStream connector (layer L5): a stream as a streaming source, a batch table and a streaming sink.

#![forbid(unsafe_code)]

mod client;
pub mod error;
#[cfg(test)]
mod fake;
mod offset;
mod options;
mod reader;
mod sink;
mod source;
mod table;

pub use sink::NatsSink;
pub use source::NatsSource;
pub use table::NatsTable;
