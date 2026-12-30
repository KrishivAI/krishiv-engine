// SPDX-License-Identifier: Apache-2.0
//! Redis Streams connector (layer L5): a stream key as a streaming source, a batch table and a streaming sink.

#![forbid(unsafe_code)]

mod client;
pub mod error;
#[cfg(test)]
mod fake;
mod offset;
mod options;
mod reader;
mod reply;
mod sink;
mod source;
mod table;

pub use sink::RedisSink;
pub use source::RedisSource;
pub use table::RedisTable;
