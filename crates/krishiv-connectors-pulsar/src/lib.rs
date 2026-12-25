// SPDX-License-Identifier: Apache-2.0
//! Apache Pulsar connector (layer L5).
#![forbid(unsafe_code)]

mod client;
mod compression;
mod connect;
mod connection;
mod entries;
mod error;
#[cfg(test)]
mod fake;
mod frame;
mod message;
mod offset;
mod options;
#[expect(
    unreachable_pub,
    clippy::all,
    clippy::pedantic,
    reason = "generated from the protocol's definition by tools/pulsar-protogen"
)]
#[rustfmt::skip]
#[path = "proto.pb.rs"]
mod proto;
mod reader;
mod sink;
mod source;
mod table;

pub use sink::PulsarSink;
pub use source::PulsarSource;
pub use table::PulsarTable;
