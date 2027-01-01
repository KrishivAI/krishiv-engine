// SPDX-License-Identifier: Apache-2.0
//! Kafka connector (layer L5) on the pure-Rust `krafka` client. The source is built on the connector
//! SDK alone: [`KafkaConnector`] opens [`KafkaSource`], Spark's Kafka source as a
//! [`krishiv_connector_sdk::StreamSource`] (Spark 4.2's `kafka` options, schema, offsets and
//! data-loss errors), which the engine reads through `krishiv-stream`'s connector adapter. The
//! feature `session` adds `KafkaSink`, Spark's Kafka sink as an engine sink, also with exactly-once
//! delivery through Kafka transactions, and `KafkaSourceFactory` and `KafkaSinkFactory`, which a
//! binary registers to serve `format("kafka")` of `readStream` and `writeStream`.

#![forbid(unsafe_code)]

mod client;
mod connector;
mod error;
#[cfg(feature = "session")]
mod factory;
mod options;
mod ranges;
mod reader;
mod relay;
#[cfg(feature = "session")]
mod sink;
#[cfg(feature = "session")]
mod sink_options;
#[cfg(feature = "session")]
mod sink_rows;
mod source;

#[cfg(test)]
mod testing;

pub use connector::KafkaConnector;
#[cfg(feature = "session")]
pub use factory::{KafkaSinkFactory, KafkaSourceFactory};
pub use relay::AddressRule;
#[cfg(feature = "session")]
pub use sink::KafkaSink;
pub use source::KafkaSource;
