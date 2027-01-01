// SPDX-License-Identifier: Apache-2.0
//! Kafka connector (layer L5) on the pure-Rust `krafka` client, built on the connector SDK alone:
//! [`KafkaConnector`] opens [`KafkaSource`], Spark's Kafka source as a
//! [`krishiv_connector_sdk::StreamSource`] (Spark 4.2's `kafka` options, schema, offsets and
//! data-loss errors). The engine reads it through `krishiv-stream`'s connector adapter. With the
//! feature `session`, `KafkaSourceFactory` is what a binary registers to serve
//! `readStream.format("kafka")`.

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
mod source;

#[cfg(test)]
mod testing;

pub use connector::KafkaConnector;
#[cfg(feature = "session")]
pub use factory::KafkaSourceFactory;
pub use relay::AddressRule;
pub use source::KafkaSource;
