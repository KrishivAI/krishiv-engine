// SPDX-License-Identifier: Apache-2.0
//! Kafka connector (layer L5) on the pure-Rust `krafka` client, built on the connector SDK alone:
//! [`KafkaConnector`] opens [`KafkaSource`], Spark's Kafka source as a
//! [`krishiv_connector_sdk::StreamSource`] (Spark 4.2's `kafka` options, schema, offsets and
//! data-loss errors). The engine reads it through `krishiv-stream`'s connector adapter. No session
//! wiring yet: `readStream.format("kafka")` arrives with the system connectors design (0.4 S9).

#![forbid(unsafe_code)]

mod connector;
mod error;
mod options;
mod ranges;
mod reader;
mod source;

#[cfg(test)]
mod testing;

pub use connector::KafkaConnector;
pub use source::KafkaSource;
