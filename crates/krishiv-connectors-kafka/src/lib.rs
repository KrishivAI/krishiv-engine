// SPDX-License-Identifier: Apache-2.0
//! Kafka connector (layer L5) on the pure-Rust `krafka` client: [`KafkaSource`], Spark's Kafka
//! source as a [`krishiv_stream::StreamSource`] (Spark 4.2's `kafka` options, schema, offsets and
//! data-loss errors). No session wiring yet: `readStream.format("kafka")` arrives with the system
//! connectors design (0.4 S9).

#![forbid(unsafe_code)]

mod options;
mod ranges;
mod reader;
mod source;

pub use source::KafkaSource;
