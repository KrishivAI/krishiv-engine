// SPDX-License-Identifier: Apache-2.0
//! Kafka connector (layer L5) on the pure-Rust `krafka` client: [`KafkaSource`], Spark's Kafka
//! source as a [`krishiv_stream::StreamSource`] (Spark 4.2's `kafka` options, schema, offsets and
//! data-loss errors), and [`KafkaSink`], Spark's Kafka sink as a [`krishiv_stream::StreamSink`], also
//! with exactly-once delivery through Kafka transactions. With the feature `session`,
//! `KafkaSourceFactory` is what a binary registers to serve `readStream.format("kafka")`.

#![forbid(unsafe_code)]

#[cfg(feature = "session")]
mod factory;
mod options;
mod ranges;
mod reader;
mod sink;
mod sink_options;
mod sink_rows;
mod source;

#[cfg(feature = "session")]
pub use factory::{KafkaSinkFactory, KafkaSourceFactory};
pub use sink::KafkaSink;
pub use source::KafkaSource;
