// SPDX-License-Identifier: Apache-2.0
//! Kafka connector (layer L5) on the pure-Rust `krafka` client: [`KafkaSource`], Spark's Kafka
//! source as a [`krishiv_stream::StreamSource`] (Spark 4.2's `kafka` options, schema, offsets and
//! data-loss errors). With the feature `session`, `KafkaSourceFactory` is what a binary registers to
//! serve `readStream.format("kafka")`.

#![forbid(unsafe_code)]

#[cfg(feature = "session")]
mod factory;
mod options;
mod ranges;
mod reader;
mod source;

#[cfg(feature = "session")]
pub use factory::KafkaSourceFactory;
pub use source::KafkaSource;
