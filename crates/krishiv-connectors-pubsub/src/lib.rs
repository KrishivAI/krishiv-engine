// SPDX-License-Identifier: Apache-2.0
//! Google Cloud Pub/Sub: a streaming source over the durable inbox, and a streaming sink.
//!
//! The client is our own, a few calls over `tonic` (ADR 0028): when a message is acknowledged, and what is sent
//! again, decides what a query can lose. See `docs/connectors/pubsub.md` for the guarantees.
#![forbid(unsafe_code)]

mod auth;
mod client;
mod connect;
mod error;
mod options;
mod proto;
mod sink;
mod source;
mod subscriber;

#[cfg(test)]
mod fake;

pub use sink::PubsubSink;
pub use source::{PubsubLane, PubsubSource};
