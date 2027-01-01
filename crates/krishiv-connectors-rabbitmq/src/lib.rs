// SPDX-License-Identifier: Apache-2.0
//! RabbitMQ for Krishiv: streams and super streams as a replayable source, for streaming and batch reads; classic and
//! quorum queues as a source that acknowledges a message once the query has stored it; and a sink.
//!
//! Streams are read with RabbitMQ's stream protocol, queues with AMQP 0.9.1, which the sink uses too. Both clients are
//! this crate's own. The crate never declares, binds or deletes anything in the broker.

#![forbid(unsafe_code)]

mod amqp;
mod broker;
mod connect;
mod error;
#[cfg(test)]
mod fake;
mod input;
mod offset;
mod options;
mod queue;
mod reader;
mod sink;
mod source;
mod stream;
mod table;
mod value;

pub use options::{FORMAT, reads_queue};
pub use queue::{RabbitmqQueueLane, RabbitmqQueueSource};
pub use sink::RabbitmqSink;
pub use source::RabbitmqStreamSource;
pub use table::RabbitmqTable;
