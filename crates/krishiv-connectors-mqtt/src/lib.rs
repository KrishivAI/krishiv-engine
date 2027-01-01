// SPDX-License-Identifier: Apache-2.0
//! MQTT connector (layer L5): a streaming source and sink for MQTT 5 and 3.1.1, over an own client.
#![forbid(unsafe_code)]

mod client;
mod connect;
mod error;
#[cfg(test)]
mod fake;
mod options;
mod packet;
mod sink;
mod source;
mod subscriber;

pub use sink::MqttSink;
pub use source::{MqttLane, MqttSource};
