// SPDX-License-Identifier: Apache-2.0
//! Queues of file notifications for the cloudFiles source (layer L5).

#![forbid(unsafe_code)]

mod address;
mod azure;
mod claim;
pub mod client;
pub mod error;
#[cfg(test)]
mod fake;
mod gcs;
mod json;
pub mod message;
mod sqs;
mod transport;

pub use address::SqsSettings;
pub use azure::{AzureCredentials, AzureQueue, AzureSettings};
pub use gcs::{GcsQueue, PubSubClient, PulledMessage};
pub use sqs::SqsQueue;
