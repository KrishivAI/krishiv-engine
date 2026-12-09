// SPDX-License-Identifier: Apache-2.0
//! Streaming state store (layer L4; 0.4 S0 §4, ADR 0019).
//!
//! The state API of stateful streaming operators: the snapshot a checkpoint manifest stores
//! ([`StateSnapshot`]), its namespace and key groups. These are internal interfaces (ADR 0026: no
//! stability promise); the on-disk forms they reach carry a format version.

#![forbid(unsafe_code)]

pub mod snapshot;

pub use snapshot::{KeyGroup, StateNamespace, StateOperatorId, StateSnapshot};
