// SPDX-License-Identifier: Apache-2.0
//! Streaming state store (layer L4; 0.4 S0 §4, ADR 0019).
//!
//! The state API of stateful streaming operators: the backend and handle traits, the key layout,
//! the `Memory` backend and the snapshot a checkpoint manifest stores ([`StateSnapshot`]). These are internal interfaces (ADR 0026: no
//! stability promise); the on-disk forms they reach carry a format version.

#![forbid(unsafe_code)]

pub mod backend;
pub mod key;
pub mod memory;
#[cfg(feature = "slatedb")]
pub mod slate;
pub mod snapshot;
pub mod wide;

pub use backend::{StateBackend, StateHandle, SweepReport};
pub use key::{KeyRef, MAX_KEY_BYTES};
pub use memory::MemoryBackend;
#[cfg(feature = "slatedb")]
pub use slate::{SlateDbBackend, SlateDbOptions};
pub use snapshot::{KeyGroup, StateNamespace, StateOperatorId, StateSnapshot};
