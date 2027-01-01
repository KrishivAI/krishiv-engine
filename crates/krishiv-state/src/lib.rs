// SPDX-License-Identifier: Apache-2.0
//! Streaming state store (layer L4; 0.4 S0 §4, ADR 0019).
//!
//! The state API of stateful streaming operators: the backend and handle traits, the key layout,
//! the `Memory` backend and the snapshot a checkpoint manifest stores ([`StateSnapshot`]). These are internal interfaces (ADR 0026: no
//! stability promise); the on-disk forms they reach carry a format version.

#![forbid(unsafe_code)]

pub mod backend;
pub mod cache;
#[cfg(feature = "slatedb")]
mod confined;
pub mod instances;
pub mod key;
pub mod memory;
#[cfg(feature = "native")]
pub mod native;
pub mod schema_id;
#[cfg(feature = "slatedb")]
pub mod slate;
pub mod snapshot;
#[cfg(any(feature = "slatedb", feature = "native"))]
mod store;
pub mod verify;
pub mod wide;

pub use backend::{StateBackend, StateHandle, StateSlots, SweepReport};
pub use cache::{StateCache, StateCacheClaim, StateCacheStats};
#[cfg(feature = "slatedb")]
pub use confined::SyncFile;
pub use instances::{InstanceBudget, InstanceReservation};
pub use key::{KeyRef, MAX_KEY_BYTES, StateSlot};
pub use memory::MemoryBackend;
pub use schema_id::{SCHEMA_ID_BYTES, ValueSchemaId, put_schema_id, take_schema_id};
#[cfg(feature = "slatedb")]
pub use slate::{SLATEDB_BACKEND, SlateDbBackend, SlateDbOptions};
pub use snapshot::{KeyGroup, Restore, StateNamespace, StateOperatorId, StateSnapshot};
#[cfg(any(feature = "slatedb", feature = "native"))]
pub use store::StateStore;
pub use verify::{VerifyDepth, VerifyError};
