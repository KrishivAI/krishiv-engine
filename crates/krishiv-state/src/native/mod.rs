// SPDX-License-Identifier: Apache-2.0
//! The shared state store `native` (design `docs/own-store.md`): all handles of one query in one process write
//! through one store, whose data files hold the rows of many handles and whose one manifest an epoch makes the
//! epoch durable. Under construction: no setting selects it yet.

pub(crate) mod budget;
mod buffer;
#[expect(dead_code, reason = "under construction: `verify` will use the rest")]
pub(crate) mod cache;
mod compact;
mod cuts;
pub(crate) mod data;
#[expect(dead_code, reason = "under construction: `verify` will use the rest")]
pub(crate) mod file;
pub mod files;
mod handle;
mod manifest;
pub(crate) mod merge;
#[cfg(test)]
mod model;
mod narrow;
mod open;
pub(crate) mod output;
pub mod plain;
pub(crate) mod read;
mod release;
mod restore;
mod retry;
mod rows;
mod seal;
mod shared;
mod spill;
mod sweep;
#[cfg(test)]
mod testing;
pub mod types;
pub(crate) mod verify;
mod version;

pub use handle::{NATIVE_BACKEND, NATIVE_FORMAT_VERSION};
#[cfg(feature = "test-store")]
pub use manifest::manifest_levels;
pub use open::{MIN_WRITE_BUFFER_BYTES, NativeBackend, NativeOptions};
