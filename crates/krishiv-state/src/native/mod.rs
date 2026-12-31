// SPDX-License-Identifier: Apache-2.0
//! The shared state store `native` (design `docs/own-store.md`): all handles of one query in one process write
//! through one store, whose data files hold the rows of many handles and whose one manifest an epoch makes the
//! epoch durable. Under construction: no setting selects it yet.

mod buffer;
pub mod files;
mod handle;
mod manifest;
mod open;
pub mod plain;
mod seal;
mod shared;
mod spill;
#[cfg(any(test, feature = "test-store"))]
pub mod testing;
pub mod types;
mod version;

pub use handle::{NATIVE_BACKEND, NATIVE_FORMAT_VERSION};
pub use open::{MIN_WRITE_BUFFER_BYTES, NativeBackend, NativeOptions};
