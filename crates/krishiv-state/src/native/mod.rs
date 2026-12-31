// SPDX-License-Identifier: Apache-2.0
//! The shared state store `native` (design `docs/own-store.md`): all handles of one query in one process write
//! through one store, whose data files hold the rows of many handles and whose one manifest an epoch makes the
//! epoch durable. Under construction: no setting selects it yet.

#[expect(
    dead_code,
    reason = "under construction: the reader and the merge will use the rest"
)]
pub(crate) mod file;
pub mod files;
#[expect(
    dead_code,
    reason = "under construction: lane C and the merge will use it"
)]
pub(crate) mod output;
pub mod plain;
#[cfg(test)]
mod testing;
pub mod types;
