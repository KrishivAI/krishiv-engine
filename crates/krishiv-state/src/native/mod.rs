// SPDX-License-Identifier: Apache-2.0
//! The shared state store `native` (design `docs/own-store.md`): all handles of one query in one process write
//! through one store, whose data files hold the rows of many handles and whose one manifest an epoch makes the
//! epoch durable. Under construction: this is the file side (the data files, their reads and their check). The
//! merges, the commit side and the backend itself are still missing, and no setting selects it.

#![expect(
    dead_code,
    reason = "under construction: the merges and the commit side will use it"
)]

pub(crate) mod budget;
pub(crate) mod cache;
mod cuts;
pub(crate) mod file;
pub mod files;
pub(crate) mod merge;
mod narrow;
pub(crate) mod output;
pub(crate) mod read;
mod rows;
#[cfg(test)]
mod testing;
pub mod types;
pub(crate) mod verify;
