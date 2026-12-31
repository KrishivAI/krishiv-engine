// SPDX-License-Identifier: Apache-2.0
//! The shared state store `native` (design `docs/own-store.md`): all handles of one query in one process write
//! through one store, whose data files hold the rows of many handles and whose one manifest an epoch makes the
//! epoch durable. Under construction: no setting selects it yet.

pub mod files;
pub mod plain;
pub mod types;
