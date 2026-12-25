// SPDX-License-Identifier: Apache-2.0
//! Krishiv's own Delta commit path (design note `0.4-delta-own-commit`): the actions of a commit
//! built without a kernel transaction, for the tables whose commits `delta_kernel` refuses.
//!
//! `build.rs` turns a prepared commit and the snapshot it goes on into the commit file's actions.
//! It does no I/O and reads no clock: the time, the previous commit's in-commit timestamp and the
//! transaction id come in as a [`Stamp`], so each attempt builds again on its own snapshot.
//!
//! `store.rs` puts the file: a [`LogStore`] is where commit files go, and an [`OwnPut`] sends one,
//! again with the same bytes after an unclear answer, until it is known whose commit has the
//! version.
//!
//! Not wired yet: the commit loop still builds every commit with the kernel. `tests.rs` holds the
//! parity of the two paths (test P1 of the design), `tests/store.rs` the answers of a store (P8).

mod build;
mod store;

#[cfg(test)]
mod tests;

pub(super) use build::{Stamp, build};
pub(super) use store::{LogStore, OwnPut, Put, Sent, TableLog, commit_bytes};
