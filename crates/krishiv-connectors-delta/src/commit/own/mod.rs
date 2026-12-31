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
//! `catalog.rs` is the [`LogStore`] of a table whose catalog decides the commits: the file is
//! staged, the catalog accepts or refuses it, and only then is it copied to `N.json`.
//!
//! `gate.rs` says which tables Krishiv writes when it is not bound to the kernel's rule, and which
//! of them need this path: a feature that only constrains rows or columns (CHECK constraints,
//! generated and identity columns) refuses a write while the table uses it, not while its protocol
//! merely supports it.
//!
//! `outcome.rs` says how a call that found no commit of its own ends: whether its commit may still
//! land, and whether its data files may be deleted ([`Puts`]).
//!
//! The commit loop (`commit/run.rs`) takes this path for a table the kernel's writer refuses
//! ([`kernel_refuses`]) and, with `krishiv.experimental.delta.ownCommit`, for every commit without a
//! change of columns; it asks again on every rebased snapshot. `tests.rs` holds the parity of the two paths (test P1 of the design), `tests/store.rs` the answers of a store (P8),
//! `tests/catalog.rs` those of a catalog,
//! `tests/gate.rs` the gate, compared with the kernel's own refusals, `tests/outcome.rs`
//! the end of a call.

mod build;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the commit loop does not use `CatalogLog` yet")
)]
mod catalog;
mod gate;
mod outcome;
mod store;

#[cfg(test)]
mod tests;

pub(super) use build::{Stamp, build};
#[cfg(test)]
pub(super) use catalog::CatalogLog;
pub use catalog::{Answer, CatalogCommitter, RatifiedCommit, Reply};
pub(crate) use gate::{check_writable, in_use, kernel_refuses, plannable};
pub(super) use outcome::{End, OnConflict, Path, Puts};
pub(super) use store::{LogStore, OwnPut, Put, Sent, TableLog, commit_bytes};
