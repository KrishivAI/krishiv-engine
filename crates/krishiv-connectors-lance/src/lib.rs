// SPDX-License-Identifier: Apache-2.0
//! Lance tables for Krishiv (layer L5), on Lance's storage crates.
//!
//! So far this crate holds the storage side: a [`LanceSession`] whose every request, local
//! files included, goes through the query's [`IoContext`](krishiv_io::IoContext).
//!
//! # Error classes
//! The stores return `object_store` errors, as Lance expects. The Krishiv error that caused one is
//! its `source`, so its error class is kept.

#![forbid(unsafe_code)]

mod places;
mod provider;
mod store;
#[cfg(all(test, unix))]
mod tests;
mod upload;

pub use places::ElsewhereCheck;
pub use provider::{LanceCaches, LanceSession};
