// SPDX-License-Identifier: Apache-2.0
//! Lance tables for Krishiv (layer L5), on Lance's storage crates.
//!
//! [`LanceTable`] is a table at one version, which the engine plans and scans. Every request,
//! local files included, goes through the query's [`IoContext`](krishiv_io::IoContext), by a
//! [`LanceSession`].
//!
//! # Error classes
//! `PATH_NOT_FOUND` (no table), `KRISHIV_TIME_TRAVEL_NOT_FOUND` (no such version, tag or branch),
//! `MULTIPLE_TIME_TRAVEL_SPEC`, `KRISHIV_INVALID_FORMAT_OPTION_VALUE`,
//! `UNSUPPORTED_FEATURE.TABLE_OPERATION` (a type or file version we do not read),
//! `FAILED_READ_FILE.FILE_NOT_EXIST`, and `INTERNAL_ERROR` for any other failure inside Lance.
//!
//! The stores return `object_store` errors, as Lance expects. The Krishiv error that caused one is
//! its `source`, so its error class is kept.

#![forbid(unsafe_code)]

mod blobs;
mod error;
#[expect(
    dead_code,
    reason = "the index search that asks for an index is not written yet"
)]
mod indexes;
mod places;
mod provider;
mod scan;
mod store;
mod table;
#[cfg(all(test, unix))]
mod tests;
mod types;
mod upload;

pub use places::ElsewhereCheck;
pub use provider::{LanceCaches, LanceSession};
pub use table::{LanceReadOptions, LanceRef, LanceTable};
