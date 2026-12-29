// SPDX-License-Identifier: Apache-2.0
//! Lance tables for Krishiv (layer L5), on Lance's storage crates.
//!
//! [`LanceTable`] is a table at one version, which the engine plans and scans;
//! [`WritableLanceTable`] and [`NewLanceTable`] take the engine's writes. Every request,
//! local files included, goes through the query's [`IoContext`](krishiv_io::IoContext), by a
//! [`LanceSession`].
//!
//! # Error classes
//! `PATH_NOT_FOUND` (no table), `KRISHIV_TIME_TRAVEL_NOT_FOUND` (no such version, tag or branch),
//! `MULTIPLE_TIME_TRAVEL_SPEC`, `KRISHIV_INVALID_FORMAT_OPTION_VALUE`,
//! `UNSUPPORTED_FEATURE.TABLE_OPERATION` (a type or file version we do not read),
//! `INDEX_NOT_FOUND`, `UNRESOLVED_COLUMN` (index and `ALTER TABLE` statements),
//! `FAILED_READ_FILE.FILE_NOT_EXIST`, and `INTERNAL_ERROR` for any other failure inside Lance.
//!
//! The stores return `object_store` errors, as Lance expects. The Krishiv error that caused one is
//! its `source`, so its error class is kept.

#![forbid(unsafe_code)]

pub mod alter;
mod blobs;
mod error;
mod extension;
pub mod index;
mod jsonb;
mod keyed;
mod matching;
mod metadata;
mod optimize;
mod options;
mod places;
mod provider;
mod row_level;
mod scan;
mod sink;
mod store;
mod stored;
mod stream;
mod table;
mod target;
#[cfg(all(test, unix))]
mod tests;
mod types;
mod upload;
mod vacuum;

pub use optimize::{LanceOptimizeMetrics, LanceOptimizeOptions};
pub use options::LanceWriteOptions;
pub use places::ElsewhereCheck;
pub use provider::{LanceCaches, LanceSession};
pub use stream::{LanceStreamOptions, LanceStreamSink, LanceStreamSource, LanceStreamStart};
pub use table::{LanceLocation, LanceReadOptions, LanceRef, LanceTable};
pub use target::{NewLanceTable, WritableLanceTable};
pub use vacuum::{LanceVacuumMetrics, LanceVacuumOptions};
