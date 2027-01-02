// SPDX-License-Identifier: Apache-2.0
//! Apache Paimon tables, on the `paimon` library for metadata, planning and commits.
//!
//! The library reads and writes files only through [`PaimonFiles`], so every request goes through
//! the query's `IoContext` (pacing, retries, block cache, counters) and the path policy of the
//! session. No type of the library, of `OpenDAL` or of Arrow 59 is in the API other crates use.
//!
//! # Error classes
//! - `KRISHIV_INSUFFICIENT_PERMISSIONS`: the table names a file outside the folders the session allows.
//! - `PATH_NOT_FOUND`: no Paimon table in the folder.
//! - `KRISHIV_TIME_TRAVEL_NOT_FOUND`: no such snapshot, tag or branch, or the snapshot was replaced
//!   between planning and reading.
//! - `KRISHIV_INVALID_FORMAT_OPTION_VALUE`, `MULTIPLE_TIME_TRAVEL_SPEC`: read options.
//! - `UNSUPPORTED_FEATURE.TABLE_OPERATION`: a table or column type we do not read, write or create.
//! - `SCHEMA_ALREADY_EXISTS`, `SCHEMA_NOT_FOUND`, `SCHEMA_NOT_EMPTY`, `TABLE_OR_VIEW_ALREADY_EXISTS`: databases
//!   and tables of a warehouse.
//! - `NOT_NULL_ASSERT_VIOLATION`, `CAST_OVERFLOW_IN_TABLE_INSERT`: rows the table cannot store.
//! - `KRISHIV_CONCURRENT_COMMIT`: another writer changed what a write replaces.
//! - The classes of `krishiv-io` for failed requests, unchanged.

#![forbid(unsafe_code)]

mod catalog;
mod deletes;
mod error;
mod factory;
#[cfg(all(test, unix))]
mod factory_tests;
mod incremental;
mod places;
mod predicate;
mod provider;
mod raw;
mod reads;
mod scan;
mod sink;
mod store;
mod stored;
mod stream;
mod table;
mod target;
mod types;
mod zoned;

#[cfg(all(test, unix))]
mod tests;

pub use catalog::{NewPaimonTable, PaimonWarehouse};
pub use factory::PaimonFactory;
pub use places::ElsewhereCheck;
pub use provider::PaimonFiles;
pub use reads::PaimonFormat;
pub use stream::{PaimonStreamOptions, PaimonStreamSource, PaimonStreamStart};
pub use table::{PaimonReadOptions, PaimonTable};
pub use target::WritablePaimonTable;
