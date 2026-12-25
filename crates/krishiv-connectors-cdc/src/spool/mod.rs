// SPDX-License-Identifier: Apache-2.0
//! The local copy of a server's log, for servers whose log one reader reads for all tables.
//!
//! One reader writes each table's changes to segment files and every table reads its own files from there, at
//! its own pace. What a row of the log looks like is the source's: see [`rows::SpoolRows`].

#[cfg(any(feature = "mysql-cdc", feature = "postgres-cdc"))]
pub mod log;
mod lsn;
pub mod rows;
pub mod segment;

pub use lsn::{Lsn, ParseLsnError};
