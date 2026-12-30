// SPDX-License-Identifier: Apache-2.0
//! The narrow pointer a metastore catalog (Hive Metastore, AWS Glue) gives the connector so its
//! Iceberg tables commit (design note `0.4-hms-glue.md` §3): the connector writes the new
//! metadata file itself and asks the store to move the table's `metadata_location` from the
//! file it read to the new one, atomically.
//!
//! No thrift or Glue type crosses this boundary: a pointer is a location plus the opaque
//! version the store's swap asserts.

use async_trait::async_trait;
pub use iceberg::spec;
use iceberg::spec::TableMetadata;
use krishiv_common::error::KrishivError;

/// A table's current `metadata_location` and the version the store's swap asserts (an HMS
/// lock-free `metadata_location` check, a Glue `VersionId`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Pointer {
    /// The metadata file the table points at.
    pub location: String,
    /// The store's version of the pointer, opaque to the connector; `None` when the store
    /// asserts the location alone.
    pub version: Option<String>,
}

impl Pointer {
    /// A pointer at `location` with the store's `version`.
    #[must_use]
    pub fn new(location: impl Into<String>, version: Option<String>) -> Self {
        Self {
            location: location.into(),
            version,
        }
    }
}

/// What a swap proposes: the new metadata file, already written, and the metadata on both sides. A store that
/// mirrors the table into its own record (Hive's table parameters and columns, Glue's) reads it from here.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Proposed<'a> {
    /// The new metadata file's location.
    pub location: &'a str,
    /// The metadata in that file.
    pub metadata: &'a TableMetadata,
    /// The metadata the commit was applied to (the file the base pointer names).
    pub base: &'a TableMetadata,
}

impl<'a> Proposed<'a> {
    /// The proposal of `metadata` at `location` over `base`.
    #[must_use]
    pub fn new(location: &'a str, metadata: &'a TableMetadata, base: &'a TableMetadata) -> Self {
        Self {
            location,
            metadata,
            base,
        }
    }
}

/// The answer of [`PointerStore::swap`].
#[derive(Debug)]
#[non_exhaustive]
pub enum SwapOutcome {
    /// The pointer now names the new file.
    Swapped,
    /// Not moved: the pointer no longer matched the base (another writer committed first).
    Conflict,
    /// It may have moved: no answer, or one that says nothing (a timeout, a reset). The new
    /// file is kept, as the table may point at it.
    Unknown(String),
    /// Refused; the pointer did not move.
    Failed(KrishivError),
}

/// The metadata pointer of one table of a metastore catalog, as the catalog client keeps it
/// (auth, egress policy and caps: the client's).
#[async_trait]
pub trait PointerStore: Send + Sync {
    /// The table's name, for messages (`catalog.db.table`).
    fn name(&self) -> String;

    /// The table's current pointer. Never served from a cache.
    ///
    /// # Errors
    /// The read failed, or the table is not an Iceberg table.
    async fn current(&self) -> Result<Pointer, KrishivError>;

    /// Refuses a location the catalog's location rules refuse (credentials in the URL, `..`, a
    /// scheme or a local path the server may not use). The commit calls it on every location it
    /// is about to write or delete, because the metastore (not Krishiv) chose the base.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_LOCATION_REFUSED` when the location is refused. Required: a store that accepts
    /// everything must say so.
    fn check_location(&self, location: &str) -> Result<(), KrishivError>;

    /// Refuses a store the pointer cannot be moved on, before the commit writes the new metadata
    /// file there: that write may fail first and say less.
    ///
    /// # Errors
    /// The store cannot hold the pointer, or did not answer.
    async fn prepare(&self) -> Result<(), KrishivError> {
        Ok(())
    }

    /// Moves the pointer from `base` to `new.location` atomically, or reports why not; sent
    /// once, never retried blind.
    async fn swap(&self, base: &Pointer, new: Proposed<'_>) -> SwapOutcome;
}

/// The entry of a table that does not exist yet, as the catalog client creates it: the sibling
/// of [`PointerStore`] for `CREATE TABLE`.
#[async_trait]
pub trait TableCreator: Send + Sync {
    /// The new table's name, for messages (`catalog.db.table`).
    fn name(&self) -> String;

    /// As [`PointerStore::check_location`], called on every location the create is about to write.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_LOCATION_REFUSED` when the location is refused.
    fn check_location(&self, location: &str) -> Result<(), KrishivError>;

    /// Registers the table with its first metadata file, already written at `location`, or
    /// reports why not; sent once, never retried blind. [`SwapOutcome::Conflict`] means that a
    /// table of this name exists already, and that it is not this one.
    async fn create(&self, location: &str, metadata: &TableMetadata) -> SwapOutcome;
}
