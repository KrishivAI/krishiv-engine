// SPDX-License-Identifier: Apache-2.0
//! The soft-delete half of a catalog: the objects it dropped but still keeps, which
//! `SHOW TABLES|SCHEMAS|CATALOGS DROPPED` lists and `UNDROP` brings back (a Krishiv extension of
//! Spark's SQL: the Databricks forms). A catalog that keeps nothing has none: it answers `None`
//! from [`Catalog::as_soft_delete`] and the statements are
//! `KRISHIV_CATALOG_SOFT_DELETE_UNSUPPORTED`.

use krishiv_common::error::KrishivError;

use super::{BoxFuture, Catalog};

/// What kind of object a soft-delete call is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DroppedKind {
    /// A table or view.
    Table,
    /// A schema (namespace).
    Schema,
    /// A catalog.
    Catalog,
}

/// One dropped object, a row of `SHOW .. DROPPED`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedObject {
    /// The drop's id: `UNDROP .. WITH ID` takes it when one name was dropped more than once.
    pub id: String,
    /// What was dropped.
    pub kind: DroppedKind,
    /// The name below the catalog (namespace parts, then the object); for a catalog, its own name as one component.
    pub name: Vec<String>,
    /// When it was dropped, UTC microseconds since the epoch.
    pub dropped_at_micros: i64,
    /// The principal that dropped it, when the catalog knows.
    pub dropped_by: Option<String>,
}

/// The calls of a catalog that keeps dropped objects. A successful [`Self::undrop`] bumps
/// [`Catalog::epoch`], as every change does (ADR "catalog soft delete hook").
pub trait CatalogSoftDelete: Catalog {
    /// The dropped objects of `kind` under `scope` (the namespace for tables, the catalog for
    /// schemas; empty for the whole catalog), newest first. A catalog may leave out what the caller
    /// could not have read.
    fn list_dropped<'a>(
        &'a self,
        kind: DroppedKind,
        scope: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<DroppedObject>, KrishivError>>;

    /// Brings the dropped object `name` (below the catalog) back; `id` picks one of several drops
    /// of that name.
    ///
    /// The engine compares names with the listing ignoring ASCII case when it checks that an id
    /// lies in the namespace the statement was authorized for, so a soft-delete catalog treats
    /// names case-insensitively (two objects differing only in case are not both kept).
    ///
    /// # Errors
    /// The catalog's: no such dropped object, the name taken again, the retention passed.
    fn undrop<'a>(
        &'a self,
        kind: DroppedKind,
        name: &'a [String],
        id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;
}
