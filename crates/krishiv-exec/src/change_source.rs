// SPDX-License-Identifier: Apache-2.0
//! What a table changed between two of its versions: [`ChangeSource`], which plans a range of versions into
//! [`ChangeUnit`]s, and [`ChangeReader`], which reads one.
//!
//! The table formats implement it and krishiv-stream's `StreamDeltaScan` reads it. It is here, beside
//! [`TableProvider`](crate::planner::TableProvider), because a provider returns it
//! ([`change_source`](crate::planner::TableProvider::change_source)) and krishiv-stream depends on this crate.

use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::{self, BoxFuture};
use krishiv_plan::TableVersion;
use krishiv_types::batch::Batch;

use crate::Result;

/// A table that can say what changed between two of its versions.
pub trait ChangeSource: Send + Sync + fmt::Debug {
    /// The rows of a change, after the scan's projection.
    fn schema(&self) -> SchemaRef;

    /// Whether the rows read are exactly those the scan's filter keeps. If not, a filter above must remove
    /// the others.
    fn filters_exactly(&self) -> bool;

    /// Whether the history of `to` holds `from`, so that the changes between them can be asked for; a version
    /// is in its own history. The default is for versions that count up. A format whose versions are not in
    /// the order of their numbers walks its history.
    fn reaches(&self, from: TableVersion, to: TableVersion) -> BoxFuture<'_, Result<bool>> {
        Box::pin(future::ready(Ok(from.0 <= to.0)))
    }

    /// The units that together hold the changes after `from` up to and including `to`; with no `from`, the
    /// whole table at `to`. The same versions always give the same units.
    fn units(
        &self,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> BoxFuture<'_, Result<Vec<ChangeUnit>>>;

    /// Opens one unit of [`Self::units`].
    fn reader(&self, unit: ChangeUnit) -> BoxFuture<'_, Result<Box<dyn ChangeReader>>>;
}

/// A part of a range of changes that one task reads. Its bytes are the source's own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeUnit {
    /// The version of `descriptor`'s form.
    pub version: u16,
    /// What the source needs to read the unit.
    pub descriptor: Arc<[u8]>,
}

/// Reads one [`ChangeUnit`].
pub trait ChangeReader: Send {
    /// The next changes, or `None` after the last. A batch without weights holds insertions. Dropping the
    /// future must lose no rows: the next call returns them.
    fn next(&mut self) -> BoxFuture<'_, Result<Option<Batch>>>;
}
