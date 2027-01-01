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

    /// Whether the columns read had the same identities and types at `from` as the table has now. If not, the
    /// rows read at `from` may hold other values than a read of them would give today, as after a column was
    /// dropped and added again under its name, and the changes alone do not lead to today's rows. `from` must
    /// be in the table's history ([`Self::reaches`]). The default is for a source that cannot tell, whose
    /// caller asks it another way.
    fn same_columns(&self, _from: TableVersion) -> BoxFuture<'_, Result<bool>> {
        Box::pin(future::ready(Ok(true)))
    }

    /// The units that together hold the changes after `from` up to and including `to`; with no `from`, the
    /// whole table at `to`. The same versions always give the same units.
    fn units(
        &self,
        from: Option<TableVersion>,
        to: TableVersion,
    ) -> BoxFuture<'_, Result<Vec<ChangeUnit>>>;

    /// How many rows changed after `from` up to and including `to`, from metadata only: no data is read.
    /// `None` when the source cannot tell. It is an estimate for a cost rule: a row changed twice counts
    /// twice, and no answer may depend on it.
    fn change_counts(
        &self,
        from: TableVersion,
        to: TableVersion,
    ) -> BoxFuture<'_, Result<Option<ChangeCounts>>> {
        let _ = (from, to);
        Box::pin(std::future::ready(Ok(None)))
    }

    /// Opens one unit of [`Self::units`].
    fn reader(&self, unit: ChangeUnit) -> BoxFuture<'_, Result<Box<dyn ChangeReader>>>;
}

/// The size of a range of changes ([`ChangeSource::change_counts`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ChangeCounts {
    /// The rows inserted. An update counts here and in `removed`.
    pub added: u64,
    /// The rows retracted.
    pub removed: u64,
    /// The table's rows at the range's last version.
    pub rows_after: u64,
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
