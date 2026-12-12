// SPDX-License-Identifier: Apache-2.0
//! The source contract (S0 §6.1): splits and their offsets, the cut, read units and readers.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

/// A streaming source. Offsets in records and manifests are keyed by `SourceSplit` (source id,
/// split), so two sources never collide.
pub trait StreamSource: Send + Sync + fmt::Debug {
    /// The source's id in the query.
    fn id(&self) -> SourceId;

    /// The rows' schema.
    fn schema(&self) -> SchemaRef;

    /// Whether an epoch can be read again (Kafka, files, Delta, Iceberg: yes; socket: no, which
    /// makes the query at-most-once for this source).
    fn replayable(&self) -> bool;

    /// The current splits, re-listed for each epoch record.
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>>;

    /// The start of a split nobody has read yet: `startingOffsets` for splits known at query
    /// start, earliest for a split found later.
    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>>;

    /// The cut: the end offsets from `start` within `limit` (Spark's
    /// `latestOffset(start, ReadLimit)`).
    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>>;

    /// The read units of `split` in `[from, to)` (`to = None`: unbounded, continuous).
    /// Deterministic, so a replay reads the same units.
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>>;

    /// A reader of one unit.
    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>>;

    /// Combines the units' positions into the split's offset at a barrier (continuous profile).
    ///
    /// # Errors
    /// When a position does not belong to `split`.
    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset>;

    /// After a checkpoint is durable, with the manifest's offsets: cleanup hooks (file
    /// `cleanSource`, Kafka consumer-group commit for monitoring).
    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>>;

    /// Whether `committed` removes or moves input (limits the recovery fall-back).
    fn committed_is_destructive(&self) -> bool;
}

/// How much one epoch may read (Spark's `ReadLimit`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadLimit {
    /// Everything available.
    All,
    /// At most this many rows (`maxOffsetsPerTrigger`).
    MaxRows(u64),
    /// At most this many files (`maxFilesPerTrigger`).
    MaxFiles(u64),
    /// At most this many bytes (`maxBytesPerTrigger`).
    MaxBytes(u64),
    /// Every limit holds.
    Composite(Vec<ReadLimit>),
}

/// One unit of reading: a logical split (files, Delta, Iceberg) yields many per epoch, spread over
/// tasks. The descriptor is the source's own, versioned.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReadUnit {
    /// The split it reads.
    pub split: SplitId,
    /// Its index among the split's units for the epoch.
    pub index: u32,
    /// The source's descriptor format version.
    pub version: u16,
    /// The source's descriptor (e.g. a file and a byte range).
    pub descriptor: Arc<[u8]>,
}

/// What a [`SplitReader`] returns.
#[derive(Debug)]
pub enum SplitEvent {
    /// Rows.
    Data(Batch),
    /// A watermark hint from the source, microseconds.
    Watermark(i64),
    /// Nothing available now.
    Idle,
    /// The unit is finished.
    End,
}

/// Reads one [`ReadUnit`].
pub trait SplitReader: Send {
    /// The next event. Cancel-safe: the driver races it against a barrier request, and a dropped
    /// future loses no rows (the reader keeps what it fetched for the next call).
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>>;

    /// The offset after the last row returned.
    fn position(&self) -> SourceOffset;
}
