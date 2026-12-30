// SPDX-License-Identifier: Apache-2.0
//! Streaming reads: a source is a set of splits, each with an offset the engine checkpoints.
//!
//! The engine plans an epoch as one offset range per split ([`StreamSource::latest_offset`]), writes
//! it to its log, and only then reads it ([`StreamSource::read_units`], [`StreamSource::reader`]).
//! After a restart it plans the logged range again, so everything a source derives from a range must
//! be the same each time.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;

use crate::{BoxFuture, ConnectorError};

/// The name of one split of a source, stable over restarts (a topic partition, a table, a slot).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub struct SplitId(Arc<str>);

impl SplitId {
    /// The split named `name`.
    #[must_use]
    pub fn new(name: &str) -> Self {
        Self(Arc::from(name))
    }

    /// The name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SplitId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A position in a split. The bytes are the connector's own; the engine stores and compares them for
/// equality only, and hands them back with the version they were written with.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub struct SourceOffset {
    /// The version of the layout of `bytes`. A connector reads the versions it once wrote.
    pub version: u16,
    /// The position. Never a secret: it is stored in the checkpoint as it is.
    pub bytes: Arc<[u8]>,
}

impl SourceOffset {
    /// An offset with `bytes` laid out as `version` says.
    #[must_use]
    pub fn new(version: u16, bytes: &[u8]) -> Self {
        Self {
            version,
            bytes: Arc::from(bytes),
        }
    }
}

/// A piece of an epoch's range that one task reads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub struct ReadUnit {
    /// The split it reads.
    pub split: SplitId,
    /// Its place among the units of the split in this epoch.
    pub index: u32,
    /// The version of the layout of `descriptor`.
    pub version: u16,
    /// What to read, in the connector's own bytes. Never a secret.
    pub descriptor: Arc<[u8]>,
}

impl ReadUnit {
    /// Unit `index` of `split`, described by `descriptor` laid out as `version` says.
    #[must_use]
    pub fn new(split: SplitId, index: u32, version: u16, descriptor: &[u8]) -> Self {
        Self {
            split,
            index,
            version,
            descriptor: Arc::from(descriptor),
        }
    }
}

/// How much one epoch may take. A source that cannot measure a limit exactly may take less, never
/// nothing for ever.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReadLimit {
    /// What the source's own options allow (Spark's `getDefaultReadLimit`), everything when they
    /// set no limit: the limit of every trigger but `Once`.
    SourceDefault,
    /// Everything available, whatever the source's options say (Spark's `ReadAllAvailable`, which
    /// `Trigger.Once` uses). It wins over the other limits of a [`Self::Composite`].
    All,
    /// At most this many rows.
    MaxRows(u64),
    /// At most this many files.
    MaxFiles(u64),
    /// About this many bytes.
    MaxBytes(u64),
    /// Every limit holds, unless one of them is [`Self::All`].
    Composite(Vec<ReadLimit>),
}

impl ReadLimit {
    /// Whether everything available is read and the source ignores its own limits.
    #[must_use]
    pub fn reads_all(&self) -> bool {
        match self {
            Self::All => true,
            Self::Composite(limits) => limits.iter().any(Self::reads_all),
            Self::SourceDefault | Self::MaxRows(_) | Self::MaxFiles(_) | Self::MaxBytes(_) => false,
        }
    }
}

/// What a [`SplitReader`] gives next.
#[derive(Debug)]
#[non_exhaustive]
pub enum SplitEvent {
    /// Rows with the source's schema.
    Data(RecordBatch),
    /// No later row of this split has an event time before this one, in microseconds since the epoch.
    Watermark(i64),
    /// Nothing to read now; the split does not hold back the query's watermark until its next rows.
    Idle,
    /// The unit is read.
    End,
    /// The unit is read and its split has ended: the source will never have more rows for it (a
    /// bounded split, a removed partition). The engine stops assigning the split.
    SplitEnd,
}

/// Reads one [`ReadUnit`].
pub trait SplitReader: Send {
    /// The next event. Cancel-safe: dropping the future before it completes loses no rows, the next
    /// call gives them.
    ///
    /// # Errors
    /// The read failed; the reader is not used again.
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent, ConnectorError>>;

    /// The offset after the rows given so far.
    fn position(&self) -> SourceOffset;
}

/// An opened stream, from [`Connector::open_stream`](crate::Connector::open_stream).
pub trait StreamSource: Send + Sync + fmt::Debug {
    /// The schema of every batch. It does not change while the source is open.
    fn schema(&self) -> SchemaRef;

    /// Whether a range read twice gives the same rows. The engine promises exactly-once output only
    /// over a source that says so.
    fn replayable(&self) -> bool;

    /// Whether the source may skip rows it can no longer read, instead of failing.
    fn may_lose(&self) -> bool {
        false
    }

    /// The splits that exist now. New ones may appear in a later call.
    ///
    /// # Errors
    /// The outside system could not be asked.
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>, ConnectorError>>;

    /// Where a split with no checkpointed offset starts. `at_query_start` is false for a split that
    /// appeared while the query ran: such a split is read from its beginning.
    ///
    /// # Errors
    /// The outside system could not be asked, or the start the options name does not exist.
    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset, ConnectorError>>;

    /// The end of the next epoch for each split in `start`, within `limit`. A split with nothing new
    /// keeps its start.
    ///
    /// # Errors
    /// The outside system could not be asked, or rows between the offsets are gone.
    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>, ConnectorError>>;

    /// Whether the source refuses the triggers that stop by themselves (`AvailableNow`, `Once`). A
    /// source whose messages are still at the outside system when such a run starts says so: the run
    /// would succeed and read nothing.
    fn refuses_bounded_triggers(&self) -> bool {
        false
    }

    /// Whether an `AvailableNow` run reads this source in epochs of its read limit, up to targets
    /// fixed at the run's start. Such a source also has
    /// [`prepare_available_now`](Self::prepare_available_now) and
    /// [`latest_offset_until`](Self::latest_offset_until).
    fn supports_available_now(&self) -> bool {
        false
    }

    /// The targets of an `AvailableNow` run for each split in `start`, asked once at the run's start
    /// and only of a source that [supports](Self::supports_available_now) it. Only this source reads
    /// them back, in [`latest_offset_until`](Self::latest_offset_until).
    ///
    /// # Errors
    /// The outside system could not be asked; by default the source does not support it.
    fn prepare_available_now<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>, ConnectorError>> {
        let _ = start;
        Box::pin(async { Err(ConnectorError::unsupported("AvailableNow targets")) })
    }

    /// [`latest_offset`](Self::latest_offset), never past `until`, the targets of
    /// [`prepare_available_now`](Self::prepare_available_now). A split without a target keeps its
    /// start.
    ///
    /// # Errors
    /// As `latest_offset`; by default the source does not support it.
    fn latest_offset_until<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
        until: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>, ConnectorError>> {
        let _ = (start, limit, until);
        Box::pin(async { Err(ConnectorError::unsupported("reading up to a target")) })
    }

    /// The units of `from..to` of one split; without `to` the read has no end. Deterministic: the
    /// same range gives the same units, also in another process.
    ///
    /// # Errors
    /// An offset is not one this source wrote, or the outside system could not be asked.
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>, ConnectorError>>;

    /// The units of a whole epoch, for a source that cuts them over all its splits. The default takes
    /// each split's [`read_units`](Self::read_units), in the order of the splits. Deterministic like
    /// it.
    ///
    /// # Errors
    /// As `read_units`.
    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SplitId, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>, ConnectorError>> {
        Box::pin(async move {
            let mut units = Vec::new();
            for (split, (from, to)) in ranges {
                units.extend(
                    self.read_units(split.clone(), from.clone(), Some(to.clone()))
                        .await?,
                );
            }
            Ok(units)
        })
    }

    /// A reader of `unit`.
    ///
    /// # Errors
    /// The unit is not one this source wrote, or the outside system could not be asked.
    fn reader(&self, unit: ReadUnit)
    -> BoxFuture<'_, Result<Box<dyn SplitReader>, ConnectorError>>;

    /// The offset of a split whose units were read up to the positions in `units`.
    ///
    /// # Errors
    /// The units do not belong together, or a position is not one this source wrote.
    fn combine_positions(
        &self,
        split: &SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset, ConnectorError>;

    /// The query committed everything before `offsets`. Called only after the commit is durable, and
    /// may be called again with the same offsets (idempotent).
    ///
    /// # Errors
    /// The outside system refused. The query's own commit stands.
    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<(), ConnectorError>>;

    /// Whether [`committed`](Self::committed) lets the outside system delete what is before the
    /// offsets (a replication slot, a queue). The engine then calls it one checkpoint behind, so the
    /// checkpoint before the newest can still be replayed.
    fn committed_is_destructive(&self) -> bool;
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Schema;
    use futures::executor::block_on;

    /// One unit per split; its descriptor is the end's bytes.
    #[derive(Debug)]
    struct Plain;

    impl StreamSource for Plain {
        fn schema(&self) -> SchemaRef {
            Arc::new(Schema::empty())
        }
        fn replayable(&self) -> bool {
            true
        }
        fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>, ConnectorError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn initial_offset(
            &self,
            _: SplitId,
            _: bool,
        ) -> BoxFuture<'_, Result<SourceOffset, ConnectorError>> {
            Box::pin(async { Ok(SourceOffset::new(1, &[0])) })
        }
        fn latest_offset<'a>(
            &'a self,
            start: &'a BTreeMap<SplitId, SourceOffset>,
            _: &'a ReadLimit,
        ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>, ConnectorError>> {
            Box::pin(async { Ok(start.clone()) })
        }
        fn read_units(
            &self,
            split: SplitId,
            _: SourceOffset,
            to: Option<SourceOffset>,
        ) -> BoxFuture<'_, Result<Vec<ReadUnit>, ConnectorError>> {
            Box::pin(async move {
                let to = to.ok_or_else(|| ConnectorError::unsupported("a read without an end"))?;
                Ok(vec![ReadUnit::new(split, 0, 1, &to.bytes)])
            })
        }
        fn reader(
            &self,
            _: ReadUnit,
        ) -> BoxFuture<'_, Result<Box<dyn SplitReader>, ConnectorError>> {
            Box::pin(async { Err(ConnectorError::unsupported("reading")) })
        }
        fn combine_positions(
            &self,
            _: &SplitId,
            _: &[(ReadUnit, SourceOffset)],
        ) -> Result<SourceOffset, ConnectorError> {
            Err(ConnectorError::unsupported("combining"))
        }
        fn committed<'a>(
            &'a self,
            _: &'a BTreeMap<SplitId, SourceOffset>,
        ) -> BoxFuture<'a, Result<(), ConnectorError>> {
            Box::pin(async { Ok(()) })
        }
        fn committed_is_destructive(&self) -> bool {
            false
        }
    }

    #[test]
    fn the_units_of_an_epoch_default_to_each_splits_units_in_split_order() {
        let at = |b: u8| SourceOffset::new(1, &[b]);
        let ranges = BTreeMap::from([
            (SplitId::new("b"), (at(0), at(9))),
            (SplitId::new("a"), (at(0), at(4))),
        ]);
        let units = block_on(Plain.read_epoch_units(&ranges)).unwrap();
        assert_eq!(
            units,
            vec![
                ReadUnit::new(SplitId::new("a"), 0, 1, &[4]),
                ReadUnit::new(SplitId::new("b"), 0, 1, &[9]),
            ]
        );
        assert!(!Plain.may_lose());
    }

    #[test]
    fn a_source_has_no_available_now_targets_by_default() {
        assert!(!Plain.supports_available_now() && !Plain.refuses_bounded_triggers());
        let none = BTreeMap::new();
        let prepared = block_on(Plain.prepare_available_now(&none)).unwrap_err();
        let read = block_on(Plain.latest_offset_until(&none, &ReadLimit::All, &none)).unwrap_err();
        for e in [prepared, read] {
            assert_eq!(e.kind, crate::ConnectorErrorKind::Unsupported);
        }
    }

    #[test]
    fn a_split_prints_its_name() {
        let split = SplitId::new("orders-3");
        assert_eq!(split.to_string(), "orders-3");
        assert_eq!(split.as_str(), "orders-3");
    }
}
