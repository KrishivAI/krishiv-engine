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

    /// Whether the built source may drop rows on its own, with its options as given (Kafka with
    /// `failOnDataLoss = false`, files with `ignoreMissingFiles` or `ignoreCorruptFiles`): the
    /// query's effective delivery then cannot be better than at-most-once for this source
    /// (design 0.4-S9 §1). Default: no.
    fn may_lose(&self) -> bool {
        false
    }

    /// Whether the source may give a row again under a new offset: the broker or the caller sends a
    /// message again when its confirmation was lost (the inbox sources; design 0.4-queues §4). The
    /// query's effective delivery then cannot be better than at-least-once for this source, also
    /// into an idempotent or exactly-once sink. Default: no.
    fn may_duplicate(&self) -> bool {
        false
    }

    /// Whether the source refuses `Trigger.AvailableNow` and `Trigger.Once`. An inbox source does:
    /// at the start of such a run its messages are still at the broker, so the query would succeed
    /// and read nothing (design 0.4-queues §3). The query's start then fails with
    /// `KRISHIV_UNSUPPORTED_FEATURE`. Default: no.
    fn refuses_bounded_triggers(&self) -> bool {
        false
    }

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
    /// The unit is finished and so is its split: the source has no more rows for it, ever (a
    /// bounded split, a removed partition). The task reports the split in its next ack's
    /// `ended_splits` (S2 R3), so the coordinator stops assigning it.
    SplitEnd,
}

/// Reads one [`ReadUnit`].
pub trait SplitReader: Send {
    /// The next event. Cancel-safe: the driver races it against a barrier request, and a dropped
    /// future loses no rows (the reader keeps what it fetched for the next call).
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>>;

    /// The offset after the last row returned.
    fn position(&self) -> SourceOffset;
}

#[cfg(test)]
mod tests {
    use arrow_schema::Schema;
    use futures::future::pending;
    use krishiv_common::error::InternalError;

    use super::*;

    /// A source that answers only what the loss signal needs (its futures never resolve), with
    /// `$extra` items added to its impl.
    macro_rules! source {
        ($name:ident { $($extra:item)* }) => {
            #[derive(Debug)]
            struct $name;

            impl StreamSource for $name {
                $($extra)*
                fn id(&self) -> SourceId {
                    SourceId(0)
                }
                fn schema(&self) -> SchemaRef {
                    Arc::new(Schema::empty())
                }
                fn replayable(&self) -> bool {
                    true
                }
                fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
                    Box::pin(pending())
                }
                fn initial_offset(&self, _: SplitId, _: bool) -> BoxFuture<'_, Result<SourceOffset>> {
                    Box::pin(pending())
                }
                fn latest_offset<'a>(
                    &'a self,
                    _: &'a BTreeMap<SplitId, SourceOffset>,
                    _: &'a ReadLimit,
                ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
                    Box::pin(pending())
                }
                fn read_units(
                    &self,
                    _: SplitId,
                    _: SourceOffset,
                    _: Option<SourceOffset>,
                ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
                    Box::pin(pending())
                }
                fn reader(&self, _: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
                    Box::pin(pending())
                }
                fn combine_positions(
                    &self,
                    _: SplitId,
                    _: &[(ReadUnit, SourceOffset)],
                ) -> Result<SourceOffset> {
                    Err(InternalError {
                        message: "not used".into(),
                    }
                    .into())
                }
                fn committed<'a>(
                    &'a self,
                    _: &'a BTreeMap<SplitId, SourceOffset>,
                ) -> BoxFuture<'a, Result<()>> {
                    Box::pin(pending())
                }
                fn committed_is_destructive(&self) -> bool {
                    false
                }
            }
        };
    }

    source!(Strict {});
    source!(Tolerant {
        fn may_lose(&self) -> bool {
            true
        }
    });

    source!(Redelivering {
        fn may_duplicate(&self) -> bool {
            true
        }
    });

    /// Design 0.4-queues §4: a source that does not say so gives each row once.
    #[test]
    fn a_source_may_repeat_rows_only_when_it_says_so() {
        let sources: [&dyn StreamSource; 2] = [&Strict, &Redelivering];
        assert_eq!(sources.map(StreamSource::may_duplicate), [false, true]);
        assert!(!Redelivering.may_lose());
    }

    /// Design 0.4-S9 §1: the built source says whether its options let it drop rows; a source
    /// that does not say does not.
    #[test]
    fn a_source_may_lose_rows_only_when_it_says_so() {
        let sources: [&dyn StreamSource; 2] = [&Strict, &Tolerant];
        assert_eq!(sources.map(StreamSource::may_lose), [false, true]);
    }
}
