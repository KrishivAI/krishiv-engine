// SPDX-License-Identifier: Apache-2.0
//! The source contract (S0 §6.1): splits and their offsets, the cut, read units and readers.

use std::collections::BTreeMap;
use std::fmt;
use std::future::ready;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivStreamSourceDataLoss};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceIdentity, SourceOffset, SplitId};

use crate::data_loss::SourceGap;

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

    /// Whether the source can be read by a continuous run, whose read units have no end. Asked at the
    /// start of such a run, before anything is written. Default: yes.
    ///
    /// # Errors
    /// What stands in the way, for example an option that bounds an epoch.
    fn check_continuous(&self) -> Result<()> {
        Ok(())
    }

    /// The gaps the source found since the last call, while it listed its splits or cut an epoch
    /// ([`DataLossGuard::take`](crate::DataLossGuard::take)). Asked after each cut. Default: none.
    fn take_gaps(&self) -> Vec<SourceGap> {
        Vec::new()
    }

    /// The current splits, re-listed for each epoch record.
    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>>;

    /// [`splits`](Self::splits) as they are now, for a caller that must not miss one added a
    /// moment ago (`process_all_available()`). A source that keeps a listing for a while asks
    /// anew, and its next `splits` know what this one found. Default: `splits`.
    fn splits_now(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        self.splits()
    }

    /// The query has read these splits up to the given positions, and
    /// [`splits`](Self::splits) no longer lists them although they had not ended: `Ok` when the
    /// query may go on without them. Asked by the continuous profile at a restart; an epoch-batched
    /// query finds them when it cuts an epoch. Default: an error, unless the source
    /// [`may_lose`](Self::may_lose) rows.
    ///
    /// # Errors
    /// The source's data-loss error.
    fn splits_lost(&self, splits: &BTreeMap<SplitId, SourceOffset>) -> Result<()> {
        if self.may_lose() {
            return Ok(());
        }
        let Some(split) = splits.keys().next() else {
            return Ok(());
        };
        Err(KrishivStreamSourceDataLoss {
            format: format!("source {}", self.id().0),
            split: split.as_str().to_owned(),
            wanted: "the position of the checkpoint".to_owned(),
            available: "nothing: the source no longer has the split".to_owned(),
        }
        .into())
    }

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

    /// The newest positions the source knew when it last answered [`StreamSource::latest_offset`]
    /// with `cut`: the end of its data at that time, past `cut` when the read limit held the cut
    /// back. `None` when it does not know; the query then has no data time.
    fn head(
        &self,
        _cut: &BTreeMap<SplitId, SourceOffset>,
    ) -> Option<BTreeMap<SplitId, SourceOffset>> {
        None
    }

    /// Whether reading `split` through `at` covers everything before `head`. A source whose
    /// offsets have an order compares them; the default takes equal ones only.
    fn reached(&self, _split: &SplitId, at: &SourceOffset, head: &SourceOffset) -> bool {
        at == head
    }

    /// Whether `split`'s log was cut back: a reader stands at `at`, past `latest`, the newest
    /// offset [`StreamSource::latest_offset`] just gave. `at` is then a place in a log that is
    /// gone (a truncated Kafka partition, a topic created again), and the rows up to `latest` may
    /// all be unread, though [`StreamSource::reached`] compares the numbers only. Default: no; a
    /// source whose positions may run ahead of its latest offset (`rate`) keeps it. A source that
    /// answers yes needs readers that count their [`SplitReader::requests`]: a reader that never
    /// notices the cut is waited for until they show that it asked the new log.
    fn cut_back(&self, _split: &SplitId, _at: &SourceOffset, _latest: &SourceOffset) -> bool {
        false
    }

    /// Whether `AvailableNow` reads this source by its read limit up to targets fixed at the
    /// run's start (Spark's `SupportsTriggerAvailableNow`, S4 §3.2). Default: no (`rate`, `socket`).
    fn supports_available_now(&self) -> bool {
        false
    }

    /// Spark's `prepareForTriggerAvailableNow`, once per `AvailableNow` run start (S4 §3.2): the
    /// targets the run reads up to, per split of `start`, in a form only this source reads back
    /// in [`StreamSource::latest_offset_until`] (the file source keeps its listing). Asked only
    /// when [`StreamSource::supports_available_now`].
    ///
    /// # Errors
    /// The source's error; by default `INTERNAL_ERROR`.
    fn prepare_available_now<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        let _ = start;
        Box::pin(std::future::ready(Err(
            krishiv_common::error::KrishivError::from(krishiv_common::error::InternalError {
                message: format!("source {} does not support AvailableNow", self.id().0),
            }),
        )))
    }

    /// [`StreamSource::latest_offset`] never past `until`, the targets of
    /// [`StreamSource::prepare_available_now`] (S4 §3.2); a split `until` lacks does not move.
    ///
    /// # Errors
    /// The source's error; by default `INTERNAL_ERROR`.
    fn latest_offset_until<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
        until: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        let _ = (start, limit, until);
        Box::pin(std::future::ready(Err(
            krishiv_common::error::KrishivError::from(krishiv_common::error::InternalError {
                message: format!("source {} does not read up to a target", self.id().0),
            }),
        )))
    }

    /// The read units of `split` in `[from, to)` (`to = None`: unbounded, continuous).
    /// Deterministic, so a replay reads the same units.
    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>>;

    /// The read units of one bounded epoch: `ranges` gives each split's `[from, to)`. A source
    /// that plans over the whole epoch (Kafka's `minPartitions`) overrides this. Deterministic, as
    /// [`Self::read_units`]. Default: each split's own units, in split order.
    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SplitId, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>>> {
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

    /// After an epoch's commit marker is durable, with a committed manifest's offsets: cleanup
    /// hooks (file `cleanSource`, Kafka consumer-group commit for monitoring). A destructive
    /// source may be held one usable manifest behind. A restart repeats the last call, so it must
    /// be idempotent. After a fall-back or a restart the offsets may be lower than an earlier call's:
    /// a source ignores what it has already done and never moves a stored position back.
    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>>;

    /// Whether `committed` removes or moves input (limits the recovery fall-back).
    fn committed_is_destructive(&self) -> bool;

    /// What the source reads now, apart from its name; a restart compares it with the
    /// checkpoint's. `None` (the default): the source has nothing to compare, or cannot tell now
    /// (a Kafka broker without topic ids).
    fn identity(&self) -> BoxFuture<'_, Result<Option<SourceIdentity>>> {
        Box::pin(ready(Ok(None)))
    }

    /// Whether `current` names what `stored`, a checkpoint's identity, named. The default compares
    /// the bytes; a source that reads several objects (Kafka topics by pattern) overrides it, so
    /// that an added one is no difference.
    ///
    /// # Errors
    /// When an identity cannot be decoded.
    fn same_identity(&self, stored: &SourceIdentity, current: &SourceIdentity) -> Result<bool> {
        Ok(stored == current)
    }

    /// Per split, the end of what the source holds now, read or not. A restart that has no
    /// identity to compare looks for a split that ends before the checkpoint's value. Default:
    /// none.
    fn high_water(&self) -> BoxFuture<'_, Result<BTreeMap<SplitId, SourceOffset>>> {
        Box::pin(ready(Ok(BTreeMap::new())))
    }

    /// Whether `current` lies before `stored` in `split`. Offsets are opaque, so only the source
    /// can order them. A source with a [`high_water`](Self::high_water) overrides it.
    ///
    /// # Errors
    /// When an offset cannot be decoded; by default always.
    fn is_behind(
        &self,
        split: &SplitId,
        current: &SourceOffset,
        stored: &SourceOffset,
    ) -> Result<bool> {
        let _ = (current, stored);
        Err(InternalError {
            message: format!(
                "source {} has a high water offset for split {} but does not order its offsets",
                self.id().0,
                split.as_str()
            ),
        }
        .into())
    }
}

/// How much one epoch may read (Spark's `ReadLimit`).
///
/// A numeric limit holds together with the source's own options: the smaller one counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadLimit {
    /// What the source's own options allow (Spark's `getDefaultReadLimit`), everything when they
    /// set no limit: the limit of every trigger but `Once`.
    SourceDefault,
    /// Everything available, whatever the source's options say (Spark's `ReadAllAvailable`, which
    /// `Trigger.Once` uses). It wins over the other limits of a [`Self::Composite`].
    All,
    /// At most this many rows (`maxOffsetsPerTrigger`).
    MaxRows(u64),
    /// At most this many files (`maxFilesPerTrigger`).
    MaxFiles(u64),
    /// At most this many bytes (`maxBytesPerTrigger`).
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
    /// Nothing available now, from a source that can only be polled: the task asks again after its
    /// backoff. A reader that can wait for data waits inside [`SplitReader::next`] instead, so
    /// rows are read as they arrive and not at the next poll.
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

    /// The gaps the reader found since the last call
    /// ([`DataLossGuard::take`](crate::DataLossGuard::take)). Asked at each cut. Default: none.
    fn take_gaps(&mut self) -> Vec<SourceGap> {
        Vec::new()
    }

    /// How many requests for rows the reader has sent, less the failed ones, when it last looked at
    /// an answer and found its position still good. It sends one at a time, so two more than at an
    /// earlier cut mean that one sent after that cut was answered, and that
    /// [`position`](Self::position) and [`take_gaps`](Self::take_gaps) hold what it said. An empty
    /// answer of [`next`](Self::next) does not mean that: the request may still be under way.
    /// Default: `None`, not counted.
    fn requests(&self) -> Option<u64> {
        None
    }
}

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
}

#[cfg(test)]
mod tests {
    use arrow_schema::Schema;
    use futures::FutureExt as _;
    use futures::future::pending;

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

    /// S4 §3.2: a source that does not say it supports `AvailableNow` refuses its two calls.
    #[test]
    fn a_source_refuses_available_now_by_default() {
        let none = BTreeMap::new();
        assert!(!Strict.supports_available_now());
        let targets = Strict.prepare_available_now(&none).now_or_never();
        let error = targets.unwrap().unwrap_err().to_string();
        assert!(
            error.contains("source 0 does not support AvailableNow"),
            "{error}"
        );
        let cut = Strict
            .latest_offset_until(&none, &ReadLimit::All, &none)
            .now_or_never();
        let error = cut.unwrap().unwrap_err().to_string();
        assert!(
            error.contains("source 0 does not read up to a target"),
            "{error}"
        );
    }
}
