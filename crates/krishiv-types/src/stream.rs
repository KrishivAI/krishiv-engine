// SPDX-License-Identifier: Apache-2.0
//! Identifiers and plain data types shared by the streaming runtime (0.4 S0 §1, §2).
//!
//! They live here (L1) so that krishiv-exec (exchange frames), krishiv-stream (epochs, sources, sinks)
//! and krishiv-state (state backends) share them without depending on each other: the `EpochStart`
//! exchange frame carries an [`EpochContext`], and krishiv-stream depends on krishiv-exec.
//!
//! These types are internal to the engine: no stability promise. File formats that
//! hold them (epoch records, manifests) are defined and versioned by krishiv-stream.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

/// An epoch of a streaming query. Starts at 0, increases by one per epoch and never resets on
/// restart. Spark-facing surfaces use it as the batchId (`foreachBatch`, progress, Delta `txnVersion`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct EpochId(pub u64);

impl EpochId {
    /// The first epoch of a query.
    pub const FIRST: Self = Self(0);

    /// The epoch after this one, or `None` at `u64::MAX`.
    #[must_use]
    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(n) => Some(Self(n)),
            None => None,
        }
    }
}

impl fmt::Display for EpochId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A source of a streaming query. The checkpoint gives each source its id once and never again to
/// another one; the ids of a new query are its sources' positions in the plan. The source's log is
/// `sources/<id>`, as in Spark's checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceId(pub u32);

impl fmt::Display for SourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A split of one source, as the source names it (a Kafka `topic-partition`, a lake table's single
/// logical split, ...). Ordered so offset maps are deterministic.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SplitId(pub Arc<str>);

impl SplitId {
    /// A split id from its name.
    #[must_use]
    pub fn new(name: &str) -> Self {
        Self(Arc::from(name))
    }

    /// The split's name.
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

/// A split of a given source: offsets in epoch records and manifests are keyed by it, so the
/// splits of two sources of one query never collide.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceSplit {
    /// The source.
    pub source: SourceId,
    /// The split within that source.
    pub split: SplitId,
}

/// A streaming query's id: a UUID, stable across restarts of the same checkpoint (Spark's `id`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueryId(pub u128);

impl fmt::Display for QueryId {
    /// The hyphenated lower-case UUID form, as Spark prints a query id.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let v = self.0;
        write!(
            f,
            "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
            (v >> 96) & 0xffff_ffff,
            (v >> 80) & 0xffff,
            (v >> 64) & 0xffff,
            (v >> 48) & 0xffff,
            v & 0xffff_ffff_ffff
        )
    }
}

/// The random 128-bit id of one epoch record. A transactional sink's progress mark names it, so a
/// restart can tell its own epoch `e` from another run's epoch `e` over the same checkpoint
/// (`P4-kafka-transactions` §3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RecordId(pub u128);

impl RecordId {
    /// An id from its text form: exactly 32 lower-case hex digits.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        let valid = s.len() == 32
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !valid {
            return None;
        }
        u128::from_str_radix(s, 16).ok().map(Self)
    }
}

impl fmt::Display for RecordId {
    /// 32 lower-case hex digits.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

/// A sink of a streaming query. Part of a Delta appId and of table paths, so it is stable across
/// restarts and plan edits and holds only `[A-Za-z0-9_-]`, 1 to 64 characters (S0 §1.1).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SinkId(Arc<str>);

impl SinkId {
    /// The longest sink id, in characters.
    pub const MAX_LEN: usize = 64;

    /// The id of a query's only sink when the `sinkId` write option is not set.
    #[must_use]
    pub fn default_single() -> Self {
        Self(Arc::from("0"))
    }

    /// A sink id from the `sinkId` write option; `None` when it is empty, longer than
    /// [`Self::MAX_LEN`] or holds a character outside `[A-Za-z0-9_-]` (the caller fails the start).
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        let valid = !s.is_empty()
            && s.len() <= Self::MAX_LEN
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
        valid.then(|| Self(Arc::from(s)))
    }

    /// The sink id's text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SinkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An exchange edge of a streaming plan (one producer stage to one consumer stage).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EdgeId(pub u32);

/// A task of a streaming query: one partition of one plan fragment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId {
    /// The plan fragment (stage).
    pub fragment: u32,
    /// The partition within the fragment.
    pub partition: u32,
}

/// A watermark of a streaming query: one per `withWatermark` (event-time column) in the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WatermarkId(pub u32);

/// The two watermark values a stateful operator uses in an epoch (S0 §2.6), in microseconds since
/// the epoch: late rows are filtered with the previous epoch's value, eviction and emission use the
/// current one (Spark's `eventTimeWatermarkForLateEvents` / `ForEviction`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct WatermarkView {
    /// Rows with an event time at or below this value are late.
    pub for_late_events_us: i64,
    /// State with an event time at or below this value is evicted and emitted.
    pub for_eviction_us: i64,
}

impl WatermarkView {
    /// Both values equal (the continuous profile's global min, S0 §1.1).
    #[must_use]
    pub const fn both(us: i64) -> Self {
        Self {
            for_late_events_us: us,
            for_eviction_us: us,
        }
    }
}

/// A position in one source split: opaque bytes the source wrote, with the source's format version
/// (S0 §6.1). The JSON rendering for `StreamingQueryProgress` belongs to the source.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SourceOffset {
    /// The source's offset format version.
    pub version: u16,
    /// The encoded offset.
    pub bytes: Arc<[u8]>,
}

impl SourceOffset {
    /// An offset from its version and bytes.
    #[must_use]
    pub fn new(version: u16, bytes: &[u8]) -> Self {
        Self {
            version,
            bytes: Arc::from(bytes),
        }
    }
}

/// Which object a source reads, apart from its name: opaque bytes the source wrote, with the
/// source's format version (Kafka: the id of each topic). A topic deleted and created again under
/// its name has another identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SourceIdentity {
    /// The source's identity format version.
    pub version: u16,
    /// The encoded identity.
    pub bytes: Arc<[u8]>,
}

impl SourceIdentity {
    /// An identity from its version and bytes.
    #[must_use]
    pub fn new(version: u16, bytes: &[u8]) -> Self {
        Self {
            version,
            bytes: Arc::from(bytes),
        }
    }
}

/// What the tasks need per epoch, sent in band by the `EpochStart` frame; offsets, flags and confs
/// stay off the data path (S0 §2.1).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EpochContext {
    /// The epoch.
    pub epoch: EpochId,
    /// `current_timestamp()` / `now()` for every row of the epoch, in microseconds.
    pub batch_timestamp_us: i64,
    /// Epoch-batched / triggered: the epoch's two values (S0 §2.6); continuous: the global min known
    /// when the record was written, in both fields.
    pub watermark: WatermarkView,
}

/// Which profile created an epoch's record (S4 §1): informational for replay and `system.*`,
/// never used to decide a cut (a record is replayed as recorded whatever the run's profile, S4 §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ProfileKind {
    /// Records flow at once; the record holds no cut (S0 §2.5).
    Continuous,
    /// A processing-time trigger: epochs cut on a wall-clock grid.
    EpochBatched,
    /// `Once` or `AvailableNow`: epochs up to a target, then the query ends.
    Triggered,
}

/// A source of a query as its checkpoint lists it: in plan order, all of them named or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceEntry {
    /// The id the source got when the checkpoint first saw it.
    pub id: SourceId,
    /// The source's name; `None` when the query runs without source names.
    pub name: Option<String>,
}

/// The record of one epoch, written before the epoch runs (the analogue of Spark's offset log
/// entry, S0 §2.1). Its `context` reaches the tasks in the `EpochStart` frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochRecord {
    /// The per-epoch context the tasks see.
    pub context: EpochContext,
    /// The run's sources in plan order, the same in every record of a run: the next start matches
    /// its plan's sources with the newest record's.
    pub sources: Vec<SourceEntry>,
    /// Epoch-batched / triggered: the cut; continuous: `None` (the cut file is written at `Injected`).
    pub end_offsets: Option<BTreeMap<SourceSplit, SourceOffset>>,
    /// Every split first assigned in this epoch, with its start from the source's
    /// `initial_offset`, asked once: replay, retry and restart read it here, never the source (S2 R2).
    pub start_offsets: BTreeMap<SourceSplit, SourceOffset>,
    /// Optional per static source (S13 part B): the version a stream-static join reads in this epoch.
    pub static_versions: BTreeMap<SourceId, StaticVersion>,
    /// Whether the epoch is checkpointed; every generation obeys it. Always true in
    /// epoch-batched / triggered.
    pub checkpoint: bool,
    /// The confs that must not change on replay; fixed for a run.
    pub conf: BTreeMap<String, String>,
    /// The profile of the run that created the record (S4 §1).
    pub profile: ProfileKind,
    /// The record's identity and what its replay depends on; `None` in a record written before
    /// format version 2.
    pub replay: Option<RecordReplay>,
}

/// An epoch record's own id, and the facts of the run that created it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordReplay {
    /// The record's id, new for every record created.
    pub id: RecordId,
    /// What a replay of the record depends on.
    pub facts: ReplayFacts,
    /// The source task that reads each split of the epoch. A replay gives every split to the same
    /// task: which task a split goes to also depends on when it was found, and a sink task that
    /// committed the epoch skips its rows.
    pub owners: BTreeMap<SourceSplit, TaskId>,
}

/// What the replay of an epoch depends on beside its offsets: a restart that cannot rebuild it
/// writes other rows, or the same rows from other tasks (`P4-kafka-transactions` §3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayFacts {
    /// The hash of everything in the plan that decides which rows a task writes, and in which order.
    pub fingerprint: Arc<str>,
    /// The number of tasks of each stage, in stage order; the sinks' stage is the last.
    pub stages: Vec<u32>,
    /// Every sink of the plan that created the record.
    pub sinks: BTreeMap<SinkId, SinkFacts>,
}

/// How a run wrote one sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkFacts {
    /// The sink's tasks.
    pub parallelism: u32,
    /// Where the sink keeps its marks when it writes exactly once by committing in the task;
    /// `None` for every other sink and delivery.
    pub marks: Option<MarkTarget>,
}

/// Where a transactional sink keeps its progress marks.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MarkTarget {
    /// The cluster's own id, never its address.
    pub cluster: Arc<str>,
    /// The progress topic.
    pub topic: Arc<str>,
}

/// The version of a static (batch) source an epoch reads (S0 §2.1, S2 §5).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StaticVersion {
    /// A table format's version (Delta version, Iceberg snapshot id).
    TableVersion(i64),
    /// A durable reference to the file list the epoch reads.
    Files(DurableRef),
}

/// A durable reference to a checkpoint file, relative to the checkpoint's root.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DurableRef(pub Arc<str>);

impl DurableRef {
    /// A reference from its path under the checkpoint root.
    #[must_use]
    pub fn new(path: &str) -> Self {
        Self(Arc::from(path))
    }

    /// The path under the checkpoint root.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// When a stateful operator asks for an epoch with no new data (S2 R8; Spark's
/// `shouldRunAnotherBatch`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum NoDataEpoch {
    /// Never (stateless operators, a stream-stream join without a state-cleanup predicate).
    #[default]
    Never,
    /// When its input watermark of the new record exceeds the eviction value of the last one
    /// (append/update aggregates, dedup, a join with a state-cleanup predicate, an event-time timeout).
    OnWatermarkAdvance,
    /// After every epoch with no new data (a processing-time timeout).
    Always,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_next_and_overflow() {
        assert_eq!(EpochId::FIRST.next(), Some(EpochId(1)));
        assert_eq!(EpochId(u64::MAX).next(), None);
        assert_eq!(EpochId(7).to_string(), "7");
    }

    #[test]
    fn sink_id_rules() {
        assert_eq!(SinkId::default_single().as_str(), "0");
        assert!(SinkId::parse("orders_v2-eu").is_some());
        assert!(SinkId::parse("").is_none());
        assert!(SinkId::parse("a/b").is_none());
        assert!(SinkId::parse("é").is_none());
        assert!(SinkId::parse(&"a".repeat(64)).is_some());
        assert!(SinkId::parse(&"a".repeat(65)).is_none());
        assert_eq!(
            SinkId::parse("x1").map(|s| s.to_string()),
            Some("x1".to_owned())
        );
    }

    #[test]
    fn query_id_renders_as_uuid() {
        let q = QueryId(0x0123_4567_89ab_cdef_0011_2233_4455_6677);
        assert_eq!(q.to_string(), "01234567-89ab-cdef-0011-223344556677");
    }

    #[test]
    fn offsets_are_keyed_by_source_then_split() {
        let a = SourceSplit {
            source: SourceId(0),
            split: SplitId::new("t-1"),
        };
        let b = SourceSplit {
            source: SourceId(1),
            split: SplitId::new("t-0"),
        };
        let mut m = BTreeMap::new();
        m.insert(b.clone(), SourceOffset::new(1, b"9"));
        m.insert(a.clone(), SourceOffset::new(1, b"5"));
        let keys: Vec<_> = m.keys().cloned().collect();
        assert_eq!(keys, vec![a, b]);
        assert_eq!(SplitId::new("t-1").to_string(), "t-1");
        assert_eq!(SourceId(3).to_string(), "3");
    }

    #[test]
    fn watermark_both_and_record() {
        let ctx = EpochContext {
            epoch: EpochId(2),
            batch_timestamp_us: 10,
            watermark: WatermarkView::both(5),
        };
        assert_eq!(
            ctx.watermark.for_late_events_us,
            ctx.watermark.for_eviction_us
        );
        let r = EpochRecord {
            profile: ProfileKind::EpochBatched,
            context: ctx.clone(),
            sources: vec![SourceEntry {
                id: SourceId(0),
                name: None,
            }],
            end_offsets: None,
            start_offsets: BTreeMap::new(),
            static_versions: BTreeMap::from([
                (SourceId(0), StaticVersion::TableVersion(4)),
                (
                    SourceId(1),
                    StaticVersion::Files(DurableRef::new("static/1/2")),
                ),
            ]),
            checkpoint: true,
            conf: BTreeMap::new(),
            replay: None,
        };
        assert_eq!(r.context, ctx);
        assert_eq!(
            r.static_versions.get(&SourceId(1)),
            Some(&StaticVersion::Files(DurableRef::new("static/1/2")))
        );
        assert_eq!(DurableRef::new("a/b").as_str(), "a/b");
        assert_eq!(NoDataEpoch::default(), NoDataEpoch::Never);
        assert_eq!(SplitId::new("s").as_str(), "s");
    }

    #[test]
    fn a_record_id_reads_back_only_from_its_own_text() {
        let id = RecordId(0x0a);
        assert_eq!(id.to_string(), "0000000000000000000000000000000a");
        assert_eq!(RecordId::parse(&id.to_string()), Some(id));
        for bad in [
            "",
            "a",
            "0000000000000000000000000000000A",
            "+000000000000000000000000000000a",
        ] {
            assert_eq!(RecordId::parse(bad), None, "{bad}");
        }
    }
}
