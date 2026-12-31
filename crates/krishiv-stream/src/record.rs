// SPDX-License-Identifier: Apache-2.0
//! The epoch record file `epochs/<e>.json` (S0 §2.1, S2 R1, R2) and the continuous cut file
//! `epochs/<e>.cut.json` (S2 R10), both in the [`checkpoint_file`] form and created once
//! (create-if-absent), and the confs a record pins ([`PINNED_SPARK_CONFS`], Spark's
//! `OffsetSeqMetadata.relevantSQLConfs`). The record is the analogue of one Spark offset log entry:
//! `batchWatermarkMs` is the context's eviction value, `batchTimestampMs` its batch timestamp, the
//! per-source offsets its `end_offsets` (S2 T18 checks this against a Spark 4.2.0 run). `sources`
//! lists the run's sources with their ids (design D9), and an offset names one of them. The JSON
//! uses lists of entries and hex for opaque bytes, like the manifest.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::config::{SparkDefault, spark_default};
use krishiv_types::stream::{
    DurableRef, EpochContext, EpochId, EpochRecord, MarkTarget, ProfileKind, RecordId,
    RecordReplay, ReplayFacts, SinkFacts, SinkId, SourceEntry, SourceId, SourceOffset, SourceSplit,
    SplitId, StaticVersion, TaskId, WatermarkView,
};
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, Decoded, RawFile, WriterId, hex, unhex};
use crate::source_ids::check_sources;

/// The record format version this build writes; it reads this one and the one before (ADR 0026).
/// Version 2 added `replay` (the record's id, what its replay depends on and each split's task).
pub const RECORD_FORMAT_VERSION: u16 = 2;
/// The oldest record format version this build reads.
pub const RECORD_MIN_FORMAT_VERSION: u16 = 1;
/// The cut file format version this build writes and reads.
pub const CUT_FORMAT_VERSION: u16 = 1;
const RECORD_KIND: &str = "epoch_record";
const CUT_KIND: &str = "epoch_cut";

/// The Spark confs a record pins for the life of a checkpoint (Spark 4.2.0
/// `OffsetSeqMetadata.relevantSQLConfs`): a start takes them from the newest record, never from the
/// session (S0 §2.1). A key the session's Spark line does not register is left out, as Spark's
/// offset log of that release leaves it out.
pub const PINNED_SPARK_CONFS: [&str; 17] = [
    "spark.sql.dropDuplicates.deterministicKeyOrder.enabled",
    "spark.sql.function.protobufExtensions.enabled",
    "spark.sql.optimizer.pruneFiltersCanPruneStreamingSubplan",
    "spark.sql.shuffle.partitions",
    "spark.sql.streaming.aggregation.stateFormatVersion",
    "spark.sql.streaming.flatMapGroupsWithState.stateFormatVersion",
    "spark.sql.streaming.join.stateFormatVersion",
    "spark.sql.streaming.multipleWatermarkPolicy",
    "spark.sql.streaming.queryEvolution.enableSourceEvolution",
    "spark.sql.streaming.stateStore.compression.codec",
    "spark.sql.streaming.stateStore.encodingFormat",
    "spark.sql.streaming.stateStore.providerClass",
    "spark.sql.streaming.stateStore.rocksdb.formatVersion",
    "spark.sql.streaming.stateStore.rocksdb.mergeOperatorVersion",
    "spark.sql.streaming.stateStore.rowChecksum.enabled",
    "spark.sql.streaming.statefulOperator.alwaysNullableOutput.enabled",
    "spark.sql.streaming.statefulOperator.useStrictDistribution",
];

/// The pinned confs of a new checkpoint: per key of [`PINNED_SPARK_CONFS`] the session's value
/// (`set`), else the default of the Spark release line `line` (`"4.2"`); a key the line does not
/// register, or one with no value, is left out.
#[must_use]
pub fn pinned_conf(line: &str, set: impl Fn(&str) -> Option<String>) -> BTreeMap<String, String> {
    PINNED_SPARK_CONFS
        .iter()
        .filter_map(|&key| {
            let entry = spark_default(line, key)?;
            let value = match set(key) {
                Some(v) => v,
                None => match entry.default {
                    SparkDefault::Value(v) => v.to_owned(),
                    SparkDefault::Fallback(other) => set(other)?,
                    SparkDefault::NoValue | SparkDefault::CoreFallback(..) => return None,
                },
            };
            Some((key.to_owned(), value))
        })
        .collect()
}

/// The path of epoch `epoch`'s record under the checkpoint root.
#[must_use]
pub fn record_path(epoch: EpochId) -> String {
    format!("epochs/{}.json", epoch.0)
}

/// The path of continuous epoch `epoch`'s cut file under the checkpoint root.
#[must_use]
pub fn cut_path(epoch: EpochId) -> String {
    format!("epochs/{}.cut.json", epoch.0)
}

/// What a record's header line says besides its kind, version and writer: a start judges by it
/// which records count and in which order they are replayed, also when the body is damaged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordHeader {
    /// The slot of the log entry of the start that wrote the record.
    pub start_slot: u64,
    /// The record's own id, made when it is written: two records of one epoch are told apart by it.
    pub record_id: String,
    /// The epoch this one follows: the one before it, or a lower one when a start skipped records;
    /// `None` for a query's first epoch.
    pub prev_epoch: Option<EpochId>,
}

impl RecordHeader {
    /// The header of a new record, with a new id.
    #[must_use]
    pub fn new(start_slot: u64, prev_epoch: Option<EpochId>) -> Self {
        Self {
            start_slot,
            record_id: uuid::Uuid::new_v4().simple().to_string(),
            prev_epoch,
        }
    }

    /// Reads the header of `epoch`'s record file; the body is not looked at.
    ///
    /// # Errors
    /// [`CheckpointFileError`] for a damaged header, another kind of file, an unreadable version, or
    /// a header that lacks a field or whose `prev_epoch` is not below `epoch`.
    pub fn decode(epoch: EpochId, bytes: &[u8]) -> Result<Self, CheckpointFileError> {
        let file = RawFile::open(bytes)?;
        file.check(
            RECORD_KIND,
            &(RECORD_MIN_FORMAT_VERSION..=RECORD_FORMAT_VERSION),
        )?;
        let fields: wire::RecordFields = file.fields(RECORD_KIND)?;
        if let Some(prev) = fields.prev_epoch
            && prev >= epoch.0
        {
            return Err(CheckpointFileError::Body {
                kind: RECORD_KIND,
                message: format!("the record of epoch {} follows epoch {prev}", epoch.0),
                written_by: None,
            });
        }
        Ok(Self {
            start_slot: fields.start_slot,
            record_id: fields.record_id,
            prev_epoch: fields.prev_epoch.map(EpochId),
        })
    }
}

/// The record file's bytes, at [`RECORD_FORMAT_VERSION`], written by the generation's `writer`.
///
/// # Errors
/// Only when the file cannot be serialized (a bug).
pub fn encode_record(
    record: &EpochRecord,
    header: &RecordHeader,
    writer: WriterId,
) -> Result<Vec<u8>, CheckpointFileError> {
    checkpoint_file::encode_with(
        RECORD_KIND,
        RECORD_FORMAT_VERSION,
        writer,
        &wire::RecordFields {
            start_slot: header.start_slot,
            record_id: header.record_id.clone(),
            prev_epoch: header.prev_epoch.map(|e| e.0),
        },
        &wire::RecordJson::from_record(record),
    )
}

/// Reads the record file of `epoch` (its path's epoch).
///
/// # Errors
/// [`CheckpointFileError`] for an unreadable version, a torn or corrupt file, or a body that is not
/// a valid record (a repeated split, source, source name or conf key, some sources named and
/// others not, an offset of a source the record does not list, bad hex) or names another epoch.
pub fn decode_record(
    epoch: EpochId,
    bytes: &[u8],
) -> Result<Decoded<EpochRecord>, CheckpointFileError> {
    let (format_version, file_body): (u16, wire::RecordJson) = checkpoint_file::decode(
        RECORD_KIND,
        RECORD_MIN_FORMAT_VERSION..=RECORD_FORMAT_VERSION,
        bytes,
    )?;
    let body = file_body
        .into_record()
        .map_err(|message| CheckpointFileError::Body {
            kind: RECORD_KIND,
            message,
            written_by: None,
        })?;
    if body.context.epoch != epoch {
        return Err(CheckpointFileError::Body {
            kind: RECORD_KIND,
            message: format!(
                "the record of epoch {} names epoch {}",
                epoch.0, body.context.epoch.0
            ),
            written_by: None,
        });
    }
    Ok(Decoded {
        format_version,
        body,
    })
}

/// A continuous epoch's cut (S2 R10): per split, the sources' barrier position, written at
/// `Injected`; a replay of the epoch reads to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochCut {
    /// The epoch.
    pub epoch: EpochId,
    /// Per split, the offset at the epoch's barrier.
    pub positions: BTreeMap<SourceSplit, SourceOffset>,
    /// The splits that reached their end in the epoch; a replay gives them no later unit.
    pub ended: BTreeSet<SourceSplit>,
}

impl EpochCut {
    /// The cut file's bytes, at [`CUT_FORMAT_VERSION`]; `start_slot` is the slot of the log entry
    /// of the start that writes it.
    ///
    /// # Errors
    /// Only when the file cannot be serialized (a bug).
    pub fn encode(
        &self,
        start_slot: u64,
        writer: WriterId,
    ) -> Result<Vec<u8>, CheckpointFileError> {
        let body = wire::CutJson {
            epoch: self.epoch.0,
            positions: wire::offsets_json(&self.positions),
            ended: wire::splits_json(&self.ended),
        };
        let fields = wire::CutFields { start_slot };
        checkpoint_file::encode_with(CUT_KIND, CUT_FORMAT_VERSION, writer, &fields, &body)
    }

    /// The `start_slot` in a cut file's header; the body is not looked at.
    ///
    /// # Errors
    /// [`CheckpointFileError`] for a damaged header, another kind of file, an unreadable version or
    /// a header without the field.
    pub fn decode_start_slot(bytes: &[u8]) -> Result<u64, CheckpointFileError> {
        let file = RawFile::open(bytes)?;
        file.check(CUT_KIND, &(CUT_FORMAT_VERSION..=CUT_FORMAT_VERSION))?;
        let fields: wire::CutFields = file.fields(CUT_KIND)?;
        Ok(fields.start_slot)
    }

    /// Reads the cut file of `epoch` (its path's epoch).
    ///
    /// # Errors
    /// [`CheckpointFileError`] for an unreadable version, a torn or corrupt file, or a bad body
    /// (one naming another epoch too).
    pub fn decode(epoch: EpochId, bytes: &[u8]) -> Result<Decoded<Self>, CheckpointFileError> {
        let (format_version, file_body): (u16, wire::CutJson) =
            checkpoint_file::decode(CUT_KIND, CUT_FORMAT_VERSION..=CUT_FORMAT_VERSION, bytes)?;
        let body_error = |message| CheckpointFileError::Body {
            kind: CUT_KIND,
            message,
            written_by: None,
        };
        if file_body.epoch != epoch.0 {
            return Err(body_error(format!(
                "the cut of epoch {} names epoch {}",
                epoch.0, file_body.epoch
            )));
        }
        let positions = wire::offsets(file_body.positions).map_err(body_error)?;
        let ended = wire::splits(file_body.ended).map_err(body_error)?;
        Ok(Decoded {
            format_version,
            body: Self {
                epoch: EpochId(file_body.epoch),
                positions,
                ended,
            },
        })
    }
}

/// The JSON form; private, so only the types above are the format's API.
mod wire {
    use super::*;

    type Parse<T> = Result<T, String>;

    /// The record's own fields of the header line.
    #[derive(Serialize, Deserialize)]
    pub(super) struct RecordFields {
        pub(super) start_slot: u64,
        pub(super) record_id: String,
        pub(super) prev_epoch: Option<u64>,
    }

    /// The cut's own field of the header line.
    #[derive(Serialize, Deserialize)]
    pub(super) struct CutFields {
        pub(super) start_slot: u64,
    }

    /// The entries as a map; a repeated key is an error.
    fn unique<K: Ord + std::fmt::Debug, V>(
        what: &str,
        entries: impl IntoIterator<Item = Parse<(K, V)>>,
    ) -> Parse<BTreeMap<K, V>> {
        let mut map = BTreeMap::new();
        for entry in entries {
            let (k, v) = entry?;
            if map.contains_key(&k) {
                return Err(format!("{what}: duplicate entry {k:?}"));
            }
            map.insert(k, v);
        }
        Ok(map)
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct RecordJson {
        epoch: u64,
        batch_timestamp_us: i64,
        watermark_for_late_events_us: i64,
        watermark_for_eviction_us: i64,
        #[serde(with = "crate::source_ids::entries")]
        sources: Vec<SourceEntry>,
        end_offsets: Option<Vec<SplitOffsetJson>>,
        start_offsets: Vec<SplitOffsetJson>,
        static_versions: Vec<StaticJson>,
        checkpoint: bool,
        conf: Vec<ConfJson>,
        profile: ProfileJson,
        /// Absent in version 1.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replay: Option<ReplayJson>,
    }

    /// The record's [`RecordReplay`], flat.
    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct ReplayJson {
        id: String,
        fingerprint: String,
        stages: Vec<u32>,
        sinks: Vec<SinkFactsJson>,
        owners: Vec<OwnerJson>,
    }

    /// The source task that reads one split.
    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct OwnerJson {
        source: u32,
        split: String,
        fragment: u32,
        partition: u32,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SinkFactsJson {
        sink: String,
        parallelism: u32,
        marks: Option<MarkTargetJson>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct MarkTargetJson {
        cluster: String,
        topic: String,
    }

    impl ReplayJson {
        fn from_replay(r: &RecordReplay) -> Self {
            Self {
                id: r.id.to_string(),
                fingerprint: r.facts.fingerprint.to_string(),
                stages: r.facts.stages.clone(),
                sinks: r
                    .facts
                    .sinks
                    .iter()
                    .map(|(sink, f)| SinkFactsJson {
                        sink: sink.as_str().to_owned(),
                        parallelism: f.parallelism,
                        marks: f.marks.as_ref().map(|m| MarkTargetJson {
                            cluster: m.cluster.to_string(),
                            topic: m.topic.to_string(),
                        }),
                    })
                    .collect(),
                owners: r
                    .owners
                    .iter()
                    .map(|(s, t)| OwnerJson {
                        source: s.source.0,
                        split: s.split.as_str().to_owned(),
                        fragment: t.fragment,
                        partition: t.partition,
                    })
                    .collect(),
            }
        }

        fn into_replay(self) -> Parse<RecordReplay> {
            Ok(RecordReplay {
                id: RecordId::parse(&self.id)
                    .ok_or_else(|| format!("replay: {:?} is not a record id", self.id))?,
                facts: ReplayFacts {
                    fingerprint: self.fingerprint.into(),
                    stages: self.stages,
                    sinks: unique(
                        "sinks",
                        self.sinks.into_iter().map(|s| {
                            let sink = SinkId::parse(&s.sink)
                                .ok_or_else(|| format!("sinks: {:?} is not a sink id", s.sink))?;
                            let marks = s.marks.map(|m| MarkTarget {
                                cluster: m.cluster.into(),
                                topic: m.topic.into(),
                            });
                            Ok((
                                sink,
                                SinkFacts {
                                    parallelism: s.parallelism,
                                    marks,
                                },
                            ))
                        }),
                    )?,
                },
                owners: unique(
                    "owners",
                    self.owners.into_iter().map(|o| {
                        Ok((
                            SourceSplit {
                                source: SourceId(o.source),
                                split: SplitId::new(&o.split),
                            },
                            TaskId {
                                fragment: o.fragment,
                                partition: o.partition,
                            },
                        ))
                    }),
                )?,
            })
        }
    }

    /// The record's [`ProfileKind`] (S4 §1).
    #[derive(Serialize, Deserialize, Clone, Copy)]
    #[serde(rename_all = "snake_case")]
    pub(super) enum ProfileJson {
        Continuous,
        EpochBatched,
        Triggered,
    }

    impl From<ProfileKind> for ProfileJson {
        fn from(p: ProfileKind) -> Self {
            match p {
                ProfileKind::Continuous => Self::Continuous,
                ProfileKind::EpochBatched => Self::EpochBatched,
                ProfileKind::Triggered => Self::Triggered,
            }
        }
    }

    impl From<ProfileJson> for ProfileKind {
        fn from(p: ProfileJson) -> Self {
            match p {
                ProfileJson::Continuous => Self::Continuous,
                ProfileJson::EpochBatched => Self::EpochBatched,
                ProfileJson::Triggered => Self::Triggered,
            }
        }
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct CutJson {
        pub(super) epoch: u64,
        pub(super) positions: Vec<SplitOffsetJson>,
        pub(super) ended: Vec<SplitJson>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct SplitJson {
        source: u32,
        split: String,
    }

    pub(super) fn splits_json(set: &BTreeSet<SourceSplit>) -> Vec<SplitJson> {
        set.iter()
            .map(|s| SplitJson {
                source: s.source.0,
                split: s.split.as_str().to_owned(),
            })
            .collect()
    }

    /// The splits as a set; a repeated split is an error.
    pub(super) fn splits(list: Vec<SplitJson>) -> Parse<BTreeSet<SourceSplit>> {
        let mut set = BTreeSet::new();
        for e in list {
            let split = SourceSplit {
                source: SourceId(e.source),
                split: SplitId::new(&e.split),
            };
            if !set.insert(split.clone()) {
                return Err(format!("ended: duplicate entry {split:?}"));
            }
        }
        Ok(set)
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct SplitOffsetJson {
        source: u32,
        split: String,
        version: u16,
        bytes: String,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StaticJson {
        source: u32,
        version: VersionJson,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", deny_unknown_fields)]
    enum VersionJson {
        TableVersion(i64),
        Files(String),
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ConfJson {
        key: String,
        value: String,
    }

    pub(super) fn offsets_json(map: &BTreeMap<SourceSplit, SourceOffset>) -> Vec<SplitOffsetJson> {
        map.iter()
            .map(|(s, o)| SplitOffsetJson {
                source: s.source.0,
                split: s.split.as_str().to_owned(),
                version: o.version,
                bytes: hex(&o.bytes),
            })
            .collect()
    }

    pub(super) fn offsets(
        list: Vec<SplitOffsetJson>,
    ) -> Parse<BTreeMap<SourceSplit, SourceOffset>> {
        unique(
            "offsets",
            list.into_iter().map(|e| {
                Ok((
                    SourceSplit {
                        source: SourceId(e.source),
                        split: SplitId::new(&e.split),
                    },
                    SourceOffset {
                        version: e.version,
                        bytes: unhex(&e.bytes)?,
                    },
                ))
            }),
        )
    }

    impl RecordJson {
        pub(super) fn from_record(r: &EpochRecord) -> Self {
            Self {
                epoch: r.context.epoch.0,
                batch_timestamp_us: r.context.batch_timestamp_us,
                watermark_for_late_events_us: r.context.watermark.for_late_events_us,
                watermark_for_eviction_us: r.context.watermark.for_eviction_us,
                sources: r.sources.clone(),
                end_offsets: r.end_offsets.as_ref().map(offsets_json),
                start_offsets: offsets_json(&r.start_offsets),
                static_versions: r
                    .static_versions
                    .iter()
                    .map(|(s, v)| StaticJson {
                        source: s.0,
                        version: match v {
                            StaticVersion::TableVersion(n) => VersionJson::TableVersion(*n),
                            StaticVersion::Files(f) => VersionJson::Files(f.as_str().to_owned()),
                        },
                    })
                    .collect(),
                checkpoint: r.checkpoint,
                profile: r.profile.into(),
                replay: r.replay.as_ref().map(ReplayJson::from_replay),
                conf: r
                    .conf
                    .iter()
                    .map(|(key, value)| ConfJson {
                        key: key.clone(),
                        value: value.clone(),
                    })
                    .collect(),
            }
        }

        pub(super) fn into_record(self) -> Parse<EpochRecord> {
            check_sources(&self.sources, None)?;
            let end_offsets = self.end_offsets.map(offsets).transpose()?;
            let start_offsets = offsets(self.start_offsets)?;
            let listed: BTreeSet<SourceId> = self.sources.iter().map(|s| s.id).collect();
            if let Some(split) = end_offsets
                .iter()
                .flatten()
                .chain(&start_offsets)
                .map(|(split, _)| split)
                .find(|split| !listed.contains(&split.source))
            {
                return Err(format!(
                    "an offset has source id {}, which `sources` does not list",
                    split.source
                ));
            }
            Ok(EpochRecord {
                context: EpochContext {
                    epoch: EpochId(self.epoch),
                    batch_timestamp_us: self.batch_timestamp_us,
                    watermark: WatermarkView {
                        for_late_events_us: self.watermark_for_late_events_us,
                        for_eviction_us: self.watermark_for_eviction_us,
                    },
                },
                sources: self.sources,
                end_offsets,
                start_offsets,
                static_versions: unique(
                    "static_versions",
                    self.static_versions.into_iter().map(|s| {
                        let version = match s.version {
                            VersionJson::TableVersion(n) => StaticVersion::TableVersion(n),
                            VersionJson::Files(f) => StaticVersion::Files(DurableRef::new(&f)),
                        };
                        Ok((SourceId(s.source), version))
                    }),
                )?,
                checkpoint: self.checkpoint,
                profile: self.profile.into(),
                replay: self.replay.map(ReplayJson::into_replay).transpose()?,
                conf: unique("conf", self.conf.into_iter().map(|c| Ok((c.key, c.value))))?,
            })
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
