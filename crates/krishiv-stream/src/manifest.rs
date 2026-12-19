// SPDX-License-Identifier: Apache-2.0
//! The checkpoint manifest of a checkpoint epoch (S0 §5.2): source offsets, state snapshots,
//! watermarks, ended splits, the key-group hash and the sinks' lake-commit groups. Written once,
//! create-if-absent, as `manifests/<e>.json` in the [`checkpoint_file`] form. The JSON uses lists
//! of entries (never maps with encoded keys) and hex for opaque bytes.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_exec::exchange::stream::InputState;
use krishiv_state::{StateNamespace, StateOperatorId, StateSnapshot};
use krishiv_types::stream::{
    EpochId, QueryId, SinkId, SourceId, SourceOffset, SourceSplit, SplitId, WatermarkId,
};
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, WriterId};
use crate::sink::{PreparedTxn, TxnPayload};

/// The manifest format version this build writes; it reads this one and the one before (ADR 0026).
pub const MANIFEST_FORMAT_VERSION: u16 = 1;
/// The oldest manifest format version this build reads.
pub const MANIFEST_MIN_FORMAT_VERSION: u16 = 1;
const KIND: &str = "manifest";

/// The manifest of checkpoint epoch `epoch`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// The query.
    pub query_id: QueryId,
    /// The generation that won the create of this manifest.
    pub generation: u32,
    /// The checkpoint epoch.
    pub epoch: EpochId,
    /// Per split, the offset after the epoch: the restore point in every profile.
    pub source_offsets: BTreeMap<SourceSplit, SourceOffset>,
    /// Per stateful operator, its handles' snapshots.
    pub state: BTreeMap<StateOperatorId, Vec<StateSnapshot>>,
    /// The global value per watermark operator, microseconds.
    pub watermarks: BTreeMap<WatermarkId, i64>,
    /// The global watermark after the epoch, milliseconds (`i64::MIN`: none yet). A start seeds the
    /// global with the max of this and the newest record's eviction value (S2 R7).
    pub global_watermark_ms: i64,
    /// The assigners' per-split values (restore seeds them).
    pub split_watermarks: BTreeMap<SourceSplit, (i64, InputState)>,
    /// Splits that reached `End`, per source (kept for the life of the checkpoint).
    pub ended_splits: BTreeMap<SourceId, Vec<SplitId>>,
    /// The `H_kg` version of the state's key groups; another version refuses to restore.
    pub key_group_hash: u32,
    /// The number of key groups.
    pub key_groups: u32,
    /// The number of key-group ranges (tasks; `spark.sql.shuffle.partitions`, S0 §4).
    pub key_group_ranges: u32,
    /// Diagnostic: per source, the manifest epoch a destructive `committed` last ran with.
    pub cleaned_through: BTreeMap<SourceId, EpochId>,
    /// `recover` keeps staged data of a generation `<= .0` at an epoch `<= .1` (S0 §5.4 step 3a).
    pub staged_cleanup_floor: Option<(u32, EpochId)>,
    /// Per sink the checkpoint knows (removed ones too).
    pub sinks: BTreeMap<SinkId, SinkManifest>,
}

/// One sink's part of a [`Manifest`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SinkManifest {
    /// The newest group whose mark the sink has on the table.
    pub committed_through: Option<EpochId>,
    /// Closed groups not yet known committed, increasing `c`.
    pub groups: Vec<SinkGroup>,
    /// Txns prepared since the last closed group.
    pub open: Vec<PreparedTxn>,
    /// Not in the current plan (kept for ever).
    pub removed: bool,
}

/// A closed lake-commit group: one commit per sink.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SinkGroup {
    /// The group's lake-commit epoch.
    pub c: EpochId,
    /// The txns of the checkpoint epochs in `(previous c, c]`.
    pub txns: Vec<PreparedTxn>,
}

impl Manifest {
    /// The manifest's path under the checkpoint root.
    #[must_use]
    pub fn path(epoch: EpochId) -> String {
        format!("manifests/{}.json", epoch.0)
    }

    /// The path of the epoch record this manifest belongs to.
    #[must_use]
    pub fn epoch_record_ref(&self) -> String {
        format!("epochs/{}.json", self.epoch.0)
    }

    /// The file's bytes, at [`MANIFEST_FORMAT_VERSION`], written by the generation's `writer`.
    ///
    /// # Errors
    /// When a sink lists an at-least-once txn (`TxnPayload::None` never goes into a manifest).
    pub fn encode(&self, writer: WriterId) -> Result<Vec<u8>, CheckpointFileError> {
        let json = wire::ManifestJson::from_manifest(self).map_err(|message| {
            CheckpointFileError::Body {
                kind: KIND,
                message,
            }
        })?;
        checkpoint_file::encode(KIND, MANIFEST_FORMAT_VERSION, writer, &json)
    }

    /// Reads a manifest file.
    ///
    /// # Errors
    /// [`CheckpointFileError`] for an unreadable version, a torn or corrupt file, or a body that
    /// is not a valid manifest.
    pub fn decode(bytes: &[u8]) -> Result<Self, CheckpointFileError> {
        let file: checkpoint_file::Decoded<wire::ManifestJson> = checkpoint_file::decode(
            KIND,
            MANIFEST_MIN_FORMAT_VERSION..=MANIFEST_FORMAT_VERSION,
            bytes,
        )?;
        file.body
            .into_manifest()
            .map_err(|message| CheckpointFileError::Body {
                kind: KIND,
                message,
            })
    }
}

/// The JSON form. Kept apart from the domain types so they stay free of serde and the format
/// changes only here.
mod wire {
    use super::*;

    type Parse<T> = Result<T, String>;

    /// The entries of the list `what` as a map; a repeated key is an error
    /// (a map collect would keep the last silently).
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
    pub(super) struct ManifestJson {
        query_id: String,
        generation: u32,
        epoch: u64,
        epoch_record_ref: String,
        source_offsets: Vec<SplitOffsetJson>,
        state: Vec<OperatorStateJson>,
        watermarks: Vec<WatermarkJson>,
        global_watermark_ms: i64,
        split_watermarks: Vec<SplitWatermarkJson>,
        ended_splits: Vec<EndedJson>,
        key_group_hash: u32,
        key_groups: u32,
        key_group_ranges: u32,
        cleaned_through: Vec<CleanedJson>,
        staged_cleanup_floor: Option<FloorJson>,
        sinks: Vec<SinkJson>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SplitOffsetJson {
        source: u32,
        split: String,
        offset: OffsetJson,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct OffsetJson {
        version: u16,
        bytes: String,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct OperatorStateJson {
        operator: u32,
        snapshots: Vec<SnapshotJson>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SnapshotJson {
        query_id: String,
        operator: u32,
        name: String,
        groups_start: u32,
        groups_end: u32,
        backend: String,
        format_version: u16,
        handle: String,
        checksum: u32,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct WatermarkJson {
        id: u32,
        value_us: i64,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SplitWatermarkJson {
        source: u32,
        split: String,
        value_us: i64,
        state: InputStateJson,
    }

    #[derive(Serialize, Deserialize, Clone, Copy)]
    #[serde(rename_all = "snake_case")]
    enum InputStateJson {
        Active,
        Paused,
        Idle,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct EndedJson {
        source: u32,
        splits: Vec<String>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CleanedJson {
        source: u32,
        epoch: u64,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FloorJson {
        generation: u32,
        epoch: u64,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SinkJson {
        sink_id: String,
        committed_through: Option<u64>,
        groups: Vec<GroupJson>,
        open: Vec<TxnJson>,
        removed: bool,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct GroupJson {
        c: u64,
        txns: Vec<TxnJson>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TxnJson {
        sink_id: String,
        epoch: u64,
        generation: u32,
        format_version: u8,
        has_file_actions: bool,
        payload: PayloadJson,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", deny_unknown_fields)]
    enum PayloadJson {
        Inline(String),
        Staged(String),
    }

    fn hex(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        bytes
            .iter()
            .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
                let _ = write!(s, "{b:02x}");
                s
            })
    }

    fn unhex(s: &str) -> Parse<Arc<[u8]>> {
        if !s.len().is_multiple_of(2) {
            return Err(format!("odd-length hex {s:?}"));
        }
        (0..s.len())
            .step_by(2)
            .map(|i| {
                s.get(i..i + 2)
                    .and_then(|d| u8::from_str_radix(d, 16).ok())
                    .ok_or_else(|| format!("bad hex {s:?}"))
            })
            .collect()
    }

    fn query_id(s: &str) -> Parse<QueryId> {
        let digits: String = s.chars().filter(|&c| c != '-').collect();
        if digits.len() != 32 {
            return Err(format!("bad query id {s:?}"));
        }
        u128::from_str_radix(&digits, 16)
            .map(QueryId)
            .map_err(|_| format!("bad query id {s:?}"))
    }

    fn sink_id(s: &str) -> Parse<SinkId> {
        SinkId::parse(s).ok_or_else(|| format!("bad sink id {s:?}"))
    }

    fn source_split(source: u32, split: &str) -> SourceSplit {
        SourceSplit {
            source: SourceId(source),
            split: SplitId::new(split),
        }
    }

    impl From<&StateSnapshot> for SnapshotJson {
        fn from(s: &StateSnapshot) -> Self {
            Self {
                query_id: s.namespace.query.to_string(),
                operator: s.namespace.operator.0,
                name: s.namespace.name.to_string(),
                groups_start: s.groups.start,
                groups_end: s.groups.end,
                backend: s.backend.to_string(),
                format_version: s.format_version,
                handle: hex(&s.handle),
                checksum: s.checksum,
            }
        }
    }

    impl SnapshotJson {
        fn into_snapshot(self) -> Parse<StateSnapshot> {
            let groups = krishiv_state::KeyGroup::range(self.groups_start, self.groups_end)
                .ok_or_else(|| {
                    format!(
                        "bad key-group range {}..{}",
                        self.groups_start, self.groups_end
                    )
                })?;
            Ok(StateSnapshot {
                namespace: StateNamespace {
                    query: query_id(&self.query_id)?,
                    operator: StateOperatorId(self.operator),
                    name: Arc::from(self.name),
                },
                groups,
                backend: Arc::from(self.backend),
                format_version: self.format_version,
                handle: unhex(&self.handle)?,
                checksum: self.checksum,
            })
        }
    }

    impl TxnJson {
        /// `TxnPayload::None` (at-least-once) never goes into a manifest (S0 §6.2).
        fn from_txn(t: &PreparedTxn) -> Parse<Self> {
            let payload = match &t.payload {
                TxnPayload::None => {
                    return Err(format!(
                        "at-least-once txn of sink {} epoch {} in a manifest",
                        t.sink_id, t.epoch
                    ));
                }
                TxnPayload::Inline(b) => PayloadJson::Inline(hex(b)),
                TxnPayload::Staged(p) => PayloadJson::Staged(p.to_string()),
            };
            Ok(Self {
                sink_id: t.sink_id.as_str().to_owned(),
                epoch: t.epoch.0,
                generation: t.generation,
                format_version: t.format_version,
                has_file_actions: t.has_file_actions,
                payload,
            })
        }

        fn into_txn(self) -> Parse<PreparedTxn> {
            Ok(PreparedTxn {
                sink_id: sink_id(&self.sink_id)?,
                epoch: EpochId(self.epoch),
                generation: self.generation,
                format_version: self.format_version,
                has_file_actions: self.has_file_actions,
                payload: match self.payload {
                    PayloadJson::Inline(h) => TxnPayload::Inline(unhex(&h)?),
                    PayloadJson::Staged(p) => TxnPayload::Staged(Arc::from(p)),
                },
            })
        }
    }

    fn txns(list: Vec<TxnJson>) -> Parse<Vec<PreparedTxn>> {
        list.into_iter().map(TxnJson::into_txn).collect()
    }

    impl ManifestJson {
        pub(super) fn from_manifest(m: &Manifest) -> Parse<Self> {
            let txns = |list: &[PreparedTxn]| -> Parse<Vec<TxnJson>> {
                list.iter().map(TxnJson::from_txn).collect()
            };
            let mut sinks = Vec::with_capacity(m.sinks.len());
            for (id, s) in &m.sinks {
                let mut groups = Vec::with_capacity(s.groups.len());
                for g in &s.groups {
                    groups.push(GroupJson {
                        c: g.c.0,
                        txns: txns(&g.txns)?,
                    });
                }
                sinks.push(SinkJson {
                    sink_id: id.as_str().to_owned(),
                    committed_through: s.committed_through.map(|e| e.0),
                    groups,
                    open: txns(&s.open)?,
                    removed: s.removed,
                });
            }
            Ok(Self {
                query_id: m.query_id.to_string(),
                generation: m.generation,
                epoch: m.epoch.0,
                epoch_record_ref: m.epoch_record_ref(),
                source_offsets: m
                    .source_offsets
                    .iter()
                    .map(|(s, o)| SplitOffsetJson {
                        source: s.source.0,
                        split: s.split.as_str().to_owned(),
                        offset: OffsetJson {
                            version: o.version,
                            bytes: hex(&o.bytes),
                        },
                    })
                    .collect(),
                state: m
                    .state
                    .iter()
                    .map(|(op, snaps)| OperatorStateJson {
                        operator: op.0,
                        snapshots: snaps.iter().map(SnapshotJson::from).collect(),
                    })
                    .collect(),
                watermarks: m
                    .watermarks
                    .iter()
                    .map(|(id, v)| WatermarkJson {
                        id: id.0,
                        value_us: *v,
                    })
                    .collect(),
                global_watermark_ms: m.global_watermark_ms,
                split_watermarks: m
                    .split_watermarks
                    .iter()
                    .map(|(s, (v, state))| SplitWatermarkJson {
                        source: s.source.0,
                        split: s.split.as_str().to_owned(),
                        value_us: *v,
                        state: match state {
                            InputState::Active => InputStateJson::Active,
                            InputState::Paused => InputStateJson::Paused,
                            InputState::Idle => InputStateJson::Idle,
                        },
                    })
                    .collect(),
                ended_splits: m
                    .ended_splits
                    .iter()
                    .map(|(source, splits)| EndedJson {
                        source: source.0,
                        splits: splits.iter().map(|s| s.as_str().to_owned()).collect(),
                    })
                    .collect(),
                key_group_hash: m.key_group_hash,
                key_groups: m.key_groups,
                key_group_ranges: m.key_group_ranges,
                cleaned_through: m
                    .cleaned_through
                    .iter()
                    .map(|(s, e)| CleanedJson {
                        source: s.0,
                        epoch: e.0,
                    })
                    .collect(),
                staged_cleanup_floor: m.staged_cleanup_floor.map(|(g, e)| FloorJson {
                    generation: g,
                    epoch: e.0,
                }),
                sinks,
            })
        }

        #[cfg(test)]
        pub(super) fn set_epoch_record_ref(&mut self, r: &str) {
            r.clone_into(&mut self.epoch_record_ref);
        }

        pub(super) fn into_manifest(self) -> Parse<Manifest> {
            let epoch = EpochId(self.epoch);
            let expected_ref = format!("epochs/{}.json", epoch.0);
            if self.epoch_record_ref != expected_ref {
                return Err(format!(
                    "epoch_record_ref {:?} is not {expected_ref:?}",
                    self.epoch_record_ref
                ));
            }
            let state = unique(
                "state",
                self.state.into_iter().map(|op| {
                    let snaps = op
                        .snapshots
                        .into_iter()
                        .map(SnapshotJson::into_snapshot)
                        .collect::<Parse<Vec<_>>>()?;
                    Ok((StateOperatorId(op.operator), snaps))
                }),
            )?;
            let sinks = unique(
                "sinks",
                self.sinks.into_iter().map(|s| {
                    let groups = s
                        .groups
                        .into_iter()
                        .map(|g| {
                            Ok(SinkGroup {
                                c: EpochId(g.c),
                                txns: txns(g.txns)?,
                            })
                        })
                        .collect::<Parse<Vec<_>>>()?;
                    if let Some(w) = groups.windows(2).find(|w| w[1].c <= w[0].c) {
                        return Err(format!(
                            "sink {}: commit group {} after {} (groups must increase)",
                            s.sink_id, w[1].c.0, w[0].c.0
                        ));
                    }
                    let id = sink_id(&s.sink_id)?;
                    Ok((
                        id,
                        SinkManifest {
                            committed_through: s.committed_through.map(EpochId),
                            groups,
                            open: txns(s.open)?,
                            removed: s.removed,
                        },
                    ))
                }),
            )?;
            Ok(Manifest {
                query_id: query_id(&self.query_id)?,
                generation: self.generation,
                epoch,
                source_offsets: unique(
                    "source_offsets",
                    self.source_offsets.into_iter().map(|e| {
                        Ok((
                            source_split(e.source, &e.split),
                            SourceOffset {
                                version: e.offset.version,
                                bytes: unhex(&e.offset.bytes)?,
                            },
                        ))
                    }),
                )?,
                state,
                watermarks: unique(
                    "watermarks",
                    self.watermarks
                        .into_iter()
                        .map(|w| Ok((WatermarkId(w.id), w.value_us))),
                )?,
                global_watermark_ms: self.global_watermark_ms,
                split_watermarks: unique(
                    "split_watermarks",
                    self.split_watermarks.into_iter().map(|w| {
                        let state = match w.state {
                            InputStateJson::Active => InputState::Active,
                            InputStateJson::Paused => InputState::Paused,
                            InputStateJson::Idle => InputState::Idle,
                        };
                        Ok((source_split(w.source, &w.split), (w.value_us, state)))
                    }),
                )?,
                ended_splits: unique(
                    "ended_splits",
                    self.ended_splits.into_iter().map(|e| {
                        let mut seen = std::collections::BTreeSet::new();
                        if let Some(d) = e.splits.iter().find(|s| !seen.insert(s.as_str())) {
                            return Err(format!(
                                "ended_splits of source {}: duplicate split {d:?}",
                                e.source
                            ));
                        }
                        Ok((
                            SourceId(e.source),
                            e.splits.iter().map(|s| SplitId::new(s)).collect(),
                        ))
                    }),
                )?,
                key_group_hash: self.key_group_hash,
                key_groups: self.key_groups,
                key_group_ranges: self.key_group_ranges,
                cleaned_through: unique(
                    "cleaned_through",
                    self.cleaned_through
                        .into_iter()
                        .map(|c| Ok((SourceId(c.source), EpochId(c.epoch)))),
                )?,
                staged_cleanup_floor: self
                    .staged_cleanup_floor
                    .map(|f| (f.generation, EpochId(f.epoch))),
                sinks,
            })
        }
    }
}

#[cfg(test)]
mod tests;
