// SPDX-License-Identifier: Apache-2.0
//! The checkpoint manifest of a checkpoint epoch (S0 §5.2): source offsets, state snapshots,
//! watermarks, ended splits, the key-group hash and the sinks' lake-commit groups. Written once,
//! create-if-absent, as the body of a checkpoint entry of the log ([`crate::log_entry`]). The JSON uses lists
//! of entries (never maps with encoded keys) and hex for opaque bytes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_exec::exchange::stream::InputState;
use krishiv_plan_codec::ReaderFeatures;
use krishiv_state::{StateNamespace, StateOperatorId, StateSlot, StateSnapshot, ValueSchemaId};
use krishiv_types::stream::{
    EpochId, QueryId, SinkId, SourceId, SourceIdentity, SourceOffset, SourceSplit, SplitId,
    WatermarkId,
};
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, RawFile, WriterId, WrittenBy};
use crate::data_loss::SourceLoss;
use crate::plan_check::{
    OperatorDescriptor, OperatorKind, StateSchemas, StoredOperator, check_names,
};
use crate::propagate::StatefulOpId;
use crate::sink::{PreparedTxn, TxnPayload};
use crate::state_layout::{STATE_SLOTS, StatePlace};
use crate::ttl::{StateTtl, TtlClock};

/// The plan feature of a checkpoint whose state was ever written with a TTL (S14). It is a
/// feature of the checkpoint and not of a plan, so the plan codec does not know it. A build
/// without state TTL refuses the checkpoint: at the operators' unknown `ttl` field while one has
/// a TTL, else by this id.
pub const STATE_TTL_FEATURE: &str = "state-ttl";

/// The ids of `features` this build lacks: neither `reader` has them nor the checkpoint format.
pub(crate) fn missing_features<'a>(
    reader: &ReaderFeatures,
    features: impl IntoIterator<Item = &'a str>,
) -> Vec<String> {
    reader.missing(features.into_iter().filter(|f| *f != STATE_TTL_FEATURE))
}

/// The manifest format version this build writes; it reads this one and the one before (ADR 0026).
pub const MANIFEST_FORMAT_VERSION: u16 = 2;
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
    /// Per stateful operator, its handles' snapshots: one per key-group range, for all its states.
    pub state: BTreeMap<StateOperatorId, Vec<StateSnapshot>>,
    /// The global value per watermark operator, microseconds.
    pub watermarks: BTreeMap<WatermarkId, i64>,
    /// The assigners' per-split values (restore seeds them).
    pub split_watermarks: BTreeMap<SourceSplit, (i64, InputState)>,
    /// Splits that reached `End`, per source (kept for the life of the checkpoint).
    pub ended_splits: BTreeMap<SourceId, Vec<SplitId>>,
    /// The `H_kg` version of the state's key groups, the highest among the pipeline's stateful
    /// operators; a pipeline that needs another version refuses to restore.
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
    /// The plan's stateful operators by id, with their schemas (design D1, D2); a restart checks
    /// its plan against them before any state is read. Ordinals are `0..len`, each once.
    pub operators: BTreeMap<StateOperatorId, StoredOperator>,
    /// The id the next new operator gets; ids are never reused, so every id in `operators` is
    /// below it. Every id in `state` is one of `operators` (decode checks both).
    pub next_operator_id: u32,
    /// The slot the next new state gets, at most [`STATE_SLOTS`]; slots are never reused, so every
    /// slot in `operators` is below it. A restart from an older manifest takes it back too, which
    /// is safe: the slots given since are in no state that manifest names.
    pub next_state_slot: u32,
    /// The version of the build that wrote this manifest (`ENGINE_VERSION`); named in a refusal.
    pub engine_version: String,
    /// The ADR 0040 plan features the query's plan uses (E22). A build that lacks one refuses to
    /// restore, under both `onCorruptCheckpoint` values (design D5). Unknown ids are kept, so the
    /// refusal can name them.
    pub plan_features: BTreeSet<String>,
    /// Late input rows per operator from the query's start through this epoch. Empty when none
    /// were dropped, and in a manifest written before the field.
    pub late_rows: BTreeMap<StatefulOpId, u64>,
    /// Input rows whose event time was too far ahead of the clock, per watermark, from the
    /// query's start through this epoch. Empty when none were seen, and in a manifest written
    /// before the field.
    pub future_rows: BTreeMap<WatermarkId, u64>,
    /// Records left out (`onBadRecord=skip|dead_letter`) from the query's start through this
    /// epoch. Zero in a manifest written before the field.
    pub bad_records: u64,
    /// What each split lost before the query read it, from the query's start through this epoch
    /// (`failOnDataLoss` off). Empty when nothing was, and in a manifest written before the field.
    pub source_loss: BTreeMap<SourceSplit, SourceLoss>,
    /// The query's data time once this epoch is committed, in microseconds since the epoch;
    /// `None` when unknown, and in a manifest written before the field.
    pub data_time_us: Option<i64>,
    /// Per source that has one, what it read ([`StreamSource::identity`](crate::source::StreamSource::identity)),
    /// taken with `source_offsets`. A restart refuses another one.
    pub source_identities: BTreeMap<SourceId, SourceIdentity>,
    /// Per split of a source that reports it, the end of what the source held when
    /// `source_offsets` were taken; compared at a restart when there is no identity.
    pub high_water: BTreeMap<SourceSplit, SourceOffset>,
    /// The release limit, as the lowest epoch that is kept: state only checkpoints below it name
    /// may be gone, everything from it on is there. Nothing is removed before the limit that
    /// allows it stands in a durable checkpoint which another durable one follows. It never falls,
    /// not across restarts either. `None` in a manifest written before the field.
    pub kept_from: Option<EpochId>,
}

/// The version of this build, written into every manifest it creates.
pub const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");

impl Manifest {
    /// The plan features of this manifest that `reader` does not implement, sorted (E22).
    #[must_use]
    pub fn missing_plan_features(&self, reader: &ReaderFeatures) -> Vec<String> {
        missing_features(reader, self.plan_features.iter().map(String::as_str))
    }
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
    /// The path of the epoch record this manifest belongs to.
    #[must_use]
    pub fn epoch_record_ref(&self) -> String {
        format!("epochs/{}.json", self.epoch.0)
    }

    /// The file's bytes, at [`MANIFEST_FORMAT_VERSION`], written by `writer` (the generation's
    /// id, S0 §5.1).
    ///
    /// # Errors
    /// When a sink lists an at-least-once txn (`TxnPayload::None` never goes into a manifest).
    pub fn encode(&self, writer: WriterId) -> Result<Vec<u8>, CheckpointFileError> {
        checkpoint_file::encode(KIND, MANIFEST_FORMAT_VERSION, writer, &self.to_body(KIND)?)
    }

    /// The manifest as the JSON body of a file of `kind`.
    ///
    /// # Errors
    /// As [`Self::encode`].
    pub(crate) fn to_body(
        &self,
        kind: &'static str,
    ) -> Result<impl Serialize + use<>, CheckpointFileError> {
        wire::ManifestJson::from_manifest(self).map_err(|message| CheckpointFileError::Body {
            kind,
            message,
            written_by: None,
        })
    }

    /// Reads a manifest file.
    ///
    /// # Errors
    /// [`CheckpointFileError`] for an unreadable version, a torn or corrupt file, or a body that
    /// is not a valid manifest. A body error carries the writer's `engine_version` and
    /// `plan_features` when a lenient pass still reads them (E22: a newer build's plan is refused
    /// by its features, not by the field it added).
    pub fn decode(bytes: &[u8]) -> Result<Self, CheckpointFileError> {
        let file = RawFile::open(bytes)?;
        file.check(
            KIND,
            &(MANIFEST_MIN_FORMAT_VERSION..=MANIFEST_FORMAT_VERSION),
        )?;
        Self::from_body(KIND, file.body(KIND)?)
    }

    /// Reads the intact body of a file of `kind`.
    ///
    /// # Errors
    /// [`CheckpointFileError::Body`], with what a lenient pass reads as in [`Self::decode`].
    pub(crate) fn from_body(kind: &'static str, body: &[u8]) -> Result<Self, CheckpointFileError> {
        checkpoint_file::parse::<wire::ManifestJson>(kind, body)
            .map_err(|e| match e {
                CheckpointFileError::Body { message, .. } => message,
                e => e.to_string(),
            })
            .and_then(wire::ManifestJson::into_manifest)
            .map_err(|message| CheckpointFileError::Body {
                kind,
                message,
                written_by: checkpoint_file::parse::<wire::WrittenByJson>(kind, body)
                    .ok()
                    .map(|w| {
                        Box::new(WrittenBy {
                            engine_version: w.engine_version,
                            plan_features: w.plan_features,
                        })
                    }),
            })
    }
}

/// The JSON form. Kept apart from the domain types so they stay free of serde and the format
/// changes only here.
mod wire {
    use super::*;
    use krishiv_types::{DataType, StructField, StructType};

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

    /// The two fields of a manifest body that name its writer, read leniently (no other field
    /// is looked at) when the strict decode fails.
    #[derive(Deserialize)]
    pub(super) struct WrittenByJson {
        pub(super) engine_version: String,
        pub(super) plan_features: Vec<String>,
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
        split_watermarks: Vec<SplitWatermarkJson>,
        ended_splits: Vec<EndedJson>,
        key_group_hash: u32,
        key_groups: u32,
        key_group_ranges: u32,
        cleaned_through: Vec<CleanedJson>,
        staged_cleanup_floor: Option<FloorJson>,
        sinks: Vec<SinkJson>,
        operators: Vec<OperatorJson>,
        next_operator_id: u32,
        next_state_slot: u32,
        engine_version: String,
        /// Sorted and unique (ADR 0040).
        plan_features: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        late_rows: Vec<LateRowsJson>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        future_rows: Vec<FutureRowsJson>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bad_records: Option<u64>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source_loss: Vec<SourceLossJson>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data_time_us: Option<i64>,
        /// Absent when no source has one.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        source_identities: Vec<IdentityJson>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        high_water: Vec<SplitOffsetJson>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kept_from: Option<u64>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct IdentityJson {
        source: u32,
        version: u16,
        /// Hex.
        bytes: String,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LateRowsJson {
        operator: u32,
        rows: u64,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct FutureRowsJson {
        watermark: u32,
        rows: u64,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct SourceLossJson {
        source: u32,
        split: String,
        gaps: u64,
        missing: u64,
        unknown_gaps: u64,
        last_from: OffsetJson,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct OperatorJson {
        id: u32,
        ordinal: u32,
        kind: String,
        /// Hex: a u64 does not survive every JSON reader as a number.
        lineage: String,
        /// Hex, in the same hash version.
        detail: String,
        lineage_version: u16,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        states: Vec<StateJson>,
        /// Absent without a TTL, so such a manifest reads the same to a build without S14.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl: Option<TtlJson>,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct TtlJson {
        duration_us: i64,
        clock: String,
    }

    /// A schema is Spark's JSON form of its struct type (`DataType.json`), kept as that string so
    /// its keys stay in Spark's order.
    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StateJson {
        name: String,
        slot: u16,
        key_schema: String,
        /// The schemas its values may be in, by the id each value starts with. This version writes
        /// and reads one.
        value_schemas: Vec<ValueSchemaJson>,
        /// The id of the schema new values are written in.
        value_schema_id: u16,
        value_encoding_version: u8,
    }

    #[derive(Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct ValueSchemaJson {
        id: u16,
        schema: String,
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
        groups_start: u32,
        groups_end: u32,
        epoch: u64,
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
                    .filter(|d| d.bytes().all(|b| b.is_ascii_hexdigit()))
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

    fn split_offsets_json(offsets: &BTreeMap<SourceSplit, SourceOffset>) -> Vec<SplitOffsetJson> {
        offsets
            .iter()
            .map(|(s, o)| SplitOffsetJson {
                source: s.source.0,
                split: s.split.as_str().to_owned(),
                offset: OffsetJson {
                    version: o.version,
                    bytes: hex(&o.bytes),
                },
            })
            .collect()
    }

    fn split_offsets(
        what: &str,
        entries: Vec<SplitOffsetJson>,
    ) -> Parse<BTreeMap<SourceSplit, SourceOffset>> {
        unique(
            what,
            entries.into_iter().map(|e| {
                Ok((
                    source_split(e.source, &e.split),
                    SourceOffset {
                        version: e.offset.version,
                        bytes: unhex(&e.offset.bytes)?,
                    },
                ))
            }),
        )
    }

    fn schema_json(fields: &[StructField]) -> Parse<String> {
        Ok(DataType::Struct(StructType::new(fields.iter().cloned())).json())
    }

    fn schema_fields(v: &str) -> Parse<Vec<StructField>> {
        match DataType::from_canonical_json(v) {
            Ok(DataType::Struct(s)) => Ok(s.fields().to_vec()),
            Ok(other) => Err(format!("schema {} is not a struct", other.json())),
            Err(e) => Err(format!("schema {v:?}: {e}")),
        }
    }

    impl OperatorJson {
        fn from_operator(id: StateOperatorId, op: &StoredOperator) -> Parse<Self> {
            let d = &op.descriptor;
            Ok(Self {
                id: id.0,
                ordinal: op.ordinal,
                kind: d.kind.spark_name().to_owned(),
                lineage: format!("{:016x}", d.lineage),
                detail: format!("{:016x}", d.detail),
                lineage_version: op.lineage_version,
                name: d.name.clone(),
                states: d
                    .states
                    .iter()
                    .map(|(name, s)| {
                        let place = op.places.get(name).ok_or_else(|| {
                            format!("operator {} has no place for state {name:?}", id.0)
                        })?;
                        Ok(StateJson {
                            name: name.clone(),
                            slot: place.slot.0,
                            key_schema: schema_json(&s.key)?,
                            value_schemas: vec![ValueSchemaJson {
                                id: place.value_schema.0,
                                schema: schema_json(&s.value)?,
                            }],
                            value_schema_id: place.value_schema.0,
                            value_encoding_version: s.value_encoding_version,
                        })
                    })
                    .collect::<Parse<_>>()?,
                ttl: op.ttl.map(|t| TtlJson {
                    duration_us: t.duration_us,
                    clock: t.clock.name().to_owned(),
                }),
            })
        }

        fn into_operator(self) -> Parse<(StateOperatorId, StoredOperator)> {
            let kind = OperatorKind::from_spark_name(&self.kind)
                .ok_or_else(|| format!("unknown operator kind {:?}", self.kind))?;
            let lineage = u64::from_str_radix(&self.lineage, 16)
                .map_err(|_| format!("bad lineage {:?}", self.lineage))?;
            let detail = u64::from_str_radix(&self.detail, 16)
                .map_err(|_| format!("bad detail {:?}", self.detail))?;
            let mut states = BTreeMap::new();
            let mut places = BTreeMap::new();
            for s in self.states {
                let [value] = &s.value_schemas[..] else {
                    return Err(format!(
                        "state {:?} of operator {} has {} value schemas, not 1",
                        s.name,
                        self.id,
                        s.value_schemas.len()
                    ));
                };
                if value.id != s.value_schema_id {
                    return Err(format!(
                        "state {:?} of operator {} is written in value schema {}, which it does not list",
                        s.name, self.id, s.value_schema_id
                    ));
                }
                let schemas = StateSchemas {
                    key: schema_fields(&s.key_schema)?,
                    value: schema_fields(&value.schema)?,
                    value_encoding_version: s.value_encoding_version,
                };
                let place = StatePlace {
                    slot: StateSlot(s.slot),
                    value_schema: ValueSchemaId(s.value_schema_id),
                };
                places.insert(s.name.clone(), place);
                if states.insert(s.name.clone(), schemas).is_some() {
                    return Err(format!(
                        "operator {} lists state {:?} twice",
                        self.id, s.name
                    ));
                }
            }
            let ttl = match self.ttl {
                None => None,
                Some(t) if t.duration_us <= 0 => {
                    return Err(format!(
                        "operator {} has a TTL of {} us",
                        self.id, t.duration_us
                    ));
                }
                Some(t) => Some(StateTtl {
                    duration_us: t.duration_us,
                    clock: TtlClock::from_name(&t.clock)
                        .ok_or_else(|| format!("unknown TTL clock {:?}", t.clock))?,
                }),
            };
            Ok((
                StateOperatorId(self.id),
                StoredOperator {
                    ordinal: self.ordinal,
                    lineage_version: self.lineage_version,
                    descriptor: OperatorDescriptor {
                        kind,
                        lineage,
                        detail,
                        name: self.name,
                        previous: None,
                        states,
                    },
                    places,
                    ttl,
                },
            ))
        }
    }

    /// State names valid and unique; ordinals `0..len` once each; every operator id below `next`.
    fn check_operators(ops: &BTreeMap<StateOperatorId, StoredOperator>, next: u32) -> Parse<()> {
        check_names(ops.values().map(|op| &op.descriptor))?;
        let mut ordinals: Vec<u32> = ops.values().map(|op| op.ordinal).collect();
        ordinals.sort_unstable();
        if ordinals.iter().zip(0u32..).any(|(&o, i)| o != i) {
            return Err(format!(
                "operator ordinals {ordinals:?} are not 0..{}",
                ops.len()
            ));
        }
        if let Some(id) = ops.keys().find(|id| id.0 >= next) {
            return Err(format!(
                "operator id {} is not below next_operator_id {next}",
                id.0
            ));
        }
        Ok(())
    }

    /// Every slot below `next` and used once; `next` itself no more than one past the last slot.
    fn check_slots(ops: &BTreeMap<StateOperatorId, StoredOperator>, next: u32) -> Parse<()> {
        if next > STATE_SLOTS {
            return Err(format!("next_state_slot {next} is over {STATE_SLOTS}"));
        }
        let mut seen = BTreeSet::new();
        for (id, op) in ops {
            for (name, place) in &op.places {
                let slot = place.slot;
                if u32::from(slot.0) >= next {
                    return Err(format!(
                        "slot {slot} of state {name:?} of operator {} is not below next_state_slot {next}",
                        id.0
                    ));
                }
                if !seen.insert(slot) {
                    return Err(format!("two states have slot {slot}"));
                }
            }
        }
        Ok(())
    }

    /// No key group of an operator is in two of its snapshots.
    fn check_ranges(id: StateOperatorId, snapshots: &[StateSnapshot]) -> Parse<()> {
        let mut ranges: Vec<_> = snapshots
            .iter()
            .map(|s| (s.groups.start, s.groups.end))
            .collect();
        ranges.sort_unstable();
        match ranges.windows(2).find(|w| matches!(w, [a, b] if b.0 < a.1)) {
            Some(w) => Err(format!("snapshots of operator {} overlap: {w:?}", id.0)),
            None => Ok(()),
        }
    }

    /// No snapshot is newer than the checkpoint; one of an idle range is older.
    fn check_epochs(id: StateOperatorId, snapshots: &[StateSnapshot], epoch: EpochId) -> Parse<()> {
        match snapshots.iter().find(|s| s.epoch > epoch) {
            Some(s) => Err(format!(
                "a snapshot of operator {} has epoch {}, after the checkpoint's epoch {}",
                id.0, s.epoch.0, epoch.0
            )),
            None => Ok(()),
        }
    }

    impl From<&StateSnapshot> for SnapshotJson {
        fn from(s: &StateSnapshot) -> Self {
            Self {
                query_id: s.namespace.query.to_string(),
                operator: s.namespace.operator.0,
                groups_start: s.groups.start,
                groups_end: s.groups.end,
                epoch: s.epoch.0,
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
                },
                groups,
                epoch: EpochId(self.epoch),
                backend: Arc::from(self.backend),
                format_version: self.format_version,
                handle: unhex(&self.handle)?,
                checksum: self.checksum,
                stored_bytes: None,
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

    /// Both directions check this, so that no build writes a manifest it cannot read back.
    fn check_ttl_feature<'a>(
        operators: &BTreeMap<StateOperatorId, StoredOperator>,
        mut features: impl Iterator<Item = &'a String>,
    ) -> Parse<()> {
        if operators.values().any(|op| op.ttl.is_some())
            && !features.any(|f| f == STATE_TTL_FEATURE)
        {
            return Err(format!(
                "an operator has a TTL without the plan feature {STATE_TTL_FEATURE}"
            ));
        }
        Ok(())
    }

    impl ManifestJson {
        pub(super) fn from_manifest(m: &Manifest) -> Parse<Self> {
            check_ttl_feature(&m.operators, m.plan_features.iter())?;
            check_names(m.operators.values().map(|op| &op.descriptor))?;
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
                source_offsets: split_offsets_json(&m.source_offsets),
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
                operators: m
                    .operators
                    .iter()
                    .map(|(id, op)| OperatorJson::from_operator(*id, op))
                    .collect::<Parse<_>>()?,
                next_operator_id: m.next_operator_id,
                next_state_slot: m.next_state_slot,
                engine_version: m.engine_version.clone(),
                plan_features: m.plan_features.iter().cloned().collect(),
                late_rows: m
                    .late_rows
                    .iter()
                    .map(|(&operator, &rows)| LateRowsJson { operator, rows })
                    .collect(),
                future_rows: m
                    .future_rows
                    .iter()
                    .map(|(&watermark, &rows)| FutureRowsJson {
                        watermark: watermark.0,
                        rows,
                    })
                    .collect(),
                bad_records: (m.bad_records > 0).then_some(m.bad_records),
                source_loss: m
                    .source_loss
                    .iter()
                    .map(|(s, loss)| SourceLossJson {
                        source: s.source.0,
                        split: s.split.as_str().to_owned(),
                        gaps: loss.gaps,
                        missing: loss.missing,
                        unknown_gaps: loss.unknown_gaps,
                        last_from: OffsetJson {
                            version: loss.last_from.version,
                            bytes: hex(&loss.last_from.bytes),
                        },
                    })
                    .collect(),
                data_time_us: m.data_time_us,
                source_identities: m
                    .source_identities
                    .iter()
                    .map(|(source, identity)| IdentityJson {
                        source: source.0,
                        version: identity.version,
                        bytes: hex(&identity.bytes),
                    })
                    .collect(),
                high_water: split_offsets_json(&m.high_water),
                kept_from: m.kept_from.map(|e| e.0),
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
                    let id = StateOperatorId(op.operator);
                    check_ranges(id, &snaps)?;
                    check_epochs(id, &snaps, epoch)?;
                    Ok((id, snaps))
                }),
            )?;
            let mut operators = BTreeMap::new();
            for op in self.operators {
                let (id, op) = op.into_operator()?;
                if operators.insert(id, op).is_some() {
                    return Err(format!("operator id {} listed twice", id.0));
                }
            }
            check_operators(&operators, self.next_operator_id)?;
            check_slots(&operators, self.next_state_slot)?;
            // Every state belongs to an operator the plan check sees (Fable r1 nit 3).
            if let Some(id) = state.keys().find(|id| !operators.contains_key(id)) {
                return Err(format!(
                    "state of operator id {} names no operator in `operators`",
                    id.0
                ));
            }
            if self.engine_version.is_empty() {
                return Err("engine_version is empty".to_owned());
            }
            if self.plan_features.windows(2).any(|w| w[0] >= w[1]) {
                return Err("plan_features are not sorted and unique".to_owned());
            }
            if self.plan_features.iter().any(String::is_empty) {
                return Err("a plan feature id is empty".to_owned());
            }
            check_ttl_feature(&operators, self.plan_features.iter())?;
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
                source_offsets: split_offsets("source_offsets", self.source_offsets)?,
                state,
                watermarks: unique(
                    "watermarks",
                    self.watermarks
                        .into_iter()
                        .map(|w| Ok((WatermarkId(w.id), w.value_us))),
                )?,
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
                operators,
                next_operator_id: self.next_operator_id,
                next_state_slot: self.next_state_slot,
                engine_version: self.engine_version,
                plan_features: self.plan_features.into_iter().collect(),
                late_rows: unique(
                    "late_rows",
                    self.late_rows.into_iter().map(|l| Ok((l.operator, l.rows))),
                )?,
                future_rows: unique(
                    "future_rows",
                    self.future_rows
                        .into_iter()
                        .map(|f| Ok((WatermarkId(f.watermark), f.rows))),
                )?,
                bad_records: self.bad_records.unwrap_or(0),
                source_loss: unique(
                    "source_loss",
                    self.source_loss.into_iter().map(|l| {
                        let loss = SourceLoss {
                            gaps: l.gaps,
                            missing: l.missing,
                            unknown_gaps: l.unknown_gaps,
                            last_from: SourceOffset {
                                version: l.last_from.version,
                                bytes: unhex(&l.last_from.bytes)?,
                            },
                        };
                        Ok((source_split(l.source, &l.split), loss))
                    }),
                )?,
                data_time_us: self.data_time_us,
                source_identities: unique(
                    "source_identities",
                    self.source_identities.into_iter().map(|e| {
                        let identity = SourceIdentity {
                            version: e.version,
                            bytes: unhex(&e.bytes)?,
                        };
                        Ok((SourceId(e.source), identity))
                    }),
                )?,
                high_water: split_offsets("high_water", self.high_water)?,
                kept_from: self.kept_from.map(EpochId),
            })
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::{MANIFEST_FORMAT_VERSION, Manifest, SinkGroup, SinkManifest};
}
