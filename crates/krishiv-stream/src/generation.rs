// SPDX-License-Identifier: Apache-2.0
//! Restore generations (S0 §5.1): the three files a start writes, `generations/<g>` (step 2, the
//! start's fields), `generations/<g>.restore` (step 3a's outcome) and `generations/<g>.end` (how
//! the generation ended), and the downgrade check of S0 §5.4 step 3 (design D5, r5).

use std::collections::BTreeMap;

use krishiv_common::error::{InternalError, InvalidLogVersionMaxSupportedVersion, KrishivError};
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, WriterId};
use crate::source_ids::{SourceEntry, check_sources};

/// The format version of the three generation files. Version 2 adds [`GenerationStart::txn_ids`].
pub const GENERATION_FORMAT_VERSION: u16 = 2;
/// The oldest generation file format this build reads.
pub const GENERATION_MIN_FORMAT_VERSION: u16 = 1;

const START: &str = "generation";
const RESTORE: &str = "generation_restore";
const END: &str = "generation_end";

/// `spark.sql.streaming.stateStore.onCorruptCheckpoint`'s effective value (S0 §5.4 step 3a).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnCorruptCheckpoint {
    /// A corrupt newest manifest fails the start.
    Fail,
    /// A corrupt newest manifest falls back to the previous readable one.
    Previous,
}

/// How much of each restored state snapshot a start verifies (S0 §5.4 step 3a, design D4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyDepth {
    /// Every file the handle names exists with its size; footers and indexes pass their checksums.
    Structure,
    /// Every block.
    Full,
}

/// `generations/<g>`: created at S0 §5.4 step 2 with what is known then (r30).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationStart {
    /// When the start began, in milliseconds since the Unix epoch.
    pub started_at_ms: i64,
    /// The effective `onCorruptCheckpoint`.
    pub on_corrupt_checkpoint: OnCorruptCheckpoint,
    /// Whether a destructive sink hook runs one retained manifest behind (S0 §5.4 step 3a (iv)).
    pub destructive_hold_back: bool,
    /// The verify depth the start begins with.
    pub verify: VerifyDepth,
    /// The highest `StateSnapshot` format version this build writes (S0 §5.4 step 3, D5).
    pub state_format_version: u16,
    /// How many transactional ids each sink has ever used, sorted by sink, cluster and topic. A
    /// count never falls, so a later start fences every id an earlier generation can still hold.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub txn_ids: Vec<TxnIdCount>,
}

/// The transactional ids `0..ids` of one sink on one cluster and progress topic.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TxnIdCount {
    /// The sink's id in the checkpoint.
    pub sink: String,
    /// The cluster the marks live on.
    pub cluster: String,
    /// The progress topic.
    pub topic: String,
    /// One above the highest task number used.
    pub ids: u32,
}

impl TxnIdCount {
    /// Whether both count the tasks of one sink on one progress topic.
    #[must_use]
    pub fn same_topic(&self, other: &Self) -> bool {
        (&self.sink, &self.cluster, &self.topic) == (&other.sink, &other.cluster, &other.topic)
    }
}

/// Both lists as one, with the larger count of each (sink, cluster, topic).
#[must_use]
pub fn merge_txn_ids(earlier: &[TxnIdCount], own: &[TxnIdCount]) -> Vec<TxnIdCount> {
    let mut merged: BTreeMap<(&str, &str, &str), u32> = BTreeMap::new();
    for count in earlier.iter().chain(own) {
        let ids = merged
            .entry((&count.sink, &count.cluster, &count.topic))
            .or_default();
        *ids = (*ids).max(count.ids);
    }
    merged
        .into_iter()
        .map(|((sink, cluster, topic), ids)| TxnIdCount {
            sink: sink.to_owned(),
            cluster: cluster.to_owned(),
            topic: topic.to_owned(),
            ids,
        })
        .collect()
}

/// A manifest skipped by a fall-back, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkippedManifest {
    /// The manifest's checkpoint epoch.
    pub epoch: u64,
    /// Why it could not be used.
    pub reason: String,
}

/// What a fall-back start records besides the manifest it restored from (A).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FallBack {
    /// The manifests above A that were skipped, highest first.
    pub skipped: Vec<SkippedManifest>,
    /// The highest epoch among `manifests/` at step 3.
    pub b_max: u64,
    /// The staged-cleanup floor.
    pub cleanup_floor: u64,
}

/// `generations/<g>.restore`: the outcome of S0 §5.4 step 3a, written by every start that passes
/// it, before anything else (r30). Its absence with an `.end` present means the generation cloned
/// and pinned nothing (D5, r5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationRestore {
    /// The manifest restored from (A after a fall-back), or none for a fresh start.
    pub restored_from: Option<u64>,
    /// Set after a fall-back.
    pub fall_back: Option<FallBack>,
    /// The run's sources in plan order (design D9).
    #[serde(with = "crate::source_ids::entries")]
    pub sources: Vec<SourceEntry>,
    /// The id the next new source gets: ids are never given twice, so the newest `.restore` is
    /// never deleted.
    pub next_source_id: u32,
}

/// Why a generation ended (S0 §5.1 r28).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
pub enum EndReason {
    /// A planned stop.
    Graceful,
    /// A state read failed.
    StateReadError {
        /// The file that failed.
        file: String,
        /// What failed.
        cause: String,
    },
    /// The query failed.
    Failed {
        /// The error class.
        error_class: String,
    },
    /// An in-run epoch retry (S0 §2.7).
    Retried,
}

/// The `Full` check a generation owed, as it ended (S0 §5.4 step 3a, r29).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerifyOutcome {
    /// The `Full` check passed.
    Full,
    /// None was owed.
    NotNeeded,
    /// It was owed and did not finish.
    Pending,
}

/// `generations/<g>.end`: how generation g ended, written by its coordinator before it reports
/// the end (S0 §5.1 r28). Absent: the generation died unexplained.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GenerationEnd {
    /// Why it ended.
    pub reason: EndReason,
    /// The `Full` check it owed.
    pub verify: VerifyOutcome,
    /// Whether its own cleanup removed every instance it opened (S0 §5.5, design D3).
    pub state_removed: bool,
    /// The last manifest it wrote (diagnostic only: step 3's listing decides M).
    pub last_manifest: Option<u64>,
}

macro_rules! file_codec {
    ($ty:ty, $kind:expr, $suffix:expr, $check:expr) => {
        impl $ty {
            /// The file's path under the checkpoint root.
            #[must_use]
            pub fn path(generation: u32) -> String {
                format!("generations/{generation}{}", $suffix)
            }

            /// The file's bytes, written by `writer`.
            ///
            /// # Errors
            /// Never in practice: every field serializes.
            pub fn encode(&self, writer: WriterId) -> Result<Vec<u8>, CheckpointFileError> {
                checkpoint_file::encode($kind, GENERATION_FORMAT_VERSION, writer, self)
            }

            /// Reads the file.
            ///
            /// # Errors
            /// [`CheckpointFileError`] for a damaged file, an unreadable version or a content that
            /// contradicts itself.
            pub fn decode(bytes: &[u8]) -> Result<Self, CheckpointFileError> {
                checkpoint_file::decode(
                    $kind,
                    GENERATION_MIN_FORMAT_VERSION..=GENERATION_FORMAT_VERSION,
                    bytes,
                )
                .and_then(|(_, v): (_, Self)| {
                    let check: fn(&Self) -> Result<(), String> = $check;
                    check(&v).map_err(|message| CheckpointFileError::Body {
                        kind: $kind,
                        message,
                        written_by: None,
                    })?;
                    Ok(v)
                })
            }
        }
    };
}

file_codec!(GenerationStart, START, "", |_| Ok(()));
file_codec!(GenerationRestore, RESTORE, ".restore", |r| {
    check_sources(&r.sources, Some(r.next_source_id))
});
file_codec!(GenerationEnd, END, ".end", |_| Ok(()));

/// What a start read of one earlier generation, for [`check_downgrade`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GenerationFiles {
    /// The generation.
    pub generation: u32,
    /// `generations/<g>`, decoded.
    pub start: Result<GenerationStart, CheckpointFileError>,
    /// Whether `generations/<g>.restore` exists.
    pub restored: bool,
    /// `generations/<g>.end`, decoded; `None` when it does not exist.
    pub end: Option<Result<GenerationEnd, CheckpointFileError>>,
}

impl GenerationFiles {
    /// Whether `generations/<g>.end` exists (damaged or not): its coordinator is done.
    #[must_use]
    pub fn ended(&self) -> bool {
        self.end.is_some()
    }
}

/// The downgrade check of S0 §5.4 step 3 (design D5, r4 and r5), run before any state opens.
///
/// `generations` are the generations after `after` (the generation of the newest **readable**
/// manifest; `None` when no manifest reads: every generation is checked). A generation that has
/// an `.end` and no `.restore` cloned and pinned nothing, and is skipped: a rollback after a
/// refused upgrade starts. Any other one whose `state_format_version` is above `reads` is the
/// hard version error, under both `onCorruptCheckpoint` values. A generation record that does not
/// read is a hard error that names the file and the generation: a damaged record (bad header or
/// checksum) and an intact one this build cannot use (another kind, a body that does not decode)
/// alike; a record of a newer format version is the version error.
///
/// # Errors
/// `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` for a newer build's live or unexplained generation
/// or a record of a newer format; an internal error naming the file for any other record that
/// does not read.
pub fn check_downgrade(
    generations: &[GenerationFiles],
    after: Option<u32>,
    reads: u16,
) -> Result<(), KrishivError> {
    for g in generations {
        if after.is_some_and(|a| g.generation <= a) {
            continue;
        }
        let path = GenerationStart::path(g.generation);
        let start = match &g.start {
            Ok(start) => start,
            Err(e) if e.is_corrupt() => {
                return Err(InternalError {
                    message: format!("checkpoint file `{path}` is damaged: {e}"),
                }
                .into());
            }
            Err(e @ CheckpointFileError::Version { found, max, .. }) if found > max => {
                return Err(KrishivError::from(e.clone()).with_cause(
                    InternalError {
                        message: format!(
                            "generation {} (`{path}`) was written by a newer build: {e}",
                            g.generation
                        ),
                    }
                    .into(),
                ));
            }
            Err(e) => {
                return Err(InternalError {
                    message: format!(
                        "generation {} (`{path}`) is intact but this build cannot read it: {e}",
                        g.generation
                    ),
                }
                .into());
            }
        };
        if g.ended() && !g.restored {
            continue;
        }
        if start.state_format_version > reads {
            return Err(KrishivError::from(InvalidLogVersionMaxSupportedVersion {
                max_supported_version: reads.to_string(),
                version: start.state_format_version.to_string(),
            })
            .with_cause(
                InternalError {
                    message: format!(
                        "generation {} (`{path}`) was started by a build whose state format is \
                         {}; this build reads up to {reads}, and that generation may have \
                         rewritten the state's ancestors: start the query once with the newer \
                         build",
                        g.generation, start.state_format_version
                    ),
                }
                .into(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
