// SPDX-License-Identifier: Apache-2.0
//! Restore generations (S0 §5.1): the three files a start writes, `generations/<g>` (step 2, the
//! start's fields), `generations/<g>.restore` (step 3a's outcome) and `generations/<g>.end` (how
//! the generation ended), and the downgrade check of S0 §5.4 step 3 (design D5, r5).

use krishiv_common::error::{InternalError, InvalidLogVersionMaxSupportedVersion, KrishivError};
pub use krishiv_state::VerifyDepth;
use serde::{Deserialize, Serialize};

use crate::checkpoint_file::{self, CheckpointFileError, WriterId};
use crate::source_ids::{SourceEntry, check_sources};

/// The format version of the three generation files.
pub const GENERATION_FORMAT_VERSION: u16 = 3;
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
    /// The highest `StateSnapshot` format version this build writes (S0 §5.4 step 3, D5), of the
    /// store `state_store`.
    pub state_format_version: u16,
    /// The state store of the run; none for a query without state. A record without the field is
    /// of a build that had SlateDB only.
    #[serde(default = "first_store")]
    pub state_store: Option<String>,
    /// The [checkpoint level](crate::checkpoint_level) this build writes.
    #[serde(default = "crate::checkpoint_level::first_level")]
    pub checkpoint_level: u16,
}

/// The store of a record that does not name one.
#[expect(clippy::unnecessary_wraps, reason = "the default of an optional field")]
fn first_store() -> Option<String> {
    Some(crate::recovery::SLATEDB.to_owned())
}

impl GenerationStart {
    /// The state format version of the run, if a query on the stores `stores` can compare it with
    /// its own: each store counts its versions for itself. Without state every run counts.
    #[must_use]
    pub fn state_format_in(&self, stores: &[String]) -> Option<u16> {
        let same = stores.is_empty()
            || self
                .state_store
                .as_ref()
                .is_some_and(|store| stores.contains(store));
        same.then_some(self.state_format_version)
    }
}

/// A checkpoint entry skipped by a fall-back, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SkippedManifest {
    /// The entry's log slot.
    pub slot: u64,
    /// The checkpoint's epoch; `None` when the entry's header cannot be read.
    pub epoch: Option<u64>,
    /// Why it could not be used.
    pub reason: String,
}

/// What a fall-back start records besides the manifest it restored from (A).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FallBack {
    /// The manifests above A that were skipped, highest first.
    pub skipped: Vec<SkippedManifest>,
    /// The newest checkpoint epoch of the log, readable or not.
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
    /// The epoch of the checkpoint whose state every instance of the run held exactly when it was closed
    /// ([`OpenState::close_at`](crate::recovery::OpenState::close_at)): the next start may then go on in these
    /// instances. Only after a planned stop; `None` when it is not certain, and in files before format 3.
    #[serde(default)]
    pub closed_at: Option<u64>,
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
file_codec!(GenerationEnd, END, ".end", |e| {
    if e.closed_at.is_some() && e.reason != EndReason::Graceful {
        return Err("`closed_at` is set, but the run did not end as planned".to_owned());
    }
    Ok(())
});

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
/// refused upgrade starts. Any other one of the same store (`stores`,
/// [`GenerationStart::state_format_in`]) whose `state_format_version` is above `reads` is the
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
    stores: &[String],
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
        if let Some(version) = start.state_format_in(stores)
            && version > reads
        {
            return Err(KrishivError::from(InvalidLogVersionMaxSupportedVersion {
                max_supported_version: reads.to_string(),
                version: version.to_string(),
            })
            .with_cause(
                InternalError {
                    message: format!(
                        "generation {} (`{path}`) was started by a build whose state format is \
                         {}; this build reads up to {reads}, and that generation may have \
                         rewritten the state's ancestors: start the query once with the newer \
                         build",
                        g.generation, version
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
