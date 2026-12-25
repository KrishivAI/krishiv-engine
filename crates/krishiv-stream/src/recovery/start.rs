// SPDX-License-Identifier: Apache-2.0
//! [`start`]: S0 §5.4 steps 1 to 3a, the part of a streaming query's start that decides which
//! manifest it restores from before any state is cloned. Step 1 refuses a checkpoint whose
//! `metadata` is gone; step 2 takes the next generation and records the verify depth it owes
//! (D4); step 3 lists the manifests (B_max), refuses a commit marker above them and runs the
//! downgrade check (D5); the limits of D3 (`maxFailedStarts`, `maxAncestors`) refuse before
//! anything is cloned; step 3a checks each candidate's plan features, key groups and snapshot
//! records (D5: a newer state format or an unknown backend is a hard error, a bad record checksum
//! is damage), then the plan (D1, D2), and verifies the candidates from the newest down, falling
//! back under an effective `previous`, and writes `generations/<g>.restore`. Before step 3a the
//! plan's sources get their ids from the newest `.restore` (D9, [`crate::source_ids`]).
//!
//! The plan checks, the snapshots' ancestry and their verification come from the caller
//! ([`StartChecks`]): the runtime implements it over the analyzed plan and the state backend.
//! Not here yet: the replay conditions (i), (ii) and (iv) of step 3a (they need S2's epoch
//! records and source logs), and matching the sources with the newest epoch record: a checkpoint
//! that has one is refused until this build reads it. The background `Full` check a `Structure`
//! start owes is [`Started::background`] ([`super::background`]).
//!
//! A refused start, and one that fails after it took its generation (a store error, a concurrent
//! update, a failed `.restore`), writes its end record itself, with `state_removed: true` (it
//! cloned nothing) and the `verify` it owed, so it is not counted as a failed start (D3) and a `Full` check that
//! was due stays due (D2's rule). If that write fails, the next start counts the generation as
//! unexplained, the safe side.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};

use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, InternalError, InvalidLogVersionMaxSupportedVersion,
    KrishivError, KrishivStreamCheckpointPlanFeatures, KrishivStreamStateAncestryLimit,
};
use krishiv_plan_codec::ReaderFeatures;
use krishiv_state::StateSnapshot;
use krishiv_types::stream::EpochId;

use super::FailedStarts;
use super::background::BackgroundCheck;
use crate::checkpoint_file::{CheckpointFileError, concurrent_update};
use crate::checkpoint_log::CheckpointLog;
use crate::generation::{
    EndReason, FallBack, GenerationEnd, GenerationRestore, GenerationStart, OnCorruptCheckpoint,
    SkippedManifest, TxnIdCount, VerifyDepth, VerifyOutcome, merge_txn_ids,
};
use crate::manifest::Manifest;
use crate::marked::refused;
use crate::record::record_path;
use crate::source_ids::{PlanSources, SourceEntry, SourceMatch, match_sources};

/// Above this ancestry depth a start warns and submits the compaction before catch-up (design
/// D3: 4K = 32).
pub const ANCESTRY_WARNING: u16 = 32;

/// The effective settings a start runs with, fixed when the query starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartConfig {
    /// `krishiv.stream.recovery.onCorruptCheckpoint`, derived from the query's API when unset.
    pub on_corrupt_checkpoint: OnCorruptCheckpoint,
    /// `krishiv.stream.recovery.verifyState`.
    pub verify_state: VerifyDepth,
    /// `krishiv.stream.recovery.maxFailedStarts` (0 = no limit).
    pub max_failed_starts: u32,
    /// `krishiv.stream.recovery.maxAncestors` (0 = no limit).
    pub max_ancestors: u32,
    /// Whether a destructive source hook runs one retained manifest behind (S0 §5.4 step 3a (iv)).
    pub destructive_hold_back: bool,
    /// The highest `StateSnapshot` format version this build writes and reads (D5).
    pub state_format_version: u16,
    /// The state backends this build has (`StateSnapshot::backend` names, e.g. `memory`,
    /// `slatedb`); a snapshot of another backend is a hard error, never fallen back from (D5).
    pub state_backends: Vec<String>,
    /// The `H_kg` version this build hashes keys with; a manifest of another is refused (D5).
    /// Always the build's constant, never a session setting: a conf here would let one start
    /// read another's key groups.
    pub key_group_hash: u32,
    /// The number of key groups this build routes to (`KEY_GROUPS`); a manifest with another
    /// count is refused (D5). Always the build's constant, never a session setting.
    pub key_groups: u32,
    /// The ADR 0040 plan features this build implements (E22); a manifest that needs another one
    /// is refused, never fallen back from (D5). `ReaderFeatures::all()` outside tests.
    pub plan_features: ReaderFeatures,
    /// The plan's sources, matched with the checkpoint's (design D9).
    pub sources: PlanSources,
    /// The transactional ids this run uses itself, one entry per sink with progress marks.
    pub txn_ids: Vec<TxnIdCount>,
    /// When the start began, in milliseconds since the Unix epoch.
    pub started_at_ms: i64,
}

/// Why a snapshot cannot be used, from [`StartChecks::verify`].
#[derive(Debug)]
pub enum VerifyError {
    /// A file read in full failed its checksum, format or decode: the manifest may be fallen back
    /// from.
    Damaged {
        /// The file.
        file: String,
        /// What failed.
        cause: String,
    },
    /// A file the snapshot references is missing. The start lists `manifests/` again before it
    /// treats the file as lost (D3's race with a live older coordinator).
    Missing {
        /// The file.
        file: String,
    },
    /// The store failed after its retries: the start fails and never discards progress.
    Store(KrishivError),
}

/// What a start needs from the plan and the state backend.
pub trait StartChecks {
    /// D1 and D2: the plan's operators and their key and value schemas against `manifest`'s.
    /// Runs before any state is read.
    ///
    /// # Errors
    /// The refusal, which ends the start.
    fn check_plan(&self, manifest: &Manifest) -> Result<(), KrishivError>;

    /// The ancestry depth `snapshot` records (S6 `SlateDbBackend::ancestry_depth`); `None` for a
    /// backend without ancestry.
    fn ancestry_depth(&self, snapshot: &StateSnapshot) -> Option<u16>;

    /// D4: verifies `snapshot` at `depth`. Under `Full` an implementation reads a file once per
    /// start: candidates share most of their files.
    ///
    /// It must write nothing to state (D5 relies on no write before `.restore`; Fable r5 nit 3):
    /// a SlateDB `DbReader` opened without a checkpoint id creates one and rewrites the
    /// instance's manifest, so open readers only at the snapshot's own checkpoint, and test that the
    /// instance's manifest list is unchanged after a verify.
    fn verify(
        &self,
        snapshot: &StateSnapshot,
        depth: VerifyDepth,
    ) -> impl Future<Output = Result<(), VerifyError>> + Send;
}

/// The outcome of a start that passed step 3a.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Started {
    /// The generation this start created.
    pub generation: u32,
    /// The verify depth it ran.
    pub verify: VerifyDepth,
    /// The manifest it restores from (A after a fall-back); `None` for a fresh query.
    pub restored: Option<Manifest>,
    /// The highest epoch among `manifests/` at step 3.
    pub b_max: Option<u64>,
    /// Set after a fall-back.
    pub fall_back: Option<FallBack>,
    /// The failed starts since the newest manifest (warned about from 10).
    pub failed_starts: FailedStarts,
    /// The deepest ancestry the start's clones will have: one more than the deepest snapshot of
    /// the restored manifest; 0 when nothing is cloned.
    pub depth: u16,
    /// The background `Full` check this start owes: a `Structure` start under an effective
    /// `previous` that restores state (S0 §5.4 step 3a r28).
    pub background: Option<BackgroundCheck>,
    /// The plan's sources with their ids, in plan order (design D9).
    pub sources: Vec<SourceEntry>,
    /// The checkpoint's sources the plan no longer has, for the start's log.
    pub removed_sources: Vec<SourceEntry>,
    /// The transactional ids any generation up to this one has used, as its file records them.
    pub txn_ids: Vec<TxnIdCount>,
}

impl Started {
    /// Whether the start warns about its ancestry depth and submits the compaction early (D3).
    #[must_use]
    pub fn depth_warning(&self) -> bool {
        self.depth > ANCESTRY_WARNING
    }

    /// The `verify` the generation's end record carries (S0 §5.4 step 3a r29): `full` after a
    /// `Full` start, or once the background check passed; `pending` while it has not;
    /// `not_needed` when none was owed (a `Structure` start under an effective `fail`, or no
    /// state).
    #[must_use]
    pub fn end_verify(&self, background_passed: bool) -> VerifyOutcome {
        match (self.verify, &self.background) {
            (VerifyDepth::Full, _) => VerifyOutcome::Full,
            (VerifyDepth::Structure, Some(_)) if background_passed => VerifyOutcome::Full,
            (VerifyDepth::Structure, Some(_)) => VerifyOutcome::Pending,
            (VerifyDepth::Structure, None) => VerifyOutcome::NotNeeded,
        }
    }
}

/// Whether the record of the previous generation makes this start a `Full` one (S0 §5.4 step
/// 3a): an absent or damaged record, a state read error, or a `pending` check other than an
/// in-run retry's.
#[must_use]
pub fn full_due_after(end: Option<&Result<GenerationEnd, CheckpointFileError>>) -> bool {
    match end {
        None | Some(Err(_)) => true,
        Some(Ok(end)) => {
            matches!(end.reason, EndReason::StateReadError { .. })
                || (end.verify == VerifyOutcome::Pending && end.reason != EndReason::Retried)
        }
    }
}

/// S0 §5.4 steps 1 to 3a over `log` (module docs).
///
/// # Errors
/// - `STREAMING_CHECKPOINT_MISSING_METADATA_FILE` (step 1);
/// - `CONCURRENT_STREAM_LOG_UPDATE` when another start took the generation, or a live older
///   coordinator writes or retires manifests during this one, or a later start may have given
///   this one's new source ids too;
/// - `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` for a newer build's manifest or generation (D5);
/// - `KRISHIV_STREAM_FAILED_STARTS_LIMIT`, `KRISHIV_STREAM_STATE_ANCESTRY_LIMIT` (D3);
/// - the plan check's refusal (D1, D2);
/// - `INTERNAL_ERROR` when the sources cannot get their ids (D9): the newest `.restore` does not
///   read or is missing, or the checkpoint has epoch records;
/// - `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` when no manifest is usable, or the newest is not
///   under an effective `fail`;
/// - the store's error.
pub async fn start<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
) -> Result<Started, KrishivError> {
    // Step 1.
    if !log.has_metadata().await? {
        log.check_no_epochs().await?;
    }

    // Step 2.
    let previous = log.newest_generation().await?;
    let generation = previous.map_or(0, |p| p.saturating_add(1));
    let full_due = match previous {
        None => false,
        Some(p) => full_due_after(log.end(p).await?.as_ref()),
    };
    let verify = if full_due || config.verify_state == VerifyDepth::Full {
        VerifyDepth::Full
    } else {
        VerifyDepth::Structure
    };
    let txn_ids = merge_txn_ids(
        &earlier_txn_ids(log, previous, !config.txn_ids.is_empty()).await?,
        &config.txn_ids,
    );
    log.create_start(
        generation,
        &GenerationStart {
            txn_ids: txn_ids.clone(),
            started_at_ms: config.started_at_ms,
            on_corrupt_checkpoint: config.on_corrupt_checkpoint,
            destructive_hold_back: config.destructive_hold_back,
            verify,
            state_format_version: config.state_format_version,
        },
    )
    .await?;
    let refusal = Refusal {
        log,
        generation,
        owed: if full_due {
            VerifyOutcome::Pending
        } else {
            VerifyOutcome::NotNeeded
        },
        ended: AtomicBool::new(false),
    };
    match restore_point(log, config, checks, generation, verify, &refusal).await {
        // A store error, a concurrent update or a failed `.restore` after the generation was
        // taken: nothing was cloned, so the same end record as a refusal (Fable r1 P3 4).
        Err(e) if !refusal.ended.load(Ordering::Relaxed) => Err(refusal.failed(e).await),
        r => r.map(|started| Started { txn_ids, ..started }),
    }
}

/// The counts the newest generation before this one recorded. When its file is damaged, a query
/// that must fence is refused: an id left out could still commit. Another query only carries the
/// counts on, from the newest file that reads.
async fn earlier_txn_ids(
    log: &CheckpointLog,
    previous: Option<u32>,
    fences: bool,
) -> Result<Vec<TxnIdCount>, KrishivError> {
    let Some(previous) = previous else {
        return Ok(Vec::new());
    };
    for generation in (0..=previous).rev() {
        match log.start(generation).await? {
            Some(Ok(start)) => return Ok(start.txn_ids),
            Some(Err(error)) if fences => {
                return Err(refused(format!(
                    "the file {} cannot be read ({error}), so the transactional ids earlier runs \
                     used are unknown",
                    GenerationStart::path(generation)
                )));
            }
            Some(Err(_)) | None => {}
        }
    }
    Ok(Vec::new())
}

/// Steps 3 and 3a of [`start`], once generation `generation` is taken with `verify`. A refusal
/// writes its end record through `refusal`; an error returned otherwise has none yet.
async fn restore_point<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
    generation: u32,
    verify: VerifyDepth,
    refusal: &Refusal<'_>,
) -> Result<Started, KrishivError> {
    // Step 3.
    let epochs = log.manifest_epochs().await?;
    let b_max = epochs.last().copied();
    if let Some(c) = log
        .commit_epochs()
        .await?
        .into_iter()
        .find(|c| b_max.is_none_or(|b| *c > b))
    {
        let err = InternalError {
            message: format!(
                "commit marker `commits/{c}` is above the newest manifest ({}): the checkpoint \
                 at {} is inconsistent",
                b_max.map_or_else(|| "none".to_owned(), |b| b.to_string()),
                log.location()
            ),
        };
        return Err(refusal.failed(err.into()).await);
    }

    // The newest readable manifest bounds the downgrade check and the failed-start count.
    let mut candidates = Candidates::new(log, &epochs);
    let mut after = None;
    while let Some(i) = candidates.read_next().await? {
        if let Ok(m) = &candidates.read[i].1 {
            after = Some(m.generation);
            break;
        }
    }
    let generations = log.generations(after).await?;
    if let Err(e) =
        crate::generation::check_downgrade(&generations, after, config.state_format_version)
    {
        return Err(refusal.failed(e).await);
    }
    let failed_starts = FailedStarts::count(&generations, generation);
    if let Err(e) = failed_starts.check(config.max_failed_starts) {
        return Err(refusal.failed(e).await);
    }
    let matched = match source_ids(log, config, b_max).await? {
        Ok(m) => m,
        Err(e) => return Err(refusal.failed(e).await),
    };

    // Step 3a.
    let mut skipped = Vec::new();
    let mut last_bad = None;
    let mut chosen = None;
    let mut i = 0;
    loop {
        if i == candidates.read.len() && candidates.read_next().await?.is_none() {
            break;
        }
        let (epoch, read) = &candidates.read[i];
        let epoch = *epoch;
        i += 1;
        let (file, cause, state) = match read {
            Err(e) if !e.is_corrupt() => {
                // An intact file this build cannot use: a newer format, or a body it does not
                // decode (written so by another build or a bug). Never fallen back from (D5).
                return Err(refusal.failed(intact_unreadable(config, epoch, e)).await);
            }
            Err(e) => (Manifest::path(EpochId(epoch)), e.to_string(), false),
            Ok(manifest) => {
                if let Some(err) = missing_features(
                    config,
                    epoch,
                    &manifest.engine_version,
                    manifest.plan_features.iter().map(String::as_str),
                ) {
                    return Err(refusal.failed(err).await);
                }
                if let Err(e) = check_key_groups(config, manifest) {
                    return Err(refusal.failed(e).await);
                }
                // Before the plan check, `verify` and the depth limit (Fable r1 P2).
                let damaged = match check_snapshots(config, manifest) {
                    Err(e) => return Err(refusal.failed(e).await),
                    Ok(damaged) => damaged,
                };
                if let Err(e) = checks.check_plan(manifest) {
                    return Err(refusal.failed(e).await);
                }
                let verified = match damaged {
                    // A damaged snapshot record: fallen back from like a damaged state file.
                    Some(d) => Err(d),
                    None => verify_all(checks, manifest, verify).await,
                };
                match verified {
                    Ok(()) => {
                        // The limit applies to the manifest the start restores from, so after a
                        // fall-back to A's depth, never M's (Fable r5 nit 4). Nothing is cloned yet.
                        let depth = clone_depth(checks, manifest);
                        if config.max_ancestors != 0 && u32::from(depth.0) > config.max_ancestors {
                            let err = KrishivStreamStateAncestryLimit {
                                depth: depth.0.to_string(),
                                instance: depth.1,
                                key: "`krishiv.stream.recovery.maxAncestors`".to_owned(),
                                limit: config.max_ancestors.to_string(),
                            };
                            return Err(refusal.failed(err.into()).await);
                        }
                        chosen = Some((manifest.clone(), depth.0));
                        break;
                    }
                    Err(VerifyError::Store(e)) => return Err(refusal.failed(e).await),
                    Err(VerifyError::Missing { file }) => {
                        let now = log.manifest_epochs().await?;
                        if now.last().copied() > b_max || !now.contains(&epoch) {
                            let err = concurrent_update(&Manifest::path(EpochId(epoch)));
                            return Err(refusal.failed(err).await);
                        }
                        (file, "missing".to_owned(), true)
                    }
                    Err(VerifyError::Damaged { file, cause }) => (file, cause, true),
                }
            }
        };
        let reason = format!("`{file}`: {cause}");
        if config.on_corrupt_checkpoint == OnCorruptCheckpoint::Fail {
            return Err(refusal.unusable(file, cause, state).await);
        }
        skipped.push(SkippedManifest { epoch, reason });
        last_bad = Some((file, cause, state));
    }

    let (restored, depth) = match (chosen, last_bad) {
        (Some((m, depth)), _) => (Some(m), depth),
        (None, Some((file, cause, state))) => {
            return Err(refusal.unusable(file, cause, state).await);
        }
        (None, None) => (None, 0),
    };
    let fall_back = (!skipped.is_empty()).then(|| FallBack {
        skipped,
        b_max: b_max.unwrap_or(0),
        cleanup_floor: restored
            .as_ref()
            .and_then(|m| m.staged_cleanup_floor)
            .map_or(0, |(_, e)| e.0),
    });
    log.create_restore(
        generation,
        &GenerationRestore {
            restored_from: restored.as_ref().map(|m| m.epoch.0),
            fall_back: fall_back.clone(),
            sources: matched.sources.clone(),
            next_source_id: matched.next_source_id,
        },
    )
    .await?;
    // A start that took a later generation may have read the ids before this `.restore` was
    // there and given the same ones: the later start goes on, this one must not write a log.
    if matched.allocated
        && let Some(newer) = log.newest_generation().await?.filter(|g| *g > generation)
    {
        return Err(concurrent_update(&GenerationStart::path(newer)));
    }
    let background = restored
        .as_ref()
        .filter(|m| {
            verify == VerifyDepth::Structure
                && config.on_corrupt_checkpoint == OnCorruptCheckpoint::Previous
                && m.state.values().any(|s| !s.is_empty())
        })
        .map(|m| BackgroundCheck {
            restored_from: m.epoch.0,
            held: epochs.iter().copied().collect(),
        });
    Ok(Started {
        generation,
        verify,
        restored,
        b_max,
        fall_back,
        failed_starts,
        depth,
        background,
        sources: matched.sources,
        removed_sources: matched.removed,
        txn_ids: Vec::new(),
    })
}

/// The plan's sources with their ids (design D9); the inner error refuses the start.
async fn source_ids(
    log: &CheckpointLog,
    config: &StartConfig,
    b_max: Option<u64>,
) -> Result<Result<SourceMatch, KrishivError>, KrishivError> {
    let refused = |what: String| {
        Ok(Err(InternalError {
            message: format!("{what} (checkpoint at {})", log.location()),
        }
        .into()))
    };
    // The newest record, also when the start falls back to an older manifest: its ids are in use.
    let record = match log.newest_record().await? {
        None => None,
        Some((_, Ok(r))) => Some(r),
        Some((_, Err(e @ CheckpointFileError::Version { .. }))) => return Ok(Err(e.into())),
        Some((epoch, Err(e))) => {
            return refused(format!(
                "the newest epoch record, `{}`, holds the query's source ids and does not read: {e}",
                record_path(epoch)
            ));
        }
    };
    let restore = match log.newest_restore().await? {
        None if b_max.is_some() => {
            return refused("there are manifests but no `generations/<g>.restore`".to_owned());
        }
        None => None,
        Some((_, Ok(r))) => Some(r),
        Some((_, Err(e @ CheckpointFileError::Version { .. }))) => return Ok(Err(e.into())),
        // An older file could give an id that is in use again.
        Some((g, Err(e))) => {
            return refused(format!(
                "`{}` holds the query's source ids and does not read: {e}",
                GenerationRestore::path(g)
            ));
        }
    };
    let restore = restore
        .as_ref()
        .map(|r| (r.sources.as_slice(), r.next_source_id));
    let record = record.as_ref().map(|r| r.sources.as_slice());
    match match_sources(&config.sources, record, restore) {
        Ok(m) => Ok(Ok(m)),
        Err(e) => refused(e.to_string()),
    }
}

/// The manifests newest first, each read once and on demand.
struct Candidates<'a> {
    log: &'a CheckpointLog,
    epochs: std::iter::Rev<std::slice::Iter<'a, u64>>,
    read: Vec<(u64, Result<Manifest, CheckpointFileError>)>,
}

impl<'a> Candidates<'a> {
    fn new(log: &'a CheckpointLog, epochs: &'a [u64]) -> Self {
        Self {
            log,
            epochs: epochs.iter().rev(),
            read: Vec::new(),
        }
    }

    /// Reads the next manifest; its index in `read`, or `None` when none is left. A listed
    /// manifest that is gone was retired by a live older coordinator.
    async fn read_next(&mut self) -> Result<Option<usize>, KrishivError> {
        let Some(&epoch) = self.epochs.next() else {
            return Ok(None);
        };
        let Some(read) = self.log.manifest(epoch).await? else {
            return Err(concurrent_update(&Manifest::path(EpochId(epoch))));
        };
        self.read.push((epoch, read));
        Ok(Some(self.read.len() - 1))
    }
}

/// `KRISHIV_STREAM_CHECKPOINT_PLAN_FEATURES` when the manifest at `epoch` names plan features
/// this build lacks (E22): a newer build's plan, the version error's kind, never fallen back from.
fn missing_features<'a>(
    config: &StartConfig,
    epoch: u64,
    engine_version: &str,
    features: impl IntoIterator<Item = &'a str>,
) -> Option<KrishivError> {
    let missing = config.plan_features.missing(features);
    (!missing.is_empty()).then(|| {
        KrishivStreamCheckpointPlanFeatures {
            file: format!("`{}`", Manifest::path(EpochId(epoch))),
            missing: missing.join(", "),
            version: engine_version.to_owned(),
        }
        .into()
    })
}

/// The hard error for the intact manifest at `epoch` that this build cannot use (D5, Fable r1
/// P1): a missing plan feature first, when the body still names its writer; then a newer format
/// (`INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION`); else an internal error naming the file and the
/// build that wrote it.
fn intact_unreadable(config: &StartConfig, epoch: u64, e: &CheckpointFileError) -> KrishivError {
    let CheckpointFileError::Body {
        written_by: Some(by),
        ..
    } = e
    else {
        if matches!(e, CheckpointFileError::Body { .. }) {
            return InternalError {
                message: format!(
                    "checkpoint file `{}` is intact but does not decode: {e}",
                    Manifest::path(EpochId(epoch))
                ),
            }
            .into();
        }
        return e.clone().into();
    };
    let features = by.plan_features.iter().map(String::as_str);
    missing_features(config, epoch, &by.engine_version, features).unwrap_or_else(|| {
        InternalError {
            message: format!(
                "checkpoint file `{}` was written by Krishiv {} and does not decode in this \
                 build: {e}",
                Manifest::path(EpochId(epoch)),
                by.engine_version
            ),
        }
        .into()
    })
}

/// D5: a manifest whose key groups another hash version or count produced is refused, never
/// fallen back from (every retained manifest has the same ones). Both sides of the comparison in
/// `config` are the build's constants (`KEY_GROUPS` and the `H_kg` version), never a session
/// setting.
fn check_key_groups(config: &StartConfig, manifest: &Manifest) -> Result<(), KrishivError> {
    if manifest.key_group_hash == config.key_group_hash && manifest.key_groups == config.key_groups
    {
        return Ok(());
    }
    let message = format!(
        "checkpoint file `{}` (written by Krishiv {}) has {} key groups of hash version {}; this \
         build has {} of hash version {}",
        Manifest::path(manifest.epoch),
        manifest.engine_version,
        manifest.key_groups,
        manifest.key_group_hash,
        config.key_groups,
        config.key_group_hash
    );
    if manifest.key_group_hash > config.key_group_hash {
        return Err(KrishivError::from(InvalidLogVersionMaxSupportedVersion {
            max_supported_version: config.key_group_hash.to_string(),
            version: manifest.key_group_hash.to_string(),
        })
        .with_cause(InternalError { message }.into()));
    }
    Err(InternalError { message }.into())
}

/// D5 over each snapshot record of `manifest`, before any state is read: a bad checksum is damage
/// (`Ok(Some)`, fallen back from); a format version above this build's or a backend it does not
/// have is the hard version error, under both `onCorruptCheckpoint` values. The checksum comes
/// first, so a flipped version reads as damage, never as a newer build.
fn check_snapshots(
    config: &StartConfig,
    manifest: &Manifest,
) -> Result<Option<VerifyError>, KrishivError> {
    let path = Manifest::path(manifest.epoch);
    let mut damaged = None;
    for snapshot in manifest.state.values().flatten() {
        let ns = &snapshot.namespace;
        let what = format!(
            "snapshot `{}` of operator {:?}, key groups {}..{}, in `{path}`",
            ns.name, ns.operator, snapshot.groups.start, snapshot.groups.end
        );
        if !snapshot.checksum_ok() {
            damaged.get_or_insert(VerifyError::Damaged {
                file: path.clone(),
                cause: format!("{what}: checksum mismatch"),
            });
            continue;
        }
        if snapshot.format_version > config.state_format_version {
            return Err(KrishivError::from(InvalidLogVersionMaxSupportedVersion {
                max_supported_version: config.state_format_version.to_string(),
                version: snapshot.format_version.to_string(),
            })
            .with_cause(
                InternalError {
                    message: format!(
                        "{what} was written by Krishiv {} in state format {}; this build reads \
                         up to {}",
                        manifest.engine_version,
                        snapshot.format_version,
                        config.state_format_version
                    ),
                }
                .into(),
            ));
        }
        if !config
            .state_backends
            .iter()
            .any(|b| b.as_str() == &*snapshot.backend)
        {
            // Not the version error: its message would name two equal format versions (Fable
            // delta P3). The top-level message carries the backend and the build's list.
            return Err(InternalError {
                message: format!(
                    "{what} was written by Krishiv {} with state backend `{}`, which this build \
                     does not have (it has {}): start the query with a build that has it",
                    manifest.engine_version,
                    snapshot.backend,
                    config.state_backends.join(", ")
                ),
            }
            .into());
        }
    }
    Ok(damaged)
}

/// One more than the deepest snapshot `manifest` names, and that snapshot's name for the error.
fn clone_depth<C: StartChecks>(checks: &C, manifest: &Manifest) -> (u16, String) {
    let mut deepest = (0_u16, String::new());
    for snapshot in manifest.state.values().flatten() {
        let Some(d) = checks.ancestry_depth(snapshot) else {
            continue;
        };
        let d = d.saturating_add(1);
        if d > deepest.0 {
            let ns = &snapshot.namespace;
            deepest = (
                d,
                format!(
                    "`{}` of operator {:?}, key groups {}..{}",
                    ns.name, ns.operator, snapshot.groups.start, snapshot.groups.end
                ),
            );
        }
    }
    deepest
}

async fn verify_all<C: StartChecks + Sync>(
    checks: &C,
    manifest: &Manifest,
    depth: VerifyDepth,
) -> Result<(), VerifyError> {
    for snapshot in manifest.state.values().flatten() {
        checks.verify(snapshot, depth).await?;
    }
    Ok(())
}

/// Ends a refused start (module docs).
struct Refusal<'a> {
    log: &'a CheckpointLog,
    generation: u32,
    owed: VerifyOutcome,
    /// Set once an end record was attempted.
    ended: AtomicBool,
}

impl Refusal<'_> {
    /// A refusal by a check or a limit: `failed` with the error class and the verify it owed.
    async fn failed(&self, err: KrishivError) -> KrishivError {
        let reason = EndReason::Failed {
            error_class: err.error_class().name().to_owned(),
        };
        self.end(reason, self.owed).await;
        err
    }

    /// No usable manifest: a bad state file ends with `state_read_error` and a `Full` check still
    /// owed (r29, r30); a damaged manifest ends `failed`.
    async fn unusable(&self, file: String, cause: String, state: bool) -> KrishivError {
        let err = KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(
            InternalError {
                message: format!("checkpoint file `{file}` cannot be used: {cause}"),
            }
            .into(),
        );
        if state {
            self.end(
                EndReason::StateReadError { file, cause },
                VerifyOutcome::Pending,
            )
            .await;
            err
        } else {
            self.failed(err).await
        }
    }

    async fn end(&self, reason: EndReason, verify: VerifyOutcome) {
        self.ended.store(true, Ordering::Relaxed);
        let end = GenerationEnd {
            reason,
            verify,
            state_removed: true,
            last_manifest: None,
        };
        // A failed write leaves the generation unexplained: counted, the safe side.
        let _ = self.log.create_end(self.generation, &end).await;
    }
}

#[cfg(test)]
mod tests;
