// SPDX-License-Identifier: Apache-2.0
//! [`start`]: S0 §5.4 steps 1 to 3a over the checkpoint log (writer-token design §3), the part of
//! a streaming query's start that decides which checkpoint it restores from before any state is
//! cloned.
//!
//! 1. The read-only checks: a missing `metadata`, a log whose head is closed or unreadable, a
//!    commit marker above the newest checkpoint, the downgrade check (D5), `maxFailedStarts`
//!    (D3), then for each candidate its plan features, key groups and snapshot records (D5), the
//!    plan (D1, D2), `maxAncestors` (D3), the fall-back conditions and the replay. A start refused
//!    here writes nothing. Then, on a local disk, the names of all files found are synced, and
//!    the bytes of those of a build that did not sync them, after which the checks run again. That
//!    happens once: after it only files that came since are synced, before the checks and again
//!    between them and step 2, so that a run that still writes cannot hold the start up with the
//!    size of its checkpoint. A store that does not refuse a second create is refused.
//! 2. It creates the next log slot as a `start` entry. A slot already taken starts over; another
//!    start above it means this one was replaced.
//! 3. It writes `generations/<g>` with the verify depth it owes (D4), chooses again on the final
//!    list, now verifying the state files, and writes `generations/<g>.restore`.
//!
//! The plan's sources get their ids from the newest epoch record and the newest `.restore` (D9,
//! [`crate::source_ids`]): once with the read-only checks, and again on the final list.
//!
//! The plan checks, the snapshots' ancestry and their verification come from the caller
//! ([`StartChecks`]): the runtime implements it over the analyzed plan and the state backend.
//! The background `Full` check a `Structure` start owes is [`Started::background`]
//! ([`super::background`]).
//!
//! A start that fails after it took its generation writes its end record itself, with
//! `state_removed: true` (it cloned nothing) and the `verify` it owed, so it is not counted as a
//! failed start (D3) and a `Full` check that was due stays due (D2's rule). If that write fails,
//! the next start counts the generation as unexplained, the safe side.

use std::collections::HashSet;
use std::future::Future;

use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, InternalError, InvalidLogVersionMaxSupportedVersion,
    KrishivError, KrishivStreamCheckpointPlanFeatures, KrishivStreamKeyHashMismatch,
    KrishivStreamStateAncestryLimit, StreamingCheckpointMissingMetadataFile,
};
use krishiv_kernels::hash::routing::KEY_GROUP_VERSION;
use krishiv_plan_codec::ReaderFeatures;
pub use krishiv_state::VerifyError;
use krishiv_state::{InPlace, StateSnapshot};
use krishiv_types::stream::EpochId;

use super::FailedStarts;
use super::background::BackgroundCheck;
use super::replay::{ConfSource, Replay, ReplayFiles, StoredRecord, plan_replay};
use super::sinks::PlanSinks;
use super::token::{FormatVersions, NamedOutcome, StartReport, WriterClaim};
use crate::checkpoint_file::{CheckpointFileError, concurrent_update, refused_file};
use crate::checkpoint_level::{CHECKPOINT_LEVEL, SYNCED_LEVEL, level_of};
use crate::checkpoint_log::{Above, CheckpointLog, outrun};
use crate::coordinator::retention::fall_back_limit;
use crate::generation::{
    EndReason, FallBack, GenerationEnd, GenerationFiles, GenerationRestore, GenerationStart,
    OnCorruptCheckpoint, SkippedManifest, VerifyDepth, VerifyOutcome,
};
use crate::log_entry::{EntryBody, EntryHeader, StartBody, entry_path};
use crate::log_view::{LogHeadError, LogView};
use crate::manifest::Manifest;
use crate::record::record_path;
use crate::source_ids::{PlanSources, SourceEntry, SourceMatch, match_sources};

/// Above this ancestry depth a start warns and submits the compaction before catch-up (design
/// D3: 4K = 32).
pub const ANCESTRY_WARNING: u16 = 32;

/// How often a start on a local disk tries again because a live run wrote files before the start had
/// synced them and had its slot.
const MAX_OVERTAKEN: u32 = 32;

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
    /// The state backends this start reads (`StateSnapshot::backend` names, e.g. `memory`,
    /// `slatedb`); a snapshot of another backend is a hard error, never fallen back from (D5).
    /// The first is the one it writes, which the generation record names; none for a query
    /// without state.
    pub state_backends: Vec<String>,
    /// The `H_kg` version the pipeline's stateful operators need: the highest
    /// [`key_group_version`](krishiv_kernels::hash::routing::key_group_version) of their keys; a
    /// manifest of another is refused (D5). Always from the plan, never a session setting: a conf
    /// here would let one start read another's key groups.
    pub key_group_hash: u32,
    /// The number of key groups this build routes to (`KEY_GROUPS`); a manifest with another
    /// count is refused (D5). Always the build's constant, never a session setting.
    pub key_groups: u32,
    /// The ADR 0040 plan features this build implements (E22); a manifest that needs another one
    /// is refused, never fallen back from (D5). `ReaderFeatures::all()` outside tests.
    pub plan_features: ReaderFeatures,
    /// The plan's sources, matched with the checkpoint's (design D9).
    pub sources: PlanSources,
    /// When the start began, in milliseconds since the Unix epoch.
    pub started_at_ms: i64,
    /// The writer token and what else the start claims of the checkpoint.
    pub claim: WriterClaim,
}

/// What a start needs from the plan and the state backend.
pub trait StartChecks {
    /// D1 and D2: the plan's operators and their key and value schemas against `manifest`'s.
    /// Runs before any state is read.
    ///
    /// # Errors
    /// The refusal, which ends the start.
    fn check_plan(&self, manifest: &Manifest) -> Result<(), KrishivError>;

    /// The format versions and required features inside the state files `manifest` names. Runs for
    /// each checkpoint a start may restore, the first time before the start writes anything: a
    /// build that cannot read the state must not stop a run that can.
    ///
    /// Damage and missing files are no error here; [`verify`](Self::verify) finds them.
    ///
    /// # Errors
    /// The version error, which ends the start and is never fallen back from, or the store's.
    fn check_formats(
        &self,
        manifest: &Manifest,
    ) -> impl Future<Output = Result<(), KrishivError>> + Send {
        let _ = manifest;
        std::future::ready(Ok(()))
    }

    /// The checks of a start that restores nothing. Runs before `.restore` is written, so a
    /// refusal is recorded as any other.
    ///
    /// # Errors
    /// The refusal, which ends the start.
    fn check_fresh(&self) -> Result<(), KrishivError> {
        Ok(())
    }

    /// The conditions of a fall-back to `restored` that need the plan (S0 §5.4 step 3a (ii), (iv),
    /// (v), (vi)): the epochs after it run again, so the plan must give the same rows, its
    /// sources must still have them and its stateful operators must be the same. `cleaned_past`
    /// says that a destructive source may already have cleaned past `restored`.
    ///
    /// # Errors
    /// The refusal, which names what cannot be run again.
    fn check_fall_back(&self, restored: &Manifest, cleaned_past: bool) -> Result<(), KrishivError>;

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
#[derive(Debug, Clone)]
pub struct Started {
    /// The generation this start created.
    pub generation: u32,
    /// The log slot of its `start` entry; the run's first checkpoint takes the next one.
    pub start_slot: u64,
    /// The header of that entry.
    pub start_header: EntryHeader,
    /// The verify depth it ran.
    pub verify: VerifyDepth,
    /// The manifest it restores from (A after a fall-back); `None` for a fresh query.
    pub restored: Option<Manifest>,
    /// The newest checkpoint epoch of the log, readable or not.
    pub b_max: Option<u64>,
    /// Set after a fall-back.
    pub fall_back: Option<FallBack>,
    /// The failed starts since the newest manifest (warned about from 10).
    pub failed_starts: FailedStarts,
    /// The deepest ancestry the start's instances will have: one more than the deepest snapshot of
    /// the restored manifest, as each is cloned, or that depth itself with `reopen`; 0 when nothing is cloned.
    pub depth: u16,
    /// The limit `depth` was checked against (`krishiv.stream.recovery.maxAncestors`; 0 is none), for
    /// the clones a `reopen` start makes after all.
    pub max_ancestors: u32,
    /// Whether the run directly before this one closed every instance with exactly the state of `restored`
    /// ([`GenerationEnd::closed_at`]), so that the state may go on in the same instances. It holds for the
    /// first open of this start: a commit after it changes the instances.
    pub reopen: bool,
    /// The background `Full` check this start owes: a `Structure` start under an effective
    /// `previous` that restores state (S0 §5.4 step 3a r28).
    pub background: Option<BackgroundCheck>,
    /// The plan's sources with their ids, in plan order (design D9).
    pub sources: Vec<SourceEntry>,
    /// The checkpoint's sources the plan no longer has, for the start's log.
    pub removed_sources: Vec<SourceEntry>,
    /// The epochs to run again and the first new one.
    pub replay: Replay,
    /// The records, cuts and markers the replay was planned on.
    pub replay_files: ReplayFiles,
    /// The epoch record whose settings the run takes; `None` for the session's.
    pub conf_record: Option<StoredRecord>,
    /// The state formats of this build and of the checkpoint before this start.
    pub formats: FormatVersions,
}

impl Started {
    /// How each state of this start may go on in the instance it was in, at its first open; `None` when it must
    /// be copied.
    #[must_use]
    pub fn in_place(&self) -> Option<InPlace> {
        self.reopen.then_some(InPlace {
            // The check in the background reads the checkpoint's files only.
            verify: (self.background.is_none()).then_some(self.verify),
            max_ancestors: self.max_ancestors,
        })
    }

    /// Whether the start warns about its ancestry depth and submits the compaction early (D3).
    #[must_use]
    pub fn depth_warning(&self) -> bool {
        self.depth > ANCESTRY_WARNING
    }

    /// What the start tells its caller about the writer token, given every sink of the plan.
    #[must_use]
    pub fn report(&self, sinks: &PlanSinks) -> StartReport {
        StartReport {
            checkpoint_enforced: true,
            sinks: sinks
                .iter()
                .map(|(id, sink)| (id.clone(), sink.enforces_writer_token()))
                .collect(),
            formats: self.formats,
        }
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

/// Why a start stopped before it was done.
pub(super) enum Stop {
    /// A check or a limit refused, or the store failed.
    Refused(KrishivError),
    /// No usable checkpoint; `state` when a state file, not the log entry, is the bad one.
    Unusable {
        file: String,
        cause: String,
        state: bool,
    },
    /// The log has an entry that was not there when it was listed.
    Moved,
    /// The named rollback runs already and has checkpoints of its own; nothing was written.
    AlreadyStarted { expected: u64, token: u64 },
}

impl From<KrishivError> for Stop {
    fn from(e: KrishivError) -> Self {
        Self::Refused(e)
    }
}

/// What the read-only part of a start found: the slot and the generation it will take.
struct Look {
    slot: u64,
    generation: u32,
    header: EntryHeader,
    verify: VerifyDepth,
    full_due: bool,
    /// [`GenerationEnd::closed_at`] of the generation directly before this one.
    closed_at: Option<u64>,
    failed_starts: FailedStarts,
    formats: FormatVersions,
    /// [`every_run_synced`].
    synced: bool,
}

/// The checkpoint a start restores from, and the epochs it runs again after it.
struct Choice {
    restored: Option<Manifest>,
    depth: u16,
    fall_back: Option<FallBack>,
    files: ReplayFiles,
    replay: Replay,
    conf: Option<StoredRecord>,
}

/// S0 §5.4 steps 1 to 3a over `log` (module docs).
///
/// # Errors
/// The refusal of a check, `KRISHIV_STREAM_WRITER_FENCED` or, without a writer token,
/// `CONCURRENT_STREAM_LOG_UPDATE` when another run took the log, or a store error.
///
/// `INTERNAL_ERROR` when the sources cannot get their ids (D9): the newest epoch record or
/// `.restore` does not read, there are checkpoints or a record but no `.restore`, or the plan's
/// sources do not match the checkpoint's. `CONCURRENT_STREAM_LOG_UPDATE` also when a later start may
/// have given this one's new source ids too, and when, on a local disk, a live run of this root writes
/// checkpoints faster than this start can sync them: nothing is written then.
pub async fn start<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
) -> Result<Started, KrishivError> {
    match attempt(log, config, checks, &mut false).await? {
        Attempt::Started(started) => Ok(*started),
        Attempt::AlreadyStarted { expected, token } => Err(refused_file(
            format!(
                "the rollback to checkpoint {expected} with token {token} has already started and \
                 has newer checkpoints"
            ),
            None,
        )),
    }
}

/// [`start`] for a claim that names a checkpoint, with what is known of the rollback afterwards.
/// `Ok(None)`: it had started in an earlier call and has newer checkpoints; nothing was written.
/// An error with [`NamedOutcome::Started`] says that the rollback stands but this run failed.
pub async fn start_named<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
) -> (NamedOutcome, Result<Option<Box<Started>>, KrishivError>) {
    let mut wrote = false;
    match attempt(log, config, checks, &mut wrote).await {
        Ok(Attempt::Started(started)) => (NamedOutcome::Started, Ok(Some(started))),
        Ok(Attempt::AlreadyStarted { .. }) => (NamedOutcome::Started, Ok(None)),
        Err(e) => {
            let outcome = NamedOutcome::after(log, &config.claim, wrote).await;
            (outcome, Err(e))
        }
    }
}

/// How an attempt that did not fail ended.
enum Attempt {
    Started(Box<Started>),
    AlreadyStarted { expected: u64, token: u64 },
}

/// The start itself. `wrote` is set once an entry was created, or may have been.
async fn attempt<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
    wrote: &mut bool,
) -> Result<Attempt, KrishivError> {
    let claim = &config.claim;
    // Whether this start has synced what it found.
    let mut synced = false;
    let mut exclusive = false;
    let mut overtaken = 0;
    let mut tried = None;
    loop {
        // Every way back to here counts, wherever in the last attempt the other run wrote. To write the
        // entry first and sync afterwards would end this in any case, but a power failure in between
        // could leave the entry above a checkpoint that is gone. An object store has no syncs that
        // hold a start up.
        if overtaken > MAX_OVERTAKEN && log.needs_syncs() {
            return Err(outrun(tried));
        }
        overtaken += 1;
        let found = if synced {
            // Another run took the slot, or may have while the files were synced, and it can be of a
            // build that does not sync them. Before the look, which reads the log: from there on
            // little is left to sync, and the entry is written before the other run's next one.
            log.sync_added(&log.found_for_entry().await?).await?;
            None
        } else {
            // Listed before the look, which then sees the run behind each of these. A file that
            // comes later is not in the list, so its bytes are synced below.
            Some(log.found().await?)
        };
        let look = match look(log, config, checks).await {
            Ok(look) => look,
            Err(Stop::Moved) => continue,
            Err(Stop::Refused(e)) => return Err(e),
            Err(Stop::Unusable { file, cause, .. }) => return Err(unusable_error(&file, &cause)),
            Err(Stop::AlreadyStarted { expected, token }) => {
                return Ok(Attempt::AlreadyStarted { expected, token });
            }
        };
        tried = Some(look.slot);
        // The start entry must not outlive a power failure that takes back a file it rests on.
        if let Some(found) = found {
            synced = true;
            if log.sync_all_found(found, look.synced).await? {
                continue;
            }
        }
        // Nor one that came since and that the look had no need to read, as the restored epoch's
        // record or its sources' entries: a run writes those before the checkpoint, so they are in
        // this list. Only what the entry rests on: each file more gives a live run the time to take
        // the slot once again.
        log.sync_added(&log.found_for_entry().await?).await?;
        let body = EntryBody::Start(StartBody {
            update_id: claim.update_id.clone(),
            expected_checkpoint: claim.expected_checkpoint,
            checkpoint_level: CHECKPOINT_LEVEL,
        });
        // Every file from here on relies on it, and nothing is written yet.
        if !exclusive {
            log.require_exclusive_create().await?;
            exclusive = true;
        }
        let before = std::mem::replace(wrote, true);
        if !log.create_entry(look.slot, &look.header, &body).await? {
            *wrote = before;
            continue;
        }
        match log.above(look.slot, claim.token).await? {
            None => {}
            // Another start, a fence or a seal came after this one: it was replaced.
            Some(Above::Replaced { slot, token }) => return Err(claim.replaced(slot, token)),
            // The slot was one that retention had freed.
            Some(Above::Other { .. }) => continue,
        }
        let record = GenerationStart {
            started_at_ms: config.started_at_ms,
            on_corrupt_checkpoint: config.on_corrupt_checkpoint,
            destructive_hold_back: config.destructive_hold_back,
            verify: look.verify,
            state_format_version: config.state_format_version,
            state_store: config.state_backends.first().cloned(),
            checkpoint_level: CHECKPOINT_LEVEL,
        };
        log.create_start(look.generation, &record).await?;
        let refusal = Refusal {
            log,
            generation: look.generation,
            owed: if look.full_due {
                VerifyOutcome::Pending
            } else {
                VerifyOutcome::NotNeeded
            },
        };
        // The entry has stopped the run before, so what that one added besides is synced now, before
        // the restore relies on it: the commit markers and the hints.
        let rest = async { log.sync_added(&log.found().await?).await };
        if let Err(e) = rest.await {
            return Err(refusal.failed(e).await);
        }
        let slot = look.slot;
        return match restore_point(log, config, checks, look).await {
            Ok(started) => Ok(Attempt::Started(Box::new(started))),
            Err(Stop::Refused(e)) => Err(refusal.failed(e).await),
            Err(Stop::Moved) => Err(refusal.failed(claim.moved(log, slot).await).await),
            Err(Stop::AlreadyStarted { .. }) => {
                Err(refusal.failed(concurrent_update(&entry_path(slot))).await)
            }
            Err(Stop::Unusable { file, cause, state }) => {
                Err(refusal.unusable(file, cause, state).await)
            }
        };
    }
}

/// Every check a start can make without writing: a start refused here leaves no trace, so the
/// `Full` check the previous generation owes stays due by itself.
async fn look<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
) -> Result<Look, Stop> {
    // Before the log: a live older run writes a checkpoint's entry first and then its marker, so the view has the
    // entry of every marker in this list.
    let marked = log.commit_epochs().await?.into_iter().max();
    let mut view = log.view().await?;
    if !log.has_metadata().await? && (view.head_slot().is_some() || log.has_epoch_records().await?)
    {
        return Err(KrishivError::from(StreamingCheckpointMissingMetadataFile {
            checkpoint_location: log.location(),
        })
        .into());
    }
    let (slot, mut generation) = view.next_start().map_err(KrishivError::from)?;
    // A power failure can leave a run's generation files without its log entry: its number is taken.
    let previous = log.newest_generation().await?;
    if let Some(previous) = previous.filter(|g| *g >= generation) {
        let next = previous.checked_add(1);
        generation = next.ok_or_else(|| {
            KrishivError::from(LogHeadError::Exhausted {
                path: GenerationStart::path(previous),
            })
        })?;
    }
    config.claim.check_head(&view)?;
    let head = view.head().map_err(KrishivError::from)?;
    let header = EntryHeader::start(head, config.claim.token, generation);
    let header = config.claim.named(log, &mut view, header, slot).await?;

    let (full_due, closed_at) = match previous {
        None => (false, None),
        Some(previous) => {
            let end = log.end(previous).await?;
            // A start that died before it wrote its generation record leaves a gap. It opened nothing, but one
            // that is only slow may still do so: the instances are not ours alone then.
            let closed_at = match &end {
                Some(Ok(end)) if previous.checked_add(1) == Some(generation) => end.closed_at,
                _ => None,
            };
            (full_due_after(end.as_ref()), closed_at)
        }
    };
    let verify = if full_due || config.verify_state == VerifyDepth::Full {
        VerifyDepth::Full
    } else {
        VerifyDepth::Structure
    };

    let b_max = view.highest_epoch().map_err(KrishivError::from)?;
    if let Some(c) = marked
        && b_max.is_none_or(|b| c > b.0)
    {
        let newest = b_max.map_or_else(|| "none".to_owned(), |b| b.0.to_string());
        return Err(KrishivError::from(InternalError {
            message: format!(
                "commit marker `commits/{c}` is above the newest manifest ({newest}): the \
                 checkpoint at {} is inconsistent",
                log.location()
            ),
        })
        .into());
    }

    // The newest manifest that reads: the runs after its generation saved nothing. Below one with a
    // damaged snapshot the next one is read too, which the start may fall back to: it can lie below
    // the hint, so the whole log counts then.
    let mut whole = false;
    let (newest, written_in) = loop {
        let (newest, written_in, intact) = newest_manifest(&view, &config.state_backends);
        let newest = newest.cloned();
        if intact {
            break (newest, written_in);
        }
        if log.read_next(&mut view).await? {
            continue;
        }
        if whole {
            break (newest, written_in);
        }
        if !log.extend(&mut view).await? {
            return Err(Stop::Moved);
        }
        whole = true;
    };
    let after = newest.as_ref().map(|m| m.generation);
    // One more than the runs after it: the checkpoint's own run says which format it wrote.
    let mut generations = log
        .generations(after.and_then(|g| g.checked_sub(1)))
        .await?;
    let formats = FormatVersions {
        build: config.state_format_version,
        root: generations
            .iter()
            .filter_map(|g| {
                g.start
                    .as_ref()
                    .ok()?
                    .state_format_in(&config.state_backends)
            })
            // That run's record can be lost: the checkpoint itself says what it was written in.
            .chain(written_in)
            .max(),
        level_build: CHECKPOINT_LEVEL,
        // A start that died before it wrote its generation record says it in its log entry.
        level_root: generations
            .iter()
            .filter_map(|g| g.start.as_ref().ok().map(|s| s.checkpoint_level))
            .chain(
                view.entries()
                    .filter_map(|(_, entry)| match &entry.ok()?.body {
                        Ok(EntryBody::Start(start)) => Some(start.checkpoint_level),
                        _ => None,
                    }),
            )
            .chain(newest.as_ref().map(level_of))
            .max(),
    };
    let synced = every_run_synced(&view, &generations, after, generation);
    generations.retain(|g| after.is_none_or(|a| g.generation > a));
    crate::generation::check_downgrade(
        &generations,
        after,
        config.state_format_version,
        &config.state_backends,
    )?;
    let failed_starts = FailedStarts::count(&generations, generation);
    failed_starts.check(config.max_failed_starts)?;
    config.claim.check_format(formats)?;
    let b_max = view.highest_epoch().map_err(KrishivError::from)?;
    source_ids(log, config, b_max.map(|b| b.0)).await?;

    choose(
        log, config, checks, &mut view, &header, None, None, closed_at,
    )
    .await?;
    Ok(Look {
        slot,
        generation,
        header,
        verify,
        full_due,
        closed_at,
        failed_starts,
        formats,
        synced,
    })
}

/// Whether the runs whose files the start of `next` may rely on are all known to have synced them: each
/// one from the newest checkpoint's (`after`) on, and each start in the entries that were read.
///
/// The first of them has synced what it found, so the runs before it do not matter. The highest level
/// does not tell: a run of an older build may have come after one of this level, or may still have been
/// writing then.
fn every_run_synced(
    view: &LogView,
    generations: &[GenerationFiles],
    after: Option<u32>,
    next: u32,
) -> bool {
    let recorded = generations
        .iter()
        .filter_map(|g| Some((g.generation, g.start.as_ref().ok()?.checkpoint_level)));
    let entered = view.entries().filter_map(|(_, entry)| {
        let entry = entry.ok()?;
        match &entry.body {
            Ok(EntryBody::Start(start)) => Some((entry.header.generation?, start.checkpoint_level)),
            _ => None,
        }
    });
    let mut known = HashSet::new();
    for (generation, level) in recorded.chain(entered) {
        if level < SYNCED_LEVEL {
            return false;
        }
        known.insert(generation);
    }
    // A run that left neither record nor entry can be of any build.
    let first = after.unwrap_or(0);
    first < next && (first..next).all(|g| known.contains(&g))
}

/// A checkpoint that cannot be used and may be fallen back from.
struct Bad {
    file: String,
    cause: String,
    state: bool,
}

/// The newest manifest that reads among the entries `view` has read, the highest state format of
/// `backends` in it and in those below it down to the first one whose snapshots all pass their
/// checksums, and whether there is such a one. A snapshot that fails its checksum says nothing.
fn newest_manifest<'a>(
    view: &'a LogView,
    backends: &[String],
) -> (Option<&'a Manifest>, Option<u16>, bool) {
    let (mut newest, mut written_in) = (None, None);
    for manifest in view.candidates().filter_map(|c| c.manifest.ok()) {
        newest.get_or_insert(manifest);
        let mut intact = true;
        for snapshot in manifest.state.values().flatten() {
            if !snapshot.checksum_ok() {
                intact = false;
            } else if backends.iter().any(|b| **b == *snapshot.backend) {
                written_in = written_in.max(Some(snapshot.format_version));
            }
        }
        if intact {
            return (newest, written_in, true);
        }
    }
    (newest, written_in, false)
}

/// Checks one manifest, and its state files when `verify` is given. `in_place`: the start goes on in
/// the instances that wrote it, so none gets one level deeper. A refusal no fall-back can
/// help with is the outer error.
async fn usable<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
    manifest: &Manifest,
    (slot, head): (u64, Option<u64>),
    (verify, in_place): (Option<VerifyDepth>, bool),
) -> Result<Result<u16, Bad>, Stop> {
    let entry = entry_path(slot);
    // Before the plan check, `verify` and the depth limit (Fable r1 P2).
    let features = manifest.plan_features.iter().map(String::as_str);
    if let Some(e) = missing_features(config, &entry, &manifest.engine_version, features) {
        return Err(e.into());
    }
    check_key_groups(config, manifest, &entry)?;
    let mut result = match check_snapshots(config, manifest, &entry)? {
        Some(damage) => Err(damage),
        None => Ok(()),
    };
    if result.is_ok() {
        checks.check_plan(manifest)?;
        checks.check_formats(manifest).await?;
        if let Some(depth) = verify {
            result = verify_all(checks, manifest, depth).await;
        }
    }
    match result {
        Ok(()) => {
            // The limit applies to the manifest the start restores from, known only after its
            // state verified.
            let (depth, instance) = clone_depth(checks, manifest, in_place);
            if verify.is_some()
                && config.max_ancestors != 0
                && u32::from(depth) > config.max_ancestors
            {
                return Err(KrishivError::from(KrishivStreamStateAncestryLimit {
                    depth: depth.to_string(),
                    instance,
                    key: "`krishiv.stream.recovery.maxAncestors`".to_owned(),
                    limit: config.max_ancestors.to_string(),
                })
                .into());
            }
            Ok(Ok(depth))
        }
        Err(VerifyError::Store(e)) => Err(e.into()),
        Err(VerifyError::Missing { file }) => {
            // A live run may have written a newer entry and retired this one with its files.
            let now = log.slots(None).await?;
            if now.last().copied() > head || !now.contains(&slot) {
                return Err(concurrent_update(&entry).into());
            }
            Ok(Err(Bad {
                file,
                cause: "missing".to_owned(),
                state: true,
            }))
        }
        Err(VerifyError::Damaged { file, cause }) => Ok(Err(Bad {
            file,
            cause,
            state: true,
        })),
    }
}

/// Step 3a: the newest usable checkpoint of `view`, falling back under `previous`, and the
/// replay after it. Without `verify` no state is read. `own` is the generation of this start,
/// whose own settings do not count for what earlier runs may have cleaned. `header` is that of
/// this start's entry. Writes nothing.
///
/// A start that names a checkpoint restores that one or none. No start goes back past the
/// checkpoint of the log's last rollback: what is below it was given up.
///
/// `closed_at`: the epoch whose state the run directly before this one left in its instances.
#[expect(
    clippy::too_many_arguments,
    reason = "both passes of a start give the same parts, known at different times"
)]
async fn choose<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
    view: &mut LogView,
    header: &EntryHeader,
    verify: Option<VerifyDepth>,
    own: Option<u32>,
    closed_at: Option<u64>,
) -> Result<Choice, Stop> {
    let expected = config.claim.expected_checkpoint;
    let b_max = view.highest_epoch().map_err(KrishivError::from)?;
    let mut skipped = Vec::new();
    let mut last_bad: Option<Bad> = None;
    let mut chosen = None;
    let mut newest = None;
    let mut index = 0;
    loop {
        while view.candidates().nth(index).is_none() && log.read_next(view).await? {}
        let Some(candidate) = view.candidates().nth(index) else {
            break;
        };
        index += 1;
        let slot = candidate.slot;
        let newest = *newest.get_or_insert(slot);
        let epoch = candidate.header.and_then(|h| h.epoch);
        if last_bad.is_some() && epoch.is_some() && epoch < header.rollback_epoch {
            break;
        }
        // Until the first checkpoint after an operator's fence, a named start may pass the
        // damaged entry.
        let strict = expected.is_some() && header.rebuilt_slot.is_none_or(|r| newest > r);
        let bad_header = candidate.header.is_none();
        let read = candidate.manifest.cloned().map_err(Clone::clone);
        let entry = entry_path(slot);
        let bad = match read {
            Ok(manifest) => {
                let at = (slot, view.head_slot());
                let in_place = last_bad.is_none() && closed_at == Some(manifest.epoch.0);
                let how = (verify, in_place);
                match usable(log, config, checks, &manifest, at, how).await? {
                    Ok(depth) => {
                        chosen = Some((slot, manifest, depth));
                        break;
                    }
                    Err(bad) => bad,
                }
            }
            Err(e) if e.is_corrupt() => Bad {
                file: entry,
                cause: if bad_header {
                    format!(
                        "{e}; `krishiv.stream.recovery.onCorruptCheckpoint` = `previous` lets a \
                         start fall back past it"
                    )
                } else {
                    e.to_string()
                },
                state: false,
            },
            Err(e) => return Err(intact_unreadable(config, &entry, &e).into()),
        };
        if strict || config.on_corrupt_checkpoint == OnCorruptCheckpoint::Fail {
            let Bad { file, cause, state } = bad;
            return Err(Stop::Unusable { file, cause, state });
        }
        // The first bad one: from here on the whole log counts, not only what the hint covers.
        if last_bad.is_none() && !log.extend(view).await? {
            return Err(Stop::Moved);
        }
        skipped.push(SkippedManifest {
            slot,
            epoch,
            reason: format!("`{}`: {}", bad.file, bad.cause),
        });
        last_bad = Some(bad);
    }

    if let Some(expected) = expected
        && last_bad.is_none() | chosen.is_some()
        && chosen.as_ref().map(|(_, m, _)| m.epoch.0) != Some(expected)
    {
        return Err(refused_file(
            format!("the start names checkpoint {expected}, which is not the one it would restore"),
            None,
        )
        .into());
    }
    let restored_slot = chosen.as_ref().map(|(slot, _, _)| *slot);
    let (restored, depth, fall_back) = match (chosen, last_bad) {
        (Some((_, manifest, depth)), None) => (Some(manifest), depth, None),
        (Some((slot, manifest, depth)), Some(bad)) => {
            // Before anything of the older checkpoint is used: its state may be gone.
            let missing = missing_above(log, view, slot).await?;
            let refused = match fall_back_limit(view, &missing) {
                Ok(kept_from) if manifest.epoch >= kept_from => None,
                Ok(kept_from) => Some(format!(
                    "state from before checkpoint {} may be removed already",
                    kept_from.0
                )),
                Err(why) => Some(why),
            };
            if let Some(why) = refused {
                let Bad { file, cause, state } = bad;
                let cause = format!(
                    "{cause}; a start cannot fall back to checkpoint {}: {why}",
                    manifest.epoch.0
                );
                return Err(Stop::Unusable { file, cause, state });
            }
            let cleaned_past = view.checkpoint_between(slot).map_err(KrishivError::from)?
                || log
                    .generations(manifest.generation.checked_sub(1))
                    .await?
                    .iter()
                    .filter(|g| Some(g.generation) != own)
                    .any(|g| g.start.as_ref().map_or(true, |s| !s.destructive_hold_back));
            checks.check_fall_back(&manifest, cleaned_past)?;
            let fall_back = FallBack {
                skipped,
                b_max: b_max.map_or(0, |b| b.0),
                cleanup_floor: manifest.staged_cleanup_floor.map_or(0, |(_, e)| e.0),
            };
            (Some(manifest), depth, Some(fall_back))
        }
        (None, Some(Bad { file, cause, state })) => {
            return Err(Stop::Unusable { file, cause, state });
        }
        (None, None) => {
            checks.check_fresh()?;
            (None, 0, None)
        }
    };

    // The newest epoch is not asked for when its checkpoint lies before a rollback or before an
    // operator's fence: those epochs were given up.
    let given_up = header.rollback_slot.max(header.rebuilt_slot);
    let required = match (&fall_back, newest) {
        (Some(_), Some(slot)) if given_up.is_none_or(|g| slot > g) => b_max,
        _ => None,
    };
    let mut files = log
        .replay_files(restored.as_ref(), required, header.rollback_slot)
        .await?;
    // A checkpoint above the fence settled its branches, and a later rollback left them out.
    files.operator_fence = header
        .rebuilt_slot
        .is_some_and(|fence| Some(fence) > restored_slot.max(header.rollback_slot));
    let replay = plan_replay(&files).map_err(KrishivError::from)?;
    let conf = match replay.conf {
        ConfSource::Session => None,
        ConfSource::Record(epoch) => match files.records.get(&epoch) {
            Some(Ok(record)) => Some(record.clone()),
            _ => return Err(missing_record(epoch).into()),
        },
        ConfSource::Checkpoint(epoch) => match log.record(epoch).await? {
            Some(Ok(record)) => Some(record),
            Some(Err(e)) => {
                let message = format!("`{}` cannot be read: {e}", record_path(epoch));
                return Err(refused_file(message, Some(e)).into());
            }
            None => return Err(missing_record(epoch).into()),
        },
    };
    Ok(Choice {
        restored,
        depth,
        fall_back,
        files,
        replay,
        conf,
    })
}

/// The slots above the checkpoint in `slot` that no entry is in. The listing left them out, so
/// each is looked up by its number: one that is there means the listing was not complete, and the
/// start reads the log again.
async fn missing_above(log: &CheckpointLog, view: &LogView, slot: u64) -> Result<Vec<u64>, Stop> {
    let mut missing = Vec::new();
    let mut next = slot.saturating_add(1);
    let mut listed: Vec<u64> = view
        .entries()
        .map(|(s, _)| s)
        .filter(|s| *s > slot)
        .collect();
    listed.sort_unstable();
    for s in listed {
        for absent in next..s {
            if log.has_entry(absent).await? {
                return Err(Stop::Moved);
            }
            missing.push(absent);
        }
        next = s.saturating_add(1);
    }
    Ok(missing)
}

/// The refusal of a start whose settings come from a record that is not there.
fn missing_record(epoch: EpochId) -> KrishivError {
    refused_file(
        format!(
            "`{}` is missing, and the restored checkpoint's settings are in it",
            record_path(epoch)
        ),
        None,
    )
}

/// The part of a start after it took its slot and generation: the choice again on the final
/// list, now with the state files verified, then `.restore`.
async fn restore_point<C: StartChecks + Sync>(
    log: &CheckpointLog,
    config: &StartConfig,
    checks: &C,
    look: Look,
) -> Result<Started, Stop> {
    let mut view = log.view().await?;
    if view.head_slot() != Some(look.slot) {
        return Err(Stop::Moved);
    }
    let own = Some(look.generation);
    let verify = Some(look.verify);
    let choice = choose(
        log,
        config,
        checks,
        &mut view,
        &look.header,
        verify,
        own,
        look.closed_at,
    )
    .await?;
    let restored_from = choice.restored.as_ref().map(|m| m.epoch.0);

    // Listed before `.restore`, so the check holds every checkpoint there is when it starts.
    let has_state = |m: &Manifest| m.state.values().any(|s| !s.is_empty());
    let background = match (&choice.restored, restored_from) {
        (Some(manifest), Some(epoch))
            if look.verify == VerifyDepth::Structure
                && config.on_corrupt_checkpoint == OnCorruptCheckpoint::Previous
                && has_state(manifest) =>
        {
            if !log.extend(&mut view).await? {
                return Err(Stop::Moved);
            }
            while log.read_next(&mut view).await? {}
            Some(BackgroundCheck {
                restored_from: epoch,
                held: view
                    .candidates()
                    .filter_map(|c| c.header.and_then(|h| h.epoch))
                    .collect(),
            })
        }
        _ => None,
    };
    let b_max = view.highest_epoch().map_err(KrishivError::from)?;
    let matched = source_ids(log, config, b_max.map(|b| b.0)).await?;
    let restore = GenerationRestore {
        restored_from,
        fall_back: choice.fall_back.clone(),
        sources: matched.sources.clone(),
        next_source_id: matched.next_source_id,
    };
    log.create_restore(look.generation, &restore).await?;
    // A start that took a later generation may have read the ids before this `.restore` was
    // there and given the same ones: the later start goes on, this one must not write a log.
    if matched.allocated
        && let Some(newer) = log
            .newest_generation()
            .await?
            .filter(|g| *g > look.generation)
    {
        return Err(concurrent_update(&GenerationStart::path(newer)).into());
    }
    let reopen =
        choice.fall_back.is_none() && restored_from.is_some() && look.closed_at == restored_from;
    Ok(Started {
        generation: look.generation,
        start_slot: look.slot,
        start_header: look.header,
        verify: look.verify,
        restored: choice.restored,
        b_max: b_max.map(|e| e.0),
        fall_back: choice.fall_back,
        failed_starts: look.failed_starts,
        depth: choice.depth,
        max_ancestors: config.max_ancestors,
        reopen,
        background,
        sources: matched.sources,
        removed_sources: matched.removed,
        replay: choice.replay,
        replay_files: choice.files,
        conf_record: choice.conf,
        formats: look.formats,
    })
}

/// The plan's sources with their ids (design D9).
async fn source_ids(
    log: &CheckpointLog,
    config: &StartConfig,
    b_max: Option<u64>,
) -> Result<SourceMatch, KrishivError> {
    let refused = |what: String| {
        KrishivError::from(InternalError {
            message: format!("{what} (checkpoint at {})", log.location()),
        })
    };
    // The newest record, also when the start falls back to an older manifest: its ids are in use.
    let record = match log.newest_record().await? {
        None => None,
        Some((_, Ok(r))) => Some(r),
        Some((_, Err(e @ CheckpointFileError::Version { .. }))) => return Err(e.into()),
        Some((epoch, Err(e))) => {
            return Err(refused(format!(
                "the newest epoch record, `{}`, holds the query's source ids and does not read: {e}",
                record_path(epoch)
            )));
        }
    };
    let restore = match log.newest_restore().await? {
        None if b_max.is_some() => {
            return Err(refused(
                "there are checkpoints but no `generations/<g>.restore`".to_owned(),
            ));
        }
        None => None,
        Some((_, Ok(r))) => Some(r),
        Some((_, Err(e @ CheckpointFileError::Version { .. }))) => return Err(e.into()),
        // An older file could give an id that is in use again.
        Some((g, Err(e))) => {
            return Err(refused(format!(
                "`{}` holds the query's source ids and does not read: {e}",
                GenerationRestore::path(g)
            )));
        }
    };
    let restore = restore
        .as_ref()
        .map(|r| (r.sources.as_slice(), r.next_source_id));
    let record = record.as_ref().map(|r| r.sources.as_slice());
    match_sources(&config.sources, record, restore).map_err(|e| refused(e.to_string()))
}

/// `KRISHIV_STREAM_CHECKPOINT_PLAN_FEATURES` when the manifest in `file` names plan features
/// this build lacks (E22): a newer build's plan, the version error's kind, never fallen back from.
fn missing_features<'a>(
    config: &StartConfig,
    file: &str,
    engine_version: &str,
    features: impl IntoIterator<Item = &'a str>,
) -> Option<KrishivError> {
    let missing = crate::manifest::missing_features(&config.plan_features, features);
    (!missing.is_empty()).then(|| {
        KrishivStreamCheckpointPlanFeatures {
            file: format!("`{file}`"),
            missing: missing.join(", "),
            version: engine_version.to_owned(),
        }
        .into()
    })
}

/// The hard error for the intact manifest in `file` that this build cannot use (D5, Fable r1
/// P1): a missing plan feature first, when the body still names its writer; then a newer format
/// (`INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION`); else an internal error naming the file and the
/// build that wrote it.
fn intact_unreadable(config: &StartConfig, file: &str, e: &CheckpointFileError) -> KrishivError {
    let CheckpointFileError::Body {
        written_by: Some(by),
        ..
    } = e
    else {
        if matches!(e, CheckpointFileError::Body { .. }) {
            return InternalError {
                message: format!("checkpoint file `{file}` is intact but does not decode: {e}"),
            }
            .into();
        }
        return e.clone().into();
    };
    let features = by.plan_features.iter().map(String::as_str);
    missing_features(config, file, &by.engine_version, features).unwrap_or_else(|| {
        InternalError {
            message: format!(
                "checkpoint file `{file}` was written by Krishiv {} and does not decode in this \
                 build: {e}",
                by.engine_version
            ),
        }
        .into()
    })
}

/// D5: a manifest whose key groups another hash version or count produced is refused, never
/// fallen back from (every retained manifest has the same ones). `config` holds what the pipeline
/// needs (`KEY_GROUPS` and the `H_kg` version of its keys), never a session setting. A version
/// above [`KEY_GROUP_VERSION`] is a newer build's; another version this build knows means that the
/// stateful operators changed. One number serves a pipeline of several operators because every
/// `H_kg` version equals the earlier ones, bit for bit, on the keys those route.
fn check_key_groups(
    config: &StartConfig,
    manifest: &Manifest,
    file: &str,
) -> Result<(), KrishivError> {
    if manifest.key_group_hash == config.key_group_hash && manifest.key_groups == config.key_groups
    {
        return Ok(());
    }
    let message = format!(
        "checkpoint file `{file}` (written by Krishiv {}) has {} key groups of hash version {}; this \
         query needs {} of hash version {}",
        manifest.engine_version,
        manifest.key_groups,
        manifest.key_group_hash,
        config.key_groups,
        config.key_group_hash
    );
    if manifest.key_group_hash > KEY_GROUP_VERSION {
        return Err(KrishivError::from(InvalidLogVersionMaxSupportedVersion {
            max_supported_version: KEY_GROUP_VERSION.to_string(),
            version: manifest.key_group_hash.to_string(),
        })
        .with_cause(InternalError { message }.into()));
    }
    if manifest.key_groups == config.key_groups && manifest.key_group_hash > 0 {
        return Err(KrishivStreamKeyHashMismatch {
            file: file.to_owned(),
            found: manifest.key_group_hash.to_string(),
            needed: config.key_group_hash.to_string(),
        }
        .into());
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
    file: &str,
) -> Result<Option<VerifyError>, KrishivError> {
    let mut damaged = None;
    for snapshot in manifest.state.values().flatten() {
        let ns = &snapshot.namespace;
        let what = format!(
            "the state snapshot of operator {:?}, key groups {}..{}, in `{file}`",
            ns.operator, snapshot.groups.start, snapshot.groups.end
        );
        if !snapshot.checksum_ok() {
            damaged.get_or_insert(VerifyError::Damaged {
                file: file.to_owned(),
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
                    "{what} was written by Krishiv {} with state backend `{}`, which this start \
                     does not use (it uses {}): start the query again, with a build that has it",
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

/// The deepest ancestry after the restore of `manifest`, and the name of that snapshot for the error:
/// one more than the snapshot's own for a clone, its own for an instance that goes on (`in_place`).
fn clone_depth<C: StartChecks>(checks: &C, manifest: &Manifest, in_place: bool) -> (u16, String) {
    let mut deepest = (0_u16, String::new());
    for snapshot in manifest.state.values().flatten() {
        let Some(d) = checks.ancestry_depth(snapshot) else {
            continue;
        };
        let d = d.saturating_add(u16::from(!in_place));
        if d > deepest.0 {
            let ns = &snapshot.namespace;
            deepest = (
                d,
                format!(
                    "operator {:?}, key groups {}..{}",
                    ns.operator, snapshot.groups.start, snapshot.groups.end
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

/// The error of a start without a usable checkpoint: `file` is the bad one.
fn unusable_error(file: &str, cause: &str) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(
        InternalError {
            message: format!("checkpoint file `{file}` cannot be used: {cause}"),
        }
        .into(),
    )
}

/// Ends a refused start (module docs).
struct Refusal<'a> {
    log: &'a CheckpointLog,
    generation: u32,
    owed: VerifyOutcome,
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
        let err = unusable_error(&file, &cause);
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
        let end = GenerationEnd {
            reason,
            verify,
            state_removed: true,
            last_manifest: None,
            closed_at: None,
        };
        // A failed write leaves the generation unexplained: counted, the safe side.
        let _ = self.log.create_end(self.generation, &end).await;
    }
}

#[cfg(test)]
mod tests;
