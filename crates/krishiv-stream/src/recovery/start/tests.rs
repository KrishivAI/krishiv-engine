// SPDX-License-Identifier: Apache-2.0
//! Tests of `start` (S0 §5.4 steps 1 to 3a) over an in-memory store and a fake [`StartChecks`]:
//! the metadata check, the generation and its verify depth (D4), the commit-marker assert, the
//! downgrade check and the limits (D3, D5), the plan refusal (D1, D2), and the fall-back.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use krishiv_common::error::ErrorClass;
use krishiv_types::stream::{EpochContext, EpochRecord, ProfileKind, SourceId, WatermarkView};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::*;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;
use crate::log_entry::{LOG_ENTRY_FORMAT_VERSION, encode_entry};
use crate::manifest::tests::sample;
use crate::plan_check::{
    Matching, OnDefinitionChange, OperatorDescriptor, check_manifest_operators,
};
use crate::record::tests::one_source_record;
use crate::record::{EpochCut, RecordHeader, encode_record};

mod operator;
mod rollback;
mod stores;
mod synced;
mod token;

const W: WriterId = WriterId([9; 16]);

#[derive(Clone, Copy)]
enum Bad {
    Damaged,
    Missing,
    /// Missing, and a newer manifest appears while the start runs (a live older coordinator).
    MissingWhileWritten,
    Store,
    /// Damaged, and the entry of epoch 1 is retired while the start runs (a live older
    /// coordinator), so the fall-back's read of it fails.
    DamagedWhileRetired,
    /// Usable, but another start takes generation 9 during the read.
    StartedMeanwhile,
}

/// Files by path below the root, with their bytes.
type Files = Vec<(String, Vec<u8>)>;

#[derive(Default)]
struct Fake {
    store: Option<Arc<InMemory>>,
    refuse_plan_at: Option<u64>,
    refuse_fall_back: bool,
    /// The epoch whose state files are in a format of a newer build.
    newer_files_at: Option<u64>,
    /// The epoch and `cleaned_past` of every `check_fall_back`.
    fall_backs: Mutex<Vec<(u64, bool)>>,
    /// When set, `check_plan` is the real D1/D2 check of these operators (ordinal matching).
    plan: Option<Vec<OperatorDescriptor>>,
    depth: Option<u16>,
    /// Per-handle depths, over `depth`.
    depth_of: HashMap<Vec<u8>, u16>,
    bad: HashMap<Vec<u8>, Bad>,
    verified: Mutex<Vec<(Vec<u8>, VerifyDepth)>>,
    /// Files that another run writes to `store` while the start looks, after it has read the log: the
    /// first of these lists in the first look, the next one in the next.
    meanwhile: Mutex<VecDeque<Files>>,
}

impl StartChecks for Fake {
    fn check_plan(&self, manifest: &Manifest) -> Result<(), KrishivError> {
        if self.refuse_plan_at == Some(manifest.epoch.0) {
            return Err(InternalError {
                message: "operator 4 is not in the plan".to_owned(),
            }
            .into());
        }
        match &self.plan {
            Some(plan) => check_manifest_operators(
                &manifest.operators,
                plan,
                Matching::Ordinal,
                true,
                OnDefinitionChange::Spark,
            )
            .map(drop),
            None => Ok(()),
        }
    }

    fn check_fall_back(&self, restored: &Manifest, cleaned_past: bool) -> Result<(), KrishivError> {
        if let Ok(mut f) = self.fall_backs.lock() {
            f.push((restored.epoch.0, cleaned_past));
        }
        if self.refuse_fall_back {
            return Err(InternalError {
                message: "`rand` can give other rows".to_owned(),
            }
            .into());
        }
        Ok(())
    }

    async fn check_formats(&self, manifest: &Manifest) -> Result<(), KrishivError> {
        let files = self.meanwhile.lock().ok().and_then(|mut f| f.pop_front());
        if let Some(store) = &self.store {
            for (rel, bytes) in files.unwrap_or_default() {
                put_raw(store, &rel, bytes).await;
            }
        }
        if self.newer_files_at == Some(manifest.epoch.0) {
            return Err(KrishivError::from(InvalidLogVersionMaxSupportedVersion {
                max_supported_version: "1".to_owned(),
                version: "2".to_owned(),
            }));
        }
        Ok(())
    }

    fn ancestry_depth(&self, snapshot: &StateSnapshot) -> Option<u16> {
        self.depth_of
            .get(snapshot.handle.as_ref())
            .copied()
            .or(self.depth)
    }

    fn verify(
        &self,
        snapshot: &StateSnapshot,
        depth: VerifyDepth,
    ) -> impl Future<Output = Result<(), VerifyError>> + Send {
        let handle = snapshot.handle.to_vec();
        if let Ok(mut v) = self.verified.lock() {
            v.push((handle.clone(), depth));
        }
        let bad = self.bad.get(&handle).copied();
        let store = self.store.clone();
        async move {
            let file = format!("sst-{}", String::from_utf8_lossy(&handle));
            match bad {
                None => Ok(()),
                Some(Bad::Damaged) => Err(VerifyError::Damaged {
                    file,
                    cause: "block checksum".to_owned(),
                }),
                Some(Bad::Missing) => Err(VerifyError::Missing { file }),
                Some(Bad::MissingWhileWritten) => {
                    if let Some(store) = store {
                        let _ = store
                            .put(
                                &Path::from(format!("q/{}", entry_path(99))),
                                PutPayload::from_static(b"x"),
                            )
                            .await;
                    }
                    Err(VerifyError::Missing { file })
                }
                Some(Bad::DamagedWhileRetired) => {
                    if let Some(store) = store {
                        let _ = store
                            .delete(&Path::from(format!("q/{}", entry_path(1))))
                            .await;
                    }
                    Err(VerifyError::Damaged {
                        file,
                        cause: "block checksum".to_owned(),
                    })
                }
                Some(Bad::StartedMeanwhile) => {
                    if let Some(store) = store {
                        put_raw(&store, "generations/9", b"x".to_vec()).await;
                    }
                    Ok(())
                }
                Some(Bad::Store) => Err(VerifyError::Store(
                    InternalError {
                        message: "503".to_owned(),
                    }
                    .into(),
                )),
            }
        }
    }
}

fn config() -> StartConfig {
    StartConfig {
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        verify_state: VerifyDepth::Structure,
        max_failed_starts: 100,
        max_ancestors: 64,
        destructive_hold_back: false,
        state_format_version: 1,
        state_backends: vec!["memory".to_owned(), "slatedb".to_owned()],
        key_group_hash: 1,
        key_groups: 4096,
        plan_features: ReaderFeatures::all(),
        sources: PlanSources::Unnamed(1),
        started_at_ms: 1_765_000_000_000,
        claim: WriterClaim::default(),
    }
}

fn fail() -> StartConfig {
    StartConfig {
        on_corrupt_checkpoint: OnCorruptCheckpoint::Fail,
        ..config()
    }
}

fn log() -> (Arc<InMemory>, CheckpointLog) {
    let store = Arc::new(InMemory::new());
    let root = CheckpointRoot::new(Arc::clone(&store) as _, Path::from("q"));
    (store, CheckpointLog::new(root, W))
}

async fn put_raw(store: &InMemory, rel: &str, bytes: Vec<u8>) {
    let _ = store
        .put(&Path::from(format!("q/{rel}")), PutPayload::from(bytes))
        .await;
}

/// `sample()` at `epoch`, won by `generation`, whose two snapshots have the handles `e<epoch>a`
/// and `e<epoch>b`.
fn manifest(epoch: u64, generation: u32) -> Manifest {
    let mut m = sample();
    m.epoch = EpochId(epoch);
    m.generation = generation;
    for snapshots in m.state.values_mut() {
        for (i, s) in snapshots.iter_mut().enumerate() {
            let handle = format!("e{epoch}{}", if i == 0 { 'a' } else { 'b' });
            *s = StateSnapshot::new(
                s.namespace.clone(),
                s.groups.clone(),
                EpochId(epoch),
                "memory",
                1,
                handle.as_bytes(),
            );
        }
    }
    m
}

fn handle(epoch: u64) -> Vec<u8> {
    format!("e{epoch}a").into_bytes()
}

fn gen_start(state_format_version: u16) -> GenerationStart {
    GenerationStart {
        started_at_ms: 1,
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        destructive_hold_back: false,
        verify: VerifyDepth::Structure,
        state_format_version,
        state_store: Some("memory".to_owned()),
        checkpoint_level: CHECKPOINT_LEVEL,
    }
}

fn end(reason: EndReason, verify: VerifyOutcome, state_removed: bool) -> GenerationEnd {
    GenerationEnd {
        reason,
        verify,
        state_removed,
        last_manifest: None,
        closed_at: None,
    }
}

fn graceful() -> GenerationEnd {
    end(EndReason::Graceful, VerifyOutcome::NotNeeded, false)
}

/// The sources of a fresh query with one source, not named.
fn one_source() -> Vec<SourceEntry> {
    vec![SourceEntry {
        id: SourceId(0),
        name: None,
    }]
}

/// The `.restore` of a fresh query with one source.
fn fresh_restore() -> GenerationRestore {
    GenerationRestore {
        restored_from: None,
        fall_back: None,
        sources: one_source(),
        next_source_id: 1,
    }
}

fn start_body() -> EntryBody {
    EntryBody::Start(StartBody {
        update_id: None,
        expected_checkpoint: None,
        checkpoint_level: CHECKPOINT_LEVEL,
    })
}

/// The headers of generation 0's `start` entry and then of one checkpoint per epoch.
fn headers(epochs: &[u64]) -> Vec<EntryHeader> {
    let mut all = vec![EntryHeader::start(None, None, 0)];
    for &e in epochs {
        let next = EntryHeader::checkpoint(&all[all.len() - 1], None, 0, EpochId(e));
        all.push(next);
    }
    all
}

async fn append(log: &CheckpointLog, slot: u64, header: &EntryHeader, body: &EntryBody) {
    assert!(log.create_entry(slot, header, body).await.unwrap());
}

/// The message of an error and of all its causes.
fn chain(e: &KrishivError) -> String {
    let mut out = e.to_string();
    let mut cause = std::error::Error::source(e);
    while let Some(c) = cause {
        out.push_str(": ");
        out.push_str(&c.to_string());
        cause = c.source();
    }
    out
}

async fn put_record(store: &InMemory, epoch: u64, prev: Option<u64>) {
    let header = RecordHeader::new(0, prev.map(EpochId));
    let bytes = encode_record(&one_source_record(epoch), &header, W).unwrap();
    put_raw(store, &record_path(EpochId(epoch)), bytes).await;
}

/// A query that ran as generation 0, stopped gracefully, and wrote `manifests` at the slots
/// from 1 with their epoch records.
async fn ran_with(manifests: Vec<Manifest>) -> (Arc<InMemory>, CheckpointLog) {
    let (store, log) = log();
    put_raw(&store, "metadata", b"{}".to_vec()).await;
    let epochs: Vec<u64> = manifests.iter().map(|m| m.epoch.0).collect();
    let headers = headers(&epochs);
    append(&log, 0, &headers[0], &start_body()).await;
    assert!(log.create_start(0, &gen_start(1)).await.is_ok());
    assert!(log.create_restore(0, &fresh_restore()).await.is_ok());
    let mut prev = None;
    for ((slot, header), m) in (1..).zip(&headers[1..]).zip(manifests) {
        let epoch = m.epoch.0;
        append(&log, slot, header, &EntryBody::Checkpoint(Box::new(m))).await;
        put_record(&store, epoch, prev).await;
        prev = Some(epoch);
    }
    assert!(log.create_end(0, &graceful()).await.is_ok());
    (store, log)
}

/// [`ran_with`] the usual manifests at `epochs`.
async fn ran(epochs: &[u64]) -> (Arc<InMemory>, CheckpointLog) {
    ran_with(epochs.iter().map(|&e| manifest(e, 0)).collect()).await
}

/// The `start` entries of generations 1 to `n` after `ran(epochs)`, whose runs died.
async fn started_again(log: &CheckpointLog, epochs: &[u64], n: u32) {
    let mut last = headers(epochs).pop().unwrap();
    let mut slot = u64::try_from(epochs.len()).unwrap();
    for g in 1..=n {
        last = EntryHeader::start(Some(&last), None, g);
        slot += 1;
        append(log, slot, &last, &start_body()).await;
    }
}

/// `ran(&[1])`, then checkpoint 2 with one byte of its body changed: its header still reads.
async fn ran_then_damaged() -> (Arc<InMemory>, CheckpointLog) {
    let (store, log) = ran(&[1]).await;
    let body = EntryBody::Checkpoint(Box::new(manifest(2, 0)));
    let mut bytes = encode_entry(&headers(&[1, 2])[2], &body, W).unwrap();
    let at = bytes.len() - 2;
    bytes[at] ^= 1;
    put_raw(&store, &entry_path(2), bytes).await;
    put_record(&store, 2, Some(1)).await;
    (store, log)
}

/// A start refused by a read-only check wrote nothing: no slot and no generation file.
async fn wrote_nothing(log: &CheckpointLog, slots: &[u64], generation: u32) {
    assert_eq!(log.slots(None).await.unwrap(), slots);
    assert_eq!(log.newest_generation().await.unwrap(), Some(generation));
}

fn class(r: &Result<Started, KrishivError>) -> Option<ErrorClass> {
    r.as_ref().err().map(KrishivError::error_class)
}

#[tokio::test]
async fn a_fresh_query_starts_generation_0_with_nothing_to_restore() {
    let (_, log) = log();
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.generation, 0);
    assert_eq!(s.verify, VerifyDepth::Structure);
    assert_eq!(
        (s.restored, s.b_max, s.fall_back, s.depth),
        (None, None, None, 0)
    );
    let r = log.generations(None).await.unwrap();
    assert_eq!(r.len(), 1);
    assert!(r[0].restored && !r[0].ended());
}

#[tokio::test]
async fn epochs_or_manifests_without_metadata_are_refused_before_a_generation_is_taken() {
    for rel in ["epochs/3.json".to_owned(), entry_path(3)] {
        let (store, log) = log();
        put_raw(&store, &rel, b"x".to_vec()).await;
        let r = start(&log, &config(), &Fake::default()).await;
        assert_eq!(
            class(&r),
            Some(ErrorClass::StreamingCheckpointMissingMetadataFile)
        );
        assert_eq!(log.newest_generation().await.unwrap(), None);
    }
}

#[tokio::test]
async fn a_store_that_ignores_create_if_absent_is_refused_before_a_generation_is_taken() {
    let root = crate::checkpoint_root::tests::root_ignoring_create();
    let log = CheckpointLog::new(root, W);
    let r = start(&log, &config(), &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::KrishivObjectStoreCreateNotExclusive)
    );
    assert_eq!(log.newest_generation().await.unwrap(), None);
}

#[tokio::test]
async fn a_start_restores_the_newest_manifest_with_structure_after_a_graceful_stop() {
    let (_, log) = ran(&[1, 2]).await;
    let fake = Fake::default();
    let s = start(&log, &config(), &fake).await.unwrap();
    assert_eq!(s.generation, 1);
    assert_eq!(s.verify, VerifyDepth::Structure);
    assert_eq!(s.restored, Some(manifest(2, 0)));
    assert_eq!((s.b_max, s.fall_back), (Some(2), None));
    let verified = fake.verified.lock().unwrap().clone();
    assert_eq!(verified.len(), 2);
    assert!(verified.iter().all(|(_, d)| *d == VerifyDepth::Structure));
    let r = log.generations(Some(0)).await.unwrap();
    assert!(r[0].restored);
}

#[tokio::test]
async fn the_previous_record_decides_whether_the_start_is_full() {
    use EndReason::{Graceful, Retried, StateReadError};
    use VerifyOutcome::{NotNeeded, Pending};
    let read_error = || StateReadError {
        file: "f".to_owned(),
        cause: "crc".to_owned(),
    };
    for (record, full) in [
        (None, true),
        (Some(end(Graceful, NotNeeded, false)), false),
        (Some(end(Graceful, Pending, false)), true),
        (Some(end(Retried, Pending, false)), false),
        (Some(end(read_error(), NotNeeded, false)), true),
    ] {
        let (_, log) = ran(&[1]).await;
        started_again(&log, &[1], 1).await;
        assert!(log.create_start(1, &gen_start(1)).await.is_ok());
        assert!(
            log.create_restore(
                1,
                &GenerationRestore {
                    restored_from: Some(1),
                    fall_back: None,
                    sources: one_source(),
                    next_source_id: 1,
                }
            )
            .await
            .is_ok()
        );
        if let Some(record) = &record {
            assert!(log.create_end(1, record).await.is_ok());
        }
        let s = start(&log, &config(), &Fake::default()).await.unwrap();
        let want = if full {
            VerifyDepth::Full
        } else {
            VerifyDepth::Structure
        };
        assert_eq!((s.generation, s.verify), (2, want), "{record:?}");
    }
    // A damaged record is as an absent one.
    let damaged = Some(Err(CheckpointFileError::Checksum("generation_end")));
    assert!(full_due_after(damaged.as_ref()));
}

#[tokio::test]
async fn verify_state_full_makes_every_start_full() {
    let (_, log) = ran(&[1]).await;
    let config = StartConfig {
        verify_state: VerifyDepth::Full,
        ..config()
    };
    let s = start(&log, &config, &Fake::default()).await.unwrap();
    assert_eq!(s.verify, VerifyDepth::Full);
}

#[tokio::test]
async fn a_commit_marker_above_the_newest_manifest_is_refused_and_writes_nothing() {
    let (store, log) = ran(&[1, 2]).await;
    put_raw(&store, "commits/3", b"x".to_vec()).await;
    let r = start(&log, &config(), &Fake::default()).await;
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
    wrote_nothing(&log, &[0, 1, 2], 0).await;
    // A marker at or below B_max is expected (after a fall-back).
    let (store, log) = ran(&[1, 2]).await;
    put_raw(&store, "commits/2", b"x".to_vec()).await;
    assert!(start(&log, &config(), &Fake::default()).await.is_ok());
}

#[tokio::test]
async fn a_damaged_newest_manifest_falls_back_under_previous_and_fails_under_fail() {
    let (_, log) = ran_then_damaged().await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.restored, Some(manifest(1, 0)));
    let fb = s.fall_back.unwrap();
    assert_eq!((fb.b_max, fb.skipped.len()), (2, 1));
    assert_eq!(fb.skipped[0].epoch, Some(2));
    let r = log.generations(Some(0)).await.unwrap();
    assert!(r[0].restored);

    let (_, log) = ran_then_damaged().await;
    let r = start(&log, &fail(), &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::CannotLoadStateStoreUncategorized)
    );
    wrote_nothing(&log, &[0, 1, 2], 0).await;
}

/// Damages the header line of the entry at `slot`.
async fn break_header(store: &InMemory, slot: u64) {
    put_raw(store, &entry_path(slot), b"not an entry".to_vec()).await;
}

#[tokio::test]
async fn an_unreadable_head_is_refused_also_under_previous() {
    let (store, log) = ran(&[1, 2]).await;
    break_header(&store, 2).await;
    let e = start(&log, &config(), &Fake::default()).await.unwrap_err();
    assert!(chain(&e).contains(&entry_path(2)), "{}", chain(&e));
    assert_eq!(log.slots(None).await.unwrap(), [0, 1, 2]);
    assert_eq!(log.newest_generation().await.unwrap(), Some(0));
}

#[tokio::test]
async fn an_unreadable_header_below_the_head_is_a_fall_back() {
    let (store, log) = ran(&[1, 2]).await;
    started_again(&log, &[1, 2], 1).await;
    break_header(&store, 2).await;
    let e = start(&log, &fail(), &Fake::default()).await.unwrap_err();
    assert!(
        chain(&e).contains("krishiv.stream.recovery.onCorruptCheckpoint"),
        "{}",
        chain(&e)
    );
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.restored, Some(manifest(1, 0)));
    let skipped = s.fall_back.unwrap().skipped;
    assert_eq!(
        (skipped.len(), skipped[0].slot, skipped[0].epoch),
        (1, 2, None)
    );
}

/// [`manifest`] with the release limit `kept_from`.
fn limited(epoch: u64, kept_from: Option<u64>) -> Manifest {
    Manifest {
        kept_from: kept_from.map(EpochId),
        ..manifest(epoch, 0)
    }
}

/// A fake that finds the state of `epochs` damaged.
fn damaged(epochs: &[u64]) -> Fake {
    Fake {
        bad: epochs.iter().map(|&e| (handle(e), Bad::Damaged)).collect(),
        ..Fake::default()
    }
}

/// The start fails, names the bad file and says `why` nothing older is used.
async fn refused_fall_back(log: &CheckpointLog, fake: &Fake, why: &str) {
    let e = start(log, &config(), fake).await.unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::CannotLoadStateStoreUncategorized
    );
    let text = chain(&e);
    assert!(text.contains("a start cannot fall back to"), "{text}");
    assert!(text.contains(why), "{text}");
}

/// A query whose generation 1 closed its state at epoch `closed_at`, after the checkpoints 1 and 2.
async fn closed(closed_at: Option<u64>) -> CheckpointLog {
    let (_, log) = ran(&[1, 2]).await;
    started_again(&log, &[1, 2], 1).await;
    log.create_start(1, &gen_start(1)).await.unwrap();
    log.create_restore(1, &fresh_restore()).await.unwrap();
    let end = GenerationEnd {
        closed_at,
        ..graceful()
    };
    log.create_end(1, &end).await.unwrap();
    log
}

/// The state goes on in place only from exactly the checkpoint the run directly before closed at.
#[tokio::test]
async fn only_a_start_from_the_closed_checkpoint_reopens_its_state() {
    for (closed_at, reopen) in [(Some(2), true), (Some(1), false), (None, false)] {
        let log = closed(closed_at).await;
        let s = start(&log, &config(), &Fake::default()).await.unwrap();
        assert_eq!(s.restored, Some(manifest(2, 0)));
        assert_eq!(s.reopen, reopen, "{closed_at:?}");
    }

    // A fall-back to an older checkpoint, also when the close names that one.
    for closed_at in [1, 2] {
        let log = closed(Some(closed_at)).await;
        let s = start(&log, &config(), &damaged(&[2])).await.unwrap();
        assert_eq!(s.restored, Some(manifest(1, 0)));
        assert!(!s.reopen, "{closed_at}");
    }

    // A start in between left its log entry and nothing else.
    let log = closed(Some(2)).await;
    started_again(&log, &[1, 2], 2).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert!(!s.reopen);
}

/// The newest checkpoint says how far older state may be removed, also when its own state is bad.
#[tokio::test]
async fn a_start_falls_back_to_the_release_limit_and_not_below_it() {
    let manifests = || {
        vec![
            limited(1, Some(0)),
            limited(2, Some(1)),
            limited(3, Some(2)),
        ]
    };
    let (_, log) = ran_with(manifests()).await;
    let s = start(&log, &config(), &damaged(&[3])).await.unwrap();
    assert_eq!(s.restored, Some(limited(2, Some(1))));

    let (_, log) = ran_with(manifests()).await;
    let why = "checkpoint 1: state from before checkpoint 2 may be removed already";
    refused_fall_back(&log, &damaged(&[2, 3]), why).await;
}

/// One unreadable checkpoint is allowed for: what its limit allows is not removed before another
/// durable checkpoint follows it. The limit in the one below holds.
#[tokio::test]
async fn an_unreadable_newest_checkpoint_leaves_the_limit_of_the_one_before() {
    let (store, log) = ran_with(vec![
        limited(1, Some(0)),
        limited(2, Some(2)),
        limited(3, Some(3)),
    ])
    .await;
    started_again(&log, &[1, 2, 3], 1).await;
    break_header(&store, 3).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.restored, Some(limited(2, Some(2))));

    let (store, log) = ran_with(vec![
        limited(1, Some(0)),
        limited(2, Some(2)),
        limited(3, Some(3)),
    ])
    .await;
    started_again(&log, &[1, 2, 3], 1).await;
    break_header(&store, 3).await;
    let why = "state from before checkpoint 2 may be removed already";
    refused_fall_back(&log, &damaged(&[2]), why).await;
}

#[tokio::test]
async fn two_unreadable_newest_checkpoints_leave_the_limit_unknown() {
    let (store, log) = ran(&[1, 2, 3]).await;
    started_again(&log, &[1, 2, 3], 1).await;
    break_header(&store, 2).await;
    break_header(&store, 3).await;
    let why = "more than the newest checkpoint cannot be read";
    refused_fall_back(&log, &Fake::default(), why).await;
}

/// An entry that is gone above the checkpoint restored counts as one that cannot be read.
#[tokio::test]
async fn a_missing_entry_leaves_the_limit_unknown_like_an_unreadable_one() {
    let gap = async || {
        let (store, log) = ran(&[1, 2, 3]).await;
        started_again(&log, &[1, 2, 3], 1).await;
        store
            .delete(&Path::from(format!("q/{}", entry_path(2))))
            .await
            .unwrap();
        (store, log)
    };
    // The newest one reads and tells the limit: the gap below it does not matter.
    let (_, log) = gap().await;
    let s = start(&log, &config(), &damaged(&[3])).await.unwrap();
    assert_eq!(s.restored, Some(manifest(1, 0)));

    let (store, log) = gap().await;
    break_header(&store, 3).await;
    let why = "more than the newest checkpoint cannot be read";
    refused_fall_back(&log, &Fake::default(), why).await;
}

/// The builds before the limit removed state without a record of how far.
#[tokio::test]
async fn a_checkpoint_of_an_earlier_build_restores_and_is_never_fallen_back_from() {
    let manifests = || vec![limited(1, None), limited(2, None)];
    let (_, log) = ran_with(manifests()).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.restored, Some(limited(2, None)));

    let (_, log) = ran_with(manifests()).await;
    let why = "checkpoint 2 was written by an earlier build";
    refused_fall_back(&log, &damaged(&[2]), why).await;
}

/// A listing can leave an entry out for a while. A start that would count it as gone looks it up
/// by its number, finds it and reads the log again.
#[tokio::test]
async fn an_entry_the_listing_left_out_makes_the_start_read_the_log_again() {
    let name = "00002.json";
    let (root, hide) = crate::checkpoint_root::tests::root_with_a_late_listing(name);
    let log = CheckpointLog::new(root.clone(), W);
    root.create("metadata", b"{}".to_vec()).await.unwrap();
    let headers = headers(&[1, 2, 3]);
    append(&log, 0, &headers[0], &start_body()).await;
    log.create_start(0, &gen_start(1)).await.unwrap();
    log.create_restore(0, &fresh_restore()).await.unwrap();
    for (epoch, header) in (1..).zip(&headers[1..]) {
        let body = EntryBody::Checkpoint(Box::new(manifest(epoch, 0)));
        if epoch == 3 {
            // Damaged: its header still reads.
            let mut bytes = encode_entry(header, &body, W).unwrap();
            let at = bytes.len() - 2;
            bytes[at] ^= 1;
            root.create(&entry_path(epoch), bytes).await.unwrap();
        } else {
            append(&log, epoch, header, &body).await;
        }
        let record = RecordHeader::new(0, epoch.checked_sub(1).filter(|p| *p > 0).map(EpochId));
        let bytes = encode_record(&one_source_record(epoch), &record, W).unwrap();
        root.create(&record_path(EpochId(epoch)), bytes)
            .await
            .unwrap();
    }
    log.create_end(0, &graceful()).await.unwrap();
    hide();
    assert_eq!(log.slots(None).await.unwrap(), [0, 1, 3]);
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.restored, Some(manifest(2, 0)));
}

#[tokio::test]
async fn a_refused_fall_back_writes_nothing() {
    let (_, log) = ran_then_damaged().await;
    let fake = Fake {
        refuse_fall_back: true,
        ..Fake::default()
    };
    assert!(start(&log, &config(), &fake).await.is_err());
    wrote_nothing(&log, &[0, 1, 2], 0).await;
}

#[tokio::test]
async fn a_bad_state_file_falls_back_under_previous_and_ends_with_a_read_error_under_fail() {
    for bad in [Bad::Damaged, Bad::Missing] {
        let (_, log) = ran(&[1, 2]).await;
        let fake = Fake {
            bad: HashMap::from([(handle(2), bad)]),
            ..Fake::default()
        };
        let s = start(&log, &config(), &fake).await.unwrap();
        assert_eq!(s.restored, Some(manifest(1, 0)));
        let fb = s.fall_back.unwrap();
        assert_eq!(fb.skipped[0].epoch, Some(2));
        assert!(fb.skipped[0].reason.contains("sst-e2a"));

        let (_, log) = ran(&[1, 2]).await;
        let r = start(&log, &fail(), &fake).await;
        assert_eq!(
            class(&r),
            Some(ErrorClass::CannotLoadStateStoreUncategorized)
        );
        let ended = log.end(1).await.unwrap().unwrap().unwrap();
        assert!(matches!(ended.reason, EndReason::StateReadError { .. }));
        assert_eq!(ended.verify, VerifyOutcome::Pending);
        assert!(ended.state_removed);
    }
}

#[tokio::test]
async fn no_usable_manifest_is_a_read_error_and_owes_a_full_check() {
    let (_, log) = ran(&[1, 2]).await;
    let fake = Fake {
        bad: HashMap::from([(handle(1), Bad::Damaged), (handle(2), Bad::Damaged)]),
        ..Fake::default()
    };
    let r = start(&log, &config(), &fake).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::CannotLoadStateStoreUncategorized)
    );
    let ended = log.end(1).await.unwrap().unwrap().unwrap();
    assert_eq!(ended.verify, VerifyOutcome::Pending);
    // The next start runs `Full`.
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!((s.generation, s.verify), (2, VerifyDepth::Full));
}

#[tokio::test]
async fn a_missing_file_while_an_older_coordinator_writes_is_a_concurrent_update() {
    let (store, log) = ran(&[1, 2]).await;
    let fake = Fake {
        store: Some(store),
        bad: HashMap::from([(handle(2), Bad::MissingWhileWritten)]),
        ..Fake::default()
    };
    let r = start(&log, &config(), &fake).await;
    assert_eq!(class(&r), Some(ErrorClass::ConcurrentStreamLogUpdate));
}

#[tokio::test]
async fn a_store_error_fails_the_start_and_never_falls_back() {
    let (_, log) = ran(&[1, 2]).await;
    let fake = Fake {
        bad: HashMap::from([(handle(2), Bad::Store)]),
        ..Fake::default()
    };
    let r = start(&log, &config(), &fake).await;
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
    let ended = log.end(1).await.unwrap().unwrap().unwrap();
    assert!(matches!(ended.reason, EndReason::Failed { .. }));
}

#[tokio::test]
async fn a_newer_builds_manifest_is_the_version_error_under_previous_too() {
    let (store, log) = ran(&[1]).await;
    put_versioned(&store, LOG_ENTRY_FORMAT_VERSION + 1, None, &|_| {}).await;
    let r = start(&log, &config(), &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
}

/// E22, D5: a manifest whose plan needs a feature this build lacks is refused under both
/// `onCorruptCheckpoint` values, never fallen back from, and before the plan check.
#[tokio::test]
async fn a_manifest_needing_a_missing_plan_feature_is_refused_never_fallen_back_from() {
    for config in [config(), fail()] {
        let mut newer = manifest(2, 0);
        newer.engine_version = "0.9.0".to_owned();
        newer
            .plan_features
            .insert("zz_from_a_newer_build".to_owned());
        let (_, log) = ran_with(vec![manifest(1, 0), newer]).await;
        let fake = Fake {
            refuse_plan_at: Some(2),
            ..Fake::default()
        };
        let r = start(&log, &config, &fake).await;
        assert_eq!(
            class(&r),
            Some(ErrorClass::KrishivStreamCheckpointPlanFeatures)
        );
        let msg = r.unwrap_err().to_string();
        assert!(msg.contains("[zz_from_a_newer_build]"), "{msg}");
        assert!(msg.contains("Krishiv 0.9.0"), "{msg}");
        assert!(msg.contains(&format!("`{}`", entry_path(2))), "{msg}");
        wrote_nothing(&log, &[0, 1, 2], 0).await;
        let generations = log.generations(Some(0)).await.unwrap();
        assert!(generations.iter().all(|g| !g.restored));
    }
}

/// E22: an older reader, simulated by a smaller feature set, refuses a plan feature it knows of
/// but does not implement; with every feature it starts.
#[tokio::test]
async fn an_older_reader_refuses_a_feature_it_lacks() {
    let (_, log) = ran(&[1]).await;
    let older = StartConfig {
        plan_features: ReaderFeatures::only([krishiv_plan_codec::Feature::LimitOffset]),
        ..config()
    };
    let r = start(&log, &older, &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::KrishivStreamCheckpointPlanFeatures)
    );
    assert!(r.unwrap_err().to_string().contains("[window]"));
    let started = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(started.restored.map(|m| m.epoch), Some(EpochId(1)));
}

/// S14: a checkpoint with a state TTL starts on this build.
#[tokio::test]
async fn a_state_ttl_checkpoint_starts() {
    let (store, log) = ran(&[1]).await;
    put_newer(&store, Some("state-ttl"), &|_| ()).await;
    let started = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(started.restored.map(|m| m.epoch), Some(EpochId(2)));
}

#[tokio::test]
async fn a_newer_builds_live_generation_is_refused_and_not_counted() {
    let (_, log) = ran(&[1]).await;
    // Generation 1, of a build with state format 2, restored and died without a record.
    started_again(&log, &[1], 1).await;
    assert!(log.create_start(1, &gen_start(2)).await.is_ok());
    assert!(
        log.create_restore(
            1,
            &GenerationRestore {
                restored_from: Some(1),
                fall_back: None,
                sources: one_source(),
                next_source_id: 1,
            }
        )
        .await
        .is_ok()
    );
    let r = start(&log, &config(), &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
    wrote_nothing(&log, &[0, 1, 2], 1).await;
}

#[tokio::test]
async fn max_failed_starts_refuses_and_the_refusal_is_not_counted() {
    let (_, log) = ran(&[1]).await;
    started_again(&log, &[1], 3).await;
    for g in 1..=3 {
        assert!(log.create_start(g, &gen_start(1)).await.is_ok());
    }
    let limited = StartConfig {
        max_failed_starts: 3,
        ..config()
    };
    let r = start(&log, &limited, &Fake::default()).await;
    assert_eq!(class(&r), Some(ErrorClass::KrishivStreamFailedStartsLimit));
    let r = start(&log, &limited, &Fake::default()).await;
    assert_eq!(class(&r), Some(ErrorClass::KrishivStreamFailedStartsLimit));
    // The way out: once with the limit off. The count stayed 3.
    let open = StartConfig {
        max_failed_starts: 0,
        ..config()
    };
    let s = start(&log, &open, &Fake::default()).await.unwrap();
    assert_eq!((s.generation, s.failed_starts.count), (4, 3));
}

#[tokio::test]
async fn max_ancestors_refuses_a_clone_above_the_limit_and_warns_above_32() {
    for (depth, refused, warns) in [
        (31, false, false),
        (32, false, true),
        (63, false, true),
        (64, true, true),
    ] {
        let (_, log) = ran(&[1]).await;
        let fake = Fake {
            depth: Some(depth),
            ..Fake::default()
        };
        let r = start(&log, &config(), &fake).await;
        if refused {
            assert_eq!(class(&r), Some(ErrorClass::KrishivStreamStateAncestryLimit));
            assert!(
                r.unwrap_err()
                    .to_string()
                    .contains(&(depth + 1).to_string())
            );
            assert!(log.end(1).await.unwrap().unwrap().unwrap().state_removed);
        } else {
            let s = r.unwrap();
            assert_eq!((s.depth, s.depth_warning()), (depth + 1, warns));
        }
    }
    // 0 = no limit.
    let (_, log) = ran(&[1]).await;
    let fake = Fake {
        depth: Some(200),
        ..Fake::default()
    };
    let open = StartConfig {
        max_ancestors: 0,
        ..config()
    };
    assert!(start(&log, &open, &fake).await.is_ok());
}

/// State that goes on in its instances gets no ancestor, so a query at the limit starts again after a clean end.
#[tokio::test]
async fn a_start_in_place_counts_no_clone_against_the_ancestry_limit() {
    for (closed_at, depth, restarted) in [
        (Some(2), 64, Some(64)),
        (Some(2), 65, None),
        (Some(1), 63, Some(64)),
        (Some(1), 64, None),
        (None, 64, None),
    ] {
        let log = closed(closed_at).await;
        let fake = Fake {
            depth: Some(depth),
            ..Fake::default()
        };
        let r = start(&log, &config(), &fake).await;
        if let Some(restarted) = restarted {
            let s = r.unwrap();
            assert_eq!((s.depth, s.max_ancestors), (restarted, 64));
            assert_eq!(s.reopen, closed_at == Some(2));
        } else {
            let class = class(&r);
            assert_eq!(class, Some(ErrorClass::KrishivStreamStateAncestryLimit));
        }
    }
}

#[tokio::test]
async fn the_ancestry_limit_is_checked_on_the_manifest_restored_after_a_fall_back() {
    // M (epoch 2) is over the limit but has a damaged file; A (epoch 1) is within it.
    let (_, log) = ran(&[1, 2]).await;
    let fake = Fake {
        depth_of: HashMap::from([(handle(2), 100), (handle(1), 3)]),
        bad: HashMap::from([(handle(2), Bad::Damaged)]),
        ..Fake::default()
    };
    let s = start(&log, &config(), &fake).await.unwrap();
    assert_eq!(s.restored, Some(manifest(1, 0)));
    assert_eq!(s.depth, 4);

    // Over the limit on the manifest that verifies: refused, nothing restored.
    let (_, log) = ran(&[1, 2]).await;
    let fake = Fake {
        depth_of: HashMap::from([(handle(2), 3), (handle(1), 100)]),
        bad: HashMap::from([(handle(2), Bad::Damaged)]),
        ..Fake::default()
    };
    let r = start(&log, &config(), &fake).await;
    assert_eq!(class(&r), Some(ErrorClass::KrishivStreamStateAncestryLimit));
    let ended = log.end(1).await.unwrap().unwrap().unwrap();
    assert!(ended.state_removed);
    let r = log.generations(Some(0)).await.unwrap();
    assert!(!r[0].restored);
}

#[tokio::test]
async fn a_plan_refusal_writes_nothing_and_reads_no_state() {
    let (_, log) = ran(&[1, 2]).await;
    let fake = Fake {
        refuse_plan_at: Some(2),
        ..Fake::default()
    };
    let r = start(&log, &config(), &fake).await;
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
    assert!(fake.verified.lock().unwrap().is_empty());
    wrote_nothing(&log, &[0, 1, 2], 0).await;
}

/// The manifest's operators in ordinal order, as the plan that wrote them declares them.
fn sample_plan() -> Vec<OperatorDescriptor> {
    let mut ops: Vec<_> = sample().operators.into_values().collect();
    ops.sort_by_key(|op| op.ordinal);
    ops.into_iter().map(|op| op.descriptor).collect()
}

/// D2: a refused restart (the aggregate's value type changed), then a corrected one. After a
/// clean end the correction runs `Structure`; after an unexplained death the refusal writes
/// nothing, so the correction still runs the owed `Full`.
#[tokio::test]
async fn a_refused_restart_keeps_the_owed_verify() {
    use krishiv_types::{DataType, StructField};
    let mut changed = sample_plan();
    for s in changed[0].states.values_mut() {
        s.value = vec![StructField::new("count", DataType::Double, false)];
    }
    let refuse = Fake {
        plan: Some(changed),
        ..Fake::default()
    };
    let fixed = Fake {
        plan: Some(sample_plan()),
        ..Fake::default()
    };
    for died in [false, true] {
        let (_, log) = ran(&[1, 2]).await;
        if died {
            // Generation 1 starts and dies without an end record.
            started_again(&log, &[1, 2], 1).await;
            assert!(log.create_start(1, &gen_start(1)).await.is_ok());
        }
        let refused_at = if died { 2 } else { 1 };
        let r = start(&log, &config(), &refuse).await;
        assert_eq!(
            class(&r),
            Some(ErrorClass::StateStoreValueSchemaNotCompatible)
        );
        assert!(refuse.verified.lock().unwrap().is_empty());
        assert!(log.end(refused_at).await.unwrap().is_none());
        let s = start(&log, &config(), &fixed).await.unwrap();
        let want = if died {
            VerifyDepth::Full
        } else {
            VerifyDepth::Structure
        };
        assert_eq!((s.generation, s.verify), (refused_at, want), "died: {died}");
    }
    // A removed operator is refused before any state is read too.
    let (_, log) = ran(&[1]).await;
    let mut fewer = sample_plan();
    fewer.pop();
    let fake = Fake {
        plan: Some(fewer),
        ..Fake::default()
    };
    let r = start(&log, &config(), &fake).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::StreamingStatefulOperatorNotMatchInStateMetadata)
    );
    assert!(fake.verified.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_structure_start_under_previous_owes_the_background_check_and_holds_the_listed_manifests()
{
    let (_, log) = ran(&[1, 2, 3]).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    let check = s.background.clone().unwrap();
    assert_eq!(check.restored_from, 3);
    assert_eq!(check.held.iter().copied().collect::<Vec<_>>(), [1, 2, 3]);
    assert!(check.holds(1) && !check.holds(4));
    assert_eq!(s.end_verify(false), VerifyOutcome::Pending);
    assert_eq!(s.end_verify(true), VerifyOutcome::Full);
}

#[tokio::test]
async fn no_background_check_under_fail_after_a_full_start_or_without_state() {
    // Effective `fail`: nothing to keep, `not_needed`.
    let (_, log) = ran(&[1]).await;
    let s = start(&log, &fail(), &Fake::default()).await.unwrap();
    assert_eq!(s.background, None);
    assert_eq!(s.end_verify(false), VerifyOutcome::NotNeeded);
    // A `Full` start read everything already.
    let (_, log) = ran(&[1]).await;
    let full = StartConfig {
        verify_state: VerifyDepth::Full,
        ..config()
    };
    let s = start(&log, &full, &Fake::default()).await.unwrap();
    assert_eq!(s.background, None);
    assert_eq!(s.end_verify(false), VerifyOutcome::Full);
    // A fresh query, and a manifest with no snapshots.
    let (store, log) = self::log();
    put_raw(&store, "metadata", b"{}".to_vec()).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(
        (s.background.clone(), s.end_verify(false)),
        (None, VerifyOutcome::NotNeeded)
    );
    let mut empty = manifest(1, 0);
    for snapshots in empty.state.values_mut() {
        snapshots.clear();
    }
    let (_, log) = ran_with(vec![empty]).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.background, None);
}

#[tokio::test]
async fn a_failed_background_check_makes_the_next_start_full_and_fall_back_below_m() {
    // Generation 1 starts `Structure` from 2; its background check finds 2's file bad.
    let (_, log) = ran(&[1, 2]).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    let bad = super::super::BackgroundOutcome::Bad {
        file: "sst-e2a".to_owned(),
        cause: "block checksum".to_owned(),
    };
    let record = bad.end(true, None).unwrap();
    assert!(log.create_end(s.generation, &record).await.is_ok());
    // The next start is `Full`, finds the same file and falls back to 1, which is still there.
    let mut fake = Fake::default();
    fake.bad.insert(handle(2), Bad::Damaged);
    let s = start(&log, &config(), &fake).await.unwrap();
    assert_eq!(s.verify, VerifyDepth::Full);
    assert_eq!(s.restored, Some(manifest(1, 0)));
    assert_eq!(s.end_verify(false), VerifyOutcome::Full);
}

#[tokio::test]
async fn a_graceful_stop_before_the_check_passes_makes_the_next_start_full() {
    let (_, log) = ran(&[1, 2]).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    let record = end(EndReason::Graceful, s.end_verify(false), true);
    assert!(log.create_end(s.generation, &record).await.is_ok());
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.verify, VerifyDepth::Full);
}

#[tokio::test]
async fn an_in_run_retry_before_the_check_passes_restarts_structure_and_holds_again() {
    let (_, log) = ran(&[1, 2]).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    let record = end(EndReason::Retried, s.end_verify(false), true);
    assert!(log.create_end(s.generation, &record).await.is_ok());
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.verify, VerifyDepth::Structure);
    let check = s.background.unwrap();
    assert!(check.holds(1) && check.holds(2));
}

/// Writes checkpoint 2 after `ran(&[1])` as a newer build would: an intact entry (valid
/// checksums) in `format_version` from Krishiv 0.9.0, with `feature` in its plan features when
/// given and the body changed by `edit`.
async fn put_versioned(
    store: &InMemory,
    format_version: u16,
    feature: Option<&str>,
    edit: &dyn Fn(&mut serde_json::Value),
) {
    let mut newer = manifest(2, 0);
    newer.engine_version = "0.9.0".to_owned();
    if let Some(f) = feature {
        newer.plan_features.insert(f.to_owned());
    }
    let header = &headers(&[1, 2])[2];
    let entry = EntryBody::Checkpoint(Box::new(newer));
    let bytes = encode_entry(header, &entry, W).unwrap();
    let (_, body) = bytes.split_at(bytes.iter().position(|&b| b == b'\n').unwrap() + 1);
    let mut body: serde_json::Value = serde_json::from_slice(body).unwrap();
    edit(&mut body);
    let kind = entry.kind().as_str();
    let out = crate::checkpoint_file::encode_with(kind, format_version, W, header, &body).unwrap();
    put_raw(store, &entry_path(2), out).await;
    put_record(store, 2, Some(1)).await;
}

/// [`put_versioned`] in this build's format version.
async fn put_newer(store: &InMemory, feature: Option<&str>, edit: &dyn Fn(&mut serde_json::Value)) {
    put_versioned(store, LOG_ENTRY_FORMAT_VERSION, feature, edit).await;
}

/// A named change to a manifest body.
type BodyEdit = (&'static str, Box<dyn Fn(&mut serde_json::Value)>);

/// The three ways a newer build's manifest body fails this build's strict decode (Fable r1 P1).
fn newer_body_edits() -> Vec<BodyEdit> {
    vec![
        (
            "unknown operator kind",
            Box::new(|b| b["operators"][0]["kind"] = "kindFromANewerBuild".into()),
        ),
        (
            "unknown field",
            Box::new(|b| b["added_by_a_newer_build"] = 1.into()),
        ),
        (
            "unknown data type",
            Box::new(|b| {
                let s = b["operators"][0]["states"][0]["value_schemas"][0]["schema"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                let changed = s
                    .replace("\"long\"", "\"type_of_a_newer_build\"")
                    .replace("\"integer\"", "\"type_of_a_newer_build\"");
                assert_ne!(s, changed, "{s}");
                b["operators"][0]["states"][0]["value_schemas"][0]["schema"] = changed.into();
            }),
        ),
    ]
}

/// Fable r1 P1, D5, E22: an intact manifest whose body this build does not decode is not damage.
/// With a plan feature this build lacks it is refused by that feature, under both
/// `onCorruptCheckpoint` values; nothing is restored and no `.restore` is written.
#[tokio::test]
async fn an_intact_newer_manifest_that_does_not_decode_is_refused_by_its_features() {
    for (what, edit) in newer_body_edits() {
        for config in [config(), fail()] {
            let (store, log) = ran(&[1]).await;
            put_newer(&store, Some("zz_from_a_newer_build"), &*edit).await;
            let r = start(&log, &config, &Fake::default()).await;
            assert_eq!(
                class(&r),
                Some(ErrorClass::KrishivStreamCheckpointPlanFeatures),
                "{what}: {:?}",
                r.as_ref().map(|s| s.restored.as_ref().map(|m| m.epoch))
            );
            let msg = r.unwrap_err().to_string();
            assert!(msg.contains("[zz_from_a_newer_build]"), "{what}: {msg}");
            assert!(msg.contains("Krishiv 0.9.0"), "{what}: {msg}");
            assert!(
                msg.contains(&format!("`{}`", entry_path(2))),
                "{what}: {msg}"
            );
            wrote_nothing(&log, &[0, 1, 2], 0).await;
            let generations = log.generations(Some(0)).await.unwrap();
            assert!(generations.iter().all(|g| !g.restored), "{what}");
        }
    }
}

/// Fable r1 P1: an intact manifest that does not decode and names no missing feature (written so
/// by a bug, or by a build whose change carries no feature) is a hard error naming the file and
/// the build, never a fall-back.
#[tokio::test]
async fn an_intact_manifest_that_does_not_decode_is_a_hard_error_not_damage() {
    for (what, edit) in newer_body_edits() {
        for config in [config(), fail()] {
            let (store, log) = ran(&[1]).await;
            put_newer(&store, None, &*edit).await;
            let r = start(&log, &config, &Fake::default()).await;
            assert_eq!(class(&r), Some(ErrorClass::InternalError), "{what}");
            let msg = r.unwrap_err().to_string();
            assert!(
                msg.contains(&format!("`{}`", entry_path(2))),
                "{what}: {msg}"
            );
            assert!(msg.contains("Krishiv 0.9.0"), "{what}: {msg}");
            let generations = log.generations(Some(0)).await.unwrap();
            assert!(generations.iter().all(|g| !g.restored), "{what}");
        }
    }
    // A body whose writer does not even read is refused too, naming the file.
    let (store, log) = ran(&[1]).await;
    put_newer(&store, None, &|b| b["engine_version"] = 7.into()).await;
    let r = start(&log, &config(), &Fake::default()).await;
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
    let msg = r.unwrap_err().to_string();
    assert!(
        msg.contains(&format!(
            "`{}` is intact but does not decode",
            entry_path(2)
        )),
        "{msg}"
    );
}

/// Manifest 2 over manifest 1, with its first snapshot changed by `edit` (the checksum is kept
/// valid unless `edit` breaks it) and written by Krishiv 0.9.0.
async fn with_snapshot(edit: impl Fn(&mut StateSnapshot)) -> CheckpointLog {
    let mut m = manifest(2, 0);
    m.engine_version = "0.9.0".to_owned();
    if let Some(s) = m.state.values_mut().flatten().next() {
        edit(s);
    }
    ran_with(vec![manifest(1, 0), m]).await.1
}

fn resnapshot(s: &mut StateSnapshot, backend: &str, format_version: u16) {
    *s = StateSnapshot::new(
        s.namespace.clone(),
        s.groups.clone(),
        s.epoch,
        backend,
        format_version,
        &Arc::clone(&s.handle),
    );
}

/// Fable r1 P2 (D5, state half): a snapshot of a newer state format or of a backend this build
/// lacks is the version error under both `onCorruptCheckpoint` values, before the plan check
/// and `verify`; nothing is restored and the refusal is not counted.
#[tokio::test]
async fn a_newer_builds_state_is_a_hard_error_never_fallen_back_from() {
    type Edit = fn(&mut StateSnapshot);
    let cases: [(&str, Edit, ErrorClass, &str); 2] = [
        (
            "format",
            |s| resnapshot(s, "memory", 7),
            ErrorClass::InvalidLogVersionMaxSupportedVersion,
            "in state format 7; this build reads up to 1",
        ),
        (
            "backend",
            |s| resnapshot(s, "backend_of_a_newer_build", 1),
            ErrorClass::InternalError,
            "state backend `backend_of_a_newer_build`, which this start does not use (it uses \
             memory, slatedb)",
        ),
    ];
    for (what, edit, expected, text) in cases {
        for config in [config(), fail()] {
            let log = with_snapshot(edit).await;
            let fake = Fake {
                refuse_plan_at: Some(2),
                ..Fake::default()
            };
            let r = start(&log, &config, &fake).await;
            assert_eq!(class(&r), Some(expected), "{what}");
            let err = r.unwrap_err();
            // The backend's text is the message a user sees, not only a cause (Fable delta P3).
            let msg = if expected == ErrorClass::InternalError {
                err.to_string()
            } else {
                format!("{err:?}")
            };
            assert!(msg.contains(text), "{what}: {msg}");
            assert!(msg.contains("Krishiv 0.9.0"), "{what}: {msg}");
            assert!(
                msg.contains(&format!("`{}`", entry_path(2))),
                "{what}: {msg}"
            );
            assert!(fake.verified.lock().unwrap().is_empty(), "{what}");
            wrote_nothing(&log, &[0, 1, 2], 0).await;
            let generations = log.generations(Some(0)).await.unwrap();
            assert!(generations.iter().all(|g| !g.restored), "{what}");
            // Not counted: the next start with this build is refused the same way, not by a limit.
            let again = start(&log, &config, &fake).await;
            assert_eq!(class(&again), Some(expected), "{what}");
        }
    }
}

/// D5: the checksum is read first, so a snapshot record whose version is flipped (or any field)
/// is damage: fallen back from under `previous` without a `verify` of it, a read error owing
/// `Full` under `fail`.
#[tokio::test]
async fn a_damaged_snapshot_record_is_damage_even_with_a_newer_version() {
    let flip = |s: &mut StateSnapshot| s.format_version = 7;
    let log = with_snapshot(flip).await;
    let fake = Fake::default();
    let s = start(&log, &config(), &fake).await.unwrap();
    assert_eq!(s.restored.map(|m| m.epoch), Some(EpochId(1)));
    let fb = s.fall_back.unwrap();
    assert_eq!(fb.skipped[0].epoch, Some(2));
    assert!(fb.skipped[0].reason.contains("checksum mismatch"), "{fb:?}");
    let verified = fake.verified.lock().unwrap().clone();
    assert!(
        verified.iter().all(|(h, _)| h.starts_with(b"e1")),
        "{verified:?}"
    );

    let log = with_snapshot(flip).await;
    let r = start(&log, &fail(), &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::CannotLoadStateStoreUncategorized)
    );
    wrote_nothing(&log, &[0, 1, 2], 0).await;
}

/// D5: another key-group hash version or count is refused under both values, never fallen back
/// from. A version newer than this build is the version error, another one it knows says that the
/// query's keys changed, and a pipeline that needs version 2 restarts from a checkpoint of it.
#[tokio::test]
async fn another_key_group_hash_or_count_is_refused() {
    use ErrorClass::{
        InternalError, InvalidLogVersionMaxSupportedVersion, KrishivStreamKeyHashMismatch,
    };
    let cases = [
        (1, 3, 4096, Some(InvalidLogVersionMaxSupportedVersion)),
        (2, 3, 4096, Some(InvalidLogVersionMaxSupportedVersion)),
        (1, 2, 4096, Some(KrishivStreamKeyHashMismatch)),
        (2, 1, 4096, Some(KrishivStreamKeyHashMismatch)),
        (1, 0, 4096, Some(InternalError)),
        (1, 1, 8192, Some(InternalError)),
        (2, 2, 4096, None),
    ];
    for (needed, hash, groups, want) in cases {
        for mut config in [config(), fail()] {
            config.key_group_hash = needed;
            let mut m = manifest(2, 0);
            m.key_group_hash = hash;
            m.key_groups = groups;
            let (_, log) = ran_with(vec![manifest(1, 0), m]).await;
            let r = start(&log, &config, &Fake::default()).await;
            assert_eq!(class(&r), want, "{needed} {hash} {groups}");
            let Some(want) = want else { continue };
            let msg = format!("{:?}", r.unwrap_err());
            let says = if want == KrishivStreamKeyHashMismatch {
                format!("under version {hash} of the key hash")
            } else {
                format!("has {groups} key groups of hash version {hash}")
            };
            assert!(msg.contains(&says), "{msg}");
            let generations = log.generations(Some(0)).await.unwrap();
            assert!(generations.iter().all(|g| !g.restored));
        }
    }
}

/// Fable r1 P3 4: a start that fails after it took its generation, on an error that is no
/// refusal (here the concurrent update of a fall-back whose manifest was retired), writes the
/// same end record as a refusal, so the next start does not count it or run `Full` for it.
#[tokio::test]
async fn an_error_after_the_generation_is_taken_ends_it_like_a_refusal() {
    let (store, log) = ran(&[1, 2]).await;
    let fake = Fake {
        store: Some(store),
        bad: HashMap::from([(handle(2), Bad::DamagedWhileRetired)]),
        ..Fake::default()
    };
    let r = start(&log, &config(), &fake).await;
    assert_eq!(class(&r), Some(ErrorClass::ConcurrentStreamLogUpdate));
    let ended = log.end(1).await.unwrap().unwrap().unwrap();
    assert_eq!(
        ended.reason,
        EndReason::Failed {
            error_class: "CONCURRENT_STREAM_LOG_UPDATE".to_owned()
        }
    );
    assert!(ended.state_removed);
    assert_eq!(ended.verify, VerifyOutcome::NotNeeded);
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!((s.generation, s.verify), (2, VerifyDepth::Structure));
    assert_eq!(s.failed_starts.count, 0);
}

fn named(names: &[&str]) -> StartConfig {
    StartConfig {
        sources: PlanSources::Named(names.iter().map(|n| (*n).to_owned()).collect()),
        ..config()
    }
}

fn ids(sources: &[SourceEntry]) -> Vec<(u32, &str)> {
    sources
        .iter()
        .map(|s| (s.id.0, s.name.as_deref().unwrap_or_default()))
        .collect()
}

/// Design D9: the ids are in `.restore` before the start returns, so a query killed before its
/// first record keeps them; a removed source is reported and its id not given again.
#[tokio::test]
async fn a_start_gives_source_ids_once_and_reads_them_back() {
    let (store, log) = log();
    put_raw(&store, "metadata", b"{}".to_vec()).await;
    let fake = Fake::default();
    let s = start(&log, &named(&["a", "b"]), &fake).await.unwrap();
    assert_eq!(ids(&s.sources), [(0, "a"), (1, "b")]);
    let (g, r) = log.newest_restore().await.unwrap().unwrap();
    let r = r.unwrap();
    assert_eq!((g, &r.sources, r.next_source_id), (0, &s.sources, 2));

    let s = start(&log, &named(&["b", "a"]), &fake).await.unwrap();
    assert_eq!(ids(&s.sources), [(1, "b"), (0, "a")]);
    assert!(s.removed_sources.is_empty());

    let s = start(&log, &named(&["c", "a"]), &fake).await.unwrap();
    assert_eq!(ids(&s.sources), [(2, "c"), (0, "a")]);
    assert_eq!(ids(&s.removed_sources), [(1, "b")]);
    let (_, r) = log.newest_restore().await.unwrap().unwrap();
    assert_eq!(r.unwrap().next_source_id, 3);
}

#[tokio::test]
async fn a_damaged_newest_restore_refuses_the_start_and_names_the_file() {
    let (store, log) = ran(&[1]).await;
    assert!(log.create_start(1, &gen_start(1)).await.is_ok());
    put_raw(&store, "generations/1.restore", b"x".to_vec()).await;
    let r = start(&log, &config(), &Fake::default()).await;
    let e = r.unwrap_err().to_string();
    assert!(e.contains("generations/1.restore"), "{e}");
}

#[tokio::test]
async fn a_checkpoint_whose_source_ids_are_not_known_is_refused() {
    let (store, log) = ran(&[1]).await;
    let _ = store.delete(&Path::from("q/generations/0.restore")).await;
    let r = start(&log, &config(), &Fake::default()).await;
    let e = r.unwrap_err().to_string();
    assert!(e.contains("no `generations/<g>.restore`"), "{e}");

    let (store, log) = ran(&[1]).await;
    put_raw(&store, "epochs/1.json", b"x".to_vec()).await;
    let r = start(&log, &config(), &Fake::default()).await;
    let e = r.unwrap_err().to_string();
    assert!(e.contains("epoch record"), "{e}");
}

/// Two live starts could give one id to two sources; the older one stops. Without a new id there
/// is nothing to give twice, and the start goes on.
#[tokio::test]
async fn a_start_that_gave_ids_stops_when_a_later_one_appeared() {
    for (sources, stops) in [(&["a", "b"][..], true), (&["a"][..], false)] {
        let (store, log) = ran(&[1]).await;
        let record = record_of(1, &[(0, Some("a"))]);
        put_record_of(&store, &record, None).await;
        let restore = GenerationRestore {
            sources: record.sources,
            ..fresh_restore()
        };
        put_raw(&store, "generations/0.restore", restore.encode(W).unwrap()).await;
        let fake = Fake {
            store: Some(store),
            bad: HashMap::from([(handle(1), Bad::StartedMeanwhile)]),
            ..Fake::default()
        };
        let r = start(&log, &named(sources), &fake).await;
        let want = stops.then_some(ErrorClass::ConcurrentStreamLogUpdate);
        assert_eq!(class(&r), want, "{sources:?}");
    }
}

/// The record of `epoch` whose run had `sources`.
fn record_of(epoch: u64, sources: &[(u32, Option<&str>)]) -> EpochRecord {
    EpochRecord {
        profile: ProfileKind::EpochBatched,
        context: EpochContext {
            epoch: EpochId(epoch),
            batch_timestamp_us: 1_000,
            watermark: WatermarkView {
                for_late_events_us: 0,
                for_eviction_us: 0,
            },
        },
        sources: sources
            .iter()
            .map(|(id, name)| SourceEntry {
                id: SourceId(*id),
                name: name.map(str::to_owned),
            })
            .collect(),
        end_offsets: Some(BTreeMap::new()),
        start_offsets: BTreeMap::new(),
        static_versions: BTreeMap::new(),
        checkpoint: true,
        conf: BTreeMap::new(),
    }
}

async fn put_record_of(store: &InMemory, r: &EpochRecord, prev: Option<u64>) {
    let header = RecordHeader::new(0, prev.map(EpochId));
    let bytes = encode_record(r, &header, W).unwrap();
    put_raw(store, &record_path(r.context.epoch), bytes).await;
}

fn unnamed(n: usize) -> StartConfig {
    StartConfig {
        sources: PlanSources::Unnamed(n),
        ..config()
    }
}

/// Design D9: once an epoch record exists the query keeps its source count; before that a start
/// may change it.
#[tokio::test]
async fn another_source_count_is_refused_only_with_an_epoch_record() {
    let (store, log) = ran(&[1]).await;
    put_record_of(&store, &record_of(1, &[(0, None)]), None).await;
    let r = start(&log, &unnamed(2), &Fake::default()).await;
    assert!(r.is_err(), "{r:?}");
    let s = start(&log, &unnamed(1), &Fake::default()).await.unwrap();
    assert_eq!(ids(&s.sources), [(0, "")]);

    let (_, log) = ran(&[]).await;
    let s = start(&log, &unnamed(2), &Fake::default()).await.unwrap();
    assert_eq!(s.sources.len(), 2);
}

/// Design D9: a newest record from a newer build is the version error, not a damaged file.
#[tokio::test]
async fn a_newer_builds_epoch_record_is_the_version_error() {
    let (store, log) = ran(&[1]).await;
    let bytes = crate::checkpoint_file::encode(
        "epoch_record",
        crate::record::RECORD_FORMAT_VERSION + 1,
        W,
        &serde_json::json!({}),
    )
    .unwrap();
    put_raw(&store, "epochs/1.json", bytes).await;
    let r = start(&log, &unnamed(1), &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::InvalidLogVersionMaxSupportedVersion)
    );
}

/// Design D9: a start that falls back to an older manifest still matches with the newest record.
#[tokio::test]
async fn a_fall_back_matches_the_sources_of_the_newest_record() {
    let (store, log) = ran(&[1, 2]).await;
    put_record_of(&store, &record_of(1, &[(0, Some("a"))]), None).await;
    put_record_of(
        &store,
        &record_of(2, &[(0, Some("a")), (1, Some("b"))]),
        Some(1),
    )
    .await;
    // Not a record: the cut of a later epoch.
    let cut = EpochCut {
        epoch: EpochId(3),
        positions: BTreeMap::new(),
        ended: BTreeSet::new(),
    };
    put_raw(&store, "epochs/3.cut.json", cut.encode(0, W).unwrap()).await;
    let restore = GenerationRestore {
        sources: record_of(2, &[(0, Some("a")), (1, Some("b"))]).sources,
        next_source_id: 2,
        ..fresh_restore()
    };
    put_raw(&store, "generations/0.restore", restore.encode(W).unwrap()).await;
    let fake = Fake {
        bad: HashMap::from([(handle(2), Bad::Damaged)]),
        ..Fake::default()
    };
    let c = StartConfig {
        on_corrupt_checkpoint: OnCorruptCheckpoint::Previous,
        ..named(&["b", "a"])
    };
    let s = start(&log, &c, &fake).await.unwrap();
    assert!(s.fall_back.is_some());
    assert_eq!(ids(&s.sources), [(1, "b"), (0, "a")]);
    assert!(s.removed_sources.is_empty());
}
