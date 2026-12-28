// SPDX-License-Identifier: Apache-2.0
//! Tests of `start` (S0 §5.4 steps 1 to 3a) over an in-memory store and a fake [`StartChecks`]:
//! the metadata check, the generation and its verify depth (D4), the commit-marker assert, the
//! downgrade check and the limits (D3, D5), the plan refusal (D1, D2), and the fall-back.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use krishiv_common::error::ErrorClass;
use krishiv_types::stream::{EpochContext, EpochRecord, ProfileKind, SourceId, WatermarkView};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStoreExt as _, PutPayload};

use super::*;
use crate::checkpoint_file::WriterId;
use crate::checkpoint_root::CheckpointRoot;
use crate::manifest::tests::{newer_version_bytes, sample};
use crate::plan_check::{Matching, OperatorDescriptor, check_manifest_operators};
use crate::record::encode_record;

const W: WriterId = WriterId([9; 16]);

#[derive(Clone, Copy)]
enum Bad {
    Damaged,
    Missing,
    /// Missing, and a newer manifest appears while the start runs (a live older coordinator).
    MissingWhileWritten,
    Store,
    /// Damaged, and `manifests/1.json` is retired while the start runs (a live older
    /// coordinator), so the fall-back's read of it fails.
    DamagedWhileRetired,
    /// Usable, but another start takes generation 9 during the read.
    StartedMeanwhile,
}

#[derive(Default)]
struct Fake {
    store: Option<Arc<InMemory>>,
    refuse_plan_at: Option<u64>,
    /// When set, `check_plan` is the real D1/D2 check of these operators (ordinal matching).
    plan: Option<Vec<OperatorDescriptor>>,
    depth: Option<u16>,
    /// Per-handle depths, over `depth`.
    depth_of: HashMap<Vec<u8>, u16>,
    bad: HashMap<Vec<u8>, Bad>,
    verified: Mutex<Vec<(Vec<u8>, VerifyDepth)>>,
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
            Some(plan) => {
                check_manifest_operators(&manifest.operators, plan, Matching::Ordinal, true)
                    .map(drop)
            }
            None => Ok(()),
        }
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
                                &Path::from("q/manifests/99.json"),
                                PutPayload::from_static(b"x"),
                            )
                            .await;
                    }
                    Err(VerifyError::Missing { file })
                }
                Some(Bad::DamagedWhileRetired) => {
                    if let Some(store) = store {
                        let _ = store.delete(&Path::from("q/manifests/1.json")).await;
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
    }
}

fn end(reason: EndReason, verify: VerifyOutcome, state_removed: bool) -> GenerationEnd {
    GenerationEnd {
        reason,
        verify,
        state_removed,
        last_manifest: None,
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

/// A query that ran as generation 0, stopped gracefully, and wrote manifests at `epochs`.
async fn ran(epochs: &[u64]) -> (Arc<InMemory>, CheckpointLog) {
    let (store, log) = log();
    put_raw(&store, "metadata", b"{}".to_vec()).await;
    assert!(log.create_start(0, &gen_start(1)).await.is_ok());
    assert!(log.create_restore(0, &fresh_restore()).await.is_ok());
    for &e in epochs {
        assert!(log.create_manifest(&manifest(e, 0)).await.is_ok());
    }
    assert!(log.create_end(0, &graceful()).await.is_ok());
    (store, log)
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
    for rel in ["epochs/3.json", "manifests/3.json"] {
        let (store, log) = log();
        put_raw(&store, rel, b"x".to_vec()).await;
        let r = start(&log, &config(), &Fake::default()).await;
        assert_eq!(
            class(&r),
            Some(ErrorClass::StreamingCheckpointMissingMetadataFile)
        );
        assert_eq!(log.newest_generation().await.unwrap(), None);
    }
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
async fn a_commit_marker_above_the_newest_manifest_is_refused_and_ends_the_generation() {
    let (store, log) = ran(&[1, 2]).await;
    put_raw(&store, "commits/3", b"x".to_vec()).await;
    let r = start(&log, &config(), &Fake::default()).await;
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
    let ended = log.end(1).await.unwrap().unwrap().unwrap();
    assert!(ended.state_removed);
    assert_eq!(ended.verify, VerifyOutcome::NotNeeded);
    assert!(matches!(ended.reason, EndReason::Failed { .. }));
    // A marker at or below B_max is expected (after a fall-back).
    let (store, log) = ran(&[1, 2]).await;
    put_raw(&store, "commits/2", b"x".to_vec()).await;
    assert!(start(&log, &config(), &Fake::default()).await.is_ok());
}

#[tokio::test]
async fn a_damaged_newest_manifest_falls_back_under_previous_and_fails_under_fail() {
    let (store, log) = ran(&[1]).await;
    put_raw(&store, "manifests/2.json", b"not a manifest".to_vec()).await;
    let s = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(s.restored, Some(manifest(1, 0)));
    let fb = s.fall_back.unwrap();
    assert_eq!((fb.b_max, fb.skipped.len()), (2, 1));
    assert_eq!(fb.skipped[0].epoch, 2);
    let r = log.generations(Some(0)).await.unwrap();
    assert!(r[0].restored);

    let (store, log) = ran(&[1]).await;
    put_raw(&store, "manifests/2.json", b"not a manifest".to_vec()).await;
    let r = start(&log, &fail(), &Fake::default()).await;
    assert_eq!(
        class(&r),
        Some(ErrorClass::CannotLoadStateStoreUncategorized)
    );
    let ended = log.end(1).await.unwrap().unwrap().unwrap();
    assert!(matches!(ended.reason, EndReason::Failed { .. }));
    assert!(ended.state_removed);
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
        assert_eq!(fb.skipped[0].epoch, 2);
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
    put_raw(&store, "manifests/2.json", newer_version_bytes(2)).await;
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
        let (_, log) = ran(&[1]).await;
        let mut newer = manifest(2, 0);
        newer.engine_version = "0.9.0".to_owned();
        newer
            .plan_features
            .insert("zz_from_a_newer_build".to_owned());
        assert!(log.create_manifest(&newer).await.is_ok());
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
        assert!(msg.contains("`manifests/2.json`"), "{msg}");
        let ended = log.end(1).await.unwrap().unwrap().unwrap();
        assert!(matches!(ended.reason, EndReason::Failed { .. }));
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
    put_newer(&store, 2, Some("state-ttl"), &|_| ()).await;
    let started = start(&log, &config(), &Fake::default()).await.unwrap();
    assert_eq!(started.restored.map(|m| m.epoch), Some(EpochId(2)));
}

#[tokio::test]
async fn a_newer_builds_live_generation_is_refused_and_not_counted() {
    let (_, log) = ran(&[1]).await;
    // Generation 1, of a build with state format 2, restored and died without a record.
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
    let ended = log.end(2).await.unwrap().unwrap().unwrap();
    assert!(ended.state_removed);
    // Generation 1 died unexplained, so the refusal owes a `Full` check.
    assert_eq!(ended.verify, VerifyOutcome::Pending);
}

#[tokio::test]
async fn max_failed_starts_refuses_and_the_refusal_is_not_counted() {
    let (_, log) = ran(&[1]).await;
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
    assert_eq!((s.generation, s.failed_starts.count), (6, 3));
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
async fn a_plan_refusal_ends_failed_before_any_state_is_read() {
    let (_, log) = ran(&[1, 2]).await;
    let fake = Fake {
        refuse_plan_at: Some(2),
        ..Fake::default()
    };
    let r = start(&log, &config(), &fake).await;
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
    assert!(fake.verified.lock().unwrap().is_empty());
    let ended = log.end(1).await.unwrap().unwrap().unwrap();
    assert_eq!(
        ended.reason,
        EndReason::Failed {
            error_class: "INTERNAL_ERROR".to_owned()
        }
    );
    assert!(ended.state_removed);
}

/// The manifest's operators in ordinal order, as the plan that wrote them declares them.
fn sample_plan() -> Vec<OperatorDescriptor> {
    let mut ops: Vec<_> = sample().operators.into_values().collect();
    ops.sort_by_key(|op| op.ordinal);
    ops.into_iter().map(|op| op.descriptor).collect()
}

/// D2: a refused restart (the aggregate's value type changed), then a corrected one. After a
/// clean end the correction runs `Structure`; after an unexplained death the refusal's end record
/// carries the owed `Full`, so the correction still runs it.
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
            assert!(log.create_start(1, &gen_start(1)).await.is_ok());
        }
        let refused_at = if died { 2 } else { 1 };
        let r = start(&log, &config(), &refuse).await;
        assert_eq!(
            class(&r),
            Some(ErrorClass::StateStoreValueSchemaNotCompatible)
        );
        assert!(refuse.verified.lock().unwrap().is_empty());
        let ended = log.end(refused_at).await.unwrap().unwrap().unwrap();
        assert_eq!(
            ended.reason,
            EndReason::Failed {
                error_class: "STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE".to_owned()
            }
        );
        let owed = if died {
            VerifyOutcome::Pending
        } else {
            VerifyOutcome::NotNeeded
        };
        assert_eq!(ended.verify, owed, "died: {died}");
        let s = start(&log, &config(), &fixed).await.unwrap();
        let want = if died {
            VerifyDepth::Full
        } else {
            VerifyDepth::Structure
        };
        assert_eq!(
            (s.generation, s.verify),
            (refused_at + 1, want),
            "died: {died}"
        );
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
    let (store, log) = self::log();
    put_raw(&store, "metadata", b"{}".to_vec()).await;
    let mut empty = manifest(1, 0);
    for snapshots in empty.state.values_mut() {
        snapshots.clear();
    }
    assert!(log.create_start(0, &gen_start(1)).await.is_ok());
    assert!(log.create_restore(0, &fresh_restore()).await.is_ok());
    assert!(log.create_manifest(&empty).await.is_ok());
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

/// Writes `manifests/<epoch>.json` as a newer build would: an intact file (valid checksum,
/// format version 1) from Krishiv 0.9.0, with `feature` in its plan features when given and the
/// body changed by `edit`.
async fn put_newer(
    store: &InMemory,
    epoch: u64,
    feature: Option<&str>,
    edit: &dyn Fn(&mut serde_json::Value),
) {
    let mut newer = manifest(epoch, 0);
    newer.engine_version = "0.9.0".to_owned();
    if let Some(f) = feature {
        newer.plan_features.insert(f.to_owned());
    }
    let bytes = newer.encode(W).unwrap();
    let (_, body) = bytes.split_at(bytes.iter().position(|&b| b == b'\n').unwrap() + 1);
    let mut body: serde_json::Value = serde_json::from_slice(body).unwrap();
    edit(&mut body);
    let out = crate::checkpoint_file::encode("manifest", 1, W, &body).unwrap();
    put_raw(store, &format!("manifests/{epoch}.json"), out).await;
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
                let s = b["operators"][0]["states"][0]["value_schema"]
                    .as_str()
                    .unwrap()
                    .to_owned();
                let changed = s
                    .replace("\"long\"", "\"type_of_a_newer_build\"")
                    .replace("\"integer\"", "\"type_of_a_newer_build\"");
                assert_ne!(s, changed, "{s}");
                b["operators"][0]["states"][0]["value_schema"] = changed.into();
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
            put_newer(&store, 2, Some("zz_from_a_newer_build"), &*edit).await;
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
            assert!(msg.contains("`manifests/2.json`"), "{what}: {msg}");
            let ended = log.end(1).await.unwrap().unwrap().unwrap();
            assert!(matches!(ended.reason, EndReason::Failed { .. }), "{what}");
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
            put_newer(&store, 2, None, &*edit).await;
            let r = start(&log, &config, &Fake::default()).await;
            assert_eq!(class(&r), Some(ErrorClass::InternalError), "{what}");
            let msg = r.unwrap_err().to_string();
            assert!(msg.contains("`manifests/2.json`"), "{what}: {msg}");
            assert!(msg.contains("Krishiv 0.9.0"), "{what}: {msg}");
            let generations = log.generations(Some(0)).await.unwrap();
            assert!(generations.iter().all(|g| !g.restored), "{what}");
        }
    }
    // A body whose writer does not even read is refused too, naming the file.
    let (store, log) = ran(&[1]).await;
    put_newer(&store, 2, None, &|b| b["engine_version"] = 7.into()).await;
    let r = start(&log, &config(), &Fake::default()).await;
    assert_eq!(class(&r), Some(ErrorClass::InternalError));
    let msg = r.unwrap_err().to_string();
    assert!(
        msg.contains("`manifests/2.json` is intact but does not decode"),
        "{msg}"
    );
}

/// Manifest 2 over manifest 1, with its first snapshot changed by `edit` (the checksum is kept
/// valid unless `edit` breaks it) and written by Krishiv 0.9.0.
async fn with_snapshot(edit: impl Fn(&mut StateSnapshot)) -> CheckpointLog {
    let (_, log) = ran(&[1]).await;
    let mut m = manifest(2, 0);
    m.engine_version = "0.9.0".to_owned();
    if let Some(s) = m.state.values_mut().flatten().next() {
        edit(s);
    }
    assert!(log.create_manifest(&m).await.is_ok());
    log
}

fn resnapshot(s: &mut StateSnapshot, backend: &str, format_version: u16) {
    *s = StateSnapshot::new(
        s.namespace.clone(),
        s.groups.clone(),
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
            "state backend `backend_of_a_newer_build`, which this build does not have (it has \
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
            assert!(msg.contains("`manifests/2.json`"), "{what}: {msg}");
            assert!(fake.verified.lock().unwrap().is_empty(), "{what}");
            let ended = log.end(1).await.unwrap().unwrap().unwrap();
            assert!(matches!(ended.reason, EndReason::Failed { .. }), "{what}");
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
    assert_eq!(fb.skipped[0].epoch, 2);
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
    let ended = log.end(1).await.unwrap().unwrap().unwrap();
    assert!(matches!(ended.reason, EndReason::StateReadError { .. }));
    assert_eq!(ended.verify, VerifyOutcome::Pending);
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
            let (_, log) = ran(&[1]).await;
            let mut m = manifest(2, 0);
            m.key_group_hash = hash;
            m.key_groups = groups;
            assert!(log.create_manifest(&m).await.is_ok());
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
    let (_, log) = log();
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
    for (sources, stops) in [(2, true), (1, false)] {
        let (store, log) = ran(&[1]).await;
        let fake = Fake {
            store: Some(store),
            bad: HashMap::from([(handle(1), Bad::StartedMeanwhile)]),
            ..Fake::default()
        };
        let c = StartConfig {
            sources: PlanSources::Unnamed(sources),
            ..config()
        };
        let r = start(&log, &c, &fake).await;
        let want = stops.then_some(ErrorClass::ConcurrentStreamLogUpdate);
        assert_eq!(class(&r), want, "{sources} sources");
    }
}

/// The record of `epoch` whose run had `sources`.
fn record(epoch: u64, sources: &[(u32, Option<&str>)]) -> EpochRecord {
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

async fn put_record(store: &InMemory, r: &EpochRecord) {
    let bytes = encode_record(r, W).unwrap();
    put_raw(store, &format!("epochs/{}.json", r.context.epoch), bytes).await;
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
    put_record(&store, &record(1, &[(0, None)])).await;
    let r = start(&log, &unnamed(2), &Fake::default()).await;
    assert!(r.is_err(), "{r:?}");
    let s = start(&log, &unnamed(1), &Fake::default()).await.unwrap();
    assert_eq!(ids(&s.sources), [(0, "")]);

    let (_, log) = ran(&[1]).await;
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
    put_record(&store, &record(1, &[(0, Some("a"))])).await;
    put_record(&store, &record(2, &[(0, Some("a")), (1, Some("b"))])).await;
    // Not a record: the cut of a later epoch.
    put_raw(&store, "epochs/3.cut.json", b"x".to_vec()).await;
    let restore = GenerationRestore {
        sources: record(2, &[(0, Some("a")), (1, Some("b"))]).sources,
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
