// SPDX-License-Identifier: Apache-2.0
//! Two processes of one query over the shared state store `native` (own store, T3). The old one falls asleep at every
//! object-store request, before and after it. A new one takes the query over at the newest checkpoint or, if that is
//! damaged, at an older one, writes checkpoints and removes old ones. Then the old one wakes and writes, commits,
//! releases and sweeps what it can. Afterwards every checkpoint of the new one must be whole and a third process must
//! find its rows.
//!
//! Only one test runs at a time in a process: the limit on merges holds for the whole process.
#![expect(clippy::unwrap_used, reason = "test code")]
#![expect(clippy::panic, reason = "a failed check names its case")]

#[path = "two_writers/gate.rs"]
mod gate;
#[path = "two_writers/query.rs"]
mod query;

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use futures::stream::TryStreamExt;
use gate::{Gate, Side, Stop};
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_state::{StateBackend, VerifyDepth};
use krishiv_stream::generation::{EndReason, GenerationEnd, VerifyOutcome};
use krishiv_stream::log_view::LogView;
use krishiv_stream::{CheckpointLog, Manifest, WriterId};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use query::{HANGS, Job, ROOT, backend, mix, root, run};

/// More requests than any run makes.
const MAX_REQUESTS: u64 = 2_000;

/// Held by the test that runs.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Runs `work` on a runtime with a paused clock, which goes away with everything still running on it.
fn block_on<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap();
    let out = runtime.block_on(work);
    runtime.shutdown_background();
    out
}

/// A store after a first process wrote epochs 0 to 4.
fn first_run() -> InMemory {
    let store = Arc::new(InMemory::new());
    let job = Job::new(1, 5, 3);
    block_on(run(Arc::clone(&store), Gate::new(None), job)).unwrap();
    store.fork()
}

async fn paths(store: &InMemory) -> BTreeMap<Path, u64> {
    let all = store.list(None).map_ok(|o| (o.location, o.size));
    all.try_collect().await.unwrap()
}

/// The readable checkpoints with their numbers in the log, newest first.
async fn checkpoints(store: &Arc<InMemory>) -> Vec<(u64, Manifest)> {
    let log = CheckpointLog::new(root(Arc::clone(store) as _), WriterId([0xff; 16]));
    let mut view = LogView::new(log.slots(None).await.unwrap(), None);
    while log.read_next(&mut view).await.unwrap() {}
    view.candidates()
        .filter_map(|c| Some((c.slot, c.manifest.ok()?.clone())))
        .collect()
}

/// Whether all state of `checkpoint` is there and intact.
async fn whole(store: &Arc<InMemory>, checkpoint: &Manifest) -> Result<(), String> {
    let backend = backend(Arc::clone(store) as _, 0xfe);
    for snapshot in checkpoint.state.values().flatten() {
        let checked = backend.verify(snapshot, VerifyDepth::Full).await;
        checked.map_err(|e| format!("epoch {}: {e:?}", checkpoint.epoch.0))?;
    }
    Ok(())
}

/// Cuts the state manifest of `checkpoint` in half.
async fn damage(store: &InMemory, checkpoint: &Manifest) {
    let dir = format!("{ROOT}/state/shared/g{}-", checkpoint.generation);
    let end = format!("/m/{}", checkpoint.epoch.0);
    let all = paths(store).await;
    let mut named =
        (all.keys()).filter(|p| p.as_ref().starts_with(&dir) && p.as_ref().ends_with(&end));
    let path = named.next().unwrap();
    assert_eq!(named.next(), None, "one store in a generation");
    let bytes = store.get(path).await.unwrap().bytes().await.unwrap();
    let half = bytes.slice(..bytes.len() / 2);
    store.put(path, half.into()).await.unwrap();
}

/// Whether `old` and `new` stopped each other: a replaced run learns that it was replaced only at its next log entry, and
/// may create an epoch record before it (ADR 0085). The newer run then finds the name taken and fails too. A driver
/// may restart it (`WriterClaim::name_taken`); here `check` is the next start.
fn stopped_each_other(old: &KrishivError, new: &KrishivError) -> bool {
    let taken = |e: &KrishivError, dir: &str| {
        e.error_class() == ErrorClass::ConcurrentStreamLogUpdate && format!("{e:?}").contains(dir)
    };
    (taken(old, "log/") && taken(new, "epochs/")) || (taken(old, "epochs/") && taken(new, "log/"))
}

/// What the two processes left behind: every checkpoint from the newest one's limit on is whole, save those `damaged`,
/// and a third process with a larger retention starts at the newest and finds the right rows.
async fn check(store: &Arc<InMemory>, damaged: &BTreeSet<u64>, case: &str) {
    let all = checkpoints(store).await;
    let newest = &all.first().unwrap().1;
    let kept_from = newest.kept_from.unwrap();
    for (slot, checkpoint) in &all {
        if checkpoint.epoch >= kept_from && !damaged.contains(slot) {
            let found = whole(store, checkpoint).await;
            found.unwrap_or_else(|e| panic!("{case}: {e:?}"));
        }
    }
    let mut third = Job::new(9, 2, 7);
    third.verify = VerifyDepth::Full;
    third.damaged = !damaged.is_empty();
    let done = run(Arc::clone(store), Gate::new(None), third).await;
    let done = done.unwrap_or_else(|e| panic!("{case}: the third process failed: {e:?}"));
    assert_eq!(
        done.fell_back,
        damaged.contains(&all[0].0),
        "{case}: the newest checkpoint was not used"
    );
}

/// How the new process finds the query.
#[derive(Debug, Clone, Copy)]
struct Takeover {
    /// The newest checkpoints whose state is damaged once the old process sleeps.
    damaged: usize,
    retain: u32,
}

/// What became of one case.
struct Outcome {
    /// The old process fell asleep, at a listing or not.
    slept: Option<bool>,
    /// The new one did.
    new_slept: bool,
    fell_back: bool,
}

/// One case: the old process sleeps at `old_at`, the new one starts and, if it sleeps at `new_at`, the old one wakes
/// in its middle, else after its end.
async fn duel(base: &InMemory, takeover: Takeover, old_at: Stop, new_at: Option<Stop>) -> Outcome {
    let case = format!("old {old_at:?}, new {new_at:?}, {takeover:?}");
    let store = Arc::new(base.fork());
    let old_gate = Gate::new(Some(old_at));
    let mut job = Job::new(2, 4, 3);
    // It may start only once it wakes.
    job.damaged = takeover.damaged > 0;
    let mut old = Box::pin(run(Arc::clone(&store), Arc::clone(&old_gate), job));
    if let Some(ended) = old_gate.run(old.as_mut()).await {
        ended.unwrap_or_else(|e| panic!("{case}: the old process failed alone: {e:?}"));
        return Outcome {
            slept: None,
            new_slept: false,
            fell_back: false,
        };
    }
    let mut damaged = BTreeSet::new();
    for (slot, checkpoint) in checkpoints(&store).await.iter().take(takeover.damaged) {
        damage(&store, checkpoint).await;
        damaged.insert(*slot);
    }
    let new_gate = Gate::new(new_at);
    let job = Job::new(3, 4, takeover.retain);
    let mut new = Box::pin(run(Arc::clone(&store), Arc::clone(&new_gate), job));
    let ended = new_gate.run(new.as_mut()).await;
    let new_slept = ended.is_none();
    // The clock moves only once nothing else can run: the deletes that the new process left to a task are done.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let before = paths(&store).await;
    let generation = checkpoints(&store).await[0].1.generation;
    old_gate.wake();
    let old = old.await;
    let fell_back = if let Some(new) = ended {
        let new = new.unwrap_or_else(|e| panic!("{case}: the new process failed: {e:?}"));
        let after = paths(&store).await;
        let newest = &checkpoints(&store).await[0].1;
        if newest.generation == generation {
            // The old one wrote no checkpoint, and all that the new one made is still there.
            let of_new = format!("{ROOT}/state/shared/g{generation}-");
            for (path, size) in &before {
                let text = path.as_ref();
                if text.starts_with(&of_new) || text.starts_with(&format!("{ROOT}/log/")) {
                    assert_eq!(after.get(path), Some(size), "{case}: {path}");
                }
            }
        } else {
            // It slept before it had its generation: woken, it is a later start like any other.
            assert!(
                newest.generation > generation && old.is_ok(),
                "{case}: {old:?}"
            );
        }
        new.fell_back
    } else {
        new_gate.wake();
        let new = new.await;
        if let (Err(old), Err(new)) = (&old, &new) {
            assert!(
                stopped_each_other(old, new),
                "{case}: both failed, {old:?} and {new:?}"
            );
        }
        new.is_ok_and(|new| new.fell_back)
    };
    check(&store, &damaged, &case).await;
    Outcome {
        slept: Some(old_gate.stopped_at_listing()),
        new_slept,
        fell_back,
    }
}

/// The old process sleeps at every request, and wakes after the new one has ended.
fn every_request(takeover: Takeover) {
    let _alone = alone();
    let base = first_run();
    let mut fell_back = 0;
    for n in 1..MAX_REQUESTS {
        for side in [Side::Before, Side::After, Side::Torn] {
            let outcome = block_on(duel(&base, takeover, (n, side), None));
            let Some(listing) = outcome.slept else {
                assert!(n > 50, "the old process made only {n} requests");
                assert_eq!(
                    takeover.damaged > 0,
                    fell_back > 0,
                    "fall-backs: {fell_back}"
                );
                return;
            };
            fell_back += u64::from(outcome.fell_back);
            if side == Side::After && !listing {
                break;
            }
        }
    }
    panic!("the old process does not end");
}

#[test]
fn an_old_process_wakes_after_a_new_one_took_over() {
    every_request(Takeover {
        damaged: 0,
        retain: 1,
    });
}

#[test]
fn an_old_process_wakes_after_a_new_one_with_a_larger_retention() {
    every_request(Takeover {
        damaged: 0,
        retain: 5,
    });
}

#[test]
fn an_old_process_wakes_after_a_new_one_fell_back() {
    every_request(Takeover {
        damaged: 1,
        retain: 1,
    });
}

#[test]
fn an_old_process_wakes_after_a_new_one_fell_back_with_a_larger_retention() {
    every_request(Takeover {
        damaged: 1,
        retain: 5,
    });
}

/// The old process wakes while the new one is in the middle of its start, a checkpoint, a release or a sweep.
#[test]
fn an_old_process_wakes_while_a_new_one_works() {
    let _alone = alone();
    let base = first_run();
    let side = |r: u64| match r % 3 {
        0 => Side::Before,
        1 => Side::After,
        _ => Side::Torn,
    };
    let (mut both_slept, mut fell_back) = (0, 0);
    for case in 0..600 {
        let r = mix(case);
        let takeover = Takeover {
            damaged: usize::from(r.is_multiple_of(2)),
            retain: if (r >> 1).is_multiple_of(2) { 1 } else { 5 },
        };
        let old_at = ((r >> 8) % 250 + 1, side(r >> 2));
        let new_at = ((r >> 24) % 250 + 1, side(r >> 4));
        let outcome = block_on(duel(&base, takeover, old_at, Some(new_at)));
        both_slept += u64::from(outcome.new_slept);
        fell_back += u64::from(outcome.fell_back);
    }
    assert!(both_slept > 200, "both slept in {both_slept} cases");
    assert!(fell_back > 50, "{fell_back} fall-backs");
}

/// A sweep sleeps at each of its requests while its own process adds a checkpoint. A new process falls back below
/// both, writes checkpoints and removes the ones before. Then the sweep goes on.
#[test]
fn a_sweep_that_slept_through_a_fall_back_deletes_nothing_the_new_process_needs() {
    let _alone = alone();
    let base = first_run();
    for n in 1..MAX_REQUESTS {
        for side in [Side::Before, Side::After, Side::Torn] {
            let case = format!("sweep {n} {side:?}");
            let slept = block_on(async {
                let store = Arc::new(base.fork());
                let gate = Gate::of_sweep((n, side));
                let mut job = Job::new(2, 3, 3);
                job.sweep_aside = true;
                let mut old = Box::pin(run(Arc::clone(&store), Arc::clone(&gate), job));
                let ran = tokio::time::timeout(HANGS, gate.run(old.as_mut())).await;
                let ran = ran.unwrap_or_else(|_| panic!("{case}: the old process hangs"));
                if let Some(ended) = ran {
                    ended.unwrap();
                    return None;
                }
                let mut damaged = BTreeSet::new();
                for (slot, checkpoint) in &checkpoints(&store).await[..2] {
                    damage(&store, checkpoint).await;
                    damaged.insert(*slot);
                }
                let new = run(Arc::clone(&store), Gate::new(None), Job::new(3, 5, 1));
                let new = tokio::time::timeout(HANGS, new).await;
                let new = new.unwrap_or_else(|_| panic!("{case}: the new process hangs"));
                let new = new.unwrap_or_else(|e| panic!("{case}: {e:?}"));
                assert!(new.fell_back, "{case}");
                let before = checkpoints(&store).await;
                gate.wake();
                let old = tokio::time::timeout(HANGS, old).await;
                let _old = old.unwrap_or_else(|_| panic!("{case}: the old process hangs"));
                assert_eq!(checkpoints(&store).await, before, "{case}");
                check(&store, &damaged, &case).await;
                Some(gate.stopped_at_listing())
            });
            match slept {
                None => {
                    assert!(n > 3, "the sweep made only {n} requests");
                    return;
                }
                Some(listing) if side == Side::After && !listing => break,
                Some(_) => {}
            }
        }
    }
    panic!("the sweep does not end");
}

/// Changes a byte of a data file that only the newest checkpoint needs, where a check of the structure does not see it.
async fn damage_data(store: &Arc<InMemory>) -> bool {
    let all = checkpoints(store).await;
    let (newest, before) = (&all[0].1, &all[1].1);
    for path in paths(store).await.into_keys() {
        if !path.as_ref().contains("/f/") {
            continue;
        }
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        let mut changed = bytes.to_vec();
        changed[20] ^= 0x55;
        store.put(&path, Bytes::from(changed).into()).await.unwrap();
        if whole(store, newest).await.is_err() && whole(store, before).await.is_ok() {
            return true;
        }
        store.put(&path, bytes.into()).await.unwrap();
    }
    false
}

/// The new process checks its state in full only after it wrote more checkpoints than it retains, and finds damage. Then
/// the old one wakes, and the next start falls back below the damaged checkpoint, which the check held.
#[test]
fn a_late_full_check_finds_damage_while_an_old_process_wakes() {
    let _alone = alone();
    let base = first_run();
    let mut found = 0;
    for n in 1..MAX_REQUESTS {
        for side in [Side::Before, Side::After] {
            let case = format!("old {n} {side:?}");
            let slept = block_on(async {
                let store = Arc::new(base.fork());
                let gate = Gate::new(Some((n, side)));
                let old = run(Arc::clone(&store), Arc::clone(&gate), Job::new(2, 4, 3));
                let mut old = Box::pin(old);
                if let Some(ended) = gate.run(old.as_mut()).await {
                    ended.unwrap();
                    return false;
                }
                // The process before has ended well and owes no check. The old one may have started and have no end.
                let log = CheckpointLog::new(root(Arc::clone(&store) as _), WriterId([0xff; 16]));
                let last = log.newest_generation().await.unwrap().unwrap();
                let end = GenerationEnd {
                    reason: EndReason::Graceful,
                    verify: VerifyOutcome::NotNeeded,
                    state_removed: true,
                    last_manifest: None,
                };
                log.create_end(last, &end).await.unwrap();
                let damaged = damage_data(&store).await;
                // With a retention of 1 the check holds only the checkpoint it reads, and there is none to fall back to.
                let mut job = Job::new(3, 4, 2);
                job.late_check = true;
                let new = run(Arc::clone(&store), Gate::new(None), job).await;
                let new = new.unwrap_or_else(|e| panic!("{case}: {e:?}"));
                assert_eq!(new.found_damage, damaged, "{case}");
                gate.wake();
                let old = old.await;
                let third = run(Arc::clone(&store), Gate::new(None), Job::new(4, 3, 1)).await;
                let third = third.unwrap_or_else(|e| panic!("{case}: {e:?}"));
                // An old process that had no generation yet is the one that fell back.
                assert!(third.fell_back || !damaged || old.is_ok(), "{case}");
                found += u64::from(damaged);
                check(&store, &BTreeSet::new(), &case).await;
                true
            });
            if !slept {
                assert!(found > 50, "{found} cases with damage");
                return;
            }
        }
    }
    panic!("the old process does not end");
}

/// With the two newest checkpoints unreadable, how far older state was removed is not known: the start writes nothing.
#[test]
fn two_unreadable_checkpoints_refuse_the_start() {
    let _alone = alone();
    let store = Arc::new(first_run());
    block_on(async {
        for (slot, _) in &checkpoints(&store).await[..2] {
            let all = paths(&store).await;
            let entry = (all.keys()).find(|p| {
                let name = p.filename().unwrap_or_default();
                let number = name.split('.').next().unwrap_or_default();
                p.as_ref().starts_with(&format!("{ROOT}/log/")) && number.parse() == Ok(*slot)
            });
            let garbage = Bytes::from_static(b"not an entry");
            store.put(entry.unwrap(), garbage.into()).await.unwrap();
        }
        let before = paths(&store).await;
        let refused = run(Arc::clone(&store), Gate::new(None), Job::new(2, 1, 3)).await;
        let why = refused.unwrap_err();
        assert!(format!("{why:?}").contains("log/"), "{why:?}");
        assert_eq!(paths(&store).await, before);
    });
}
