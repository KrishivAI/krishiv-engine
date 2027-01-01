// SPDX-License-Identifier: Apache-2.0
//! The buffered TTL over the memory backend: stamps, sweeps over committed and waiting entries, and restarts with
//! another TTL. After every commit the index must hold exactly the stamped entries.

use std::collections::BTreeMap;

use futures::executor::block_on;
use futures::stream::TryStreamExt as _;
use krishiv_state::{
    MemoryBackend, Restore, StateBackend as _, StateNamespace, StateOperatorId, StateSlots,
    StateSnapshot, ValueSchemaId,
};
use krishiv_types::stream::QueryId;
use proptest::prelude::*;

use super::*;

const MS: i64 = 1000;

const PLACE: StatePlace = StatePlace {
    slot: StateSlot(5),
    value_schema: ValueSchemaId(1),
};

const GROUPS: Range<u32> = 0..3;

fn ttl(ms: i64, clock: TtlClock) -> Option<StateTtl> {
    Some(StateTtl {
        duration_us: ms * MS,
        clock,
    })
}

/// The entry of a key: `norm v1` bytes start with 1.
fn entry(key: &str) -> Bytes {
    let group = key.bytes().map(u32::from).sum::<u32>() % GROUPS.end;
    let group = KeyGroup::new(group).expect("a group");
    encode_key(group, PLACE.slot, &[&[1], key.as_bytes()].concat())
}

/// One operator's state, driven epoch by epoch.
struct Run {
    backend: MemoryBackend,
    handle: Box<dyn StateHandle>,
    overlay: Overlay,
    ttl: BufferedTtl,
    last: u64,
    snapshot: Option<StateSnapshot>,
}

impl Run {
    fn open(
        backend: MemoryBackend,
        start: TtlStart,
        last: u64,
        snapshot: Option<StateSnapshot>,
    ) -> Result<Self, KrishivError> {
        let ns = StateNamespace {
            query: QueryId(1),
            operator: StateOperatorId(3),
        };
        let restore = snapshot.as_ref().map(|s| Restore {
            epoch: s.epoch,
            snapshots: std::slice::from_ref(s),
        });
        let slots = StateSlots::new([PLACE.slot], []);
        let mut handle = block_on(backend.open(&ns, 1, GROUPS, &slots, restore))?;
        let ttl = block_on(BufferedTtl::open(handle.as_mut(), PLACE, &GROUPS, start))?;
        Ok(Self {
            backend,
            handle,
            overlay: Overlay::default(),
            ttl,
            last,
            snapshot,
        })
    }

    fn start(ttl: Option<StateTtl>) -> Self {
        let start = TtlStart {
            ttl,
            previous: None,
        };
        Self::open(MemoryBackend::new(), start, 0, None).expect("a start")
    }

    fn try_restart(&self, ttl: Option<StateTtl>) -> Result<Self, KrishivError> {
        let start = TtlStart {
            ttl,
            previous: self.ttl.ttl,
        };
        Self::open(
            self.backend.clone(),
            start,
            self.last,
            self.snapshot.clone(),
        )
    }

    fn restart(&self, ttl: Option<StateTtl>) -> Self {
        self.try_restart(ttl).expect("a restart")
    }

    /// The payload and expiry at `key`, expired or not.
    fn stored(&self, key: &str) -> Option<(String, Option<i64>)> {
        let key = entry(key);
        let text = |e: Entry<'_>| {
            let payload = String::from_utf8_lossy(e.payload).into_owned();
            (payload, e.expires_at_us)
        };
        if let Some(waiting) = self.overlay.get(&key) {
            return waiting.map(|value| text(self.ttl.waiting(value).expect("a value")));
        }
        let found = block_on(self.handle.multi_get(&[KeyRef(&key)], LAST_COMMIT));
        let value = found.expect("a read").pop().flatten()?;
        Some(text(self.ttl.stored(&value).expect("a value")))
    }

    fn read(&self, key: &str, now: i64) -> Option<String> {
        let (payload, expires_at_us) = self.stored(key)?;
        let entry = Entry {
            expires_at_us,
            payload: &[],
        };
        self.ttl.live(&entry, now).then_some(payload)
    }

    fn write(&mut self, key: &str, value: &str, base: i64, now: i64) {
        let old = self.stored(key).and_then(|(_, at)| at);
        let keep = self.ttl.keep(base, old, now);
        let mut bytes = self.ttl.start_value(keep, value.len());
        bytes.put_slice(value.as_bytes());
        let write = self.ttl.write(entry(key), bytes.freeze(), keep, old);
        let (most, held) = (write.bytes(), self.overlay.held_bytes());
        self.ttl.apply(write, &mut self.overlay).expect("a write");
        assert!(self.overlay.held_bytes() <= held + most, "undercounted");
    }

    /// A checkpoint barrier; returns how many entries the sweep removed.
    fn checkpoint(&mut self, now: i64) -> u64 {
        let sweep = self
            .ttl
            .sweep(self.handle.as_mut(), &mut self.overlay, &GROUPS, now);
        let removed = block_on(sweep).expect("a sweep");
        self.overlay.drain_into(self.handle.as_mut());
        self.last += 1;
        let commit = self.handle.commit_epoch(EpochId(self.last));
        self.snapshot = Some(block_on(commit).expect("a commit"));
        self.ttl.committed();
        self.check_index();
        removed
    }

    /// Everything committed in the slot.
    fn committed(&self) -> Vec<(Bytes, Bytes)> {
        let mut all = Vec::new();
        for group in key_groups(&GROUPS) {
            let group = group.expect("a group");
            let (from, to) = (slot_start(group, PLACE.slot), slot_end(group, PLACE.slot));
            let scan = self
                .handle
                .scan_range(KeyRef(&from), KeyRef(&to), LAST_COMMIT);
            all.extend(block_on(scan.try_collect::<Vec<_>>()).expect("a scan"));
        }
        all
    }

    /// The committed entries' keys.
    fn entries(&self) -> Vec<Bytes> {
        let keys = self.committed().into_iter().map(|(key, _)| key);
        keys.filter(|key| !is_ttl_key(key)).collect()
    }

    /// With the TTL on, the index is that of the stamped entries; with it off there is none.
    fn check_index(&self) {
        let (own, entries): (Vec<_>, Vec<_>) = self
            .committed()
            .into_iter()
            .partition(|(key, _)| is_ttl_key(key));
        let mut index: Vec<Bytes> = own
            .into_iter()
            .map(|(key, _)| key)
            .filter(|key| key[KEY_HEAD_BYTES] == INDEX)
            .collect();
        let mut expected: Vec<Bytes> = entries
            .iter()
            .filter(|_| self.ttl.ttl.is_some())
            .filter_map(|(key, value)| {
                let at_us = self.ttl.stored(value).expect("a value").expires_at_us?;
                Some(index_key(key, at_us))
            })
            .collect();
        index.sort();
        expected.sort();
        assert_eq!(index, expected);
    }
}

#[test]
fn without_a_ttl_the_state_is_what_an_operator_writes_itself() {
    let mut run = Run::start(None);
    run.write("a", "1", 0, 0);
    assert_eq!(run.checkpoint(i64::MAX), 0);
    let mut value = PLACE.start_value(1);
    value.put_slice(b"1");
    assert_eq!(run.committed(), [(entry("a"), value.freeze())]);
}

#[test]
fn an_entry_lives_until_its_expiry_and_is_then_swept() {
    for clock in [TtlClock::Event, TtlClock::Processing] {
        for commit_first in [false, true] {
            let mut run = Run::start(ttl(10, clock));
            run.write("a", "1", 5 * MS, 5 * MS);
            run.write("b", "1", 8 * MS, 8 * MS);
            if commit_first {
                assert_eq!(run.checkpoint(8 * MS), 0);
            }
            assert_eq!(run.read("a", 15 * MS - 1).as_deref(), Some("1"));
            assert_eq!(run.read("a", 15 * MS), None);
            assert_eq!(run.checkpoint(15 * MS), 1, "{clock:?} {commit_first}");
            assert_eq!(run.entries(), [entry("b")]);
            assert_eq!(run.checkpoint(18 * MS), 1);
            assert!(run.committed().is_empty());
        }
    }
}

#[test]
fn a_rewrite_moves_the_expiry_and_its_index_key() {
    let mut run = Run::start(ttl(10, TtlClock::Event));
    run.write("a", "1", 5 * MS, 0);
    run.checkpoint(0);
    run.write("a", "2", 9 * MS, 0);
    // An older event does not bring the expiry forward.
    run.write("a", "3", 2 * MS, 0);
    assert_eq!(run.stored("a"), Some(("3".to_owned(), Some(19 * MS))));
    assert_eq!(run.checkpoint(15 * MS), 0);
    assert_eq!(run.read("a", 18 * MS).as_deref(), Some("3"));
    assert_eq!(run.checkpoint(19 * MS), 1);
    assert!(run.committed().is_empty());
}

#[test]
fn a_write_that_has_expired_already_stores_nothing() {
    let mut run = Run::start(ttl(10, TtlClock::Event));
    run.write("a", "1", 5 * MS, 0);
    run.checkpoint(0);
    // The old entry has expired, and so has the new one.
    run.write("a", "2", 6 * MS, 30 * MS);
    assert_eq!(run.stored("a"), None);
    assert_eq!(run.checkpoint(30 * MS), 0, "the write removed it");
    assert!(run.committed().is_empty());
}

#[test]
fn an_entry_written_again_after_it_expired_stays() {
    let mut run = Run::start(ttl(10, TtlClock::Processing));
    run.write("a", "1", 0, 0);
    run.checkpoint(0);
    assert_eq!(run.read("a", 20 * MS), None);
    run.write("a", "2", 20 * MS, 20 * MS);
    assert_eq!(run.checkpoint(20 * MS), 0);
    assert_eq!(run.read("a", 29 * MS).as_deref(), Some("2"));
}

#[test]
fn an_entry_that_expires_while_it_waits_takes_the_committed_one_with_it() {
    let mut run = Run::start(ttl(10, TtlClock::Processing));
    run.write("a", "1", 0, 0);
    run.checkpoint(0);
    run.write("a", "2", 5 * MS, 5 * MS);
    assert_eq!(run.checkpoint(40 * MS), 1);
    assert!(run.committed().is_empty());
}

#[test]
fn a_clock_that_steps_back_leaves_no_entry_behind() {
    let mut run = Run::start(ttl(10, TtlClock::Processing));
    run.checkpoint(100 * MS);
    run.write("a", "1", 20 * MS, 20 * MS);
    assert_eq!(run.checkpoint(20 * MS), 0);
    assert_eq!(run.checkpoint(30 * MS), 1);
    assert!(run.committed().is_empty());
}

#[test]
fn another_duration_holds_for_new_writes_only() {
    let mut run = Run::start(ttl(10, TtlClock::Processing));
    run.write("a", "1", 0, 0);
    run.checkpoint(0);
    let mut run = run.restart(ttl(50, TtlClock::Processing));
    run.write("b", "1", 0, 0);
    assert_eq!(run.checkpoint(10 * MS), 1);
    assert_eq!(run.entries(), [entry("b")]);
}

#[test]
fn off_keeps_everything_and_on_again_finds_the_old_stamps() {
    let on = ttl(10, TtlClock::Processing);
    let mut run = Run::start(on);
    run.write("a", "1", 0, 0);
    run.write("b", "1", 0, 0);
    run.checkpoint(0);
    let mut run = run.restart(None);
    assert_eq!(run.read("a", 99 * MS).as_deref(), Some("1"));
    run.write("b", "2", 20 * MS, 20 * MS);
    run.write("c", "2", 20 * MS, 20 * MS);
    assert_eq!(run.checkpoint(99 * MS), 0);

    let mut run = run.restart(on);
    assert_eq!(run.read("a", 30 * MS), None, "its stamp counts again");
    assert_eq!(run.read("b", 99 * MS).as_deref(), Some("2"));
    // The index that the start wrote is readable from the first commit on.
    assert_eq!(run.checkpoint(30 * MS), 0);
    assert_eq!(run.checkpoint(30 * MS), 1);
    assert_eq!(run.entries().len(), 2, "unstamped entries stay");
}

#[test]
fn an_entry_rewritten_before_the_rebuilt_index_is_committed_has_one_index_key() {
    let on = ttl(10, TtlClock::Processing);
    let mut run = Run::start(on);
    run.write("a", "1", 0, 0);
    run.checkpoint(0);
    let mut run = run.restart(None);
    run.checkpoint(0);
    let mut run = run.restart(on);
    run.write("a", "2", 5 * MS, 5 * MS);
    // `checkpoint` compares the index with the entries.
    assert_eq!(run.checkpoint(5 * MS), 0);
    assert_eq!(run.checkpoint(15 * MS), 1);
}

#[test]
fn on_again_with_the_other_clock_drops_the_stamps() {
    let mut run = Run::start(ttl(10, TtlClock::Processing));
    run.write("a", "1", 0, 0);
    run.write("b", "1", 0, 0);
    run.checkpoint(0);
    let mut run = run.restart(None);
    run.checkpoint(0);
    let mut run = run.restart(ttl(10, TtlClock::Event));
    // Before and after the commit of the values without a stamp.
    assert_eq!(run.read("a", 99 * MS).as_deref(), Some("1"));
    run.write("b", "2", 95 * MS, 90 * MS);
    assert_eq!(run.checkpoint(99 * MS), 0);
    assert_eq!(run.stored("a"), Some(("1".to_owned(), None)));
    assert_eq!(run.checkpoint(105 * MS), 1);
    assert_eq!(run.entries(), [entry("a")]);
}

#[test]
fn another_clock_while_the_ttl_is_on_is_refused() {
    let mut run = Run::start(ttl(10, TtlClock::Processing));
    run.checkpoint(0);
    let Err(error) = run.try_restart(ttl(10, TtlClock::Event)) else {
        panic!("the clock changed");
    };
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STATE_TTL_CLOCK_CHANGED"
    );
}

#[test]
fn a_damaged_value_or_index_key_is_an_error() {
    let run = Run::start(ttl(10, TtlClock::Event));
    for value in [&[][..], &[1, 0, 0], &[9, 0, 1], &[0], &[0, 0, 7]] {
        assert!(run.ttl.stored(value).is_err(), "{value:?}");
    }
    assert!(entry_key(&[0; INDEX_PREFIX - 1]).is_err());
    assert!(expiry_of(&[0; INDEX_PREFIX - 1]).is_err());
}

/// How far the clock moves, the writes (key, base relative to the clock) in ms, whether the barrier is a checkpoint and
/// whether the query restarts after it.
type Epoch = (i64, Vec<(usize, i64)>, bool, bool);

fn epochs() -> impl Strategy<Value = Vec<Epoch>> {
    let writes = prop::collection::vec((0..6_usize, -15_i64..15), 0..6);
    prop::collection::vec((-4_i64..9, writes, any::<bool>(), any::<bool>()), 1..25)
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::default() })]

    /// Reads, removed entries and what is left are those of a map, over epochs without a checkpoint, restarts and a
    /// clock that steps back.
    #[test]
    fn any_epochs_match_a_map(
        epochs in epochs(),
        clock in prop::sample::select(vec![TtlClock::Event, TtlClock::Processing]),
    ) {
        const KEYS: [&str; 6] = ["a", "b", "c", "d", "ea", "eb"];
        let on = ttl(10, clock);
        let mut run = Run::start(on);
        let mut model: BTreeMap<&str, (String, i64)> = BTreeMap::new();
        let mut now = 0;
        for (n, (step, writes, checkpoint, restart)) in epochs.into_iter().enumerate() {
            // An event clock never steps back.
            let step = if clock == TtlClock::Event { step.max(0) } else { step };
            now += step * MS;
            for (key, base) in writes {
                let key = KEYS[key];
                let base = if clock == TtlClock::Event { now + base * MS } else { now };
                run.write(key, &n.to_string(), base, now);
                let old = model.remove(key).map(|(_, at)| at).filter(|&at| at > now);
                let mut at = base + 10 * MS;
                if clock == TtlClock::Event {
                    at = old.map_or(at, |old| old.max(at));
                }
                if at > now {
                    model.insert(key, (n.to_string(), at));
                }
            }
            for key in KEYS {
                let expected = model.get(key).filter(|(_, at)| *at > now).map(|(v, _)| v.clone());
                prop_assert_eq!(run.read(key, now), expected);
            }
            if checkpoint {
                let before = model.len();
                model.retain(|_, (_, at)| *at > now);
                prop_assert_eq!(run.checkpoint(now), (before - model.len()) as u64);
                prop_assert_eq!(run.entries().len(), model.len());
                if restart {
                    run = run.restart(on);
                }
            }
        }
    }
}

/// Stamps, sweeps and restarts over SlateDB, in an object store in memory.
#[cfg(all(feature = "slatedb", feature = "test-store"))]
mod durable {
    use std::sync::Arc;

    use krishiv_state::{SlateDbBackend, SlateDbOptions, StateStore};
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use super::*;

    /// A checkpoint: its snapshot and the TTL it was made with.
    type Saved = Option<(StateSnapshot, Option<StateTtl>)>;

    /// One start: writes `keys` at `now`, checkpoints at `now`, then at `later`. Returns the checkpoint, and how many
    /// entries each of the two sweeps removed and how many are left.
    async fn start(
        backend: &SlateDbBackend,
        generation: u32,
        saved: &Saved,
        ttl: Option<StateTtl>,
        keys: &[&str],
        (now, later): (i64, i64),
    ) -> (Saved, [u64; 2], usize) {
        let ns = StateNamespace {
            query: QueryId(1),
            operator: StateOperatorId(3),
        };
        let restore = saved.as_ref().map(|(s, _)| Restore {
            epoch: s.epoch,
            snapshots: std::slice::from_ref(s),
        });
        let slots = StateSlots::new([PLACE.slot], []);
        let opened = backend.open(&ns, generation, GROUPS, &slots, restore).await;
        let mut handle = opened.expect("a handle");
        let start = TtlStart {
            ttl,
            previous: saved.as_ref().and_then(|(_, ttl)| *ttl),
        };
        let state = BufferedTtl::open(handle.as_mut(), PLACE, &GROUPS, start).await;
        let (mut state, mut overlay) = (state.expect("a start"), Overlay::default());
        for key in keys {
            let keep = state.keep(now * MS, None, now * MS);
            let mut value = state.start_value(keep, 1);
            value.put_slice(b"1");
            let write = state.write(entry(key), value.freeze(), keep, None);
            state.apply(write, &mut overlay).expect("a write");
        }
        let mut last = saved.as_ref().map_or(0, |(s, _)| s.epoch.0);
        let (mut removed, mut snapshot) = ([0; 2], None);
        for (removed, at) in removed.iter_mut().zip([now, later]) {
            let sweep = state.sweep(handle.as_mut(), &mut overlay, &GROUPS, at * MS);
            *removed = sweep.await.expect("a sweep");
            overlay.drain_into(handle.as_mut());
            last += 1;
            snapshot = Some(handle.commit_epoch(EpochId(last)).await.expect("a commit"));
            state.committed();
        }
        let mut left = 0;
        for group in key_groups(&GROUPS) {
            let group = group.expect("a group");
            let (from, to) = (slot_start(group, PLACE.slot), slot_end(group, PLACE.slot));
            let scan = handle.scan_range(KeyRef(&from), KeyRef(&to), LAST_COMMIT);
            let found = scan.try_collect::<Vec<_>>().await.expect("a scan");
            left += found.iter().filter(|(key, _)| !is_ttl_key(key)).count();
        }
        handle.close().await;
        (snapshot.map(|s| (s, ttl)), removed, left)
    }

    #[tokio::test]
    async fn entries_expire_over_restarts() {
        let backend = SlateDbBackend::new(
            StateStore::for_tests(Arc::new(InMemory::new())),
            Path::from("q"),
            &SlateDbOptions {
                block_cache_bytes: 1 << 20,
                ..SlateDbOptions::default()
            },
        );
        let on = ttl(10, TtlClock::Processing);
        let (saved, removed, left) = start(&backend, 1, &None, on, &["a", "b"], (0, 9)).await;
        assert_eq!((removed, left), ([0, 0], 2));
        // A longer TTL holds for new entries only.
        let longer = ttl(50, TtlClock::Processing);
        let (longer, removed, left) = start(&backend, 2, &saved, longer, &["c"], (9, 10)).await;
        assert_eq!((removed, left), ([0, 2], 1));
        // Off keeps everything, and on again finds the stamp of "c" but none on "d".
        let (off, removed, left) = start(&backend, 3, &longer, None, &["d"], (100, 200)).await;
        assert_eq!((removed, left), ([0, 0], 2));
        let (_, removed, left) = start(&backend, 4, &off, on, &[], (58, 59)).await;
        assert_eq!((removed, left), ([0, 1], 1));
        // The first checkpoint still gives what it held.
        let (_, removed, left) = start(&backend, 5, &saved, on, &[], (9, 10)).await;
        assert_eq!((removed, left), ([0, 2], 0));
    }
}
