// SPDX-License-Identifier: Apache-2.0
//! The TTL module over the memory backend: T1 (stamp, read, sweep), T2 (a replay expires the same
//! entries) and T3 (another TTL on restart), at the level of one state handle.

use futures::executor::block_on;
use futures::stream::TryStreamExt as _;
use krishiv_state::{
    MemoryBackend, Restore, StateBackend as _, StateNamespace, StateOperatorId, StateSlots,
    StateSnapshot, ValueSchemaId,
};
use krishiv_types::stream::QueryId;

use super::*;

mod model;

const MS: i64 = 1000;

const PLACE: StatePlace = StatePlace {
    slot: StateSlot(5),
    value_schema: ValueSchemaId(1),
};

/// One operator's state over key groups 0..4, driven epoch by epoch.
struct Run {
    /// Shared across restarts: a snapshot is only readable by the backend that wrote it.
    backend: MemoryBackend,
    handle: Box<dyn StateHandle>,
    state: TtlState,
    last: u64,
    snapshot: Option<StateSnapshot>,
}

impl Run {
    fn try_start(
        backend: MemoryBackend,
        ttl: Option<StateTtl>,
        previous: Option<StateTtl>,
        from: Option<(u64, &StateSnapshot)>,
    ) -> Result<Self, KrishivError> {
        let ns = StateNamespace {
            query: QueryId(1),
            operator: StateOperatorId(3),
        };
        let last = from.map_or(0, |(e, _)| e);
        let restore = from.map(|(_, s)| Restore {
            epoch: s.epoch,
            snapshots: std::slice::from_ref(s),
            in_place: false,
        });
        let slots = StateSlots::new([PLACE.slot], []);
        let mut handle = block_on(backend.open(&ns, 1, 0..4, &slots, restore))?;
        let state = block_on(TtlState::open(
            handle.as_mut(),
            PLACE,
            0..4,
            ttl,
            previous,
            EpochId(last),
        ))?;
        Ok(Self {
            backend,
            handle,
            state,
            last,
            snapshot: from.map(|(_, s)| s.clone()),
        })
    }

    fn start(ttl: Option<StateTtl>) -> Self {
        Self::try_start(MemoryBackend::new(), ttl, None, None)
            .unwrap_or_else(|e| panic!("start: {e}"))
    }

    /// Opens the last snapshot again, which fences this run's handle.
    fn restart(&self, ttl: Option<StateTtl>, previous: Option<StateTtl>) -> Self {
        let snapshot = self
            .snapshot
            .as_ref()
            .unwrap_or_else(|| panic!("no commit"));
        Self::try_start(
            self.backend.clone(),
            ttl,
            previous,
            Some((self.last, snapshot)),
        )
        .unwrap_or_else(|e| panic!("restart: {e}"))
    }

    fn stored(&self, key: &str) -> Option<StoredValue> {
        let key = self.state.key(group(key), key.as_bytes());
        block_on(self.handle.multi_get(&[KeyRef(&key)], EpochId(self.last)))
            .unwrap_or_else(|e| panic!("get: {e}"))
            .pop()
            .flatten()
            .map(|b| StoredValue::decode(PLACE, &b).unwrap_or_else(|e| panic!("decode: {e}")))
    }

    fn read(&self, key: &str, now: i64) -> Option<String> {
        let stored = self.stored(key)?;
        let live = self.state.live(&stored, now)?;
        Some(String::from_utf8_lossy(live).into_owned())
    }

    /// An epoch as an operator runs it: reads, the sweep at the barrier, the writes, the commit.
    /// Returns how many entries the sweep removed.
    fn epoch(&mut self, now: i64, writes: &[(&str, &str, i64)]) -> u64 {
        let old: Vec<_> = writes.iter().map(|(k, ..)| self.stored(k)).collect();
        let at = EpochId(self.last);
        let removed = block_on(self.state.sweep(self.handle.as_mut(), now, at))
            .unwrap_or_else(|e| panic!("sweep: {e}"));
        for ((key, value, base), old) in writes.iter().zip(&old) {
            self.state
                .write(
                    self.handle.as_mut(),
                    group(key),
                    key.as_bytes(),
                    old.as_ref(),
                    value.as_bytes(),
                    *base,
                    now,
                )
                .unwrap_or_else(|e| panic!("write: {e}"));
        }
        self.commit();
        removed
    }

    fn commit(&mut self) {
        self.last += 1;
        let snapshot = block_on(self.handle.commit_epoch(EpochId(self.last)))
            .unwrap_or_else(|e| panic!("commit: {e}"));
        self.snapshot = Some(snapshot);
    }

    fn entries(&self, tag: u8) -> Vec<(Bytes, Bytes)> {
        (0..4)
            .flat_map(|g| {
                let g = KeyGroup::new(g).unwrap_or_else(|| unreachable!("valid key group"));
                let (from, to) = (
                    encode_key(g, PLACE.slot, &[tag]),
                    encode_key(g, PLACE.slot, &[tag + 1]),
                );
                let at = EpochId(self.last);
                block_on(
                    self.handle
                        .scan_range(KeyRef(&from), KeyRef(&to), at)
                        .try_collect::<Vec<_>>(),
                )
                .unwrap_or_else(|e| panic!("scan: {e}"))
            })
            .collect()
    }

    /// Every stamped element has exactly one index key, at its header's position, and no index key
    /// is without its element.
    fn assert_index_matches(&self) {
        let mut want: Vec<Bytes> = self
            .entries(ELEMENT)
            .into_iter()
            .filter_map(|(key, value)| {
                let stamp = StoredValue::decode(PLACE, &value).ok()?.stamp?;
                let user = &key[ELEMENT_PREFIX..];
                let g = KeyGroup::new(u32::from(u16::from_be_bytes([key[0], key[1]])))?;
                Some(index_key(g, PLACE.slot, stamp.index_at_us, user))
            })
            .collect();
        want.sort();
        let have: Vec<Bytes> = self.entries(INDEX).into_iter().map(|(k, _)| k).collect();
        assert_eq!(have, want);
    }
}

/// Spreads the test keys over the four groups by their first byte.
fn group(key: &str) -> KeyGroup {
    let first = key.as_bytes().first().copied().unwrap_or(0);
    KeyGroup::new(u32::from(first % 4)).unwrap_or_else(|| unreachable!("valid key group"))
}

fn ttl(ms: i64, clock: TtlClock) -> Option<StateTtl> {
    Some(StateTtl {
        duration_us: ms * MS,
        clock,
    })
}

fn event(ms: i64) -> Option<StateTtl> {
    ttl(ms, TtlClock::Event)
}

fn processing(ms: i64) -> Option<StateTtl> {
    ttl(ms, TtlClock::Processing)
}

#[test]
fn a_value_is_gone_at_its_expiry_and_the_sweep_removes_it() {
    for clock in [processing(10), event(10)] {
        let mut run = Run::start(clock);
        assert_eq!(run.epoch(0, &[("a", "1", 0), ("b", "2", 5 * MS)]), 0);
        run.assert_index_matches();
        assert_eq!(run.read("a", 10 * MS - 1).as_deref(), Some("1"));
        assert_eq!(run.read("a", 10 * MS), None);
        assert_eq!(run.epoch(10 * MS, &[]), 1);
        assert_eq!(run.stored("a"), None);
        assert_eq!(run.read("b", 10 * MS).as_deref(), Some("2"));
        run.assert_index_matches();
        assert_eq!(run.epoch(15 * MS, &[]), 1);
        assert!(run.entries(ELEMENT).is_empty());
        assert!(run.entries(INDEX).is_empty());
    }
}

#[test]
fn a_rewrite_moves_the_expiry_and_drops_the_old_index_key() {
    let mut run = Run::start(processing(10));
    run.epoch(0, &[("a", "1", 0)]);
    run.epoch(4 * MS, &[("a", "2", 4 * MS)]);
    run.assert_index_matches();
    assert_eq!(run.epoch(10 * MS, &[]), 0);
    assert_eq!(run.read("a", 10 * MS).as_deref(), Some("2"));
    assert_eq!(run.epoch(14 * MS, &[]), 1);
}

#[test]
fn an_entry_that_expires_and_is_written_in_one_epoch_is_kept() {
    let mut run = Run::start(processing(10));
    run.epoch(0, &[("a", "1", 0)]);
    assert_eq!(run.epoch(10 * MS, &[("a", "2", 10 * MS)]), 1);
    assert_eq!(run.read("a", 10 * MS).as_deref(), Some("2"));
    run.assert_index_matches();
    assert_eq!(run.epoch(20 * MS, &[]), 1);
}

#[test]
fn an_older_row_does_not_shorten_an_event_time_expiry() {
    let mut run = Run::start(event(10));
    run.epoch(0, &[("a", "1", 8 * MS)]);
    run.epoch(0, &[("a", "2", 3 * MS)]);
    assert_eq!(run.read("a", 18 * MS - 1).as_deref(), Some("2"));
    assert_eq!(run.epoch(18 * MS, &[]), 1);
}

#[test]
fn an_expired_value_does_not_lengthen_a_new_ones_expiry() {
    let mut run = Run::start(event(10));
    run.epoch(0, &[("a", "1", 0)]);
    // Expired at 10 ms, read in the epoch that sweeps it: the new value counts from its own row.
    run.epoch(10 * MS, &[("a", "2", 2 * MS)]);
    assert_eq!(run.epoch(12 * MS, &[]), 1);
}

#[test]
fn a_write_already_expired_stores_nothing_and_removes_what_it_replaces() {
    let mut run = Run::start(event(10));
    run.epoch(20 * MS, &[("a", "1", 10 * MS)]);
    assert!(run.entries(ELEMENT).is_empty());
    assert!(run.entries(INDEX).is_empty());

    // Without a sweep in between, the expired entry and its index key go with the refused write.
    let mut run = Run::start(event(10));
    run.epoch(0, &[("a", "1", 0)]);
    let old = run.stored("a");
    let kept = run
        .state
        .write(
            run.handle.as_mut(),
            group("a"),
            b"a",
            old.as_ref(),
            b"2",
            0,
            10 * MS,
        )
        .unwrap_or_else(|e| panic!("write: {e}"));
    assert!(!kept);
    run.commit();
    assert!(run.entries(ELEMENT).is_empty());
    assert!(run.entries(INDEX).is_empty());
}

#[test]
fn a_removed_entry_takes_its_index_key_with_it() {
    let mut run = Run::start(event(10));
    run.epoch(0, &[("a", "1", 0)]);
    let old = run.stored("a");
    run.state
        .remove(run.handle.as_mut(), group("a"), b"a", old.as_ref());
    run.commit();
    assert!(run.entries(ELEMENT).is_empty());
    assert!(run.entries(INDEX).is_empty());
}

#[test]
fn a_stamp_at_or_below_the_swept_bound_is_still_swept() {
    let mut run = Run::start(processing(10));
    run.epoch(0, &[("a", "1", 0)]);
    assert_eq!(run.epoch(50 * MS, &[]), 1);
    // The batch timestamp steps back (a clock change): 20 + 10 is below the bound of 50.
    run.epoch(20 * MS, &[("a", "2", 20 * MS)]);
    run.assert_index_matches();
    assert_eq!(run.read("a", 30 * MS - 1).as_deref(), Some("2"));
    assert_eq!(run.read("a", 30 * MS), None);
    assert_eq!(run.epoch(50 * MS + 1, &[]), 1);
    assert!(run.entries(ELEMENT).is_empty());
}

#[test]
fn the_duration_counts_in_whole_milliseconds() {
    let sub_ms = Some(StateTtl {
        duration_us: 1999,
        clock: TtlClock::Processing,
    });
    let mut run = Run::start(sub_ms);
    run.epoch(0, &[("a", "1", 0)]);
    assert_eq!(run.read("a", 999).as_deref(), Some("1"));
    assert_eq!(run.read("a", 1000), None);
}

#[test]
fn the_ends_of_time_do_not_overflow() {
    let mut run = Run::start(event(10));
    run.epoch(i64::MIN, &[("a", "1", i64::MAX - 1), ("b", "2", 0)]);
    run.assert_index_matches();
    assert_eq!(run.epoch(i64::MAX, &[]), 2);
    assert!(run.entries(INDEX).is_empty());
    run.epoch(i64::MAX, &[("a", "3", 0)]);
    assert!(run.entries(ELEMENT).is_empty());
}

#[test]
fn a_sweep_longer_than_one_chunk_removes_everything() {
    let mut run = Run::start(processing(10));
    // One key group, so its index range is read in more than two chunks.
    let keys: Vec<String> = (0..2 * CHUNK + 7).map(|i| format!("a{i:06}")).collect();
    let writes: Vec<_> = keys.iter().map(|k| (k.as_str(), "v", 0)).collect();
    run.epoch(0, &writes);
    assert_eq!(run.epoch(10 * MS, &[]), keys.len() as u64);
    assert!(run.entries(ELEMENT).is_empty());
    assert!(run.entries(INDEX).is_empty());
}

#[test]
fn an_epoch_that_removes_nothing_writes_nothing() {
    let mut run = Run::start(processing(10));
    run.epoch(0, &[("a", "1", 0)]);
    let at = EpochId(run.last);
    let removed = block_on(run.state.sweep(run.handle.as_mut(), 5 * MS, at));
    assert_eq!(removed.ok(), Some(0));
    assert_eq!(run.handle.buffered_bytes(), 0);
}

#[test]
fn a_replayed_epoch_expires_the_same_entries() {
    for clock in [processing(10), event(10)] {
        let writes = [("a", "1", 0), ("b", "2", 5 * MS), ("c", "3", 9 * MS)];
        let mut undisturbed = Run::start(clock);
        undisturbed.epoch(0, &writes);
        assert_eq!(undisturbed.epoch(15 * MS, &[]), 2);

        let mut run = Run::start(clock);
        run.epoch(0, &writes);
        // Killed between the sweep and the commit: nothing of the epoch is seen after the restart.
        let at = EpochId(run.last);
        let first = block_on(run.state.sweep(run.handle.as_mut(), 15 * MS, at));
        assert_eq!(first.ok(), Some(2));
        let mut replay = run.restart(clock, clock);
        assert!(replay.stored("a").is_some());
        assert_eq!(replay.read("a", 15 * MS), None);
        assert_eq!(replay.epoch(15 * MS, &[]), 2);
        for tag in [ELEMENT, INDEX, NOTE] {
            assert_eq!(undisturbed.entries(tag), replay.entries(tag));
        }
    }
}

#[test]
fn another_duration_keeps_old_stamps() {
    let mut run = Run::start(processing(10));
    run.epoch(0, &[("a", "1", 0), ("b", "2", 0)]);
    let mut run = run.restart(processing(100), processing(10));
    run.epoch(5 * MS, &[("b", "3", 5 * MS)]);
    assert_eq!(run.epoch(10 * MS, &[]), 1);
    assert_eq!(run.read("a", 10 * MS), None);
    assert_eq!(run.read("b", 105 * MS - 1).as_deref(), Some("3"));
    assert_eq!(run.epoch(105 * MS, &[]), 1);
}

#[test]
fn another_clock_is_refused() {
    let mut run = Run::start(event(10));
    run.epoch(0, &[]);
    let snapshot = run.snapshot.as_ref().map(|s| (1, s));
    let error = Run::try_start(run.backend.clone(), processing(10), event(10), snapshot)
        .err()
        .unwrap_or_else(|| panic!("the start was accepted"));
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_STATE_TTL_CLOCK_CHANGED"
    );
}

#[test]
fn values_written_without_a_ttl_expire_only_once_rewritten() {
    let mut run = Run::start(None);
    run.epoch(0, &[("a", "1", 0), ("b", "2", 0)]);
    assert!(run.entries(INDEX).is_empty());
    let mut run = run.restart(processing(10), None);
    assert_eq!(run.epoch(100 * MS, &[("b", "3", 100 * MS)]), 0);
    assert_eq!(run.epoch(110 * MS, &[]), 1);
    assert_eq!(run.read("a", 110 * MS).as_deref(), Some("1"));
    assert_eq!(run.read("b", 110 * MS), None);
}

#[test]
fn turning_the_ttl_off_keeps_the_values_and_drops_the_index() {
    let mut run = Run::start(event(10));
    run.epoch(0, &[("a", "1", 0), ("b", "2", 0)]);
    let mut run = run.restart(None, event(10));
    assert_eq!(run.epoch(100 * MS, &[("b", "3", 100 * MS)]), 0);
    assert!(run.entries(INDEX).is_empty());
    assert_eq!(run.read("a", 100 * MS).as_deref(), Some("1"));
    // Still off after another restart.
    let run = run.restart(None, None);
    assert_eq!(run.read("a", 100 * MS).as_deref(), Some("1"));
}

#[test]
fn turning_the_ttl_back_on_indexes_the_stamps_left_behind() {
    let mut run = Run::start(event(10));
    run.epoch(0, &[("a", "1", 0), ("b", "2", 0)]);
    let mut run = run.restart(None, event(10));
    run.epoch(5 * MS, &[("b", "3", 5 * MS)]);
    let mut on = run.restart(event(20), None);
    on.commit();
    on.assert_index_matches();
    assert!(on.entries(NOTE).is_empty());
    // `a` kept its stamp of 10 ms; `b` was rewritten without one.
    assert_eq!(on.epoch(10 * MS, &[]), 1);
    assert_eq!(on.read("b", 100 * MS).as_deref(), Some("3"));

    // With the other clock the stamp means nothing, so it is taken off.
    let mut other = run.restart(processing(20), None);
    other.commit();
    assert!(other.entries(INDEX).is_empty());
    assert_eq!(other.epoch(1000 * MS, &[]), 0);
    assert_eq!(other.read("a", 1000 * MS).as_deref(), Some("1"));
}

#[test]
fn a_value_that_expired_while_the_ttl_was_off_is_swept_after_the_index_is_committed() {
    let mut run = Run::start(event(10));
    run.epoch(0, &[("a", "1", 0), ("e", "2", 0), ("b", "3", 0)]);
    let mut run = run.restart(None, event(10));
    run.epoch(5 * MS, &[]);
    // The first epoch is already past every expiry, and its sweep cannot see the rebuilt index.
    let mut on = run.restart(event(10), None);
    assert_eq!(on.read("a", 50 * MS), None);
    assert_eq!(on.epoch(50 * MS, &[("e", "4", 50 * MS)]), 0);
    on.assert_index_matches();
    // The clock need not move for the next sweep; `e` was written again and stays.
    assert_eq!(on.epoch(50 * MS, &[]), 2);
    on.assert_index_matches();
    assert_eq!(on.entries(ELEMENT).len(), 1);
    assert_eq!(on.read("e", 50 * MS).as_deref(), Some("4"));
}

#[test]
fn a_header_this_build_does_not_write_is_corrupt_state() {
    for bytes in [
        &b""[..],
        &[2, 0],
        &[1, 0, 0],
        &[3, 0, 0, 0, 0, 0, 0, 0, 0, 1],
        // The schema id is cut short, or is not the state's.
        &[0, 0],
        &[0, 0, 2, b'v'],
    ] {
        let error = StoredValue::decode(PLACE, &Bytes::copy_from_slice(bytes))
            .err()
            .unwrap_or_else(|| panic!("{bytes:?} was read"));
        assert_eq!(
            error.error_class().name(),
            "CANNOT_LOAD_STATE_STORE.UNCATEGORIZED"
        );
    }
}

#[test]
fn a_write_outside_the_key_groups_is_refused() {
    let mut run = Run::start(event(10));
    let outside = KeyGroup::new(4).unwrap_or_else(|| unreachable!("valid key group"));
    let wrote = run
        .state
        .write(run.handle.as_mut(), outside, b"k", None, b"v", 0, 0);
    assert!(wrote.is_err());
}

/// The executor moves a task between threads, so the futures that hold the state handle across an
/// await must be `Send`. `block_on` in the other tests does not need that; this one compiles only
/// when they are.
#[test]
fn the_open_and_sweep_futures_are_send() {
    fn assert_send<T: Send>(value: T) -> T {
        value
    }
    let mut run = Run::start(processing(10));
    let at = EpochId(run.last);
    let removed = block_on(assert_send(run.state.sweep(run.handle.as_mut(), 0, at)))
        .unwrap_or_else(|e| panic!("sweep: {e}"));
    assert_eq!(removed, 0);
    let opened = assert_send(TtlState::open(
        run.handle.as_mut(),
        PLACE,
        0..4,
        None,
        None,
        at,
    ));
    drop(opened);
}

/// A clock's stored tag reads back as that clock, an unknown tag as none; the event clock reads
/// the eviction watermark, the processing clock the epoch's own timestamp.
#[test]
fn a_clock_reads_back_from_its_tag_and_has_its_own_now() {
    let epoch = EpochContext {
        epoch: krishiv_types::stream::EpochId(4),
        batch_timestamp_us: 30,
        watermark: krishiv_types::stream::WatermarkView {
            for_late_events_us: 10,
            for_eviction_us: 20,
        },
    };
    for (clock, now) in [(TtlClock::Event, 20), (TtlClock::Processing, 30)] {
        assert_eq!(TtlClock::from_tag(clock.tag()), Some(clock));
        assert_eq!(clock.now_us(&epoch), now);
    }
    assert_eq!(TtlClock::from_tag(2), None);
}
