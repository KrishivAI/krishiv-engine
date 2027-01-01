// SPDX-License-Identifier: Apache-2.0
//! The state TTL of a key-first side: rows that expired no longer match, unmatched ones of a preserved side come back
//! once, and restarts with the TTL changed, off and on again. Every test runs with the rows in the header and as
//! entries of their own; the restarts run over SlateDB too.

use std::sync::Arc;

use krishiv_state::StateBackend;
use krishiv_types::stream::WatermarkView;
use proptest::prelude::*;

use super::*;
use crate::ttl::{StateTtl, TtlClock, TtlStart};

const MS: i64 = 1000;

fn ttl(ms: i64, clock: TtlClock) -> Option<StateTtl> {
    Some(StateTtl {
        duration_us: ms * MS,
        clock,
    })
}

/// What a checkpoint leaves for the next start.
#[derive(Clone, Default)]
struct Saved {
    snapshot: Option<StateSnapshot>,
    ttl: Option<StateTtl>,
    /// The slot of the index in the checkpoint, if it lists one.
    index: Option<StateSlot>,
    /// The highest slot the operator ever had.
    last_slot: u16,
}

/// A preserved side with a TTL. Its times are milliseconds.
struct Run {
    backend: Arc<dyn StateBackend>,
    inline: u64,
    task: Task,
    epoch: u64,
    generation: u64,
    now: Saved,
}

impl Run {
    /// A start from `saved` with `ttl`, whose index is a state the operator lists only while there is a TTL.
    async fn open(
        backend: &Arc<dyn StateBackend>,
        inline: u64,
        saved: &Saved,
        ttl: Option<StateTtl>,
        generation: u64,
    ) -> Result<Self> {
        let mut now = saved.clone();
        now.last_slot = now.last_slot.max(ROWS.0);
        now.ttl = ttl;
        now.index = match (ttl, saved.index) {
            (None, _) => None,
            (Some(_), Some(slot)) => Some(slot),
            (Some(_), None) => {
                now.last_slot += 1;
                Some(StateSlot(now.last_slot))
            }
        };
        let ns = StateNamespace {
            query: QueryId(1),
            operator: StateOperatorId(3),
        };
        let retired = saved.index.filter(|_| now.index.is_none());
        let slots = StateSlots::new([ROWS].into_iter().chain(now.index), retired);
        let from = saved.snapshot.as_ref().map(|s| Restore {
            epoch: s.epoch,
            snapshots: std::slice::from_ref(s),
        });
        let mut handle = backend.open(&ns, generation, 0..4, &slots, from).await?;
        let limits = WideKeyLimits {
            inline_bytes: inline,
            back_inline_bytes: inline / 4,
            ..WideKeyLimits::default()
        };
        let mut side = KeyFirstSide::new(ROWS, None, true, limits, None);
        if let Some(slot) = now.index {
            let start = TtlStart {
                ttl,
                previous: saved.ttl,
            };
            let ttl = KeyFirstTtl {
                slot,
                groups: 0..4,
                start,
            };
            side.set_ttl(handle.as_mut(), ttl).await?;
        }
        Ok(Self {
            backend: Arc::clone(backend),
            inline,
            task: Task { side, handle },
            epoch: saved.snapshot.as_ref().map_or(0, |s| s.epoch.0),
            generation,
            now,
        })
    }

    async fn start(backend: &Arc<dyn StateBackend>, inline: u64, ttl: Option<StateTtl>) -> Self {
        let run = Self::open(backend, inline, &Saved::default(), ttl, 1).await;
        run.expect("a start")
    }

    /// Ends the epoch with a checkpoint.
    async fn checkpoint(&mut self) -> Saved {
        let snapshot = self.task.commit(EpochId(self.epoch)).await;
        self.now.snapshot = Some(snapshot.expect("a commit"));
        self.now.clone()
    }

    async fn restart(self, saved: &Saved, ttl: Option<StateTtl>) -> Result<Self> {
        let Self {
            backend,
            inline,
            task,
            generation,
            ..
        } = self;
        task.handle.close().await;
        Self::open(&backend, inline, saved, ttl, generation + 1).await
    }

    /// Starts an epoch at `ms` of the processing clock, with the watermark at `watermark`.
    fn begin(&mut self, ms: i64, watermark: i64) {
        self.epoch += 1;
        self.task.side.start_epoch(&EpochContext {
            epoch: EpochId(self.epoch),
            batch_timestamp_us: ms * MS,
            watermark: WatermarkView::both(watermark * MS),
        });
    }

    async fn store(&mut self, key: &str, times: &[i64]) {
        for time in times {
            self.store_as(key, *time, &time.to_string()).await;
        }
    }

    async fn store_as(&mut self, key: &str, time: i64, payload: &str) {
        let (key, payload) = (key.as_bytes(), Bytes::copy_from_slice(payload.as_bytes()));
        self.task.load(&[(g(), key)]).await.expect("a load");
        let stored = self.task.store(g(), key, time * MS, payload);
        stored.expect("a stored row");
    }

    async fn rows(&mut self, key: &str) -> Vec<Row> {
        let key = key.as_bytes();
        self.task.load(&[(g(), key)]).await.expect("a load");
        let (mut out, mut cursor) = (Vec::new(), None);
        loop {
            let (side, handle) = (&self.task.side, self.task.handle.as_ref());
            let read = side.probe(handle, g(), key, (None, None), cursor, 64).await;
            let (rows, next) = read.expect("a probe");
            out.extend(rows);
            if next.is_none() {
                return out;
            }
            cursor = next;
        }
    }

    async fn probe(&mut self, key: &str) -> Vec<String> {
        let rows = self.rows(key).await;
        payloads(&rows).into_iter().map(str::to_owned).collect()
    }

    async fn mark(&mut self, key: &str, payload: &str) {
        for row in self.rows(key).await {
            if row.value.payload == payload.as_bytes() {
                let marked = self.task.mark_matched(g(), key.as_bytes(), &row);
                marked.expect("a mark");
            }
        }
    }

    /// The unmatched rows that the epoch's end removes, and how many rows went in all.
    async fn evict(&mut self, limit: usize) -> (Vec<(String, String)>, u64) {
        let mut out = Vec::new();
        // The watermark does not count: the side has its own clock.
        while let Some(evicted) = self
            .task
            .evict_step(i64::MIN, limit, 64)
            .await
            .expect("a step")
        {
            let key = String::from_utf8_lossy(&evicted.key).into_owned();
            out.extend(
                payloads(&evicted.rows)
                    .into_iter()
                    .map(|p| (key.clone(), p.to_owned())),
            );
        }
        (out, self.task.side.take_ttl_removed())
    }
}

fn rows_of(key: &str, payloads: &[&str]) -> Vec<(String, String)> {
    let row = |p: &&str| (key.to_owned(), (*p).to_owned());
    payloads.iter().map(row).collect()
}

fn memory() -> Arc<dyn StateBackend> {
    Arc::new(MemoryBackend::default())
}

/// Runs a test with the rows in the header and as entries.
macro_rules! both_forms {
    ($body:path) => {
        for inline in [1 << 20, 0] {
            block_on($body(memory(), inline));
        }
    };
}

async fn expired_rows_do_not_match(backend: Arc<dyn StateBackend>, inline: u64) {
    let mut run = Run::start(&backend, inline, ttl(10, TtlClock::Event)).await;
    run.begin(0, 0);
    run.store("k", &[5, 1, 3]).await;
    run.store("m", &[2]).await;
    run.mark("k", "1").await;
    assert_eq!(run.probe("k").await, ["1", "3", "5"], "inline {inline}");
    assert_eq!(run.evict(1).await, (vec![], 0));
    // Rows leave at their own time plus the TTL. The matched one is not returned.
    run.begin(0, 13);
    assert_eq!(run.probe("k").await, ["5"], "before the eviction");
    let (mut out, removed) = run.evict(1).await;
    out.sort();
    assert_eq!(out, [rows_of("k", &["3"]), rows_of("m", &["2"])].concat());
    assert_eq!(removed, 3);
    assert_eq!(run.probe("k").await, ["5"], "after it");
    assert_eq!(run.evict(1).await, (vec![], 0), "once");
    run.begin(0, 15);
    assert_eq!(run.evict(1).await, (rows_of("k", &["5"]), 1));
    assert!(run.probe("k").await.is_empty());
}

#[test]
fn a_row_leaves_at_its_event_time_plus_the_ttl() {
    both_forms!(expired_rows_do_not_match);
}

async fn arrival_counts(backend: Arc<dyn StateBackend>, inline: u64) {
    let mut run = Run::start(&backend, inline, ttl(10, TtlClock::Processing)).await;
    // The order of the event times is not that of the arrivals.
    for (now, time) in [(0, 300), (1, 100), (2, 200)] {
        run.begin(now, 1_000_000);
        run.store("k", &[time]).await;
        assert_eq!(run.evict(10).await.1, 0);
    }
    run.begin(10, 1_000_000);
    assert_eq!(run.probe("k").await, ["100", "200"], "inline {inline}");
    assert_eq!(run.evict(10).await, (rows_of("k", &["300"]), 1));
    run.begin(12, 1_000_000);
    assert_eq!(run.evict(10).await, (rows_of("k", &["100", "200"]), 2));
}

#[test]
fn a_row_leaves_after_the_ttl_on_the_processing_clock() {
    both_forms!(arrival_counts);
}

async fn arrives_expired(backend: Arc<dyn StateBackend>, inline: u64) {
    let mut run = Run::start(&backend, inline, ttl(10, TtlClock::Event)).await;
    run.begin(0, 100);
    run.store("k", &[1]).await;
    assert_eq!(run.probe("k").await, ["1"], "it joins within its epoch");
    assert_eq!(run.evict(10).await, (vec![], 0));
    run.begin(0, 101);
    assert!(run.probe("k").await.is_empty());
    assert_eq!(run.evict(10).await, (rows_of("k", &["1"]), 1));
}

#[test]
fn a_row_that_arrives_expired_joins_within_its_epoch() {
    both_forms!(arrives_expired);
}

async fn deleted(backend: Arc<dyn StateBackend>, inline: u64) {
    let mut run = Run::start(&backend, inline, ttl(10, TtlClock::Event)).await;
    run.begin(0, 0);
    run.store("k", &[1, 2]).await;
    for row in run.rows("k").await {
        if row.value.payload == "1" {
            run.task.delete(g(), b"k", &row).expect("a delete");
        }
    }
    assert_eq!(run.probe("k").await, ["2"]);
    run.begin(0, 50);
    assert_eq!(run.evict(10).await, (rows_of("k", &["2"]), 1));
    // The counters of the key are right: a key without rows or bytes leaves nothing.
    let header = run.task.side.rows.header(g(), b"k").expect("a header");
    assert_eq!((header.rows, header.bytes), (0, 0), "inline {inline}");
}

#[test]
fn a_deleted_row_leaves_no_index_entry() {
    both_forms!(deleted);
}

#[test]
fn nothing_changes_during_an_eviction() {
    let backend = memory();
    block_on(async {
        let mut run = Run::start(&backend, 0, ttl(10, TtlClock::Event)).await;
        run.begin(0, 0);
        run.store("k", &(0..50).collect::<Vec<_>>()).await;
        run.begin(0, 100);
        let step = run.task.evict_step(0, 8, 64).await;
        assert!(step.expect("a step").is_some());
        assert!(run.task.store(g(), b"k", 0, Bytes::new()).is_err());
        assert!(run.task.commit(EpochId(2)).await.is_err());
        let (out, removed) = run.evict(8).await;
        assert!(!out.is_empty() && removed == 50);
        assert!(run.task.commit(EpochId(2)).await.is_ok());
    });
}

#[test]
fn a_side_with_a_watermark_bound_or_without_an_epoch_is_refused() {
    let backend = MemoryBackend::default();
    let mut bounded = side(&backend, Some(0), false, 0, None).expect("a side");
    let start = KeyFirstTtl {
        slot: StateSlot(3),
        groups: 0..4,
        start: TtlStart {
            ttl: ttl(10, TtlClock::Event),
            previous: None,
        },
    };
    let handle = bounded.handle.as_mut();
    assert!(block_on(bounded.side.set_ttl(handle, start)).is_err());
    block_on(async {
        let mut run = Run::start(&memory(), 0, ttl(10, TtlClock::Event)).await;
        run.task.load(&[(g(), b"k")]).await.expect("a load");
        assert!(run.task.store(g(), b"k", 0, Bytes::new()).is_err());
    });
}

/// A longer TTL leaves the stamps of before; off, no row expires; on again with the same clock, the old stamps count.
async fn restarts(backend: Arc<dyn StateBackend>, inline: u64) {
    let clock = TtlClock::Event;
    let mut run = Run::start(&backend, inline, ttl(10, clock)).await;
    run.begin(0, 0);
    run.store("k", &[1, 2]).await;
    run.mark("k", "1").await;
    let saved = run.checkpoint().await;

    let mut run = run.restart(&saved, ttl(100, clock)).await.expect("longer");
    run.begin(0, 5);
    run.store("k", &[3]).await;
    let saved = run.checkpoint().await;
    run.begin(0, 11);
    assert_eq!(run.probe("k").await, ["2", "3"], "inline {inline}");

    // That epoch was not committed.
    let mut run = run.restart(&saved, None).await.expect("off");
    run.begin(0, 1000);
    run.store("k", &[4]).await;
    assert_eq!(run.probe("k").await, ["1", "2", "3", "4"]);
    assert_eq!(run.evict(10).await, (vec![], 0));
    let saved = run.checkpoint().await;

    let mut run = run.restart(&saved, ttl(10, clock)).await.expect("on");
    run.begin(0, 12);
    assert_eq!(run.probe("k").await, ["3", "4"]);
    // The rows are removed before the index written back is committed.
    assert_eq!(run.evict(10).await, (rows_of("k", &["2"]), 2));
    let saved = run.checkpoint().await;

    let mut run = run.restart(&saved, ttl(10, clock)).await.expect("again");
    run.begin(0, 5000);
    // The row of the time without a TTL has no stamp.
    assert_eq!(run.evict(10).await, (rows_of("k", &["3"]), 1));
    assert_eq!(run.probe("k").await, ["4"]);
}

#[test]
fn the_ttl_changes_at_restarts() {
    both_forms!(restarts);
}

async fn other_clock(backend: Arc<dyn StateBackend>, inline: u64) {
    let mut run = Run::start(&backend, inline, ttl(10, TtlClock::Event)).await;
    run.begin(0, 0);
    run.store("k", &[1]).await;
    let saved = run.checkpoint().await;
    let refused = run.restart(&saved, ttl(10, TtlClock::Processing)).await;
    let Err(error) = refused else {
        unreachable!("the clock changed");
    };
    let class = error.error_class().name();
    assert_eq!(class, "KRISHIV_STATE_TTL_CLOCK_CHANGED");

    let off = Run::open(&backend, inline, &saved, None, 3).await;
    let mut run = off.expect("off");
    run.begin(0, 0);
    let saved = run.checkpoint().await;
    let on = run.restart(&saved, ttl(10, TtlClock::Processing)).await;
    let mut run = on.expect("on with the other clock");
    run.begin(1000, 1000);
    run.store("k", &[2]).await;
    assert_eq!(run.evict(10).await, (vec![], 0));
    run.begin(1010, 1000);
    assert_eq!(run.evict(10).await, (rows_of("k", &["2"]), 1));
    assert_eq!(run.probe("k").await, ["1"], "a stamp of the other clock");
    for row in run.rows("k").await {
        run.task.delete(g(), b"k", &row).expect("a delete");
    }
    let header = run.task.side.rows.header(g(), b"k").expect("a header");
    assert_eq!((header.rows, header.bytes), (0, 0), "inline {inline}");
}

#[test]
fn another_clock_needs_a_start_without_the_ttl() {
    both_forms!(other_clock);
}

/// The same over SlateDB, in an object store in memory.
#[cfg(all(feature = "slatedb", feature = "test-store"))]
mod durable {
    use krishiv_state::{SlateDbBackend, SlateDbOptions, StateStore};
    use object_store::memory::InMemory;
    use object_store::path::Path;

    use super::*;

    fn slate() -> Arc<dyn StateBackend> {
        Arc::new(SlateDbBackend::new(
            StateStore::for_tests(Arc::new(InMemory::new())),
            Path::from("q"),
            &SlateDbOptions {
                block_cache_bytes: 1 << 20,
                ..SlateDbOptions::default()
            },
        ))
    }

    #[tokio::test]
    async fn rows_expire() {
        for inline in [1 << 20, 0] {
            expired_rows_do_not_match(slate(), inline).await;
            arrival_counts(slate(), inline).await;
        }
    }

    #[tokio::test]
    async fn the_ttl_changes_at_restarts() {
        for inline in [1 << 20, 0] {
            restarts(slate(), inline).await;
            other_clock(slate(), inline).await;
        }
    }
}

/// A stored row of the reference model.
#[derive(Debug, Clone)]
struct Known {
    key: &'static str,
    time: i64,
    payload: String,
    stamp: Option<(TtlClock, i64)>,
    matched: bool,
}

impl Known {
    fn live(&self, ttl: Option<StateTtl>, now: i64) -> bool {
        match (ttl, self.stamp) {
            (Some(ttl), Some((clock, at))) => clock != ttl.clock || at > now,
            _ => true,
        }
    }
}

/// How an epoch ends.
#[derive(Debug, Clone, Copy)]
enum End {
    GoOn,
    Checkpoint,
    /// From the last checkpoint, with this TTL.
    Restart(Option<(i64, TtlClock)>),
}

/// The clock's step, the rows (key, time before now), the row that matches, the index entries per step, the end.
type Epoch = (i64, Vec<(usize, i64)>, Option<usize>, usize, End);

fn epochs() -> impl Strategy<Value = Vec<Epoch>> {
    let clock = prop::sample::select(vec![TtlClock::Event, TtlClock::Processing]);
    let end = prop_oneof![
        3 => Just(End::GoOn),
        3 => Just(End::Checkpoint),
        2 => prop::option::of((prop::sample::select(vec![3_i64, 10]), clock)).prop_map(End::Restart),
    ];
    let rows = prop::collection::vec((0_usize..3, -15_i64..5), 0..8);
    let epoch = (
        -2_i64..8,
        rows,
        prop::option::of(0_usize..20),
        1_usize..5,
        end,
    );
    prop::collection::vec(epoch, 1..25)
}

async fn model(epochs: Vec<Epoch>, first: TtlClock, inline: u64) {
    const KEYS: [&str; 3] = ["", "a", "a\0b"];
    let mut run = Run::start(&memory(), inline, ttl(10, first)).await;
    let mut known: Vec<Known> = Vec::new();
    let mut saved = (Saved::default(), known.clone());
    let (mut clock, mut watermark) = (0, 0);
    for (n, (step, rows, matched, limit, end)) in epochs.into_iter().enumerate() {
        clock += step;
        watermark = clock.max(watermark);
        run.begin(clock, watermark);
        let on = run.now.ttl;
        // In microseconds, as a row that arrives expired stays for one.
        let now = match on.map(|ttl| ttl.clock) {
            Some(TtlClock::Event) => watermark * MS,
            _ => clock * MS,
        };
        for (i, (key, before)) in rows.into_iter().enumerate() {
            let (key, time, payload) = (KEYS[key], watermark + before, format!("{n}.{i}"));
            run.store_as(key, time, &payload).await;
            let stamp = on.map(|ttl| {
                let base = if ttl.clock == TtlClock::Event {
                    time * MS
                } else {
                    now
                };
                (ttl.clock, (base + ttl.duration_us).max(now + 1))
            });
            known.push(Known {
                key,
                time,
                payload,
                stamp,
                matched: false,
            });
        }
        // Rows of one time stay in the order they came.
        known.sort_by_key(|row| (row.key, row.time));
        if let Some(row) = matched.and_then(|at| known.get_mut(at))
            && row.live(on, now)
        {
            run.mark(row.key, &row.payload).await;
            row.matched = true;
        }
        let live = |known: &[Known], key: &str| -> Vec<String> {
            let of_key = known
                .iter()
                .filter(|row| row.key == key && row.live(on, now));
            of_key.map(|row| row.payload.clone()).collect()
        };
        for key in KEYS {
            assert_eq!(
                run.probe(key).await,
                live(&known, key),
                "epoch {n}, {key:?}"
            );
        }
        let (gone, left): (Vec<_>, Vec<_>) = known.into_iter().partition(|row| !row.live(on, now));
        known = left;
        let mut want: Vec<_> = gone
            .iter()
            .filter(|row| !row.matched)
            .map(|row| (row.key.to_owned(), row.payload.clone()))
            .collect();
        want.sort();
        let (mut out, removed) = run.evict(limit).await;
        out.sort();
        assert_eq!((out, removed), (want, gone.len() as u64), "epoch {n}");
        for key in KEYS {
            assert_eq!(
                run.probe(key).await,
                live(&known, key),
                "after epoch {n}, {key:?}"
            );
        }
        match end {
            End::GoOn => {}
            End::Checkpoint => saved = (run.checkpoint().await, known.clone()),
            End::Restart(next) => {
                let next = next.and_then(|(ms, clock)| {
                    // Another clock needs a start without the TTL first.
                    ttl(ms, saved.0.ttl.map_or(clock, |ttl| ttl.clock))
                });
                run = run.restart(&saved.0, next).await.expect("a restart");
                known.clone_from(&saved.1);
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::default() })]

    /// Probes, returned and removed rows are those of a list, over checkpoints, restarts that lose epochs, a processing
    /// clock that steps back, and the TTL changed, off and on again with either clock.
    #[test]
    fn any_epochs_match_a_list(
        epochs in epochs(),
        clock in prop::sample::select(vec![TtlClock::Event, TtlClock::Processing]),
        // In the header, as entries, and moving between the two.
        inline in prop::sample::select(vec![1_u64 << 20, 0, 120]),
    ) {
        block_on(model(epochs, clock, inline));
    }
}
