// SPDX-License-Identifier: Apache-2.0
//! The state store on an object store that is full, slow or failing (T8, T9 and T10 of the own store's test plan).
//!
//! A small query keeps its state in two handles. Its writes are a function of the epoch, so a plain map says which
//! rows are right. When the store gives an error the query starts again from its last checkpoint, as a real one does.
//! Time is tokio's paused time: five minutes of outage take no real time. The tests know nothing of a store's files,
//! so they run on every backend of [`stores`].

#![cfg(all(feature = "slatedb", feature = "test-store"))]
#![expect(
    clippy::panic,
    reason = "integration-test helpers are outside #[test] fns"
)]

#[path = "faults/store.rs"]
#[expect(
    dead_code,
    reason = "shared with restarts.rs, which alone kills the process"
)]
mod store;

use std::collections::BTreeMap;
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt as _;
use krishiv_common::error::KrishivError;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_key, slot_end, slot_start};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{MIN_WRITE_BUFFER_BYTES, NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::path::Path;
use tokio::time::{Instant, sleep, timeout};

use self::store::{Faulty, Mode, incompressible, mix};

// ---- the stores ----

/// A store under test.
#[derive(Clone, Copy)]
struct Store {
    name: &'static str,
    /// The backend of one process: `generation` never repeats over the same objects.
    backend: fn(&Faulty, generation: u32) -> Arc<dyn StateBackend>,
    /// The most bytes of writes one handle may have waiting for the object store.
    in_flight_per_handle: usize,
    /// Whether a full disk ends the epoch with an error that says so, as T8 asks.
    names_a_full_disk: bool,
    /// The bytes of a row that makes it upload a file in parts, and the epochs until it does.
    in_parts: (usize, u64),
}

/// The one place that names the stores.
fn stores() -> Vec<Store> {
    vec![
        Store {
            name: "slatedb",
            backend: slatedb,
            // Unflushed writes, and the output of compactions that is being uploaded.
            in_flight_per_handle: (8 + 16) << 20,
            // A known gap: SlateDB retries every such error without end (`object_store_max_retries` is not set), so
            // the commit waits, says nothing, and goes on when there is space.
            names_a_full_disk: false,
            // Over the 10 MiB at which its writer changes to an upload in parts.
            in_parts: (11 << 20, 3),
        },
        Store {
            name: "native",
            backend: native,
            // Both handles share the write buffer, and the 32 MiB that merges work in.
            in_flight_per_handle: (MIN_WRITE_BUFFER_BYTES + (32 << 20)) / PARTS.len(),
            names_a_full_disk: true,
            // Only a merge does, for a row over the 16 MiB of its output in a small pool ([`native_in_a_small_pool`]);
            // the first merge waits for eight files, one of each epoch.
            in_parts: (17 << 20, 10),
        },
    ]
}

fn store(name: &str) -> Store {
    let found = stores().into_iter().find(|s| s.name == name);
    found.unwrap_or_else(|| panic!("no store {name}"))
}

fn native(store: &Faulty, generation: u32) -> Arc<dyn StateBackend> {
    native_in(&MemoryConfig::default(), store, generation)
}

/// The pool has room for the write buffer and the reserves, but not for the 48 MiB more that a merge asks for.
fn native_in_a_small_pool(store: &Faulty, generation: u32) -> Arc<dyn StateBackend> {
    let small = MemoryConfig {
        limit: Some(MIN_WRITE_BUFFER_BYTES + (88 << 20)),
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    };
    native_in(&small, store, generation)
}

fn native_in(memory: &MemoryConfig, store: &Faulty, generation: u32) -> Arc<dyn StateBackend> {
    let objects = StateStore::for_tests(Arc::new(store.clone()));
    let files = PlainFiles::new(objects, Path::from("q"));
    let pool: Arc<dyn MemoryPool> = TreePool::new(memory);
    let options = NativeOptions {
        write_buffer_bytes: MIN_WRITE_BUFFER_BYTES,
        cache_bytes: 1 << 20,
    };
    let backend = NativeBackend::new(Arc::new(files), pool, options);
    let backend = backend.unwrap_or_else(|e| panic!("{e}"));
    let next = AtomicU64::new(0);
    let high = u128::from(generation) << 64;
    let ids = move || high | u128::from(next.fetch_add(1, Ordering::Relaxed));
    Arc::new(backend.with_store_ids(ids))
}

fn slatedb(store: &Faulty, generation: u32) -> Arc<dyn StateBackend> {
    let options = SlateDbOptions {
        block_cache_bytes: 1 << 20,
        max_unflushed_bytes: SlateDbOptions::MIN_UNFLUSHED_BYTES,
        ..SlateDbOptions::default()
    };
    let next = AtomicU64::new(0);
    let high = u128::from(generation) << 64;
    let start = Duration::from_secs(1_000_000_000 + 100_000 * u64::from(generation));
    let backend = SlateDbBackend::new(
        StateStore::for_tests(Arc::new(store.clone())),
        Path::from("q"),
        &options,
    )
    .with_instance_ids(move || high | u128::from(next.fetch_add(1, Ordering::Relaxed)))
    .with_simulation(u64::from(generation), start);
    Arc::new(backend)
}

// ---- the query ----

const GROUPS: u32 = 8;
const PARTS: [Range<u32>; 2] = [0..5, 5..8];
const KEYS: u64 = 60;
const SLOT: StateSlot = StateSlot(3);

type Rows = BTreeMap<Bytes, Bytes>;

fn namespace() -> StateNamespace {
    StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(0),
    }
}

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap_or_else(|| panic!("key group {g}"))
}

#[derive(Debug, Clone)]
enum Write {
    Put(Bytes, Bytes),
    Delete(Bytes),
    /// Every key of the group.
    Clear(u32),
}

/// How large the values are.
#[derive(Clone, Copy, Default)]
struct Bulk {
    /// The least bytes of each value.
    each: usize,
    /// The bytes of one more row in each epoch, which replaces the one two epochs before. 0: no such row.
    one: usize,
}

/// The writes of an epoch, with the key group of each.
fn writes(epoch: u64, bulk: Bulk) -> Vec<(u32, Write)> {
    let group_of = |n: u64| u32::try_from(n % u64::from(GROUPS)).unwrap_or(0);
    let mut all = Vec::new();
    if epoch % 3 == 1 {
        let g = group_of(epoch);
        all.push((g, Write::Clear(g)));
    }
    for i in 0..30 {
        let r = mix((epoch << 32) ^ i);
        let id = r % KEYS;
        let g = group_of(id);
        let key = encode_key(group(g), SLOT, &id.to_be_bytes());
        all.push(if (r >> 32).is_multiple_of(4) {
            (g, Write::Delete(key))
        } else {
            let mut value = format!("e{epoch}-{i}-{r:016x}").repeat(1 + usize::from(i == 0) * 500);
            // Bytes that do not compress.
            let mut filler = r;
            while value.len() < bulk.each {
                filler = mix(filler);
                value.push_str(&format!("{filler:016x}"));
            }
            (g, Write::Put(key, Bytes::from(value)))
        });
    }
    if bulk.one > 0 {
        let id = KEYS + epoch % 2;
        let g = group_of(id);
        let key = encode_key(group(g), SLOT, &id.to_be_bytes());
        // Before the flush in the middle of the epoch, and after a clear.
        all.insert(1, (g, Write::Put(key, incompressible(epoch, bulk.one))));
    }
    all
}

fn apply(rows: &mut Rows, epoch: u64, bulk: Bulk) {
    for (_, write) in writes(epoch, bulk) {
        match write {
            Write::Put(k, v) => {
                rows.insert(k, v);
            }
            Write::Delete(k) => {
                rows.remove(&k);
            }
            Write::Clear(g) => {
                let (from, to) = (slot_start(group(g), SLOT), slot_end(group(g), SLOT));
                rows.retain(|k, _| *k < from || *k >= to);
            }
        }
    }
}

/// The rows after the epochs `1..=epoch`.
fn model(epoch: u64, bulk: Bulk) -> Rows {
    let mut rows = Rows::new();
    (1..=epoch).for_each(|e| apply(&mut rows, e, bulk));
    rows
}

/// The handles of one start of the query.
struct Started {
    backend: Arc<dyn StateBackend>,
    handles: Vec<Box<dyn StateHandle>>,
}

impl Started {
    async fn rows(&self, epoch: u64) -> Result<Rows, KrishivError> {
        let mut rows = Rows::new();
        for (handle, groups) in self.handles.iter().zip(PARTS) {
            for g in groups {
                let (from, to) = (slot_start(group(g), SLOT), slot_end(group(g), SLOT));
                let found: Vec<_> = handle
                    .scan_range(KeyRef(&from), KeyRef(&to), EpochId(epoch))
                    .try_collect()
                    .await?;
                rows.extend(found);
            }
        }
        Ok(rows)
    }

    /// Writes and commits one epoch; the snapshots of its checkpoint.
    async fn epoch(&mut self, epoch: u64, bulk: Bulk) -> Result<Vec<StateSnapshot>, KrishivError> {
        let mut snapshots = Vec::new();
        for (handle, groups) in self.handles.iter_mut().zip(PARTS) {
            for (i, (g, write)) in writes(epoch, bulk).into_iter().enumerate() {
                if groups.contains(&g) {
                    match write {
                        Write::Put(k, v) => handle.put(k, v),
                        Write::Delete(k) => handle.delete(k),
                        Write::Clear(g) => handle.delete_range(
                            KeyRef(&slot_start(group(g), SLOT)),
                            KeyRef(&slot_end(group(g), SLOT)),
                        ),
                    }
                }
                // Uncommitted writes in the store, which a restore must not see.
                if i == 15 {
                    handle.flush().await?;
                }
            }
        }
        for handle in &mut self.handles {
            snapshots.push(handle.commit_epoch(EpochId(epoch)).await?);
        }
        self.backend.seal(EpochId(epoch), snapshots).await
    }
}

/// The query over all its starts.
struct Query {
    store: Store,
    objects: Faulty,
    generation: u32,
    bulk: Bulk,
    started: Option<Started>,
    /// The last checkpoint, and the rows it must have.
    epoch: u64,
    checkpoint: Vec<StateSnapshot>,
    rows: Rows,
    /// The errors that ended a start.
    errors: Vec<String>,
}

impl Query {
    fn new(store: Store, seed: u64) -> Self {
        Self {
            store,
            objects: Faulty::new(seed),
            generation: 0,
            bulk: Bulk::default(),
            started: None,
            epoch: 0,
            checkpoint: Vec::new(),
            rows: Rows::new(),
            errors: Vec::new(),
        }
    }

    async fn start(&mut self) -> Result<(), KrishivError> {
        self.generation += 1;
        let backend = (self.store.backend)(&self.objects, self.generation);
        let mut handles = Vec::new();
        for groups in PARTS {
            let restore = (self.epoch > 0).then_some(Restore {
                epoch: EpochId(self.epoch),
                snapshots: &self.checkpoint,
            });
            let slots = StateSlots::new([SLOT], []);
            handles.push(
                backend
                    .open(&namespace(), self.generation, groups, &slots, restore)
                    .await?,
            );
        }
        let started = Started { backend, handles };
        if self.epoch > 0 {
            let found = started.rows(self.epoch).await?;
            self.check(&found, self.epoch, "restored");
        }
        self.started = Some(started);
        Ok(())
    }

    fn check(&self, found: &Rows, epoch: u64, what: &str) {
        let mut want = self.rows.clone();
        (self.epoch + 1..=epoch).for_each(|e| apply(&mut want, e, self.bulk));
        assert!(
            *found == want,
            "{}: epoch {epoch} {what} in generation {} has wrong rows: {} found, {} expected, seen {:?}",
            self.store.name,
            self.generation,
            found.len(),
            want.len(),
            self.objects.seen()
        );
    }

    /// One try at the next epoch, with a start before it if the last one ended.
    async fn try_epoch(&mut self) -> Result<(), KrishivError> {
        if self.started.is_none() {
            self.start().await?;
        }
        let next = self.epoch + 1;
        let Some(started) = &mut self.started else {
            return Ok(());
        };
        let checkpoint = started.epoch(next, self.bulk).await?;
        // The checkpoint exists from here on, whatever happens to the reads after it.
        apply(&mut self.rows, next, self.bulk);
        self.epoch = next;
        self.checkpoint = checkpoint;
        if let Some(started) = &self.started {
            let found = started.rows(next).await?;
            self.check(&found, next, "committed");
        }
        Ok(())
    }

    /// Runs until the checkpoint of `last` exists. After an error it starts again a second later.
    async fn run_to(&mut self, last: u64) {
        while self.epoch < last {
            if let Err(e) = self.try_epoch().await {
                self.started = None;
                self.errors.push(format!("{e:?}"));
                sleep(Duration::from_secs(1)).await;
            }
        }
    }

    /// [`Self::run_to`], which must end within `limit`.
    async fn run_within(&mut self, last: u64, limit: Duration) {
        let done = timeout(limit, self.run_to(last)).await;
        assert!(
            done.is_ok(),
            "{}: no checkpoint of epoch {last} within {limit:?}; at epoch {}, {}, seen {:?}",
            self.store.name,
            self.epoch,
            brief(&self.errors),
            self.objects.seen()
        );
    }

    /// Whether the last checkpoint can be read whole by a new process, on the store as it is now.
    async fn checkpoint_is_whole(&mut self) {
        for snapshot in &self.checkpoint {
            let backend = (self.store.backend)(&self.objects, self.generation + 1);
            if let Err(e) = backend.verify(snapshot, VerifyDepth::Full).await {
                panic!(
                    "{}: the checkpoint of epoch {} is not whole: {e:?}",
                    self.store.name, self.epoch
                );
            }
        }
        self.generation += 1;
    }

    /// The end of every test: a new process finds the last checkpoint, goes on, and the rows are right.
    async fn finish(mut self) {
        self.objects.set(Mode::Healthy);
        self.started = None;
        self.checkpoint_is_whole().await;
        let last = self.epoch + 2;
        self.run_within(last, MINUTE).await;
        assert!(
            self.rows == model(last, self.bulk),
            "the test's own model is wrong"
        );
    }
}

const MINUTE: Duration = Duration::from_secs(60);

/// Runs `work` in paused time.
fn paused<T>(work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap_or_else(|e| panic!("runtime: {e}"));
    let out = runtime.block_on(work);
    runtime.shutdown_background();
    out
}

/// How many errors there were, with the first and the last: a query may restart thousands of times.
fn brief(errors: &[String]) -> String {
    let (first, last) = (errors.first(), errors.last());
    format!(
        "{} errors, the first {first:?}, the last {last:?}",
        errors.len()
    )
}

/// Epochs with a second between them, so that compactions run too.
async fn run_paced(query: &mut Query, epochs: u64) {
    for _ in 0..epochs {
        let next = query.epoch + 1;
        query.run_within(next, 30 * MINUTE).await;
        sleep(Duration::from_secs(1)).await;
    }
}

// ---- T8: no space left ----

#[expect(
    clippy::print_stdout,
    reason = "how many faults a run met belongs in the test's output"
)]
fn a_full_store_fails_the_epoch_with_a_clear_error_and_goes_on_once_there_is_space(store: Store) {
    let mut failed = BTreeMap::<String, u64>::new();
    // The store fills up at each write of a run in which every kind of write occurs.
    let mut at = 1;
    loop {
        let hit = paused(async {
            let mut query = Query::new(store, at);
            run_paced(&mut query, 3).await;
            query.objects.set(Mode::FullFrom(at));
            let before = query.epoch;
            let _ = timeout(5 * MINUTE, run_paced(&mut query, 10)).await;
            let seen = query.objects.seen();
            if seen.faults == 0 {
                return false;
            }
            for (dir, n) in seen.failed_writes {
                *failed.entry(dir).or_default() += n;
            }
            // The disk is still full: the last checkpoint is whole, and the user has been told why it stopped.
            query.checkpoint_is_whole().await;
            let named = query.errors.iter().any(|e| e.contains("no storage space"));
            assert_eq!(
                named,
                store.names_a_full_disk,
                "{}: full from write {at} on, epoch {before} to {}: an error that names the full disk within \
                 five minutes? {}",
                store.name,
                query.epoch,
                brief(&query.errors)
            );
            query.objects.set(Mode::Healthy);
            let next = query.epoch + 3;
            query.run_within(next, 2 * MINUTE).await;
            query.finish().await;
            true
        });
        if !hit {
            break;
        }
        at += 1;
    }
    assert!(at > 20, "{}: only {at} writes tried", store.name);
    println!(
        "{}: {at} writes, failed by directory: {failed:?}",
        store.name
    );
    assert!(failed.len() >= 2, "{}: kinds {failed:?}", store.name);
}

// ---- T9: a slow store ----

#[test]
fn a_slow_store_gives_right_rows_in_bounded_memory_and_the_query_catches_up() {
    const USUAL: Duration = Duration::from_millis(20);
    for store in stores() {
        paused(async {
            let mut query = Query::new(store, 9);
            let usual = Mode::Slow {
                each: USUAL,
                long_every: u64::MAX,
            };
            query.objects.set(usual);
            // One epoch is due every second.
            let begin = Instant::now();
            let due = || begin.elapsed().as_secs();
            let mut slow = false;
            let mut worst = 0;
            let mut caught_up = None;
            while caught_up.is_none() {
                let now = begin.elapsed();
                if !slow && now > MINUTE {
                    slow = true;
                    query.objects.set(Mode::Slow {
                        each: 10 * USUAL,
                        long_every: 200,
                    });
                }
                if now > 6 * MINUTE {
                    query.objects.set(usual);
                }
                let next = query.epoch + 1;
                query.run_within(next, 30 * MINUTE).await;
                let late = due().saturating_sub(query.epoch);
                worst = worst.max(late);
                if late == 0 {
                    if begin.elapsed() > 6 * MINUTE {
                        caught_up = Some(begin.elapsed().saturating_sub(6 * MINUTE));
                    }
                    sleep(Duration::from_secs(1)).await;
                }
                assert!(
                    begin.elapsed() < 12 * MINUTE,
                    "{}: {late} epochs late six minutes after the store was fast again",
                    store.name
                );
            }
            assert!(worst > 60, "{}: never slow, {worst} late", store.name);
            assert_eq!(query.errors, Vec::<String>::new(), "{}", store.name);
            let peak = query.objects.seen().peak_in_flight;
            println!(
                "{}: {worst} epochs late at most, caught up after {caught_up:?}, {peak} bytes waited, {:?}",
                store.name,
                query.objects.seen().writes
            );
            let limit = PARTS.len() * store.in_flight_per_handle;
            assert!(
                peak <= limit,
                "{}: {peak} bytes waited, over {limit}",
                store.name
            );
            query.finish().await;
        });
    }
}

#[test]
fn large_epochs_on_a_slow_store_keep_the_waiting_bytes_bounded() {
    for store in stores() {
        paused(async {
            let mut query = Query::new(store, 10);
            // About 20 MiB an epoch, more than the store may hold back.
            query.bulk.each = 1 << 20;
            query.objects.set(Mode::Slow {
                each: Duration::from_millis(200),
                long_every: 50,
            });
            run_paced(&mut query, 6).await;
            assert_eq!(query.errors, Vec::<String>::new(), "{}", store.name);
            let peak = query.objects.seen().peak_in_flight;
            println!("{}: {peak} bytes waited at most", store.name);
            let limit = PARTS.len() * store.in_flight_per_handle;
            assert!(
                peak <= limit,
                "{}: {peak} bytes waited, over {limit}",
                store.name
            );
            assert!(peak > 1 << 20, "{}: only {peak} bytes waited", store.name);
            query.finish().await;
        });
    }
}

// ---- T10: a failing store ----

#[expect(
    clippy::print_stdout,
    reason = "how many faults a run met belongs in the test's output"
)]
fn fails_at_random(store: Store, per_mille: u64) {
    let seeds = 8;
    let mut faults = 0;
    for seed in 0..seeds {
        paused(async {
            let mut query = Query::new(store, mix(seed));
            query.objects.set(Mode::Errors(per_mille));
            run_paced(&mut query, 25).await;
            faults += query.objects.seen().faults;
            query.finish().await;
        });
    }
    println!("{}: {faults} faults at {per_mille} in 1,000", store.name);
    // The shared store makes so few requests that a single run may see none.
    assert!(faults >= seeds / 2, "{}: only {faults} faults", store.name);
}

fn one_failed_request_in_100_never_loses_an_epoch(store: Store) {
    fails_at_random(store, 10);
}

fn one_failed_request_in_5_never_loses_an_epoch(store: Store) {
    fails_at_random(store, 200);
}

/// Every step of an upload in parts fails once, with and without an effect: the begin, a part, the end.
#[expect(
    clippy::print_stdout,
    reason = "how many steps there were belongs in the test's output"
)]
fn a_failed_step_of_an_upload_in_parts_never_loses_an_epoch(mut store: Store) {
    if store.name == "native" {
        store.backend = native_in_a_small_pool;
    }
    let (row, epochs) = store.in_parts;
    let run = |mode: Mode| {
        paused(async {
            let mut query = Query::new(store, 20);
            query.bulk.one = row;
            query.objects.set(mode);
            run_paced(&mut query, epochs).await;
            let seen = query.objects.seen();
            query.finish().await;
            seen
        })
    };
    let steps = run(Mode::Healthy).upload_steps;
    println!("{}: {steps} steps of uploads in parts", store.name);
    assert!(steps >= 3, "{}: only {steps} steps", store.name);
    for nth in 1..=steps {
        for applied in [false, true] {
            let faults = run(Mode::UploadStep { nth, applied }).faults;
            assert_eq!(faults, 1, "{}: step {nth} of {steps}", store.name);
        }
    }
}

#[test]
fn an_outage_of_five_minutes_loses_nothing() {
    for store in stores() {
        paused(async {
            let mut query = Query::new(store, 5);
            run_paced(&mut query, 6).await;
            let before = query.epoch;
            query.objects.set(Mode::Outage);
            let during = timeout(5 * MINUTE, query.run_to(before + 1)).await;
            assert!(during.is_err(), "{}: an epoch without a store", store.name);
            assert!(query.objects.seen().faults > 0, "{}: no fault", store.name);
            query.objects.set(Mode::Healthy);
            query.started = None;
            query.run_within(before + 5, 2 * MINUTE).await;
            query.finish().await;
        });
    }
}

#[test]
fn an_outage_is_survived_without_a_restart_or_ends_in_an_error() {
    for store in stores() {
        paused(async {
            let mut query = Query::new(store, 6);
            run_paced(&mut query, 6).await;
            let last = query.epoch + 5;
            query.objects.set(Mode::Outage);
            let objects = query.objects.clone();
            let back = async {
                sleep(5 * MINUTE).await;
                objects.set(Mode::Healthy);
            };
            tokio::join!(back, query.run_within(last, 7 * MINUTE));
            assert!(query.objects.seen().faults > 0, "{}: no fault", store.name);
            query.finish().await;
        });
    }
}

#[test]
fn a_write_that_took_effect_but_answered_an_error_is_harmless_wherever_it_falls() {
    for store in stores() {
        let mut lost = BTreeMap::<String, u64>::new();
        let mut at = 1;
        loop {
            let hit = paused(async {
                let mut query = Query::new(store, at);
                // From the first write of a new query on, over a restart in the middle.
                query.objects.set(Mode::LostAnswer(at));
                run_paced(&mut query, 6).await;
                query.started = None;
                run_paced(&mut query, 6).await;
                let seen = query.objects.seen();
                for (dir, n) in &seen.failed_writes {
                    *lost.entry(dir.clone()).or_default() += n;
                }
                query.finish().await;
                seen.faults > 0
            });
            if !hit {
                break;
            }
            at += 1;
        }
        // Each of the 12 epochs writes at least a data file and a manifest.
        assert!(at > 24, "{}: only {at} writes tried", store.name);
        println!("{}: {at} writes, lost by directory: {lost:?}", store.name);
        assert!(lost.len() >= 2, "{}: kinds {lost:?}", store.name);
    }
}

/// The slowest tests, one for each store, so that the stores run at the same time and each has its own result.
macro_rules! for_each_store {
    ($($test:ident),* $(,)?) => {
        mod on_slatedb {
            $(#[test] fn $test() { super::$test(super::store("slatedb")); })*
        }
        mod on_native {
            $(#[test] fn $test() { super::$test(super::store("native")); })*
        }
    };
}

for_each_store!(
    a_full_store_fails_the_epoch_with_a_clear_error_and_goes_on_once_there_is_space,
    one_failed_request_in_100_never_loses_an_epoch,
    one_failed_request_in_5_never_loses_an_epoch,
    a_failed_step_of_an_upload_in_parts_never_loses_an_epoch,
);
