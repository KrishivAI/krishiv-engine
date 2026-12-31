// SPDX-License-Identifier: Apache-2.0
//! What one checkpoint costs in our shared store: every handle commits, then one `seal`, over an in-memory object store
//! with the soak's S3-like delays. Merges run beside it.
//!
//! `cargo bench -p krishiv-state --features native --bench state_seal -- [--handles N] [--epochs N] [--rows N]
//! [--row-bytes N] [--latency SCALE] [--every MS]`. The rows are per handle and epoch. An epoch starts `--every` milliseconds
//! after the one before, or at once when that took longer; 0, the default, leaves no time for merges in between.

#![expect(clippy::panic, reason = "a bench whose setup fails stops loudly")]
#![expect(clippy::print_stdout, reason = "the summary")]
#![expect(dead_code, reason = "the soak's support, used in part")]

#[path = "support/mod.rs"]
mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::try_join_all;
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_window_key, slot_start, window_bound};
use krishiv_state::native::files::StateFiles;
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, StateBackend, StateHandle, StateNamespace, StateOperatorId, StateSlot,
    StateSlots, StateStore,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;
use support::store::{Latency, SoakStore};
use support::{Hist, mix};

/// The epochs before the first one that is measured.
const WARM_UP: u64 = 5;
/// Windows this many epochs old are deleted.
const KEEP: u64 = 10;
/// The key-group ranges of one operator. Each operator has its own slot.
const PARTS: u32 = 200;

struct Options {
    handles: u32,
    epochs: u64,
    rows: u64,
    row_bytes: usize,
    latency: f64,
    every: Duration,
}

fn options() -> Options {
    let mut o = Options {
        handles: 600,
        epochs: 200,
        rows: 20,
        row_bytes: 200,
        latency: 1.0,
        every: Duration::ZERO,
    };
    let mut args = std::env::args().skip(1).filter(|a| a != "--bench");
    while let Some(flag) = args.next() {
        let value = args
            .next()
            .unwrap_or_else(|| panic!("{flag} needs a value"));
        let bad = || -> ! { panic!("{flag} {value}: not a number") };
        match flag.as_str() {
            "--handles" => o.handles = value.parse().unwrap_or_else(|_| bad()),
            "--epochs" => o.epochs = value.parse().unwrap_or_else(|_| bad()),
            "--rows" => o.rows = value.parse().unwrap_or_else(|_| bad()),
            "--row-bytes" => o.row_bytes = value.parse().unwrap_or_else(|_| bad()),
            "--latency" => o.latency = value.parse().unwrap_or_else(|_| bad()),
            "--every" => o.every = Duration::from_millis(value.parse().unwrap_or_else(|_| bad())),
            _ => panic!("unknown flag {flag}"),
        }
    }
    o
}

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap_or_else(|| unreachable!("a key group below 4096"))
}

fn end_of(epoch: u64) -> i64 {
    i64::try_from(epoch).unwrap_or_else(|_| unreachable!("a small epoch"))
}

/// `bytes` bytes that do not compress.
fn value(seed: u64, bytes: usize) -> Bytes {
    let words = (0..).flat_map(|i| mix(seed ^ i).to_be_bytes());
    words.take(bytes).collect()
}

/// One epoch of one task: its rows, the eviction of one window, the commit.
async fn epoch(
    handle: &mut Box<dyn StateHandle>,
    groups: &std::ops::Range<u32>,
    slot: StateSlot,
    epoch: u64,
    o: &Options,
) -> Duration {
    for i in 0..o.rows {
        let id = mix(epoch << 40 | u64::from(slot.0) << 32 | u64::from(groups.start) << 16 | i);
        let width = u64::from(groups.end - groups.start);
        let g = groups.start + u32::try_from(id % width).unwrap_or(0);
        let key = encode_window_key(group(g), slot, end_of(epoch), &id.to_be_bytes());
        handle.put(key, value(id, o.row_bytes));
    }
    if epoch > KEEP {
        for g in groups.clone() {
            let from = slot_start(group(g), slot);
            let to = window_bound(group(g), slot, end_of(epoch - KEEP));
            handle.delete_range(KeyRef(&from), KeyRef(&to));
        }
    }
    let start = Instant::now();
    handle
        .flush()
        .await
        .unwrap_or_else(|e| panic!("flush: {e}"));
    start.elapsed()
}

#[tokio::main]
async fn main() {
    let o = options();
    let store = SoakStore::new(Arc::new(InMemory::new()), Latency::new(o.latency));
    let counters = store.counters();
    let files: Arc<dyn StateFiles> = Arc::new(PlainFiles::new(
        StateStore::for_tests(Arc::new(store)),
        Path::from("bench"),
    ));
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let backend =
        NativeBackend::new(files, pool, NativeOptions::default()).unwrap_or_else(|e| panic!("{e}"));

    let mut handles = Vec::new();
    for i in 0..o.handles {
        let ns = StateNamespace {
            query: QueryId(1),
            operator: StateOperatorId(i / PARTS),
        };
        let slot = StateSlot(u16::try_from(i / PARTS).unwrap_or(u16::MAX));
        let slots = StateSlots::new([slot], []);
        let part = i % PARTS;
        let groups = part * KEY_GROUPS / PARTS..(part + 1) * KEY_GROUPS / PARTS;
        let handle = (backend.open(&ns, 1, groups.clone(), &slots, None).await)
            .unwrap_or_else(|e| panic!("open: {e}"));
        handles.push((handle, groups, slot));
    }

    let mut total = Hist::default();
    let mut commits = Hist::default();
    let mut slowest = Duration::ZERO;
    let us = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
    let mut before = counters.counts();
    let mut next = Instant::now();
    for e in 1..=WARM_UP + o.epochs {
        tokio::time::sleep(next.saturating_duration_since(Instant::now())).await;
        next = Instant::now() + o.every;
        if e == WARM_UP + 1 {
            before = counters.counts();
        }
        for (handle, groups, slot) in &mut handles {
            slowest = slowest.max(epoch(handle, groups, *slot, e, &o).await);
        }
        let start = Instant::now();
        let commit = handles.iter_mut().map(|(h, ..)| h.commit_epoch(EpochId(e)));
        let snapshots = try_join_all(commit)
            .await
            .unwrap_or_else(|e| panic!("commit: {e}"));
        let committed = start.elapsed();
        backend
            .seal(EpochId(e), snapshots)
            .await
            .unwrap_or_else(|e| panic!("seal: {e}"));
        if e > WARM_UP {
            commits.record(us(committed), 1);
            total.record(us(start.elapsed()), 1);
        }
    }
    let wrote = counters.counts().since(&before);
    println!(
        "{} handles, {} rows of {} B each per epoch, {} epochs every {:?}, delays x{}",
        o.handles, o.rows, o.row_bytes, o.epochs, o.every, o.latency
    );
    for (name, h) in [("commit", &commits), ("commit + seal", &total)] {
        let (p50, p99) = (h.quantile_ms(0.5), h.quantile_ms(0.99));
        println!("{name:14} p50 {p50:8.1} ms  p99 {p99:8.1} ms");
    }
    println!(
        "slowest flush {:.1} ms; per epoch {} puts, {} KiB",
        slowest.as_secs_f64() * 1e3,
        wrote.requests[0] / o.epochs,
        wrote.put_bytes.iter().sum::<u64>() / o.epochs / 1024,
    );
}
