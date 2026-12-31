// SPDX-License-Identifier: Apache-2.0
//! What one checkpoint costs in our shared store: every handle commits, then one `seal`, over an in-memory object store
//! with the soak's S3-like delays. Nothing is merged, and the data files are the plain ones of `native::testing`.
//!
//! `cargo bench -p krishiv-state --features native --bench state_seal -- [--handles N] [--epochs N] [--rows N]
//! [--row-bytes N] [--latency SCALE]`. The rows are per handle and epoch.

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
use krishiv_state::native::testing::SimpleFiles;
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

const SLOT: StateSlot = StateSlot(1);
/// The epochs before the first one that is measured.
const WARM_UP: u64 = 5;
/// Windows this many epochs old are deleted.
const KEEP: u64 = 10;
/// The key-group ranges of one operator.
const PARTS: u32 = 200;

struct Options {
    handles: u32,
    epochs: u64,
    rows: u64,
    row_bytes: usize,
    latency: f64,
}

fn options() -> Options {
    let mut o = Options {
        handles: 600,
        epochs: 200,
        rows: 20,
        row_bytes: 200,
        latency: 1.0,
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

/// One epoch of one task: its rows, the eviction of one window, the commit.
async fn epoch(
    handle: &mut Box<dyn StateHandle>,
    groups: &std::ops::Range<u32>,
    epoch: u64,
    o: &Options,
) -> Duration {
    for i in 0..o.rows {
        let id = mix(epoch << 32 | u64::from(groups.start) << 16 | i);
        let width = u64::from(groups.end - groups.start);
        let g = groups.start + u32::try_from(id % width).unwrap_or(0);
        let key = encode_window_key(group(g), SLOT, end_of(epoch), &id.to_be_bytes());
        handle.put(key, Bytes::from(vec![0x5a; o.row_bytes]));
    }
    if epoch > KEEP {
        for g in groups.clone() {
            let from = slot_start(group(g), SLOT);
            let to = window_bound(group(g), SLOT, end_of(epoch - KEEP));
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
    let data = Arc::new(SimpleFiles::new(Arc::clone(&files)));
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let backend = NativeBackend::new(files, data, pool, NativeOptions::default());

    let slots = StateSlots::new([SLOT], []);
    let mut handles = Vec::new();
    for i in 0..o.handles {
        let ns = StateNamespace {
            query: QueryId(1),
            operator: StateOperatorId(i / PARTS),
        };
        let part = i % PARTS;
        let groups = part * KEY_GROUPS / PARTS..(part + 1) * KEY_GROUPS / PARTS;
        let handle = (backend.open(&ns, 1, groups.clone(), &slots, None).await)
            .unwrap_or_else(|e| panic!("open: {e}"));
        handles.push((handle, groups));
    }

    let mut total = Hist::default();
    let mut commits = Hist::default();
    let mut slowest = Duration::ZERO;
    let us = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
    let mut before = counters.counts();
    for e in 1..=WARM_UP + o.epochs {
        if e == WARM_UP + 1 {
            before = counters.counts();
        }
        for (handle, groups) in &mut handles {
            slowest = slowest.max(epoch(handle, groups, e, &o).await);
        }
        let start = Instant::now();
        let commit = handles.iter_mut().map(|(h, _)| h.commit_epoch(EpochId(e)));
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
        "{} handles, {} rows of {} B each per epoch, {} epochs, delays x{}",
        o.handles, o.rows, o.row_bytes, o.epochs, o.latency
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
