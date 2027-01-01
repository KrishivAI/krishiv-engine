// SPDX-License-Identifier: Apache-2.0
//! What a join's state costs when its three states (left rows, right rows, meta records) share one instance, next to
//! one instance for each: the latency of a sorted `multi_get` of 64 rows, of a commit, and what is written.
//!
//! `cargo bench -p krishiv-state --bench state_join -- [--epochs N] [--rows N]`. Both layouts get the same rows in the
//! same process, one epoch each in turns, over an in-memory object store without a latency model.

#![expect(clippy::panic, reason = "a bench whose setup fails stops loudly")]
#![expect(clippy::print_stdout, reason = "the summary")]
#![expect(dead_code, reason = "the soak's support, used in part")]

#[path = "support/mod.rs"]
mod support;

use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use krishiv_state::key::{encode_key, encode_window_key, slot_start, window_bound};
use krishiv_state::{
    KeyGroup, KeyRef, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle, StateNamespace,
    StateOperatorId, StateSlot, StateSlots, StateStore,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;
use support::store::{Counters, Latency, SoakStore};
use support::{Hist, mix};

const GROUPS: u32 = 32;
/// The states: the rows of each side, then the meta records.
const STATES: u16 = 3;
/// The bytes of a row of each side.
const ROW_BYTES: [usize; 2] = [200, 500];
const BATCH: usize = 64;
/// Rows this many epochs old are evicted.
const KEEP: u64 = 10;
/// The epochs before the first one that is measured.
const WARM_UP: u64 = 10;
const LAST_COMMIT: EpochId = EpochId(u64::MAX);

fn group(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap_or_else(|| unreachable!("a key group below 4096"))
}

fn end_of(epoch: u64) -> i64 {
    i64::try_from(epoch).unwrap_or_else(|_| unreachable!("a small epoch"))
}

/// The key of row `i` of `epoch`.
fn row(side: u16, epoch: u64, i: u64) -> Bytes {
    let id = mix(epoch << 32 | i);
    let g = u32::try_from(id % u64::from(GROUPS)).unwrap_or(0);
    encode_window_key(group(g), StateSlot(side), end_of(epoch), &id.to_be_bytes())
}

struct Layout {
    name: &'static str,
    /// The handle of each state, or one for all.
    handles: Vec<Box<dyn StateHandle>>,
    counters: Arc<Counters>,
    get: Hist,
    commit: Hist,
}

impl Layout {
    async fn open(name: &'static str, shared: bool) -> Self {
        let store = SoakStore::new(Arc::new(InMemory::new()), Latency::new(0.0));
        let counters = store.counters();
        let store = StateStore::for_tests(Arc::new(store));
        let backend = SlateDbBackend::new(store, Path::from("bench"), &SlateDbOptions::default());
        let slots: Vec<StateSlot> = (0..STATES).map(StateSlot).collect();
        let instances: Vec<Vec<StateSlot>> = if shared {
            vec![slots]
        } else {
            slots.into_iter().map(|slot| vec![slot]).collect()
        };
        let mut handles = Vec::new();
        for (operator, slots) in (1..).zip(instances) {
            let ns = StateNamespace {
                query: QueryId(1),
                operator: StateOperatorId(operator),
            };
            let slots = StateSlots::new(slots, []);
            let handle = backend.open(&ns, 1, 0..GROUPS, &slots, None).await;
            handles.push(handle.unwrap_or_else(|e| panic!("open: {e}")));
        }
        Self {
            name,
            handles,
            counters,
            get: Hist::default(),
            commit: Hist::default(),
        }
    }

    fn at(&self, state: u16) -> usize {
        usize::from(state) % self.handles.len()
    }

    /// Probes the committed rows of both sides, writes an epoch's rows and meta records, evicts and commits.
    async fn epoch(&mut self, epoch: u64, rows: u64) {
        let measured = epoch > WARM_UP;
        for side in 0..2 {
            let handle = &self.handles[self.at(side)];
            let mut keys: Vec<Bytes> = (0..rows)
                .map(|i| {
                    // Half of the probes find no row.
                    let back = 1 + mix(epoch ^ i << 20) % (KEEP - 2);
                    let hit = if i % 2 == 0 { 0 } else { rows };
                    row(side, epoch.saturating_sub(back), mix(i) % rows + hit)
                })
                .collect();
            keys.sort();
            for batch in keys.chunks(BATCH) {
                let refs: Vec<KeyRef<'_>> = batch.iter().map(|k| KeyRef(k)).collect();
                let start = Instant::now();
                let found = handle.multi_get(&refs, LAST_COMMIT).await;
                let took = start.elapsed();
                black_box(found.unwrap_or_else(|e| panic!("multi_get: {e}")));
                if measured {
                    self.get.record(micros(took), 1);
                }
            }
        }
        for side in 0..2 {
            let at = self.at(side);
            let handle = &mut self.handles[at];
            for i in 0..rows {
                let fill = u8::try_from(mix(i) % 251).unwrap_or(0);
                let value = Bytes::from(vec![fill; ROW_BYTES[usize::from(side)]]);
                handle.put(row(side, epoch, i), value);
            }
            if epoch > KEEP {
                for g in 0..GROUPS {
                    let from = slot_start(group(g), StateSlot(side));
                    let to = window_bound(group(g), StateSlot(side), end_of(epoch - KEEP) + 1);
                    handle.delete_range(KeyRef(&from), KeyRef(&to));
                }
            }
        }
        let meta = self.at(2);
        for g in 0..GROUPS {
            for side in 0..2_u8 {
                let key = encode_key(group(g), StateSlot(2), &[side]);
                self.handles[meta].put(key, Bytes::from(epoch.to_be_bytes().repeat(2)));
            }
        }
        let start = Instant::now();
        let commits = self.handles.iter_mut();
        let commits = commits.map(|handle| handle.commit_epoch(EpochId(epoch)));
        for snapshot in futures::future::join_all(commits).await {
            snapshot.unwrap_or_else(|e| panic!("commit: {e}"));
        }
        if measured {
            self.commit.record(micros(start.elapsed()), 1);
        }
        if epoch > KEEP {
            for handle in &mut self.handles {
                handle.release(EpochId(epoch - KEEP)).await;
            }
        }
    }

    fn print(&self) {
        let c = self.counters.counts();
        println!(
            "{:<9} multi_get({BATCH}) p50 {:.3} ms p99 {:.3} ms | commit p50 {:.2} ms p99 {:.2} ms | \
             puts {} SSTs {} compacted MiB {} WAL MiB {}",
            self.name,
            self.get.quantile_ms(0.5),
            self.get.quantile_ms(0.99),
            self.commit.quantile_ms(0.5),
            self.commit.quantile_ms(0.99),
            c.requests[0],
            c.ssts,
            c.put_bytes[1] >> 20,
            c.put_bytes[0] >> 20,
        );
    }
}

fn micros(took: std::time::Duration) -> u64 {
    u64::try_from(took.as_micros()).unwrap_or(u64::MAX)
}

fn main() {
    let (mut epochs, mut rows) = (100_u64, 4_000_u64);
    let mut args = std::env::args().skip(1).filter(|arg| arg != "--bench");
    while let Some(flag) = args.next() {
        let value = args.next().and_then(|value| value.parse().ok());
        match (flag.as_str(), value) {
            ("--epochs", Some(value)) => epochs = value,
            ("--rows", Some(value)) if value > 0 => rows = value,
            _ => panic!("usage: state_join [--epochs N] [--rows N]"),
        }
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap_or_else(|e| panic!("runtime: {e}"));
    runtime.block_on(async {
        let mut layouts = [
            Layout::open("separate", false).await,
            Layout::open("shared", true).await,
        ];
        for epoch in 1..=epochs {
            for layout in &mut layouts {
                layout.epoch(epoch, rows).await;
            }
            layouts.reverse();
        }
        for layout in &layouts {
            layout.print();
        }
    });
}
