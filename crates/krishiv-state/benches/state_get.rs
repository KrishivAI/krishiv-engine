// SPDX-License-Identifier: Apache-2.0
//! CPU per committed read on a `StateHandle` (P4-T010 acceptance; E05-01 step B builds on it): one key, and a
//! sorted batch of 64, over `Memory` and `SlateDb` (in-memory object store, warm block cache). 10,000 keys in
//! 16 key groups, committed in one epoch.

#![expect(
    missing_docs,
    reason = "criterion_group! generates an undocumented function"
)]
#![expect(clippy::panic, reason = "a bench whose setup fails stops loudly")]

use std::hint::black_box;
use std::sync::Arc;

use bytes::Bytes;
use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use krishiv_state::key::encode_key;
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateStore,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::memory::InMemory;
use object_store::path::Path;
use tokio::runtime::Runtime;

const SLOT: StateSlot = StateSlot(0);
const KEYS: u32 = 10_000;
const BATCH: u32 = 64;

fn key(i: u32) -> Bytes {
    let g = KeyGroup::new(i % 16).unwrap_or_else(|| unreachable!("valid key group"));
    encode_key(g, SLOT, &i.to_be_bytes())
}

fn loaded(rt: &Runtime, be: &dyn StateBackend) -> Box<dyn StateHandle> {
    let ns = StateNamespace {
        query: QueryId(1),
        operator: StateOperatorId(1),
    };
    rt.block_on(async {
        let mut h = be
            .open(&ns, 1, 0..16, &StateSlots::new([SLOT], []), None)
            .await
            .unwrap_or_else(|e| panic!("open: {e}"));
        for i in 0..KEYS {
            h.put(key(i), Bytes::from(vec![7_u8; 32]));
        }
        h.commit_epoch(EpochId(1))
            .await
            .unwrap_or_else(|e| panic!("commit: {e}"));
        h
    })
}

fn bench(c: &mut Criterion) {
    let rt = Runtime::new().unwrap_or_else(|e| panic!("runtime: {e}"));
    let slate = SlateDbBackend::new(
        StateStore::for_tests(Arc::new(InMemory::new())),
        Path::from("bench"),
        &SlateDbOptions::default(),
    );
    let memory = MemoryBackend::new();
    let backends: [(&str, &dyn StateBackend); 2] = [("memory", &memory), ("slatedb", &slate)];
    for (name, be) in backends {
        let h = loaded(&rt, be);
        let mut next = 0_u32;
        c.bench_function(&format!("state_get/{name}/single"), |b| {
            b.iter(|| {
                next = (next + 7919) % KEYS;
                let k = key(next);
                let keys = [KeyRef(&k)];
                black_box(rt.block_on(h.multi_get(&keys, EpochId(1))))
            });
        });
        let mut start = 0_u32;
        c.bench_function(&format!("state_get/{name}/sorted_batch_{BATCH}"), |b| {
            b.iter_batched(
                || {
                    start = (start + 997) % KEYS;
                    let mut ks: Vec<Bytes> =
                        (0..BATCH).map(|i| key((start + i * 13) % KEYS)).collect();
                    ks.sort();
                    ks
                },
                |ks| {
                    let refs: Vec<KeyRef<'_>> = ks.iter().map(|k| KeyRef(k)).collect();
                    black_box(rt.block_on(h.multi_get(&refs, EpochId(1)))).map(|v| v.len())
                },
                BatchSize::SmallInput,
            );
        });
    }
}

criterion_group!(benches, bench);
criterion_main!(benches);
