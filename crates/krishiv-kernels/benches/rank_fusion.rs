// SPDX-License-Identifier: Apache-2.0
//! Reciprocal rank fusion of two lists of 1,000 items that share half of
//! them, the best 10 taken, against the item-by-item oracle.

#![expect(
    missing_docs,
    reason = "criterion_group! generates an undocumented function"
)]

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use krishiv_kernels::rank_fusion::{DEFAULT_RANK_CONSTANT, Ranking, reciprocal_rank_fusion};
use krishiv_kernels::reference;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn bench(c: &mut Criterion) {
    let first: Vec<u64> = (0..1000).collect();
    let second: Vec<u64> = (500..1500).rev().collect();
    let k = DEFAULT_RANK_CONSTANT;
    let mut g = c.benchmark_group("rank_fusion_2x1k");
    g.bench_function("fusion", |bch| {
        bch.iter(|| {
            let list = |items| Ranking { items, weight: 1.0 };
            let lists = [list(black_box(&first)), list(black_box(&second))];
            reciprocal_rank_fusion(&lists, k, 10)
        });
    });
    g.bench_function("reference", |bch| {
        bch.iter(|| {
            let lists = [
                (black_box(first.as_slice()), 1.0),
                (black_box(second.as_slice()), 1.0),
            ];
            reference::reciprocal_rank_fusion(&lists, k, 10)
        });
    });
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
