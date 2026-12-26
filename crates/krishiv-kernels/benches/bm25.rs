// SPDX-License-Identifier: Apache-2.0
//! BM25 scores of one term over 65,536 documents, one thread: the prepared
//! [`Bm25Term`] against the formula worked out again for each document.

#![expect(
    missing_docs,
    reason = "criterion_group! generates an undocumented function"
)]

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use krishiv_kernels::bm25::{Bm25Params, Bm25Term};
use krishiv_kernels::reference;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const DOCS: u32 = 65_536;

fn bench(c: &mut Criterion) {
    // (term frequency 1 to 8, document length 1 to 512)
    let docs: Vec<(u32, u32)> = (0..DOCS)
        .map(|i| {
            let r = i.wrapping_mul(2_654_435_761);
            ((r >> 29) + 1, (r >> 20) % 512 + 1)
        })
        .collect();
    let mut g = c.benchmark_group("bm25_64k_docs");
    g.throughput(Throughput::Elements(u64::from(DOCS)));
    g.bench_function("term", |bch| {
        bch.iter(|| {
            let t = Bm25Term::new(Bm25Params::default(), 65_536, 1_000_000, 256.0);
            let docs = black_box(&docs);
            docs.iter().map(|&(tf, dl)| t.score(tf, dl)).sum::<f64>()
        });
    });
    g.bench_function("reference", |bch| {
        bch.iter(|| {
            let docs = black_box(&docs);
            docs.iter()
                .map(|&(tf, dl)| reference::bm25((1.2, 0.75), tf, 65_536, dl, 256.0, 1_000_000))
                .sum::<f64>()
        });
    });
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
