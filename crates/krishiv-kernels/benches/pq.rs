// SPDX-License-Identifier: Apache-2.0
//! Product quantization of 4,096 vectors of 128 floats in 16 parts, one
//! thread: encoding, and the estimates of one query from its table against
//! the part-by-part oracle.

#![expect(
    missing_docs,
    reason = "criterion_group! generates an undocumented function"
)]

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use krishiv_kernels::pq::ProductQuantizer;
use krishiv_kernels::reference;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const ROWS: usize = 4096;
const DIM: usize = 128;
const PARTS: usize = 16;
const CENTROIDS: usize = 256;

#[expect(
    clippy::cast_precision_loss,
    reason = "values below 1,000 are exact in f32"
)]
fn values(n: usize) -> Vec<f32> {
    (0..n)
        .map(|i| (i.wrapping_mul(2_654_435_761) % 1000) as f32)
        .collect()
}

fn bench(c: &mut Criterion) {
    let codebook = values(DIM * CENTROIDS);
    let Some(pq) = ProductQuantizer::new(DIM, PARTS, CENTROIDS, codebook.clone()) else {
        return;
    };
    let data = values(ROWS * DIM);
    let query = values(DIM);
    let mut codes = Vec::new();
    let Some(table) = pq.encode(&data, &mut codes).and(pq.l2_table(&query)) else {
        return;
    };
    let mut g = c.benchmark_group("pq_4k_vectors");
    g.throughput(Throughput::Elements(ROWS as u64));
    g.bench_function("encode", |bch| {
        bch.iter(|| {
            let mut out = Vec::new();
            black_box(pq.encode(black_box(&data), &mut out));
            out
        });
    });
    g.bench_function("estimate", |bch| {
        bch.iter(|| {
            let mut out = Vec::new();
            black_box(table.estimate(black_box(&codes), &mut out));
            out
        });
    });
    g.bench_function("estimate_reference", |bch| {
        bch.iter(|| {
            black_box(&codes)
                .as_chunks::<PARTS>()
                .0
                .iter()
                .map(|code| {
                    reference::pq_estimate(&query, code, CENTROIDS, &codebook, |q, c| {
                        (q - c) * (q - c)
                    })
                })
                .collect::<Vec<_>>()
        });
    });
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
