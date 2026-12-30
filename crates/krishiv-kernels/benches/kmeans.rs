// SPDX-License-Identifier: Apache-2.0
//! k-means at 128 dimensions: assigning rows to 256 lists (the pass every
//! row of an AI index build takes) and a whole training, by thread count.

#![expect(
    missing_docs,
    reason = "criterion_group! generates an undocumented function"
)]

use std::hint::black_box;
use std::num::NonZeroUsize;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use krishiv_kernels::kmeans::{self, KMeansOptions};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

const DIM: usize = 128;
const LISTS: usize = 256;
const ROWS: usize = LISTS * 64;

/// Deterministic values in [-0.5, 0.5).
fn values(n: usize, seed: u32) -> Vec<f32> {
    let mut s = seed;
    (0..n)
        .map(|_| {
            s = s.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            #[expect(clippy::cast_precision_loss, reason = "bench data")]
            let u = (s >> 8) as f32 / (1_u32 << 24) as f32;
            u - 0.5
        })
        .collect()
}

fn bench(c: &mut Criterion) {
    let (data, centroids) = (values(DIM * ROWS, 1), values(DIM * LISTS, 2));
    let mut g = c.benchmark_group("kmeans_128d_256_lists");
    g.throughput(Throughput::Elements(ROWS as u64));
    g.sample_size(10);
    let mut lists = vec![0; ROWS];
    g.bench_function("assign", |b| {
        b.iter(|| kmeans::assign(black_box(&data), DIM, black_box(&centroids), &mut lists));
    });
    for threads in [1, 4] {
        let opts = KMeansOptions {
            k: LISTS,
            iterations: 10,
            seed: 1,
            spherical: false,
            threads: NonZeroUsize::new(threads).unwrap_or(NonZeroUsize::MIN),
        };
        g.bench_with_input(BenchmarkId::new("train", threads), &opts, |b, opts| {
            b.iter(|| kmeans::train(black_box(&data), DIM, opts, &|| false));
        });
    }
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
