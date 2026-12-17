// SPDX-License-Identifier: Apache-2.0
//! P4-T049 acceptance: the exact weighted FP sum against a naive `f64` sum, TPC-H Q1 shape
//! (65,536 rows into 4 groups, prices in `[900, 105_000)`), plus the 1,024-group case.

#![expect(
    clippy::arithmetic_side_effects,
    clippy::unwrap_used,
    missing_docs,
    reason = "bench harness"
)]

use arrow_array::Float64Array;
use criterion::{Criterion, criterion_group, criterion_main};
use krishiv_kernels::float_sum::{CompensatedSum, ExactSum, fold_grouped};
use krishiv_types::batch::Weights;
use std::hint::black_box;

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn data(rows: usize, groups: u32) -> (Vec<f64>, Vec<u32>) {
    let mut x: u64 = 0x9e37_79b9_7f4a_7c15;
    let mut values = Vec::with_capacity(rows);
    let mut keys = Vec::with_capacity(rows);
    for _ in 0..rows {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        #[expect(clippy::cast_precision_loss, reason = "bench data")]
        values.push(900.0 + (x % 10_410_000) as f64 / 100.0);
        keys.push(u32::try_from(x >> 40).unwrap_or(0) % groups);
    }
    (values, keys)
}

fn bench(c: &mut Criterion) {
    for groups in [4_u32, 1_024] {
        let (values, keys) = data(65_536, groups);
        let n = groups as usize;
        let mut g = c.benchmark_group(format!("float_sum/{groups}_groups"));
        g.bench_function("naive", |b| {
            b.iter(|| {
                let mut s = vec![0.0_f64; n];
                for (v, k) in values.iter().zip(&keys) {
                    s[*k as usize] += *v;
                }
                black_box(s)
            });
        });
        g.bench_function("compensated", |b| {
            b.iter(|| {
                let mut s = vec![CompensatedSum::new(); n];
                for (v, k) in values.iter().zip(&keys) {
                    s[*k as usize].add(*v, 1).unwrap();
                }
                black_box(s.iter().map(CompensatedSum::value).sum::<f64>())
            });
        });
        g.bench_function("exact", |b| {
            b.iter(|| {
                let mut s = vec![ExactSum::new(); n];
                for (v, k) in values.iter().zip(&keys) {
                    s[*k as usize].add(*v, 1).unwrap();
                }
                black_box(s.iter().map(ExactSum::value).sum::<f64>())
            });
        });
        let column = Float64Array::from(values.clone());
        g.bench_function("exact_fold", |b| {
            b.iter(|| {
                let mut s = vec![ExactSum::new(); n];
                fold_grouped(&mut s, &keys, &column, &Weights::Const(1)).unwrap();
                black_box(s.iter().map(ExactSum::value).sum::<f64>())
            });
        });
        g.finish();
    }
}

criterion_group!(benches, bench);
criterion_main!(benches);
