// SPDX-License-Identifier: Apache-2.0
//! `krishiv_alloc::pool_limit` repeats `krishiv_memory::fitted_limit` (the
//! allocator's constructor cannot call `krishiv-memory`, which is above it):
//! for a sweep of container limits and given limits the two agree, so the
//! allocator picks mimalloc's options from the limit the pool will have
//! (#1346 review).

const MIB: u64 = 1 << 20;
const GIB: u64 = 1 << 30;

#[test]
fn the_allocator_and_the_pool_fit_a_limit_the_same_way() {
    let mut effectives: Vec<u64> = (1..=64).map(|g| g * GIB).collect();
    // Around the generous line and the 80% crossover, in 16 MiB steps.
    effectives.extend((0..=192).map(|i| 3 * GIB + i * 16 * MIB));
    effectives.extend([GIB / 2, 2 * GIB + 1, 4 * GIB / 8 * 9 + 448 * MIB]);
    for &e in &effectives {
        let mut limits: Vec<u64> = (1..=40).map(|i| e / 32 * i).collect();
        limits.extend([
            1,
            4 * GIB - 1,
            4 * GIB,
            4 * GIB + 1,
            e - 1,
            e,
            e + 1,
            u64::MAX / 2,
        ]);
        for &l in &limits {
            let pool = krishiv_memory::fitted_limit(usize::try_from(l).unwrap(), Some(e)) as u64;
            assert_eq!(
                krishiv_alloc::pool_limit(l, e),
                pool,
                "limit {l}, effective {e}"
            );
        }
    }
}
