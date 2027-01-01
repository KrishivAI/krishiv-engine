// SPDX-License-Identifier: Apache-2.0
//! The cache's memory in the pool: reserved once for all queries, given back with the last, refused as a whole.

use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::StateCache;

const MIB: usize = 1 << 20;

fn pool(limit: usize) -> Arc<dyn MemoryPool> {
    TreePool::new(&MemoryConfig {
        limit: Some(limit),
        ..MemoryConfig::default()
    })
}

#[test]
fn queries_share_one_reservation_and_the_last_gives_it_back() {
    let pool = pool(1024 * MIB);
    let cache = StateCache::new(64 * MIB as u64, Some(Arc::clone(&pool)));
    assert_eq!(pool.reserved(), 0, "an unused cache holds nothing");
    let first = cache.claim().unwrap();
    let one = pool.reserved();
    assert!(one >= 64 * MIB);
    let second = cache.claim().unwrap();
    assert_eq!(pool.reserved(), one);
    drop(first);
    assert_eq!(pool.reserved(), one);
    drop(second);
    assert_eq!(pool.reserved(), 0);
    let again = cache.claim().unwrap();
    assert_eq!(pool.reserved(), one);
    drop(again);
}

#[test]
fn a_cache_the_pool_cannot_hold_is_refused_and_claims_nothing() {
    let pool = pool(32 * MIB);
    let cache = StateCache::new(64 * MIB as u64, Some(Arc::clone(&pool)));
    assert!(cache.claim().is_err());
    assert_eq!(pool.reserved(), 0);
    assert_eq!(cache.held.lock().unwrap().users, 0);
}

#[test]
fn a_small_memory_limit_makes_the_cache_smaller() {
    let config = Config::default();
    let small = StateCache::from_config(&config, pool(400 * MIB));
    assert_eq!(small.bytes(), 100 * MIB as u64);
    let large = StateCache::from_config(&config, pool(64 * 1024 * MIB));
    assert_eq!(large.bytes(), 256 * MIB as u64);
}
