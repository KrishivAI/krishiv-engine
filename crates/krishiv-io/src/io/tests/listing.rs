// SPDX-License-Identifier: Apache-2.0
//! Listings are counted in the query's memory.

use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, SpillSignal, Spillable, TreePool};

use super::*;

/// What a finished listing is charged: room for `slots` entries and the strings they own.
fn charge<'a>(listed: impl IntoIterator<Item = &'a ObjectMeta>, slots: usize) -> usize {
    let text: usize = listed
        .into_iter()
        .map(|m| {
            m.location.as_ref().len()
                + m.e_tag.as_ref().map_or(0, String::capacity)
                + m.version.as_ref().map_or(0, String::capacity)
        })
        .sum();
    entries(slots) + text
}

/// The bytes the entries themselves take, at least.
fn entries(n: usize) -> usize {
    n * std::mem::size_of::<ObjectMeta>()
}

async fn files(s: &Setup, n: usize) {
    for i in 0..n {
        put(s, &format!("d/part-{i:05}"), 1).await;
    }
}

fn pool(limit: usize) -> Arc<TreePool> {
    TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 1 << 10,
        ..MemoryConfig::default()
    })
}

#[test]
fn a_listing_is_reserved_until_it_is_dropped() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        files(&s, 1000).await;
        // A quantum of one byte, so the pool reports exactly what is reserved.
        let root = TreePool::new(&MemoryConfig {
            quantum: 1,
            ..MemoryConfig::default()
        });
        let query = root.child("q", None);
        let io = s.io.clone().with_memory(Arc::clone(&query));
        let dir = Path::from("d");
        let listed = io.list(&s.id, &dir).await.unwrap();
        assert_eq!(listed.len(), 1000);
        // The list grows from 16 by doubling.
        let exact = charge(listed.iter(), 1024);
        assert_eq!(query.reserved(), exact);
        // An iterator over it keeps the memory, also once some entries are taken.
        let mut rest = listed.into_iter();
        assert!(rest.next().is_some());
        assert_eq!(rest.len(), 999);
        assert_eq!(query.reserved(), exact);
        drop(rest);
        assert_eq!(query.reserved(), 0);
        let from = io.list_from(&s.id, &dir, &Path::from("d/part-00500")).await;
        let from = from.unwrap();
        assert_eq!(from.len(), 499);
        assert_eq!(query.reserved(), charge(from.iter(), 512));
        drop(from);
        let found = io.list_directory(&s.id, &dir).await.unwrap().unwrap();
        assert!(query.reserved() >= entries(1000));
        drop(found);
        assert_eq!(query.reserved(), 0);
    });
}

#[test]
fn a_listing_larger_than_the_pool_fails_with_a_memory_error() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        files(&s, 1000).await;
        let root = pool(32 << 10);
        let query = root.child("q", None);
        let io = s.io.clone().with_memory(Arc::clone(&query));
        let e = io.list(&s.id, &Path::from("d")).await.unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
        assert_eq!(query.reserved(), 0);
        // It is no failure of the store, so nothing is asked again.
        assert_eq!(s.fault.stats().lists, 1);
        // Without a pool it lists as before.
        let listed = s.io.list(&s.id, &Path::from("d")).await.unwrap();
        assert_eq!(listed.len(), 1000);
    });
}

#[test]
fn a_listing_started_again_is_counted_once() {
    rt().block_on(async {
        let s = setup(IoConfig::default());
        files(&s, 100).await;
        let query = TreePool::new(&MemoryConfig::default()).child("q", None);
        let io = s.io.clone().with_memory(Arc::clone(&query));
        let dir = Path::from("d");
        let once = io.list(&s.id, &dir).await.unwrap();
        let bytes = query.reserved();
        drop(once);
        s.fault.fail_next_lists(1);
        let again = io.list(&s.id, &dir).await.unwrap();
        assert_eq!(again.len(), 100);
        assert_eq!(count(&io.counters().retries), 1);
        assert_eq!(query.reserved(), bytes);
    });
}

/// Another part of the query must write to the store to free its memory. With one request
/// allowed at a time, a listing that kept its permit while it waits would block that write.
#[test]
fn a_listing_waiting_for_memory_gives_its_request_back() {
    rt().block_on(async {
        let s = setup(IoConfig {
            max_concurrent_requests: 1,
            ..IoConfig::default()
        });
        files(&s, 1000).await;
        let spilled = put(&s, "spill", 10).await;
        let root = pool(4 * entries(1000));
        let query = root.child("q", None);
        let io = s.io.clone().with_memory(Arc::clone(&query));
        let signal = Arc::new(SpillSignal::new());
        let id = query.register("sort", Some(Arc::clone(&signal) as Arc<dyn Spillable>));
        let mut held = Reservation::new(Arc::clone(&query), id);
        // All the pool lends but 8 KiB, which is less than the listing needs.
        while held.try_grow(1 << 10).is_ok() {}
        held.shrink(8 << 10);
        assert!(held.size() > entries(1000));
        signal.set_spillable_bytes(held.size());
        let spill = async {
            let service = loop {
                if let Some(service) = signal.begin() {
                    break service;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            s.io.get_ranges(&spilled, &[0..10]).await.unwrap();
            let freed = held.size();
            held.shrink(freed);
            signal.set_spillable_bytes(0);
            service.complete(freed);
        };
        let dir = Path::from("d");
        let (listed, ()) = tokio::time::timeout(
            Duration::from_secs(5),
            futures::future::join(io.list(&s.id, &dir), spill),
        )
        .await
        .expect("the listing and the spill both finish");
        assert_eq!(listed.unwrap().len(), 1000);
        // The listing went on where it was.
        assert_eq!(s.fault.stats().lists, 1);
        assert_eq!(count(&io.counters().retries), 0);
    });
}
