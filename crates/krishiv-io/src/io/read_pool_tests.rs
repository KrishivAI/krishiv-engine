// SPDX-License-Identifier: Apache-2.0
//! Tests of the read-buffer pool: fit, cap, give-back, memory and pressure.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};

use super::{CONSUMER, GiveUp, ReadBufferPool, ReadPoolCounters};
use krishiv_memory::Spillable;

const KB: usize = 1 << 10;

fn pool(cap: usize, floor: usize) -> (Arc<ReadBufferPool>, Arc<ReadPoolCounters>) {
    let counters = Arc::new(ReadPoolCounters::default());
    (
        ReadBufferPool::new(cap, floor, None, vec![Arc::clone(&counters)]),
        counters,
    )
}

fn accounted(
    cap: usize,
    limit: usize,
) -> (
    Arc<ReadBufferPool>,
    Arc<dyn MemoryPool>,
    Arc<ReadPoolCounters>,
) {
    let root = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        // Byte-exact reservations, so the tests can name them.
        quantum: 1,
        spill_scratch_reserve: 0,
        ..MemoryConfig::default()
    });
    let query = root.child("q", None);
    let counters = Arc::new(ReadPoolCounters::default());
    let p = ReadBufferPool::new(
        cap,
        KB,
        Some(Arc::clone(&query)),
        vec![Arc::clone(&counters)],
    );
    (p, query, counters)
}

/// A finished read of `len` bytes, every byte `fill`.
fn read(p: &Arc<ReadBufferPool>, len: usize, fill: u8) -> bytes::Bytes {
    let mut t = p.take(len).expect("at or over the floor");
    let buf = t.buf();
    buf.clear();
    buf.resize(len, fill);
    t.freeze()
}

fn n(c: &std::sync::atomic::AtomicU64) -> u64 {
    c.load(Ordering::Relaxed)
}

#[test]
fn a_read_under_the_floor_never_touches_the_pool() {
    let (p, c) = pool(64 * KB, 4 * KB);
    assert!(p.take(4 * KB - 1).is_none());
    assert!(p.take(0).is_none());
    assert_eq!(n(&c.reads), 0);
    assert!(p.take(4 * KB).is_some());
    assert_eq!(n(&c.reads), 1);
    // A floor of zero still pools no empty read.
    let (p, _) = pool(64 * KB, 0);
    assert!(p.take(0).is_none());
}

#[test]
fn a_kept_buffer_serves_the_next_read_it_fits() {
    let (p, c) = pool(64 * KB, KB);
    let first = read(&p, 8 * KB, 1);
    let at = first.as_ptr();
    drop(first);
    assert_eq!(p.kept_bytes(), 8 * KB);
    // Reuse is by capacity, not by equal size: a shorter read takes the same memory.
    let mut t = p.take(6 * KB).unwrap();
    assert_eq!(t.buf().as_ptr(), at);
    assert_eq!(t.buf().capacity(), 8 * KB);
    assert_eq!(
        t.buf().len(),
        8 * KB,
        "a kept buffer comes with the bytes of its last read"
    );
    assert_eq!(p.kept_bytes(), 0);
    assert_eq!(
        (n(&c.reads), n(&c.reused), n(&c.reused_bytes)),
        (2, 1, 6 * KB as u64)
    );
}

#[test]
fn a_buffer_more_than_twice_the_request_or_too_short_is_not_taken() {
    let (p, c) = pool(64 * KB, KB);
    drop(read(&p, 8 * KB, 1));
    // Exactly half fits; one byte less does not; neither does a longer read.
    let mut small = p.take(4 * KB - 1).unwrap();
    assert!(small.buf().is_empty());
    let mut long = p.take(8 * KB + 1).unwrap();
    assert!(long.buf().is_empty());
    assert_eq!(n(&c.reused), 0);
    assert_eq!(p.kept_bytes(), 8 * KB);
    let mut half = p.take(4 * KB).unwrap();
    assert_eq!(half.buf().capacity(), 8 * KB);
    assert_eq!(n(&c.reused), 1);
}

#[test]
fn the_smallest_buffer_that_fits_is_taken() {
    let (p, _) = pool(64 * KB, KB);
    let (a, b, c) = (
        read(&p, 12 * KB, 1),
        read(&p, 8 * KB, 2),
        read(&p, 10 * KB, 3),
    );
    drop((a, b, c));
    assert_eq!(p.kept_bytes(), 30 * KB);
    assert_eq!(p.take(9 * KB).unwrap().buf().capacity(), 10 * KB);
    // Two buffers of one capacity are both kept.
    let (p, _) = pool(64 * KB, KB);
    drop((read(&p, 5 * KB, 1), read(&p, 5 * KB, 2)));
    let mut x = p.take(5 * KB).unwrap();
    let mut y = p.take(5 * KB).unwrap();
    assert_eq!((x.buf().capacity(), y.buf().capacity()), (5 * KB, 5 * KB));
    assert_ne!(x.buf().as_ptr(), y.buf().as_ptr());
}

#[test]
fn free_buffers_stay_under_the_cap() {
    let (p, c) = pool(16 * KB, KB);
    let (a, b, big) = (
        read(&p, 8 * KB, 1),
        read(&p, 8 * KB, 2),
        read(&p, 17 * KB, 3),
    );
    let third = read(&p, 4 * KB, 4);
    drop((a, b));
    assert_eq!(p.kept_bytes(), 16 * KB);
    // The cap is full: the next buffer is freed. One larger than the cap is never kept.
    drop(third);
    drop(big);
    assert_eq!(p.kept_bytes(), 16 * KB);
    assert_eq!(n(&c.returned), 4, "kept or freed, every buffer came back");
}

#[test]
fn a_buffer_comes_back_only_when_its_last_slice_is_dropped() {
    let (p, c) = pool(64 * KB, KB);
    let whole = read(&p, 8 * KB, 7);
    let slice = whole.slice(100..200);
    let clone = whole.clone();
    drop(whole);
    drop(clone);
    assert_eq!(p.kept_bytes(), 0, "a slice can still read the buffer");
    // A read meanwhile gets other memory, and the slice keeps its bytes.
    let other = read(&p, 8 * KB, 9);
    assert_ne!(other.as_ptr(), slice.as_ptr().wrapping_sub(100));
    assert!(slice.iter().all(|b| *b == 7));
    assert_eq!(n(&c.returned), 0);
    drop(slice);
    assert_eq!(p.kept_bytes(), 8 * KB);
    assert_eq!(n(&c.returned), 1);
}

#[test]
fn a_buffer_whose_read_failed_is_freed_not_kept() {
    let (p, c) = pool(64 * KB, KB);
    let mut t = p.take(8 * KB).unwrap();
    t.buf().extend_from_slice(&[1, 2, 3]);
    drop(t);
    assert_eq!(p.kept_bytes(), 0);
    assert_eq!((n(&c.returned), n(&c.failed), n(&c.outlived)), (0, 1, 0));
    assert_eq!(c.in_use(), 0);
}

#[test]
fn every_read_ends_as_returned_failed_or_outlived() {
    let (p, c) = pool(64 * KB, KB);
    let (a, b, kept) = (
        read(&p, 8 * KB, 1),
        read(&p, 8 * KB, 2),
        read(&p, 4 * KB, 3),
    );
    let failed = p.take(2 * KB).unwrap();
    assert_eq!((n(&c.reads), c.in_use()), (4, 4));
    drop(a);
    assert_eq!((n(&c.returned), c.in_use()), (1, 3));
    drop(failed);
    assert_eq!((n(&c.failed), c.in_use()), (1, 2));
    // A slice does not end the buffer.
    let slice = b.slice(1..3);
    drop(b);
    assert_eq!(c.in_use(), 2);
    drop(slice);
    assert_eq!((n(&c.returned), c.in_use()), (2, 1));
    // The pool goes first: the last buffer counts where it is dropped.
    drop(p);
    assert_eq!((n(&c.outlived), c.in_use()), (0, 1));
    assert!(kept.iter().all(|x| *x == 3));
    drop(kept);
    assert_eq!(
        (n(&c.reads), n(&c.returned), n(&c.failed), n(&c.outlived)),
        (4, 2, 1, 1)
    );
    assert_eq!(c.in_use(), 0);
}

#[test]
fn a_full_pool_frees_a_returned_buffer_without_reserving_it() {
    // The cap has room for one kept buffer and no more. The memory limit has room for
    // many, so a reservation made for the second buffer and released again would be granted
    // and would show in the peak.
    let (p, query, c) = accounted(10 * KB, 1 << 20);
    let (a, b) = (read(&p, 8 * KB, 1), read(&p, 8 * KB, 2));
    drop(a);
    drop(b);
    assert_eq!((p.kept_bytes(), query.reserved()), (8 * KB, 8 * KB));
    assert_eq!(
        query.peak_reserved(),
        8 * KB,
        "the second buffer was never reserved"
    );
    assert_eq!((n(&c.returned), c.in_use()), (2, 0));
    // A reused buffer that comes back to a pool filled meanwhile gives up its spare room.
    let reused = read(&p, 5 * KB, 3);
    drop(read(&p, 8 * KB, 4));
    assert_eq!(query.reserved(), 3 * KB + 8 * KB);
    drop(reused);
    assert_eq!((p.kept_bytes(), query.reserved()), (8 * KB, 8 * KB));
    assert_eq!(
        query.peak_reserved(),
        3 * KB + 8 * KB,
        "nor the reused one's 5 KB"
    );
}

/// The path production takes: another consumer of the query needs memory, the arbitrator
/// asks the pool's registered hook, and the kept buffers go.
#[tokio::test]
async fn another_consumers_reservation_frees_the_kept_buffers() {
    let (p, query, _) = accounted(64 * KB, 32 * KB);
    let held = read(&p, 2 * KB, 9);
    drop((read(&p, 16 * KB, 1), read(&p, 8 * KB, 2)));
    assert_eq!((p.kept_bytes(), query.reserved()), (24 * KB, 24 * KB));
    let other = query.register("other", None);
    assert!(
        query.try_reserve(other, 20 * KB).is_err(),
        "the fast path frees nothing"
    );
    query.reserve(other, 20 * KB).await.unwrap();
    assert_eq!(p.kept_bytes(), 8 * KB, "the largest buffer went, no more");
    assert_eq!(query.reserved(), 28 * KB);
    query.reserve(other, 12 * KB).await.unwrap();
    assert_eq!((p.kept_bytes(), query.reserved()), (0, 32 * KB));
    assert!(held.iter().all(|b| *b == 9));
    query.release(other, 32 * KB);
    query.unregister(other);
}

#[test]
fn buffers_outlive_their_pool() {
    let (p, query, _) = accounted(64 * KB, 1 << 20);
    drop(read(&p, 8 * KB, 1));
    let reused = read(&p, 6 * KB, 5);
    let fresh = read(&p, 20 * KB, 6);
    assert_eq!(query.reserved(), 2 * KB, "the reused buffer's spare room");
    drop(p);
    assert_eq!(
        query.reserved(),
        0,
        "a dropped pool returns what it reserved"
    );
    assert!(reused.iter().all(|b| *b == 5));
    assert_eq!((reused.len(), fresh.len()), (6 * KB, 20 * KB));
    drop((reused, fresh));
    assert_eq!(query.reserved(), 0);
}

#[test]
fn kept_buffers_are_reserved_and_a_reader_takes_over_its_bytes() {
    let (p, query, _) = accounted(64 * KB, 1 << 20);
    let a = read(&p, 8 * KB, 1);
    assert_eq!(
        query.reserved(),
        0,
        "a buffer in use is its reader's to reserve"
    );
    drop(a);
    assert_eq!(query.reserved(), 8 * KB);
    let b = read(&p, 5 * KB, 2);
    assert_eq!(query.reserved(), 3 * KB, "only the room beyond the request");
    drop(b);
    assert_eq!(query.reserved(), 8 * KB);
    // A failed read gives the spare room back too.
    drop(p.take(5 * KB).unwrap());
    assert_eq!(query.reserved(), 0);
    assert_eq!(p.kept_bytes(), 0);
}

#[test]
fn a_refused_reservation_frees_the_buffer() {
    let (p, query, c) = accounted(64 * KB, 10 * KB);
    let (a, b) = (read(&p, 8 * KB, 1), read(&p, 8 * KB, 2));
    drop(a);
    assert_eq!(p.kept_bytes(), 8 * KB);
    drop(b);
    assert_eq!(
        p.kept_bytes(),
        8 * KB,
        "the pool had no room for the second"
    );
    assert_eq!(query.reserved(), 8 * KB);
    assert_eq!(n(&c.returned), 2);
    // The same for a reused buffer that cannot reserve its bytes again: its spare room goes.
    let reused = read(&p, 5 * KB, 3);
    let other = query.register("other", None);
    query.try_reserve(other, 6 * KB).unwrap();
    drop(reused);
    assert_eq!(p.kept_bytes(), 0);
    assert_eq!(query.reserved(), 6 * KB);
    query.unregister(other);
}

#[test]
fn kept_buffers_are_given_up_under_pressure_largest_first() {
    let (p, query, _) = accounted(64 * KB, 1 << 20);
    let (a, b, c) = (
        read(&p, 4 * KB, 1),
        read(&p, 16 * KB, 2),
        read(&p, 8 * KB, 3),
    );
    let held = read(&p, 2 * KB, 4);
    drop((a, b, c));
    let hook = GiveUp(Arc::downgrade(&p));
    assert_eq!(hook.spillable_bytes(), 28 * KB);
    assert!(hook.idle() && hook.spill_requested().is_none());
    assert_eq!(hook.request_spill(17 * KB).try_get(), Some(24 * KB));
    assert_eq!((p.kept_bytes(), query.reserved()), (4 * KB, 4 * KB));
    assert_eq!(p.take(4 * KB).unwrap().buf().capacity(), 4 * KB);
    // More than there is: everything free goes, buffers in use are not touched.
    drop(read(&p, 4 * KB, 5));
    assert_eq!(hook.request_spill(usize::MAX).try_get(), Some(4 * KB));
    assert_eq!(hook.request_spill(1).try_get(), Some(0));
    assert_eq!((p.kept_bytes(), query.reserved()), (0, 0));
    assert!(held.iter().all(|b| *b == 4));
    // A hook that outlives its pool has nothing to give.
    drop(p);
    assert_eq!(hook.spillable_bytes(), 0);
    assert_eq!(hook.request_spill(KB).try_get(), Some(0));
}

#[test]
fn the_pool_is_a_consumer_of_the_query_under_its_own_name() {
    let (p, query, _) = accounted(64 * KB, 1 << 20);
    drop(read(&p, 8 * KB, 1));
    let mine = |q: &Arc<dyn MemoryPool>| {
        q.snapshot()
            .entries
            .into_iter()
            .filter(|e| e.is_consumer && e.path.ends_with(CONSUMER))
            .map(|e| (e.reserved, e.spillable))
            .collect::<Vec<_>>()
    };
    assert_eq!(mine(&query), [(8 * KB, true)]);
    assert!(format!("{p:?}").contains("kept: 8192"));
    drop(p);
    assert!(mine(&query).is_empty());
}
