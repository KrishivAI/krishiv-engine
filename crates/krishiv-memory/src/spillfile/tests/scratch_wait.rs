// SPDX-License-Identifier: Apache-2.0
//! A write refused spill scratch while other frame writes of its manager
//! hold the pools' floor waits for one to end (issue #1373), and only then.

use std::sync::mpsc;
use std::thread;

use super::*;

const KIB: usize = 1 << 10;
const LIMIT: usize = 8 << 20;
const FLOOR: usize = 512 * KIB;

/// A query pool of [`LIMIT`] with a [`FLOOR`] spill-scratch floor whose
/// ordinary memory a table already fills, and the writer's consumer.
struct Full {
    root: Arc<TreePool>,
    query: Arc<dyn MemoryPool>,
    table: ConsumerId,
    writer: ConsumerId,
}

impl Full {
    fn new() -> Self {
        let root = TreePool::new(&MemoryConfig {
            limit: Some(LIMIT),
            quantum: 1,
            spill_scratch_reserve: FLOOR,
            resident_guard: true,
            ..MemoryConfig::default()
        });
        let query = root.child("query", None);
        let table = query.register("table", None);
        let writer = query.register("writer", None);
        query.try_reserve(table, LIMIT - FLOOR).unwrap();
        Self {
            root,
            query,
            table,
            writer,
        }
    }

    fn scratch(&self) -> Reservation {
        Reservation::new(Arc::clone(&self.query), self.writer).for_spill_scratch()
    }
}

fn batch() -> Batch {
    int_batch(0, 1000, Weights::Column(Int64Array::from(vec![1; 1000])))
}

#[test]
fn a_write_waits_for_a_frame_holding_the_floor_then_writes() {
    let (_dir, manager, scope, _) = env(SpillCodec::Lz4);
    let full = Full::new();
    // Another frame write holds the whole floor.
    let mut other = full.scratch();
    other.try_grow(FLOOR).unwrap();
    manager.inner().frame_begin();
    let (go, wait) = mpsc::channel::<()>();
    let mut w = scope.writer(schema_i64(), full.scratch()).unwrap();
    thread::scope(|s| {
        let inner = manager.inner();
        s.spawn(move || {
            wait.recv().unwrap();
            other.shrink(FLOOR);
            inner.frame_end();
        });
        let writing = s.spawn(|| w.write(&batch()));
        thread::sleep(Duration::from_millis(100));
        let waited = !writing.is_finished();
        // Sent before any assertion, so a failure never leaves the holder waiting.
        go.send(()).unwrap();
        let written = writing.join().unwrap();
        assert!(waited, "the write waits for the floor: {written:?}");
        written.unwrap();
    });
    assert_eq!((w.num_batches(), w.num_rows()), (1, 1000));
    assert_eq!(full.root.reserved(), LIMIT - FLOOR, "scratch is returned");
    drop(w);
    full.query.release(full.table, LIMIT - FLOOR);
    assert_eq!(full.root.reserved(), 0);
}

#[test]
fn without_a_frame_in_flight_the_refusal_stands() {
    let (_dir, _manager, scope, _) = env(SpillCodec::Lz4);
    let full = Full::new();
    // Held by something that is not a frame write: nothing will give it back.
    let mut other = full.scratch();
    other.try_grow(FLOOR).unwrap();
    let mut w = scope.writer(schema_i64(), full.scratch()).unwrap();
    let err = w.write(&batch()).unwrap_err();
    assert_eq!(class(&err), ErrorClass::UnableToAcquireMemory);
    // An ordinary reservation never waits, frame in flight or not.
    let (_dir, manager, scope, _) = env(SpillCodec::Lz4);
    manager.inner().frame_begin();
    let plain = Reservation::new(Arc::clone(&full.query), full.writer);
    let mut w = scope.writer(schema_i64(), plain).unwrap();
    let err = w.write(&batch()).unwrap_err();
    assert_eq!(class(&err), ErrorClass::UnableToAcquireMemory);
    manager.inner().frame_end();
    other.shrink(FLOOR);
}

#[test]
fn a_cancel_ends_the_wait() {
    let (_dir, manager, scope, _) = env(SpillCodec::Lz4);
    let full = Full::new();
    let mut other = full.scratch();
    other.try_grow(FLOOR).unwrap();
    manager.inner().frame_begin();
    let mut w = scope.writer(schema_i64(), full.scratch()).unwrap();
    thread::scope(|s| {
        let writing = s.spawn(|| w.write(&batch()));
        thread::sleep(Duration::from_millis(100));
        scope.cancel().unwrap();
        assert!(matches!(
            writing.join().unwrap(),
            Err(SpillError::Cancelled)
        ));
    });
    manager.inner().frame_end();
    other.shrink(FLOOR);
}

/// Writers refused while nothing that is a frame write holds the floor
/// fail at once, however many there are: a refused try is no frame write,
/// so they never keep each other waiting or retrying.
#[test]
fn refused_writers_do_not_keep_each_other_retrying() {
    let (_dir, _manager, scope, _) = env(SpillCodec::Lz4);
    let full = Full::new();
    let mut other = full.scratch();
    other.try_grow(FLOOR).unwrap();
    let started = std::time::Instant::now();
    thread::scope(|s| {
        let writers: Vec<_> = (0..8)
            .map(|_| {
                let mut w = scope.writer(schema_i64(), full.scratch()).unwrap();
                s.spawn(move || {
                    let b = batch();
                    (0..50).map(|_| w.write(&b)).collect::<Vec<_>>()
                })
            })
            .collect();
        for h in writers {
            for r in h.join().unwrap() {
                assert_eq!(class(&r.unwrap_err()), ErrorClass::UnableToAcquireMemory);
            }
        }
    });
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "refusals return at once: {:?}",
        started.elapsed()
    );
    other.shrink(FLOOR);
}
