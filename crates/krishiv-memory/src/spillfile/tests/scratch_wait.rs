// SPDX-License-Identifier: Apache-2.0
//! A write refused spill scratch while other frame writes of its manager
//! hold the pools' floor waits for one to end (issue #1373), and only then.

use std::sync::atomic::AtomicBool;
use std::sync::mpsc;
use std::thread;
use std::time::Instant;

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
        // Still waiting, so the cancel lands in the wait, not before it.
        let waited = !writing.is_finished();
        scope.cancel().unwrap();
        let written = writing.join().unwrap();
        assert!(waited, "the write waits for the floor: {written:?}");
        assert!(matches!(written, Err(SpillError::Cancelled)));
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

/// A query pool of `floor * 16` with a `floor` spill-scratch floor whose
/// ordinary memory a table already fills, and the writers' consumer.
fn pool_with(floor: usize, wait: Duration) -> (Arc<TreePool>, Arc<dyn MemoryPool>, ConsumerId) {
    let limit = floor * 16;
    let root = TreePool::new(&MemoryConfig {
        limit: Some(limit),
        quantum: 1,
        spill_scratch_reserve: floor,
        resident_guard: true,
        spill_wait_timeout: wait,
        ..MemoryConfig::default()
    });
    let query = root.child("query", None);
    let table = query.register("table", None);
    query.try_reserve(table, limit - floor).unwrap();
    let writer = query.register("writer", None);
    (root, query, writer)
}

/// `writers` real writers on spill-scratch reservations of `query` write
/// `batch` `rounds` times each; returns the writes refused.
fn contend(
    query: &Arc<dyn MemoryPool>,
    writer: ConsumerId,
    batch: &Batch,
    writers: usize,
    rounds: usize,
) -> usize {
    let (_dir, _manager, scope, _) = env(SpillCodec::Lz4);
    let refused = AtomicUsize::new(0);
    thread::scope(|s| {
        for _ in 0..writers {
            let r = Reservation::new(Arc::clone(query), writer).for_spill_scratch();
            let mut w = scope.writer(batch.schema(), r).unwrap();
            let refused = &refused;
            s.spawn(move || {
                for _ in 0..rounds {
                    match w.write(batch) {
                        Ok(()) => {}
                        Err(SpillError::Memory(_)) => {
                            refused.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => panic!("{e:?}"),
                    }
                }
            });
        }
    });
    refused.load(Ordering::Relaxed)
}

/// Frames that need more than half the floor: each end of a frame wakes
/// every waiter, one gets the floor and the others, asking while it has not
/// begun writing yet, still see it as a frame write and wait.
#[test]
fn many_writers_of_frames_above_half_the_floor_all_write() {
    let (_root, query, writer) = pool_with(FLOOR, Duration::from_secs(30));
    let b = int_batch(0, 8_000, Weights::Const(1));
    let (_dir, _manager, scope, _) = env(SpillCodec::Lz4);
    let one = scope
        .writer(schema_i64(), Reservation::new(Arc::clone(&query), writer))
        .unwrap()
        .write_bytes(&b);
    assert!(
        one > FLOOR / 2 && one <= FLOOR,
        "one writer needs {one} of {FLOOR}"
    );
    assert_eq!(contend(&query, writer, &b, 24, 100), 0);
    assert_eq!(query.reserved(), FLOOR * 15, "scratch is returned");
}

fn view_batch() -> Batch {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8View, true)]));
    let mut b = arrow_array::builder::StringViewBuilder::new().with_fixed_block_size(8 << 10);
    for i in 0..4_000 {
        b.append_value(format!("{i:0>100}"));
    }
    let column = b.finish();
    Batch::new(RecordBatch::try_new(schema, vec![Arc::new(column.slice(0, 2_000))]).unwrap())
}

/// A view frame's copy and scratch come in one grant: two writers never
/// each hold a copy and refuse each other's scratch, and a floor of just the
/// measured memory (`write_bytes`) is enough for all of them.
#[test]
fn view_writers_all_write_under_a_floor_of_one_or_two_writers() {
    let b = view_batch();
    let (_dir, _manager, scope, pool) = env(SpillCodec::Lz4);
    let one = scope
        .writer(b.schema(), pool.reservation())
        .unwrap()
        .write_bytes(&b);
    for floor in [one, one * 2] {
        let (_root, query, writer) = pool_with(floor, Duration::from_secs(30));
        assert_eq!(
            contend(&query, writer, &b, 8, 40),
            0,
            "floor {floor}, one writer {one}"
        );
        assert_eq!(query.reserved(), floor * 15, "scratch is returned");
    }
}

/// Frame writes of another query on the same manager keep the count up
/// and keep ending while this query's floor stays held by something that is
/// no frame write: the refusal comes back once `spillWaitTimeout` has
/// passed, not when the other query stops spilling.
#[test]
fn a_wait_kept_up_by_another_query_ends_at_the_spill_wait_timeout() {
    let wait = Duration::from_millis(300);
    let (_root, query, writer) = pool_with(FLOOR, wait);
    let (_dir, manager, scope, _) = env(SpillCodec::Lz4);
    let mut held = Reservation::new(Arc::clone(&query), writer).for_spill_scratch();
    held.try_grow(FLOOR).unwrap();
    // The other query: one frame write always in flight, others ending.
    manager.inner().frame_begin();
    let stop = AtomicBool::new(false);
    thread::scope(|s| {
        let (inner, stop) = (manager.inner(), &stop);
        s.spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                inner.frame_begin();
                thread::sleep(Duration::from_millis(2));
                inner.frame_end();
            }
        });
        let r = Reservation::new(Arc::clone(&query), writer).for_spill_scratch();
        let mut w = scope.writer(schema_i64(), r).unwrap();
        let started = Instant::now();
        let written = w.write(&batch());
        let took = started.elapsed();
        stop.store(true, Ordering::Relaxed);
        assert_eq!(
            class(&written.unwrap_err()),
            ErrorClass::UnableToAcquireMemory
        );
        assert!(
            took >= wait && took < Duration::from_secs(10),
            "bounded: {took:?}"
        );
    });
    manager.inner().frame_end();
    held.shrink(FLOOR);
}

/// A view batch is asked for by its measured memory, not by a bound on the
/// copy not made yet: a limit that holds exactly that still writes.
#[test]
fn a_limit_of_the_measured_memory_writes_a_view_batch() {
    let text: StringViewArray = (0..4000).map(|i| Some(format!("{i:0>64}"))).collect();
    let mut columns: Vec<(String, ArrayRef)> = vec![("s".into(), Arc::new(text.slice(0, 1000)))];
    for i in 0..8 {
        columns.push((format!("c{i}"), Arc::new(Int64Array::from(vec![i; 1000]))));
    }
    let record = RecordBatch::try_from_iter(columns).unwrap();
    let schema = record.schema();
    let batch = Batch::with_weights(record, Weights::Const(1)).unwrap();
    let (_dir, _manager, scope, pool) = env(SpillCodec::Lz4);
    let measured = scope
        .writer(Arc::clone(&schema), pool.reservation())
        .unwrap()
        .write_bytes(&batch);
    for (limit, fits) in [(measured, true), (measured - 1, false)] {
        let (_dir, _manager, scope, _) = env(SpillCodec::Lz4);
        let root = TreePool::new(&MemoryConfig {
            limit: Some(LIMIT),
            quantum: 1,
            ..MemoryConfig::default()
        });
        let id = root.register("writer", None);
        let pool: Arc<dyn MemoryPool> = Arc::clone(&root) as _;
        let mut w = scope
            .writer(
                Arc::clone(&schema),
                Reservation::new(pool, id).for_spill_scratch(),
            )
            .unwrap();
        // Another consumer leaves `limit` bytes beyond what the open writer
        // already holds.
        let filler = root.register("filler", None);
        let taken = LIMIT - root.reserved() - limit;
        root.try_reserve(filler, taken).unwrap();
        let written = w.write(&batch);
        assert_eq!(written.is_ok(), fits, "{limit}: {written:?}");
        drop(w);
        root.release(filler, taken);
        assert_eq!(root.reserved(), 0);
    }
}

/// An open writer with lent credit keeps the loan between frames and not
/// what a frame larger than it took from the floor: another writer's frame
/// fits while the first is still open. Without the cap it is refused.
#[test]
fn an_open_writer_returns_scratch_above_its_loan_after_each_frame() {
    let batch = batch();
    // What one frame of `batch` holds.
    let (_dir, _manager, scope, roomy) = env(SpillCodec::Lz4);
    let h = crate::ConsumerHandle::register(Arc::clone(&roomy.query), "op", None);
    let mut w = scope
        .writer(batch.schema(), h.reservation().releasing_to_credit())
        .unwrap();
    w.write(&batch).unwrap();
    let frame = h.credit();
    drop(w);
    let loan = frame / 8;
    for capped in [true, false] {
        // The floor funds one frame, not two.
        let (root, query, other) = pool_with(frame * 3 / 2, Duration::from_millis(50));
        let full = root.reserved();
        let h = crate::ConsumerHandle::register(Arc::clone(&query), "op", None);
        let mut lent = h.reservation().for_spill_scratch();
        lent.try_grow(loan).unwrap();
        lent.shrink_to_credit(loan);
        let scratch = h.reservation().for_spill_scratch();
        let scratch = if capped {
            scratch.releasing_to_credit_up_to(loan)
        } else {
            scratch.releasing_to_credit()
        };
        let mut open = scope.writer(batch.schema(), scratch).unwrap();
        open.write(&batch).unwrap();
        assert_eq!(h.credit(), if capped { loan } else { frame });
        let r = Reservation::new(Arc::clone(&query), other).for_spill_scratch();
        let mut second = scope.writer(batch.schema(), r).unwrap();
        assert_eq!(second.write(&batch).is_ok(), capped, "capped {capped}");
        drop((open, second));
        h.release_credit();
        assert_eq!(root.reserved(), full);
    }
}
