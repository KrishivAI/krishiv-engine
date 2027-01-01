// SPDX-License-Identifier: Apache-2.0
//! The scan gate with Parquet streams: shares, admission, over-commit and
//! revocation.

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use krishiv_memory::{MemoryConfig, MemoryPool, Reservation, TreePool};
use object_store::ObjectStore;
use object_store::memory::InMemory;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::WriterProperties;

use super::{ScanGate, ScanShare, ScanTurn};
use crate::parquet::ParquetFormat;
use crate::{
    ByteRange, FileFormat, FileRef, FormatOptions, IoConfig, IoContext, IoScheduler, MetadataNeeds,
    ScanOptions, ScanRequest, ScanStream, StoreId,
};

const STORE: &str = "memory://gate";

struct Env {
    rt: tokio::runtime::Runtime,
    io: IoContext,
    store: Arc<InMemory>,
}

impl Env {
    fn new() -> Self {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        let store = Arc::new(InMemory::new());
        let sched = IoScheduler::new(IoConfig::default());
        sched.register_store(
            StoreId::new(STORE),
            Arc::clone(&store) as Arc<dyn ObjectStore>,
        );
        Self {
            rt,
            io: sched.context(),
            store,
        }
    }

    /// `k` = 0..rows in row groups of `rg_rows`, stored as `name`; with
    /// the file's row groups' expected shares (module docs of `scan_gate`).
    fn file(&self, name: &str, rows: i32, rg_rows: usize) -> (FileRef, Vec<usize>) {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int32Array::from_iter_values(0..rows))],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rg_rows))
            .build();
        let mut bytes = Vec::new();
        let mut w = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&bytes::Bytes::from(bytes.clone()))
            .unwrap();
        let shares = meta
            .row_groups()
            .iter()
            .map(|rg| {
                let c = rg.column(0);
                let n = |v: i64| usize::try_from(v).unwrap();
                let rows = n(rg.num_rows());
                let unc = n(c.uncompressed_size());
                n(c.compressed_size()) + unc.min(1 << 20) + unc / rows * rows.min(4096)
            })
            .collect();
        let file = self.rt.block_on(async {
            let path = Path::from(name);
            object_store::ObjectStoreExt::put(self.store.as_ref(), &path, bytes.into())
                .await
                .unwrap();
            let meta = object_store::ObjectStoreExt::head(self.store.as_ref(), &path)
                .await
                .unwrap();
            FileRef::from_meta(StoreId::new(STORE), &meta)
        });
        (file, shares)
    }

    fn request(&self, file: &FileRef) -> ScanRequest {
        let meta = self
            .rt
            .block_on(self.io.read_metadata(
                &ParquetFormat,
                file,
                MetadataNeeds::default(),
                &options(),
            ))
            .unwrap();
        ScanRequest::all(meta.schema())
    }

    /// A stream over the whole `file` without prefetch, sharing `gate`.
    async fn stream(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        pool: &Arc<dyn MemoryPool>,
        gate: &Arc<ScanGate>,
    ) -> ScanStream {
        self.stream_with(file, req, pool, gate, 0).await
    }

    /// As [`Self::stream`], prefetching up to `prefetch_bytes`.
    async fn stream_with(
        &self,
        file: &FileRef,
        req: &ScanRequest,
        pool: &Arc<dyn MemoryPool>,
        gate: &Arc<ScanGate>,
        prefetch_bytes: u64,
    ) -> ScanStream {
        let id = pool.register("FileScan", None);
        ScanStream::open(
            &self.io,
            &ParquetFormat,
            file.clone(),
            ByteRange::whole(file.size),
            req,
            &options(),
            Reservation::new(Arc::clone(pool), id),
            ScanOptions {
                prefetch_bytes,
                ..ScanOptions::default()
            },
        )
        .await
        .unwrap()
        .with_gate(Arc::clone(gate))
    }
}

fn options() -> FormatOptions {
    ParquetFormat
        .options()
        .parse(
            &std::collections::BTreeMap::new(),
            &krishiv_common::config::Config::new(),
        )
        .unwrap()
        .0
}

/// A query pool under a root with `limit`: exact grants, no scratch floor.
fn query_pool(limit: Option<usize>) -> (Arc<TreePool>, Arc<dyn MemoryPool>) {
    let root = TreePool::new(&MemoryConfig {
        limit,
        quantum: 1,
        spill_scratch_reserve: 0,
        resident_guard: true,
        ..MemoryConfig::default()
    });
    let query = root.child("query", None);
    (root, query)
}

/// Lets spawned tasks run until they block.
async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

/// While a row group is decoded, the stream's share is its compressed
/// chunks, a page per column and one batch, reserved in the query's pool;
/// it is returned at the end. Row groups of different sizes check that each
/// is charged its own.
#[test]
fn a_units_working_set_is_the_streams_share_while_it_is_decoded() {
    let env = Env::new();
    let (file, shares) = env.file("ws.parquet", 10_000, 6_000);
    assert_ne!(shares[0], shares[1]);
    let req = env.request(&file);
    env.rt.block_on(async {
        let (_root, pool) = query_pool(None);
        let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
        let mut s = env.stream(&file, &req, &pool, &gate).await;
        let mut seen = Vec::new();
        while let Some(b) = s.next_batch().await.unwrap() {
            seen.push((b.num_rows(), gate.bytes(), gate.reserved(), s.reserved()));
        }
        assert_eq!(
            seen,
            vec![
                (4_096, shares[0], shares[0], 0),
                (1_904, shares[0], shares[0], 0),
                (4_000, shares[1], shares[1], 0),
            ]
        );
        assert_eq!(pool.peak_reserved(), shares[0].max(shares[1]));
        assert_eq!((gate.bytes(), gate.active(), pool.reserved()), (0, 0, 0));
        assert_eq!((gate.overcommitted(), s.overcommitted()), (0, 0));
    });
}

/// With room in the pool, a second stream still waits while its unit would
/// take the shares past the budget, and starts once the first stream's
/// share is returned.
#[test]
fn the_budget_makes_a_stream_wait_for_another_streams_unit() {
    let env = Env::new();
    let (file, shares) = env.file("budget.parquet", 10_000, 5_000);
    let req = env.request(&file);
    env.rt.block_on(async {
        let (_root, pool) = query_pool(None);
        let gate = Arc::new(ScanGate::new(&pool, shares[0] * 3 / 2));
        let mut a = env.stream(&file, &req, &pool, &gate).await;
        a.next_batch().await.unwrap().unwrap();
        assert_eq!((gate.active(), gate.bytes()), (1, shares[0]));
        // Granted at once: no wait, exactly (the fast path is not timed).
        assert_eq!(a.gate_wait_ns(), 0);
        let mut b = env.stream(&file, &req, &pool, &gate).await;
        assert_eq!(b.gate_wait_ns(), 0);
        let waiting = tokio::spawn(async move {
            let rows = b.next_batch().await.unwrap().unwrap().num_rows();
            (rows, b.gate_wait_ns())
        });
        settle().await;
        assert!(!waiting.is_finished(), "b waits for a's unit");
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        drop(a);
        let (rows, waited) = waiting.await.unwrap();
        assert_eq!(rows, 4_096);
        // The wait is reported (the scan's `decode_gate_wait_ns`).
        assert!(waited >= 1_000_000_000, "b waited {waited} ns");
        assert_eq!(gate.overcommitted(), 0);
    });
}

/// A parked share (its driver waits for an ordered result's turn) is passed
/// only by a stream whose turn is on, which a turn coming on wakes; a stream
/// whose turn is off waits for it as for any other share. A stream with no
/// share has nothing to park.
#[test]
fn a_parked_share_is_passed_only_by_the_stream_whose_turn_is_on() {
    let env = Env::new();
    let (file, shares) = env.file("parked.parquet", 10_000, 5_000);
    let req = env.request(&file);
    env.rt.block_on(async {
        let (_root, pool) = query_pool(None);
        let gate = Arc::new(ScanGate::new(&pool, shares[0] * 3 / 2));
        let mut a = env.stream(&file, &req, &pool, &gate).await;
        a.next_batch().await.unwrap().unwrap();
        a.park(true);
        let turn = Arc::new(ScanTurn::new());
        let mut b = env
            .stream(&file, &req, &pool, &gate)
            .await
            .with_turn(Some(Arc::clone(&turn)));
        // Unparking a stream that holds no share changes nothing.
        b.park(false);
        let waiting = tokio::spawn(async move {
            let rows = b.next_batch().await.unwrap().unwrap().num_rows();
            (rows, b)
        });
        settle().await;
        assert!(
            !waiting.is_finished(),
            "b's turn is off: it waits for a's parked unit"
        );
        turn.set(true);
        let (rows, b) = waiting.await.unwrap();
        assert_eq!(rows, 4_096);
        assert_eq!((gate.active(), gate.bytes()), (2, shares[0] * 2));
        // The pool had room: nothing over-committed.
        assert_eq!(gate.overcommitted(), 0);
        // A stream with no turn waits for both, parked or not.
        b.park(true);
        let mut c = env.stream(&file, &req, &pool, &gate).await;
        let third =
            tokio::spawn(async move { c.next_batch().await.unwrap().map(|x| x.num_rows()) });
        settle().await;
        assert!(!third.is_finished(), "c waits for a's and b's parked units");
        drop((a, b));
        assert_eq!(third.await.unwrap(), Some(4_096));
    });
}

/// Fable's chain (review of 99b75f33b): streams that each read a batch and
/// are then parked, as drivers waiting for their turn are. Without a turn
/// none passes a parked unit, so the gate holds one unit however many
/// streams wait; the stream whose turn is on adds one more, and the next
/// stream without a turn still waits.
#[test]
fn parked_streams_hold_one_unit_and_the_turn_one_more() {
    let env = Env::new();
    let (file, shares) = env.file("chain.parquet", 10_000, 5_000);
    let req = env.request(&file);
    env.rt.block_on(async {
        let unit = shares[0];
        let (_root, pool) = query_pool(Some(unit * 2));
        let gate = Arc::new(ScanGate::new(&pool, unit * 3 / 2));
        let mut a = env.stream(&file, &req, &pool, &gate).await;
        a.next_batch().await.unwrap().unwrap();
        a.park(true);
        let mut waiting = Vec::new();
        for _ in 0..15 {
            let mut s = env.stream(&file, &req, &pool, &gate).await;
            waiting.push(tokio::spawn(async move {
                s.next_batch().await.unwrap().unwrap();
                s.park(true);
                s
            }));
        }
        settle().await;
        assert!(
            waiting.iter().all(|t| !t.is_finished()),
            "no stream passes a parked unit"
        );
        assert_eq!(
            (gate.active(), gate.bytes(), gate.unreserved()),
            (1, unit, 0)
        );
        let turn = Arc::new(ScanTurn::new());
        let mut holder = env
            .stream(&file, &req, &pool, &gate)
            .await
            .with_turn(Some(Arc::clone(&turn)));
        turn.set(true);
        holder.next_batch().await.unwrap().unwrap();
        settle().await;
        assert_eq!((gate.active(), gate.bytes()), (2, unit * 2));
        assert!(
            gate.peak_unreserved() <= unit,
            "at most the turn's unit unreserved"
        );
        assert!(
            waiting.iter().all(|t| !t.is_finished()),
            "the others still wait"
        );
        drop((a, holder));
        for t in waiting {
            t.abort();
        }
    });
}

/// When the pool cannot fund a second unit, the stream waits for another
/// stream's share instead of failing, and nothing is over-committed.
#[test]
fn a_full_pool_makes_a_stream_wait_for_another_streams_unit() {
    let env = Env::new();
    let (file, shares) = env.file("full.parquet", 10_000, 5_000);
    let req = env.request(&file);
    env.rt.block_on(async {
        let limit = 16 << 20;
        let (_root, pool) = query_pool(Some(limit));
        let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
        let mut a = env.stream(&file, &req, &pool, &gate).await;
        a.next_batch().await.unwrap().unwrap();
        // Leave less than one more unit free.
        let mut filler = Reservation::new(Arc::clone(&pool), pool.register("filler", None));
        filler
            .try_grow(limit - pool.reserved() - shares[0] / 2)
            .unwrap();
        let mut b = env.stream(&file, &req, &pool, &gate).await;
        let waiting =
            tokio::spawn(async move { b.next_batch().await.unwrap().unwrap().num_rows() });
        settle().await;
        assert!(!waiting.is_finished(), "b waits for a's unit");
        assert_eq!(gate.active(), 1);
        drop(a);
        assert_eq!(waiting.await.unwrap(), 4_096);
        assert_eq!(gate.overcommitted(), 0);
    });
}

/// A stream with no other to wait for decodes its unit even when nothing
/// can be spilled for it, counting the bytes as over-committed: the scan
/// slows down to one unit at a time instead of failing the query.
#[test]
fn a_lone_stream_over_commits_instead_of_failing() {
    let env = Env::new();
    let (file, shares) = env.file("alone.parquet", 10_000, 10_000);
    let req = env.request(&file);
    env.rt.block_on(async {
        let limit = 1 << 20;
        let (_root, pool) = query_pool(Some(limit));
        let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
        let mut s = env.stream(&file, &req, &pool, &gate).await;
        let mut filler = Reservation::new(Arc::clone(&pool), pool.register("filler", None));
        filler.try_grow(limit - pool.reserved()).unwrap();
        let mut rows = 0;
        while let Some(b) = s.next_batch().await.unwrap() {
            rows += b.num_rows();
        }
        assert_eq!(rows, 10_000);
        assert_eq!(s.overcommitted(), gate.overcommitted());
        assert!(
            gate.overcommitted() >= shares[0] as u64,
            "{}",
            gate.overcommitted()
        );
        assert_eq!((gate.active(), gate.bytes()), (0, 0));
        assert_eq!(gate.unreserved(), 0, "returned when the unit ended");
        assert!(
            gate.peak_unreserved() >= shares[0],
            "{}",
            gate.peak_unreserved()
        );
        assert_eq!(pool.reserved(), limit);
    });
}

/// An operator that needs memory the scans' shares hold, with nothing it
/// could spill, gets it by revoking the shares: no abort, the shares count
/// as over-committed until their units end, and the stream reads on.
#[test]
fn the_arbitrator_revokes_shares_instead_of_aborting_the_query() {
    let env = Env::new();
    let (file, shares) = env.file("revoke.parquet", 10_000, 10_000);
    let req = env.request(&file);
    env.rt.block_on(async {
        let limit = 4 << 20;
        let (root, pool) = query_pool(Some(limit));
        let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
        let mut s = env.stream(&file, &req, &pool, &gate).await;
        s.next_batch().await.unwrap().unwrap();
        assert_eq!(gate.reserved(), shares[0]);
        let mut join = Reservation::new(Arc::clone(&pool), pool.register("join", None));
        join.grow(limit - shares[0] / 2).await.unwrap();
        assert_eq!(root.stats().aborts, 0);
        assert!(pool.check_aborted().is_ok());
        assert_eq!(gate.revoked(), shares[0] as u64);
        assert_eq!((gate.reserved(), gate.bytes()), (0, shares[0]));
        assert_eq!(
            (gate.unreserved(), gate.peak_unreserved()),
            (shares[0], shares[0])
        );
        let mut rows = 4_096;
        while let Some(b) = s.next_batch().await.unwrap() {
            rows += b.num_rows();
        }
        assert_eq!(rows, 10_000);
        assert_eq!((gate.active(), gate.bytes()), (0, 0));
        assert_eq!(
            s.overcommitted(),
            shares[0] as u64,
            "the revoked share counts as over-committed once, when its unit ends"
        );
        assert_eq!(
            (gate.unreserved(), gate.peak_unreserved()),
            (0, shares[0]),
            "the peak outlives the unit"
        );
        drop(join);
        drop(s);
        assert_eq!(pool.reserved(), 0, "everything returned");
    });
}

/// Frees its reservation at once when asked to spill.
struct FreesAtOnce(std::sync::Mutex<Option<Reservation>>);

impl krishiv_memory::Spillable for FreesAtOnce {
    fn spillable_bytes(&self) -> usize {
        self.0.lock().unwrap().as_ref().map_or(0, Reservation::size)
    }

    fn request_spill(&self, target: usize) -> krishiv_memory::SpillTicket {
        let mut held = self.0.lock().unwrap();
        let r = held.as_mut().unwrap();
        let freed = target.min(r.size());
        r.shrink(freed);
        krishiv_memory::SpillTicket::ready(freed)
    }

    fn spill_requested(&self) -> Option<usize> {
        None
    }
}

/// A full pool, all of it held by a consumer that `spill` describes.
fn full_pool(limit: usize, spill: &Arc<FreesAtOnce>) -> (Arc<TreePool>, Arc<dyn MemoryPool>) {
    let (root, pool) = query_pool(Some(limit));
    let id = pool.register(
        "sort",
        Some(Arc::clone(spill) as Arc<dyn krishiv_memory::Spillable>),
    );
    let mut r = Reservation::new(Arc::clone(&pool), id);
    r.try_grow(limit).unwrap();
    *spill.0.lock().unwrap() = Some(r);
    (root, pool)
}

/// A lone stream whose share the pool cannot grant at once has operators
/// spill for it, and reserves the share instead of over-committing.
#[test]
fn a_lone_stream_has_operators_spill_for_its_share() {
    let env = Env::new();
    env.rt.block_on(async {
        let sort = Arc::new(FreesAtOnce(std::sync::Mutex::new(None)));
        let (root, pool) = full_pool(1 << 20, &sort);
        let gate = ScanGate::new(&pool, usize::MAX);
        let id = gate.stream_id();
        assert_eq!(gate.acquire(id, 256 << 10, None).await.unwrap(), 0);
        assert_eq!((gate.reserved(), gate.overcommitted()), (256 << 10, 0));
        assert_eq!(root.stats().aborts, 0);
        gate.shrink(id, 0);
        assert_eq!((gate.active(), gate.reserved()), (0, 0));
    });
}

/// A stream whose request for a share is dropped while the pool arbitrates
/// (its driver was cancelled) withdraws its claim: the gate does not count
/// it as active, so other streams do not wait for it.
#[test]
fn a_cancelled_request_withdraws_its_claim() {
    let env = Env::new();
    env.rt.block_on(async {
        // A victim that never begins its spill: the request waits.
        let (_root, pool) = query_pool(Some(1 << 20));
        let owner = krishiv_memory::SpillOwner::new();
        let signal = owner.signal();
        let id = pool.register(
            "sort",
            Some(Arc::clone(&signal) as Arc<dyn krishiv_memory::Spillable>),
        );
        let mut held = Reservation::new(Arc::clone(&pool), id);
        held.try_grow(1 << 20).unwrap();
        signal.set_spillable_bytes(1 << 20);
        let gate = ScanGate::new(&pool, usize::MAX);
        let stream = gate.stream_id();
        let waited = tokio::time::timeout(
            std::time::Duration::from_millis(10),
            gate.acquire(stream, 256 << 10, None),
        )
        .await;
        assert!(waited.is_err(), "the request was still waiting");
        assert_eq!((gate.active(), gate.bytes()), (0, 0));
    });
}

/// Prefetch is charged to the query's pool and bounded by `krishiv.io.prefetchBytes` (P2-T086): a
/// scan of multi-megabyte row groups holds at most the budget beyond the working set of the unit
/// it decodes, however large the row groups are, and returns every byte at the end. (E08 saw 16-17
/// GB held by a wide scan before the budget.)
#[test]
fn prefetch_is_held_within_its_byte_budget() {
    let env = Env::new();
    // Three row groups of about 4 MB each.
    let (file, shares) = env.file("wide.parquet", 3_000_000, 1_000_000);
    let req = env.request(&file);
    let budget = 1_usize << 20;
    env.rt.block_on(async {
        let mut peaks = Vec::new();
        for prefetch in [0_u64, budget as u64, 256 << 20] {
            let (_root, pool) = query_pool(None);
            let gate = Arc::new(ScanGate::new(&pool, usize::MAX));
            let mut s = env.stream_with(&file, &req, &pool, &gate, prefetch).await;
            let mut rows = 0;
            while let Some(b) = s.next_batch().await.unwrap() {
                rows += b.num_rows();
            }
            assert_eq!(rows, 3_000_000);
            assert_eq!(
                pool.reserved(),
                0,
                "prefetch {prefetch}: bytes left reserved"
            );
            peaks.push(pool.peak_reserved());
        }
        eprintln!(
            "T086 peaks (no prefetch, 1 MiB, 256 MiB): {peaks:?}, unit share {:?}",
            shares
        );
        let unit = *shares.iter().max().unwrap();
        // Without prefetch the pool never holds more than a unit's share.
        assert!(peaks[0] <= unit);
        // A 1 MiB budget adds at most the budget (the fetch of a range reserves its coalescing gaps
        // too, which `request_bytes` counts inside the budget).
        assert!(peaks[1] <= peaks[0] + budget, "{peaks:?}");
        // A large budget prefetches more than the small one did.
        assert!(peaks[2] >= peaks[1], "{peaks:?}");
    });
}

/// `try_acquire` grants what needs no wait and leaves the share alone
/// otherwise; only the latter is timed as a decode-gate wait.
#[test]
fn try_acquire_grants_only_what_needs_no_wait() {
    let env = Env::new();
    env.rt.block_on(async {
        let (_root, pool) = query_pool(None);
        let gate = ScanGate::new(&pool, 1 << 20);
        let (a, b) = (gate.stream_id(), gate.stream_id());
        assert!(gate.try_acquire(a, 768 << 10));
        assert_eq!(gate.bytes(), 768 << 10);
        // Past the budget while `a` is active: `b` would have to wait.
        assert!(!gate.try_acquire(b, 512 << 10));
        assert_eq!((gate.bytes(), gate.active()), (768 << 10, 1));
        gate.shrink(a, 0);
        assert!(gate.try_acquire(b, 512 << 10));
        gate.shrink(b, 0);
        assert_eq!((gate.active(), gate.reserved()), (0, 0));
    });
}

/// A share outside a `ScanStream` waits for the others, grows without
/// waiting once it holds bytes, and is returned when dropped.
#[test]
fn a_scan_share_waits_for_the_others_and_is_returned_when_dropped() {
    let env = Env::new();
    env.rt.block_on(async {
        let (_root, pool) = query_pool(None);
        let gate = Arc::new(ScanGate::new(&pool, 1 << 20));
        let mut first = ScanShare::new(&gate);
        first.resize(768 << 10).await.unwrap();
        let waiting = tokio::spawn({
            let mut second = ScanShare::new(&gate);
            async move {
                second.resize(512 << 10).await.unwrap();
                second.bytes()
            }
        });
        settle().await;
        assert!(!waiting.is_finished());
        assert_eq!((gate.bytes(), gate.active()), (768 << 10, 1));

        // Past the budget, but this share holds bytes already.
        first.resize(2 << 20).await.unwrap();
        first.resize(640 << 10).await.unwrap();
        assert_eq!(first.bytes(), 640 << 10);
        settle().await;
        assert!(!waiting.is_finished());

        drop(first);
        assert_eq!(waiting.await.unwrap(), 512 << 10);
        assert_eq!((gate.active(), gate.reserved()), (0, 0));
    });
}

/// A held request outlasts another held stream's decode however long it takes, and `HELD_WAIT` starts
/// only once that stream has handed its batch over.
#[test]
fn a_held_request_waits_out_a_long_decode_and_not_a_long_consumer() {
    let env = Env::new();
    env.rt.block_on(async {
        let (_root, pool) = query_pool(Some(1 << 20));
        let gate = ScanGate::new(&pool, usize::MAX);
        let (a, b) = (gate.stream_id(), gate.stream_id());
        gate.acquire_held(a, 1 << 20, None).await.unwrap();
        let ask = gate.acquire_held(b, 512 << 10, None);
        tokio::pin!(ask);
        let minute = std::time::Duration::from_secs(60);
        assert!(tokio::time::timeout(minute, ask.as_mut()).await.is_err());
        gate.delivered(a);
        let answer = tokio::time::timeout(minute, ask.as_mut()).await;
        assert!(
            matches!(
                answer,
                Ok(Err(krishiv_memory::MemoryError::Exhausted { .. }))
            ),
            "a's consumer keeps the batch: {answer:?}"
        );
    });
}

/// A held share nothing hands over still ends the wait; one that starts or resumes working lengthens it.
#[test]
fn a_held_request_follows_whether_any_held_share_is_working() {
    let env = Env::new();
    env.rt.block_on(async {
        let secs = std::time::Duration::from_secs;
        let refused = |got: Result<Result<(), krishiv_memory::MemoryError>, _>| {
            matches!(got, Ok(Err(krishiv_memory::MemoryError::Exhausted { .. })))
        };
        let (_root, pool) = query_pool(Some(2 << 20));
        let gate = ScanGate::new(&pool, usize::MAX);
        let (a, b, c) = (gate.stream_id(), gate.stream_id(), gate.stream_id());
        gate.acquire_held(a, 1 << 20, None).await.unwrap();
        {
            // Never handed over: the wait still ends.
            let ask = gate.acquire_held(b, 2 << 20, None);
            assert!(refused(tokio::time::timeout(secs(301), ask).await));
        }
        gate.delivered(a);
        let ask = gate.acquire_held(b, 2 << 20, None);
        tokio::pin!(ask);
        assert!(tokio::time::timeout(secs(1), ask.as_mut()).await.is_err());
        // Another stream starts on the room that is left while `b` waits.
        assert!(gate.try_acquire_held(c, 512 << 10));
        assert!(tokio::time::timeout(secs(60), ask.as_mut()).await.is_err());
        gate.delivered(c);
        assert!(tokio::time::timeout(secs(1), ask.as_mut()).await.is_err());
        // `a`'s consumer asks again and its stream is still on that unit.
        gate.working(a);
        assert!(tokio::time::timeout(secs(60), ask.as_mut()).await.is_err());
        gate.delivered(a);
        assert!(refused(tokio::time::timeout(secs(60), ask.as_mut()).await));
    });
}

/// A held request (a whole-file unit) whose only rival is a parked held
/// share (Fable, review of a4ec26a93, P3). With the turn off it waits for
/// that share, for `HELD_WAIT` at most; once the turn is on it passes the
/// parked share and gets the pool's answer at once: `Exhausted` with the
/// pool full, a grant with room.
#[test]
fn a_held_request_with_the_turn_passes_a_parked_held_share() {
    let env = Env::new();
    env.rt.block_on(async {
        let (_root, pool) = query_pool(Some(2 << 20));
        let gate = ScanGate::new(&pool, 1 << 20);
        let (a, b) = (gate.stream_id(), gate.stream_id());
        // `a` holds a whole unit and is parked, as a driver waiting for
        // its turn is.
        gate.acquire_held(a, 1 << 20, None).await.unwrap();
        gate.park(a, true);
        // Something else fills the rest of the pool.
        let filler = pool.register("filler", None);
        let mut full = Reservation::new(Arc::clone(&pool), filler);
        full.try_grow(1 << 20).unwrap();

        let turn = ScanTurn::new();
        let ask = gate.acquire_held(b, 512 << 10, Some(&turn));
        tokio::pin!(ask);
        let waited = tokio::time::timeout(std::time::Duration::from_millis(50), ask.as_mut()).await;
        assert!(waited.is_err(), "turn off: b waits for a's parked share");
        assert_eq!(gate.share(b), 0);

        turn.set(true);
        let answer =
            tokio::time::timeout(std::time::Duration::from_millis(500), ask.as_mut()).await;
        assert!(
            matches!(
                answer,
                Ok(Err(krishiv_memory::MemoryError::Exhausted { .. }))
            ),
            "turn on: the pool's answer at once, {answer:?}"
        );
        assert_eq!((gate.share(b), gate.overcommitted()), (0, 0));

        // With room, the same request is granted at once.
        full.shrink(1 << 20);
        let granted = tokio::time::timeout(
            std::time::Duration::from_millis(500),
            gate.acquire_held(b, 512 << 10, Some(&turn)),
        )
        .await;
        assert!(matches!(granted, Ok(Ok(()))), "{granted:?}");
        assert_eq!(gate.share(b), 512 << 10);
        gate.shrink(a, 0);
        gate.shrink(b, 0);
        assert_eq!((gate.active(), gate.reserved()), (0, 0));
    });
}
