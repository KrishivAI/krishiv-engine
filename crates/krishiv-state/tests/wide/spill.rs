// SPDX-License-Identifier: Apache-2.0
//! The overlay's spill runs (S8 part 2): one epoch larger than its memory budget, merges of many
//! runs, and spills that fail.

use std::path::PathBuf;

use krishiv_memory::{
    ConsumerId, MemoryConfig, MemoryPool, Reservation, SpillConfig, SpillManager, SpillScope,
    TreePool,
};

use super::*;

/// A spill directory, a memory pool, and a switch that drops the blocking work.
pub(super) struct Disk {
    scope: SpillScope,
    pool: Arc<dyn MemoryPool>,
    id: ConsumerId,
    root: Arc<TreePool>,
    drop_work: Arc<AtomicBool>,
    _manager: SpillManager,
    dir: tempfile::TempDir,
}

impl Disk {
    /// A pool of `limit` bytes and `max_bytes` of spill files.
    pub(super) fn new(limit: Option<usize>, max_bytes: u64) -> Self {
        let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
        let manager = SpillManager::open(&SpillConfig {
            // Missing, so the manager creates it private whatever the umask is.
            dir: dir.path().join("spill"),
            max_bytes,
            ..SpillConfig::default()
        })
        .unwrap_or_else(|e| panic!("{e}"));
        let scope = manager.scope().unwrap_or_else(|e| panic!("{e}"));
        let root = TreePool::new(&MemoryConfig {
            limit,
            quantum: 1,
            spill_scratch_reserve: 0,
            ..MemoryConfig::default()
        });
        let pool = root.child("query", None);
        let id = pool.register("state", None);
        Self {
            scope,
            pool,
            id,
            root,
            drop_work: Arc::default(),
            _manager: manager,
            dir,
        }
    }

    /// An overlay spill with runs of at least `run_bytes`.
    pub(super) fn overlay(&self, run_bytes: usize) -> OverlaySpill {
        let (pool, id) = (Arc::clone(&self.pool), self.id);
        let drop_work = Arc::clone(&self.drop_work);
        OverlaySpill::new(
            self.scope.clone(),
            run_bytes,
            move || Reservation::new(Arc::clone(&pool), id),
            move |work| {
                if !drop_work.load(Ordering::Relaxed) {
                    tokio::task::spawn_blocking(work);
                }
            },
        )
    }

    /// The spill files on disk.
    fn files(&self) -> usize {
        fn count(dir: PathBuf) -> usize {
            std::fs::read_dir(dir)
                .into_iter()
                .flatten()
                .flatten()
                .map(|e| match e.file_type() {
                    Ok(t) if t.is_dir() => count(e.path()),
                    _ => usize::from(e.path().extension().is_some_and(|x| x == "spill")),
                })
                .sum()
        }
        count(self.dir.path().to_owned())
    }
}

/// Every entry of the overlay between `from` and `to`, in chunks of `budget` bytes.
async fn entries(
    o: &Overlay,
    from: &[u8],
    to: &[u8],
    budget: usize,
) -> Result<Vec<(Bytes, Bytes)>> {
    let mut out = Vec::new();
    let mut from = Bytes::copy_from_slice(from);
    loop {
        let (chunk, next) = o.scan(&from, to, budget).await?;
        out.extend(chunk);
        match next {
            Some(n) => from = n,
            None => return Ok(out),
        }
    }
}

fn key(n: u32) -> Bytes {
    let mut k = vec![0, 0];
    k.extend_from_slice(&n.to_be_bytes());
    Bytes::from(k)
}

/// Design §3 item 3 with the whole input in one epoch: the state flushes when it is over its
/// budget, and appends, chunked reads and the eviction of half the key stay within it.
///
/// 20 MB with a 2 MiB budget on `Memory` by default; `KRISHIV_WIDE_KEY_MB=2048` runs that size
/// with a 32 MiB budget on `SlateDb` over local files and holds the live heap under 256 MiB.
#[tokio::test(flavor = "multi_thread")]
async fn one_epoch_wide_key_in_bounded_memory() -> Result<()> {
    const CHUNK: usize = 64 * 1024;
    let mb: Option<i64> = std::env::var("KRISHIV_WIDE_KEY_MB")
        .ok()
        .map(|v| v.parse().unwrap_or_else(|e| panic!("{e}")));
    let (budget, pool) = if mb.is_some() {
        (32 << 20, 64 << 20)
    } else {
        (2 << 20, 16 << 20)
    };
    let dir = tempfile::tempdir().unwrap_or_else(|e| panic!("{e}"));
    let be: Arc<dyn StateBackend> = if mb.is_some() {
        let options = SlateDbOptions {
            block_cache_bytes: 32 << 20,
            ..SlateDbOptions::default()
        };
        Arc::new(SlateDbBackend::local(dir.path(), &options)?)
    } else {
        Arc::new(MemoryBackend::new())
    };
    let disk = Disk::new(Some(pool), u64::MAX);
    let mut s = WideKeyState::with_spill(
        open(&*be, "epoch", None).await,
        WideKeyLimits::default(),
        // A write counts twice (the overlay and the handle's buffer) and the header and the runs'
        // indexes count too, so at the budget the held writes are a little under half of it.
        Some(disk.overlay(budget / 4)),
    );
    let k: &[u8] = b"hot";
    let value = Bytes::from(vec![5u8; 200]);
    let total = mb.unwrap_or(20) * 5_000;
    s.load_headers(&[(g0(), k)]).await?;
    let mut peak = 0;
    for t in 0..total {
        s.append(g0(), k, &sort_i64(t), RowValue::new(value.clone()))?;
        if s.memory_bytes() > budget {
            peak = peak.max(s.memory_bytes());
            s.flush().await?;
            assert!(s.memory_bytes() < budget / 2, "a flush frees the writes");
        }
    }
    assert!(peak < budget + 4096, "peak {peak} over the budget {budget}");
    assert!(s.spill_runs() > 1, "the epoch spilled");
    println!("after appends: {}, {} runs", memory(), s.spill_runs());

    // The key's rows from `first` on, read in chunks.
    async fn read(s: &WideKeyState, k: &[u8], first: i64, total: i64) -> Result<()> {
        let (mut cursor, mut at) = (None, first);
        loop {
            let (rows, next) = s.rows(g0(), k, None, cursor, CHUNK).await?;
            let bytes: u64 = rows.iter().map(Row::size).sum();
            assert!(bytes <= (CHUNK + 300) as u64, "chunk {bytes}");
            for r in &rows {
                assert_eq!(r.sort[..], sort_i64(at)[..], "row {at}");
                at += 1;
            }
            match next {
                Some(c) => cursor = Some(c),
                None => break,
            }
        }
        assert_eq!(at, total);
        Ok(())
    }
    read(&s, k, 0, total).await?;
    let half = total / 2;
    let gone = s.evict_below(g0(), k, &sort_i64(half)).await?;
    assert_eq!(gone, half.cast_unsigned());
    read(&s, k, half, total).await?;
    println!("after reads and eviction: {}", memory());

    s.commit_epoch(EpochId(1)).await?;
    assert_eq!((s.spill_runs(), s.memory_bytes()), (0, 0));
    assert_eq!(disk.files(), 0, "the commit deletes the runs");
    assert_eq!(disk.root.reserved(), 0, "and returns their memory");
    s.load_headers(&[(g0(), k)]).await?;
    assert_eq!(s.header(g0(), k)?.rows, (total - half).cast_unsigned());
    read(&s, k, half, total).await?;
    println!("after the commit: {}", memory());
    if mb.is_some() {
        let peak = krishiv_alloc::heap::peak();
        assert!(peak < 256 << 20, "peak live heap {peak} bytes");
    }
    Ok(())
}

/// The newest write of a key wins over older runs, across merges of 16 runs, for puts, deletes and
/// range deletes, and a put after a range delete is seen.
#[tokio::test(flavor = "multi_thread")]
async fn newer_runs_win_and_many_runs_merge() -> Result<()> {
    let disk = Disk::new(None, u64::MAX);
    let be = MemoryBackend::new();
    let mut o = Overlay::with_spill(open(&be, "o", None).await, Some(disk.overlay(1)));
    let mut model = std::collections::BTreeMap::new();
    for round in 0..70u32 {
        for n in (round % 7..200).step_by(7) {
            let v = Bytes::from(vec![u8::try_from(round).unwrap_or_default(); 300]);
            o.put(key(n), v.clone());
            model.insert(key(n), v);
        }
        o.delete(key(round));
        model.remove(&key(round));
        if round % 5 == 0 {
            o.delete_range(&key(round), &key(round + 9));
            model.retain(|k, _| *k < key(round) || *k >= key(round + 9));
            o.put(key(round + 3), Bytes::from_static(b"after"));
            model.insert(key(round + 3), Bytes::from_static(b"after"));
        }
        o.flush().await?;
        let want: Vec<_> = model.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        for budget in [1, 5_000, 1 << 20] {
            let got = entries(&o, &key(0), &key(1_000), budget).await?;
            assert!(got == want, "round {round}, budget {budget}");
        }
    }
    assert!(o.spill_runs() < 32, "{} runs left", o.spill_runs());
    assert_eq!(disk.files(), o.spill_runs(), "merged runs are deleted");
    for n in 0..210 {
        assert_eq!(
            o.get(&key(n)).await?.as_ref(),
            model.get(&key(n)),
            "key {n}"
        );
    }
    o.commit_epoch(EpochId(1)).await?;
    assert_eq!((o.spill_runs(), disk.files()), (0, 0));
    let want: Vec<_> = model.into_iter().collect();
    assert_eq!(entries(&o, &key(0), &key(1_000), 1 << 20).await?, want);
    Ok(())
}

/// With memory for a few runs at once, fewer than a full merge reads, the runs still merge.
#[tokio::test(flavor = "multi_thread")]
async fn many_runs_merge_in_little_memory() -> Result<()> {
    let disk = Disk::new(Some(512 << 10), u64::MAX);
    let be = MemoryBackend::new();
    let mut o = Overlay::with_spill(open(&be, "o", None).await, Some(disk.overlay(1)));
    let value = |round: u32, n: u32| Bytes::from(format!("{round}-{n}-").repeat(200));
    for round in 0..100 {
        for n in 0..50 {
            o.put(key(n), value(round, n));
        }
        o.delete(key(round % 50));
        o.flush().await?;
        assert!(o.spill_runs() < 32, "round {round}: {}", o.spill_runs());
    }
    assert_eq!(disk.files(), o.spill_runs(), "merged runs are deleted");
    for n in 0..50 {
        let want = (n != 49).then(|| value(99, n));
        assert_eq!(o.get(&key(n)).await?, want, "key {n}");
    }
    Ok(())
}

/// A spill that fails (its work dropped, no disk left, no memory) keeps the writes in memory,
/// readable; the flush can be repeated.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_spill_keeps_the_writes() -> Result<()> {
    let be = MemoryBackend::new();
    let written = |disk: &Disk, handle| {
        let mut o = Overlay::with_spill(handle, Some(disk.overlay(1)));
        for n in 0..500 {
            o.put(key(n), Bytes::from(vec![7; 200]));
        }
        o
    };
    for (name, disk) in [
        ("dropped", Disk::new(None, u64::MAX)),
        ("disk", Disk::new(None, 1)),
        ("memory", Disk::new(Some(1), u64::MAX)),
    ] {
        disk.drop_work.store(name == "dropped", Ordering::Relaxed);
        let mut o = written(&disk, open(&be, name, None).await);
        let held = o.held_bytes();
        assert!(o.flush().await.is_err(), "{name}");
        assert_eq!((o.held_bytes(), o.spill_runs()), (held, 0), "{name}");
        assert_eq!(disk.files(), 0, "{name}: no file left behind");
        let rows = entries(&o, &key(0), &key(500), 1 << 20).await?;
        assert_eq!(rows.len(), 500, "{name}");
        if name == "dropped" {
            disk.drop_work.store(false, Ordering::Relaxed);
            o.flush().await?;
            assert_eq!(o.spill_runs(), 1);
            let rows = entries(&o, &key(0), &key(500), 1 << 20).await?;
            assert_eq!(rows.len(), 500, "after the retry");
        }
        // The epoch commits without a spill too.
        o.commit_epoch(EpochId(1)).await?;
        let rows = entries(&o, &key(0), &key(500), 1 << 20).await?;
        assert_eq!(rows.len(), 500, "{name}: committed");
    }
    Ok(())
}

/// The expiry index takes due keys from spill runs.
#[tokio::test(flavor = "multi_thread")]
async fn the_expiry_index_spills() -> Result<()> {
    let disk = Disk::new(None, u64::MAX);
    let be = MemoryBackend::new();
    let handle = open(&be, "x", None).await;
    let mut x = ExpiryIndex::with_spill(handle, 0..1, Some(disk.overlay(1)));
    for at in 0..20 {
        x.put(g0(), at, b"k");
        x.flush().await?;
    }
    assert!(disk.files() > 0);
    let mut due = Vec::new();
    loop {
        let taken = x.take_expired(9, 3).await?;
        if taken.is_empty() {
            break;
        }
        due.extend(taken.into_iter().map(|e| e.expiry));
        x.flush().await?;
    }
    assert_eq!(due, (0..=9).collect::<Vec<i64>>());
    x.commit_epoch(EpochId(1)).await?;
    assert_eq!(disk.files(), 0);
    assert_eq!(x.take_expired(i64::MAX, 100).await?.len(), 10);
    Ok(())
}
