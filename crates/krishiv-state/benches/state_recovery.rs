// SPDX-License-Identifier: Apache-2.0
//! Recovery time of a state backend at a large state, and its slowest reads, over `StateHandle` only: no source, sink,
//! checkpoint manifest or stream runtime is in it, so its times are a lower bound of a query's recovery.
//!
//! `cargo bench -p krishiv-state --bench state_recovery -- --out DIR [--gb GB] [--instances N] [--runs R]
//! [--epochs E] [--rate UPDATES] [--value-bytes B] [--model SCALE] [--seed N] [--backend slatedb|native] [--cache-mb MB]
//! [--read-secs S] [--read-rate CALLS_PER_S] [--first N]
//! [--verify structure|full]`. Without `--out` it prints this and stops. `native` needs that feature.
//!
//! A child process loads the state (no latency model), commits `E` epochs of `UPDATES` updates, one a second, and aborts
//! inside the next epoch. Then `R` times: a new child verifies every snapshot as a start of a query does, opens every
//! instance from it, commits one epoch,
//! compares every row with what the committed epochs wrote, commits `E` more epochs and aborts again. Odd aborts happen
//! after the open epoch's flush, even ones when half of the instances have also committed it.
//!
//! With `--read-secs`, each of these children then sends `multi_get`s of 64 random rows, `--read-rate` a second for that
//! long, and as long before it without counting. A call's time starts when it is due, so waiting counts. Rate 0 keeps
//! 32 calls under way instead, which shows how many a second the store can do.
//! `--first N` goes on in the `DIR` of an older run with child `N`, up to `R`, so that two stores can take turns:
//! `--runs 0` only loads, then `--first 1 --runs 1`, and so on. The sizes and the seed have to be the same.
//! `--verify full` reads every block before the open, as the start after a crash does; `structure`, the default, reads
//! sizes, footers and indexes, as the start after a planned stop does. The files may still be in the page cache.
//! `DIR` gets `data/` (the object store), `snapshots`, `runs.csv` and `summary.md`.

#![expect(clippy::panic, reason = "a bench whose setup fails stops loudly")]
#![expect(clippy::print_stdout, reason = "the usage line and the summary")]

#[path = "support/mod.rs"]
#[expect(
    dead_code,
    reason = "the soak's events and histogram are not used here"
)]
mod support;

use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::{BoxFuture, try_join_all};
use futures::stream::{self, StreamExt, TryStreamExt};
use krishiv_io::BeneathStore;
use krishiv_state::key::{encode_window_key, slot_end, slot_start};
use krishiv_state::{
    KeyGroup, KeyRef, Restore, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore, VerifyDepth,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use support::store::{Latency, SoakStore};
use support::{Hist, mix};

const GROUPS: u32 = 4_096;
const SLOT: StateSlot = StateSlot(0);
/// Instances loaded at the same time.
const AT_ONCE: usize = 16;
/// Instances checked at the same time: a scan waits for one small read after the other, so few at once take an hour
/// for 10 GB with the latency model. Not timed against a limit.
const CHECKS: usize = 128;
/// Rows an instance buffers before a flush while it loads.
const LOAD_CHUNK: u64 = 100_000;
/// The bytes of a key: group, slot, window end, id.
const KEY_BYTES: u64 = 20;
/// The aborted epochs write what no committed epoch does, so that a row of theirs that survives is a wrong row.
const LOST: u64 = 1_000_000;
/// The 0.4 line for 10 GB, in seconds.
const LINE: f64 = 30.0;
/// Rows of one timed `multi_get`, and the calls under way when no rate is given.
const READ_BATCH: usize = 64;
const READERS: usize = 32;
/// The file in which a child says, right before it aborts, that it did all it had to.
const ABORTS: &str = "aborts";

type Res<T> = Result<T, String>;

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

fn kg(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap_or_else(|| unreachable!("a key group below 4096"))
}

fn slots() -> StateSlots {
    StateSlots::new([SLOT], [])
}

#[derive(Clone)]
struct Args {
    out: PathBuf,
    gb: f64,
    instances: u32,
    runs: u32,
    epochs: u64,
    rate: u64,
    value_bytes: usize,
    model: f64,
    seed: u64,
    native: bool,
    /// The block cache's size; the backend's default when absent.
    cache_mb: Option<u64>,
    read_secs: u64,
    read_rate: u64,
    /// Check every block before a recovery, as a start after a crash does, not the structure alone.
    full: bool,
    /// The first child to run; 0, the load, needs an empty directory.
    first: u32,
    /// A child's part: 0 loads, `n` is the `n`th recovery. The parent has none.
    child: Option<u32>,
}

fn backend_is_native(name: &str) -> Option<bool> {
    match name {
        "slatedb" => Some(false),
        "native" => cfg!(feature = "native").then_some(true),
        _ => None,
    }
}

fn args() -> Option<Args> {
    let mut a = Args {
        out: PathBuf::new(),
        gb: 10.0,
        instances: 200,
        runs: 5,
        epochs: 30,
        rate: 10_000,
        value_bytes: 8,
        model: 1.0,
        seed: 1,
        native: false,
        cache_mb: None,
        read_secs: 0,
        read_rate: 0,
        full: false,
        first: 0,
        child: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        // `cargo bench` adds `--bench`.
        if flag == "--bench" {
            continue;
        }
        let value = it.next()?;
        match flag.as_str() {
            "--out" => a.out = value.into(),
            "--gb" => a.gb = value.parse().ok()?,
            "--instances" => a.instances = value.parse().ok()?,
            "--runs" => a.runs = value.parse().ok()?,
            "--epochs" => a.epochs = value.parse().ok()?,
            "--rate" => a.rate = value.parse().ok()?,
            "--value-bytes" => a.value_bytes = value.parse().ok()?,
            "--model" => a.model = value.parse().ok()?,
            "--seed" => a.seed = value.parse().ok()?,
            "--backend" => a.native = backend_is_native(&value)?,
            "--cache-mb" => a.cache_mb = Some(value.parse().ok()?),
            "--read-secs" => a.read_secs = value.parse().ok()?,
            "--read-rate" => a.read_rate = value.parse().ok()?,
            "--verify" => {
                a.full = match value.as_str() {
                    "structure" => false,
                    "full" => true,
                    _ => return None,
                }
            }
            "--first" => a.first = value.parse().ok()?,
            "--child" => a.child = Some(value.parse().ok()?),
            _ => return None,
        }
    }
    let ok = a.instances >= 1
        && a.instances <= GROUPS
        && a.epochs >= 1
        && a.gb > 0.0
        && a.value_bytes >= 8
        && a.first <= a.runs
        && !a.out.as_os_str().is_empty();
    ok.then_some(a)
}

impl Args {
    fn rows(&self) -> u64 {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "a row count from a size in GB"
        )]
        let rows = (self.gb * 1e9 / (KEY_BYTES + self.value_bytes as u64) as f64) as u64;
        rows.max(u64::from(self.instances))
    }

    fn groups(&self, instance: u32) -> Range<u32> {
        instance * GROUPS / self.instances..(instance + 1) * GROUPS / self.instances
    }

    /// The instance of a row.
    fn instance(&self, id: u64) -> usize {
        usize::try_from(id % u64::from(self.instances)).unwrap_or(0)
    }

    /// Rows are spread over an instance's groups and five windows, as q5's counts are.
    fn key(&self, id: u64) -> Bytes {
        let groups = self.groups(u32::try_from(self.instance(id)).unwrap_or(0));
        let r = mix(id);
        let g = groups.start + u32::try_from(r % u64::from(groups.end - groups.start)).unwrap_or(0);
        let window = i64::try_from((r >> 32) % 5).unwrap_or(0) * 2_000_000;
        encode_window_key(kg(g), SLOT, window, &id.to_be_bytes())
    }

    /// The value the row `id` has since epoch `epoch`.
    fn value(&self, id: u64, epoch: u32) -> Bytes {
        let mut v = vec![0; self.value_bytes];
        v[..8].copy_from_slice(&mix(id ^ (u64::from(epoch) << 40)).to_be_bytes());
        v.into()
    }

    /// The rows `epoch` updates.
    fn updates(&self, epoch: u64) -> impl Iterator<Item = u64> + use<> {
        let (seed, rows) = (self.seed, self.rows());
        (0..self.rate).map(move |j| mix(mix(seed ^ (epoch << 32)) ^ j) % rows)
    }

    /// The newest epoch up to `through` that wrote each row. Epoch 1 is the load.
    fn versions(&self, through: u64) -> Res<Vec<u32>> {
        let mut of = vec![1; usize::try_from(self.rows()).map_err(text)?];
        for epoch in 2..=through {
            for id in self.updates(epoch) {
                of[usize::try_from(id).map_err(text)?] = u32::try_from(epoch).map_err(text)?;
            }
        }
        Ok(of)
    }

    fn namespace() -> StateNamespace {
        StateNamespace {
            query: QueryId(5),
            operator: StateOperatorId(5),
        }
    }

    fn backend(&self, model: f64) -> Res<Arc<dyn StateBackend>> {
        // Not `LocalFileSystem`: it refuses conditional overwrites, and SlateDB then stops deleting old manifests.
        let data = fs::canonicalize(self.out.join("data")).map_err(text)?;
        let durable = BeneathStore::anchor(&data).map_err(text)?.durable();
        // It takes paths from `/`.
        let at = Path::from_absolute_path(&data).map_err(text)?;
        let local = PrefixStore::new(durable, at);
        let store = SoakStore::new(Arc::new(local), Latency::new(model));
        let store = StateStore::for_tests(Arc::new(store));
        let root = Path::from("recovery");
        if self.native {
            return native(store, root, self.cache_mb);
        }
        let mut options = SlateDbOptions::default();
        if let Some(mb) = self.cache_mb {
            options.block_cache_bytes = mb << 20;
        }
        Ok(Arc::new(SlateDbBackend::new(store, root, &options)))
    }

    /// Writes the snapshots of `epoch`, one line an instance, in place of the older ones.
    fn save(&self, epoch: u64, snapshots: &[StateSnapshot]) -> Res<()> {
        let mut s = format!("{epoch}\n");
        for snap in snapshots {
            // An idle instance keeps the snapshot of an older epoch.
            let _ = write!(
                s,
                "{} {} {} ",
                snap.epoch.0, snap.backend, snap.format_version
            );
            for b in snap.handle.iter() {
                let _ = write!(s, "{b:02x}");
            }
            s.push('\n');
        }
        let new = self.out.join("snapshots.new");
        fs::write(&new, s).map_err(text)?;
        fs::rename(new, self.out.join("snapshots")).map_err(text)
    }

    fn saved(&self) -> Res<(u64, Vec<StateSnapshot>)> {
        let s = fs::read_to_string(self.out.join("snapshots")).map_err(text)?;
        let mut lines = s.lines();
        let epoch = lines.next().unwrap_or_default().parse().map_err(text)?;
        let snapshots = lines
            .zip(0..)
            .map(|(line, i)| {
                let bad = || format!("snapshot line {i}: {line}");
                let mut parts = line.split(' ');
                let (Some(of), Some(backend), Some(version), Some(hex)) =
                    (parts.next(), parts.next(), parts.next(), parts.next())
                else {
                    return Err(bad());
                };
                let handle = (0..hex.len() / 2)
                    .map(|b| u8::from_str_radix(hex.get(2 * b..2 * b + 2)?, 16).ok())
                    .collect::<Option<Vec<u8>>>()
                    .ok_or_else(bad)?;
                let version = version.parse().map_err(text)?;
                Ok(StateSnapshot::new(
                    Self::namespace(),
                    self.groups(i),
                    EpochId(of.parse().map_err(text)?),
                    backend,
                    version,
                    &handle,
                ))
            })
            .collect::<Res<Vec<_>>>()?;
        if snapshots.len() != self.instances as usize {
            return Err(format!("{} snapshots", snapshots.len()));
        }
        Ok((epoch, snapshots))
    }
}

#[cfg(feature = "native")]
fn native(store: StateStore, root: Path, cache_mb: Option<u64>) -> Res<Arc<dyn StateBackend>> {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    use krishiv_state::native::plain::PlainFiles;
    use krishiv_state::native::{NativeBackend, NativeOptions};
    let mut options = NativeOptions::default();
    if let Some(mb) = cache_mb {
        options.cache_bytes = usize::try_from(mb << 20).map_err(text)?;
    }
    let pool: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
    let files = Arc::new(PlainFiles::new(store, root));
    Ok(Arc::new(
        NativeBackend::new(files, pool, options).map_err(text)?,
    ))
}

#[cfg(not(feature = "native"))]
fn native(_: StateStore, _: Path, _: Option<u64>) -> Res<Arc<dyn StateBackend>> {
    Err("built without the feature `native`".to_owned())
}

type Handles = Vec<Box<dyn StateHandle>>;
/// Ids and the values read for them.
type Read = Vec<(u64, Bytes)>;

/// Opens an instance, empty or from its snapshot, and loads it when it is empty.
async fn load(args: Args, backend: Arc<dyn StateBackend>, i: u32) -> Res<Box<dyn StateHandle>> {
    let mut handle = backend
        .open(&Args::namespace(), 1, args.groups(i), &slots(), None)
        .await
        .map_err(text)?;
    let step = usize::try_from(args.instances).map_err(text)?;
    for (n, id) in (u64::from(i)..args.rows()).step_by(step).enumerate() {
        handle.put(args.key(id), args.value(id, 1));
        if (n as u64 + 1).is_multiple_of(LOAD_CHUNK) {
            handle.flush().await.map_err(text)?;
        }
    }
    Ok(handle)
}

/// Runs `f` on every instance, each in a task of its own, and returns the handles in order.
async fn each<T: Send + 'static>(
    handles: Handles,
    f: impl Fn(usize, Box<dyn StateHandle>) -> BoxFuture<'static, Res<(Box<dyn StateHandle>, T)>>,
) -> Res<(Handles, Vec<T>)> {
    let tasks: Vec<_> = handles
        .into_iter()
        .enumerate()
        .map(|(i, h)| tokio::spawn(f(i, h)))
        .collect();
    let done = try_join_all(tasks).await.map_err(text)?;
    Ok(done
        .into_iter()
        .collect::<Res<Vec<_>>>()?
        .into_iter()
        .unzip())
}

/// Applies `epoch` to every instance: reads the rows it updates, writes and flushes them. The first `commit`
/// instances also commit it; their snapshots are returned, and of every instance what it read. The rows and values are
/// those of `writes`.
async fn epoch(
    args: &Args,
    handles: Handles,
    epoch: u64,
    writes: u64,
    commit: usize,
) -> Res<(Handles, Vec<(Option<StateSnapshot>, Read)>)> {
    let mut ids = vec![Vec::new(); handles.len()];
    for id in args.updates(writes) {
        ids[args.instance(id)].push(id);
    }
    let version = u32::try_from(writes).map_err(text)?;
    each(handles, move |i, mut handle| {
        let args = args.clone();
        let mut ids = ids[i].clone();
        Box::pin(async move {
            // `multi_get` takes its keys sorted.
            ids.sort_by_cached_key(|id| args.key(*id));
            ids.dedup();
            let keys: Vec<Bytes> = ids.iter().map(|id| args.key(*id)).collect();
            let refs: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
            let found = handle
                .multi_get(&refs, EpochId(epoch - 1))
                .await
                .map_err(text)?;
            if found.iter().any(Option::is_none) {
                return Err(format!(
                    "instance {i}: a row is missing in epoch {}",
                    epoch - 1
                ));
            }
            let read = ids.iter().copied().zip(found.into_iter().flatten());
            let read = read.collect();
            for (key, id) in keys.into_iter().zip(ids) {
                handle.put(key, args.value(id, version));
            }
            handle.flush().await.map_err(text)?;
            let snapshot = if i < commit {
                Some(handle.commit_epoch(EpochId(epoch)).await.map_err(text)?)
            } else {
                None
            };
            Ok((handle, (snapshot, read)))
        })
    })
    .await
}

/// Seals `epoch` with the snapshots of all instances, and returns those a checkpoint would name.
async fn seal(
    backend: &dyn StateBackend,
    epoch: u64,
    snapshots: impl IntoIterator<Item = Option<StateSnapshot>>,
) -> Res<Vec<StateSnapshot>> {
    let snapshots = snapshots.into_iter().flatten().collect();
    backend.seal(EpochId(epoch), snapshots).await.map_err(text)
}

/// Compares what an epoch read before it wrote with what the epochs up to `epoch` wrote.
fn check_read(args: &Args, read: impl Iterator<Item = (u64, Bytes)>, epoch: u64) -> Res<()> {
    let versions = args.versions(epoch)?;
    for (id, value) in read {
        let version = usize::try_from(id).ok().and_then(|id| versions.get(id));
        if version.is_none_or(|v| args.value(id, *v) != value) {
            return Err(format!("a wrong row for id {id} at epoch {epoch}"));
        }
    }
    Ok(())
}

/// Compares every row of every instance at `epoch` with what the epochs up to it wrote.
async fn check(args: &Args, handles: &Handles, epoch: u64) -> Res<()> {
    let versions = args.versions(epoch)?;
    let versions = &versions;
    let found: Vec<u64> = stream::iter(handles.iter().zip(0..))
        .map(|(handle, i)| async move {
            let groups = args.groups(i);
            let from = slot_start(kg(groups.start), SLOT);
            let to = slot_end(kg(groups.end - 1), SLOT);
            let mut rows = handle.scan_range(KeyRef(&from), KeyRef(&to), EpochId(epoch));
            let mut n = 0_u64;
            while let Some((key, value)) = rows.try_next().await.map_err(text)? {
                let id = key
                    .last_chunk()
                    .map_or(u64::MAX, |id| u64::from_be_bytes(*id));
                let version = usize::try_from(id).ok().and_then(|id| versions.get(id));
                let right =
                    version.is_some_and(|v| args.key(id) == key && args.value(id, *v) == value);
                if !right {
                    return Err(format!(
                        "instance {i}: a wrong row for id {id} at epoch {epoch}"
                    ));
                }
                n += 1;
            }
            Ok(n)
        })
        .buffer_unordered(CHECKS)
        .try_collect()
        .await?;
    let found: u64 = found.iter().sum();
    if found == args.rows() {
        Ok(())
    } else {
        Err(format!(
            "{found} rows at epoch {epoch}, not {}",
            args.rows()
        ))
    }
}

/// One timed `multi_get`: the rows of one instance that are next after a random one, each compared.
async fn read_one(args: &Args, handles: &Handles, versions: &[u32], n: u64, at: u64) -> Res<()> {
    let first = mix(mix(args.seed ^ 0x5EAD) ^ n) % args.rows();
    let of = args.instance(first);
    let instances = u64::from(args.instances);
    let of_instance = (args.rows() - of as u64).div_ceil(instances);
    let mut rows: Vec<(Bytes, u64)> = (0..READ_BATCH as u64)
        .map(|j| {
            let id = of as u64 + mix(mix(first) ^ j) % of_instance * instances;
            (args.key(id), id)
        })
        .collect();
    rows.sort_unstable();
    rows.dedup();
    let keys: Vec<KeyRef<'_>> = rows.iter().map(|(k, _)| KeyRef(k)).collect();
    let found = (handles[of].multi_get(&keys, EpochId(at)).await).map_err(text)?;
    for ((_, id), value) in rows.iter().zip(found) {
        let version = usize::try_from(*id).ok().and_then(|id| versions.get(id));
        if version.is_none_or(|v| Some(args.value(*id, *v)) != value) {
            return Err(format!("a read gave a wrong row for id {id} at epoch {at}"));
        }
    }
    Ok(())
}

/// Times reads of the committed rows, and adds a line to `reads.csv`. The first half of the time is not counted.
async fn reads(args: &Args, handles: Handles, at: u64) -> Res<Handles> {
    let shared = Arc::new((args.clone(), handles, args.versions(at)?));
    let next = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let start = tokio::time::Instant::now();
    let counted = start + Duration::from_secs(args.read_secs);
    let end = counted + Duration::from_secs(args.read_secs);
    let times = Arc::new(std::sync::Mutex::new((Hist::default(), 0_u64)));
    let owned = (Arc::clone(&shared), Arc::clone(&times));
    let one = move |n: u64, due: tokio::time::Instant| {
        let (shared, times) = owned.clone();
        async move {
            let (args, handles, versions) = &*shared;
            read_one(args, handles, versions, n, at).await?;
            if due >= counted {
                let us = u64::try_from(due.elapsed().as_micros()).unwrap_or(u64::MAX);
                let mut times = times.lock().map_err(text)?;
                times.0.record(us, 1);
                times.1 += 1;
            }
            Res::Ok(())
        }
    };
    let mut tasks = tokio::task::JoinSet::new();
    if args.read_rate == 0 {
        for _ in 0..READERS {
            let (one, next) = (one.clone(), Arc::clone(&next));
            tasks.spawn(async move {
                while tokio::time::Instant::now() < end {
                    let n = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    one(n, tokio::time::Instant::now()).await?;
                }
                Res::Ok(())
            });
        }
    } else {
        for n in 0..args.read_rate * args.read_secs * 2 {
            let due = start + Duration::from_micros(n * 1_000_000 / args.read_rate);
            tokio::time::sleep_until(due).await;
            tasks.spawn(one(n, due));
        }
    }
    while let Some(done) = tasks.join_next().await {
        done.map_err(text)??;
    }
    let (times, calls) = std::mem::take(&mut *times.lock().map_err(text)?);
    let line = format!(
        "{},{},{},{:.3},{:.3},{:.3}\n",
        args.read_rate,
        calls,
        calls / args.read_secs,
        times.quantile_ms(0.5),
        times.quantile_ms(0.99),
        times.max_ms()
    );
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(args.out.join("reads.csv"))
        .map_err(text)?;
    file.write_all(line.as_bytes()).map_err(text)?;
    drop(one);
    Arc::try_unwrap(shared)
        .map(|(_, handles, _)| handles)
        .map_err(|_| "a read still holds the handles".to_owned())
}

/// One child: loads or recovers, goes on for some epochs and aborts inside the one after.
async fn child(args: &Args, part: u32, began: Instant) -> Res<()> {
    let backend = args.backend(if part == 0 { 0.0 } else { args.model })?;
    let (mut handles, mut done) = if part == 0 {
        let loads = (0..args.instances).map(|i| {
            let one = load(args.clone(), Arc::clone(&backend), i);
            async move { tokio::spawn(one).await.map_err(text)? }
        });
        let mut handles: Handles = stream::iter(loads).buffered(AT_ONCE).try_collect().await?;
        let mut snapshots = Vec::new();
        for handle in &mut handles {
            snapshots.push(Some(handle.commit_epoch(EpochId(1)).await.map_err(text)?));
        }
        let snapshots = seal(backend.as_ref(), 1, snapshots).await?;
        args.save(1, &snapshots)?;
        println!("loaded {} rows in {:?}", args.rows(), began.elapsed());
        (handles, 1)
    } else {
        let (at, snapshots) = args.saved()?;
        let ns = Args::namespace();
        let slots = slots();
        let opens = snapshots.iter().map(|snap| {
            let from = Restore::for_tests(std::slice::from_ref(snap));
            backend.open(&ns, part + 1, snap.groups.clone(), &slots, from)
        });
        let depth = if args.full {
            VerifyDepth::Full
        } else {
            VerifyDepth::Structure
        };
        let verifying = Instant::now();
        // One after the other, as `krishiv_stream`'s start checks them.
        for snapshot in &snapshots {
            (backend.verify(snapshot, depth).await).map_err(|e| format!("verify: {e:?}"))?;
        }
        let verify = verifying.elapsed();
        let handles = try_join_all(opens).await.map_err(text)?;
        let restore = began.elapsed();
        let (handles, done) = epoch(args, handles, at + 1, at + 1, usize::MAX).await?;
        let (snapshots, read): (Vec<_>, Vec<_>) = done.into_iter().unzip();
        let snapshots = seal(backend.as_ref(), at + 1, snapshots).await?;
        let recover = began.elapsed();
        let checking = Instant::now();
        // The recovered rows this epoch replaced: `check` no longer sees them.
        check_read(args, read.into_iter().flatten(), at)?;
        check(args, &handles, at + 1).await?;
        let mut runs = fs::OpenOptions::new()
            .append(true)
            .open(args.out.join("runs.csv"))
            .map_err(text)?;
        let kill = if part.is_multiple_of(2) {
            "half committed"
        } else {
            "flushed"
        };
        writeln!(
            runs,
            "{part},{kill},{at},{:.3},{:.3},{:.1},{depth:?},{:.3}",
            restore.as_secs_f64(),
            recover.as_secs_f64(),
            checking.elapsed().as_secs_f64(),
            verify.as_secs_f64()
        )
        .map_err(text)?;
        args.save(at + 1, &snapshots)?;
        let handles = if args.read_secs > 0 {
            reads(args, handles, at + 1).await?
        } else {
            handles
        };
        (handles, at + 1)
    };
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    for _ in 0..args.epochs {
        tick.tick().await;
        let (back, one) = epoch(args, handles, done + 1, done + 1, usize::MAX).await?;
        handles = back;
        done += 1;
        let snapshots = one.into_iter().map(|o| o.0);
        args.save(done, &seal(backend.as_ref(), done, snapshots).await?)?;
    }
    // The next child is `part + 1`: its row of `runs.csv` names this abort.
    let half = if part.is_multiple_of(2) {
        0
    } else {
        handles.len() / 2
    };
    let _open = epoch(args, handles, done + 1, LOST + done, half).await?;
    fs::write(args.out.join(ABORTS), part.to_string()).map_err(text)?;
    std::process::abort()
}

fn parent(args: &Args) -> Res<()> {
    fs::create_dir_all(args.out.join("data")).map_err(text)?;
    let runs = args.out.join("runs.csv");
    let reads = args.out.join("reads.csv");
    if args.first == 0 {
        if args.out.join("snapshots").exists() {
            return Err(format!("{} holds an older run", args.out.display()));
        }
        fs::write(
            &runs,
            "run,kill,epoch,restore_s,recover_s,check_s,verify,verify_s\n",
        )
        .map_err(text)?;
        let head = "rate,calls,calls_per_s,p50_ms,p99_ms,max_ms\n";
        fs::write(&reads, head).map_err(text)?;
    } else {
        let last = fs::read_to_string(args.out.join(ABORTS)).map_err(text)?;
        if last != (args.first - 1).to_string() {
            return Err(format!("the last child was {last}, not {}", args.first - 1));
        }
    }
    let exe = std::env::current_exe().map_err(text)?;
    for part in args.first..=args.runs {
        let status = std::process::Command::new(&exe)
            .args(std::env::args().skip(1))
            .args(["--child", &part.to_string()])
            .status()
            .map_err(text)?;
        // Any other end, an abort before this point too, leaves the number of an older child or none.
        let aborts = fs::read_to_string(args.out.join(ABORTS)).unwrap_or_default();
        if status.success() || aborts != part.to_string() {
            return Err(format!("child {part} ended with {status}"));
        }
    }
    let rows = fs::read_to_string(&runs).map_err(text)?;
    let slowest = rows
        .lines()
        .skip(1)
        .filter_map(|l| l.split(',').nth(4)?.parse().ok())
        .fold(0.0_f64, f64::max);
    let mut s = format!(
        "# State recovery (backend only)\n\nBackend {}, block cache {} MB. {} GB of keys and values, {} rows, {} instances, latency model x{}, \
         {} updates an epoch, {} epochs between restarts.\n\n{}\n",
        if args.native { "native" } else { "slatedb" },
        args.cache_mb
            .map_or("default".to_owned(), |mb| mb.to_string()),
        args.gb,
        args.rows(),
        args.instances,
        args.model,
        args.rate,
        args.epochs,
        rows.trim()
    );
    let _ = write!(
        s,
        "\n`recover_s` is process start to the first commit; every row was compared after it, and all were right. \
         Slowest: {slowest:.1} s; the line for 10 GB is {LINE} s: {}. No source, sink, manifest or runtime is in it, \
         and the OS page cache is warm.\n",
        if slowest > LINE {
            "over"
        } else if args.gb < 10.0 {
            "not tested, the state is smaller"
        } else {
            "under"
        }
    );
    if args.read_secs > 0 {
        let rows = fs::read_to_string(&reads).map_err(text)?;
        let _ = write!(
            s,
            "\nReads: one `multi_get` of {READ_BATCH} random rows a call, each row compared; times from when a call was \
             due (rate 0: {READERS} under way at all times).\n\n{rows}"
        );
    }
    fs::write(args.out.join("summary.md"), &s).map_err(text)?;
    println!("{s}");
    Ok(())
}

fn main() {
    let began = Instant::now();
    let Some(args) = args() else {
        println!(
            "state_recovery --out DIR [--gb GB] [--instances N] [--runs R] [--epochs E] [--rate UPDATES] \
             [--value-bytes B] [--model SCALE] [--seed N] [--backend slatedb|native] [--cache-mb MB] [--read-secs S] \
             [--read-rate CALLS_PER_S] [--first N] [--verify structure|full]"
        );
        return;
    };
    let done = match args.child {
        None => parent(&args),
        Some(part) => {
            let rt = tokio::runtime::Runtime::new().unwrap_or_else(|e| panic!("runtime: {e}"));
            rt.block_on(child(&args, part, began))
        }
    };
    done.unwrap_or_else(|e| panic!("recovery: {e}"));
}
