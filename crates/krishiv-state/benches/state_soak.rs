// SPDX-License-Identifier: Apache-2.0
//! The state soak (P4-E05-01 step B; `krishiv-internal/design/0.4-DS-soak-recovery-plan.md`): the q5 and q8
//! access patterns over `StateHandle`, open loop, one 1 s epoch per checkpoint, one task per state instance.
//!
//! `cargo bench -p krishiv-state --bench state_soak -- --out DIR [--backend slatedb|native|memory]
//! [--instances N] [--secs S] [--model SCALE] [--rate EVENTS_PER_S] [--seed N]`. Without `--out` it prints this and stops.
//! `--s3 PREFIX` keeps the objects under a new `PREFIX` of the server of `KRISHIV_TEST_S3_ENDPOINT` (`tests/faults/s3.rs`;
//! with `--features krishiv-store/cloud`), usually with `--model 0`.
//! `DIR` gets `data/` (the object store, if local), `epochs.csv`, `load.csv`, `objects.csv` and `summary.md`.

#![expect(clippy::panic, reason = "a bench whose setup fails stops loudly")]
#![expect(clippy::print_stdout, reason = "the usage line and the summary")]

#[path = "../tests/faults/s3.rs"]
mod s3;
#[path = "support/mod.rs"]
mod support;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::Write as _;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::future::join_all;
use futures::stream::{self, StreamExt};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{encode_window_key, window_bound};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, SlateDbBackend, SlateDbOptions, StateBackend, StateHandle,
    StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use slatedb::admin::Admin;
use support::store::{CLASSES, Counts, KINDS, Latency, SoakStore};
use support::{Event, Hist, SEC, event, index, mix};

const GROUPS: u32 = 4_096;
const MORSEL: usize = 1_024;
/// Checkpoints this many epochs old are released.
const KEEP: u64 = 100;
/// Event time of the run's start.
const BASE: i64 = 1_700_000_000 * SEC;
const WATERMARK_LAG: i64 = 2 * SEC;
const Q5_SLIDE: i64 = 2 * SEC;
const Q8_SIZE: i64 = 10 * SEC;
/// An epoch longer than this is a stall.
const STALL_US: u64 = 10_000_000;
const ROOT: &str = "soak";

type Res<T> = Result<T, String>;

fn text(e: impl std::fmt::Display) -> String {
    e.to_string()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    SlateDb,
    Native,
    Memory,
}

impl Backend {
    fn name(self) -> &'static str {
        match self {
            Self::SlateDb => "slatedb",
            Self::Native => "native",
            Self::Memory => "memory",
        }
    }
}

#[derive(Clone)]
struct Args {
    out: PathBuf,
    s3: Option<String>,
    backend: Backend,
    instances: u32,
    secs: u64,
    model: f64,
    rate: u64,
    seed: u64,
}

fn args() -> Option<Args> {
    let mut a = Args {
        out: PathBuf::new(),
        s3: None,
        backend: Backend::SlateDb,
        instances: 600,
        secs: 600,
        model: 1.0,
        rate: 10_000,
        seed: 1,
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
            "--s3" => a.s3 = Some(value),
            "--backend" => {
                a.backend = [Backend::SlateDb, Backend::Native, Backend::Memory]
                    .into_iter()
                    .find(|b| b.name() == value)?;
            }
            "--instances" => a.instances = value.parse().ok()?,
            "--secs" => a.secs = value.parse().ok()?,
            "--model" => a.model = value.parse().ok()?,
            "--rate" => a.rate = value.parse().ok()?,
            "--seed" => a.seed = value.parse().ok()?,
            _ => return None,
        }
    }
    (a.instances >= 3 && a.rate > 0 && !a.out.as_os_str().is_empty()).then_some(a)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    /// q5: bids counted per auction in hop windows.
    Q5,
    /// q8's person side.
    Persons,
    /// q8's auction side.
    Auctions,
}

impl Role {
    /// The slot of its rows: no two operators of a query have the same one.
    fn slot(self) -> StateSlot {
        StateSlot(u16::from(self == Self::Auctions))
    }
}

/// The key group of an id.
fn group(id: u64) -> u32 {
    u32::try_from(mix(id) % u64::from(GROUPS)).unwrap_or(0)
}

fn kg(g: u32) -> KeyGroup {
    KeyGroup::new(g).unwrap_or_else(|| unreachable!("a key group below 4096"))
}

/// What an instance does for one event.
#[derive(Clone, Copy)]
enum Op {
    /// q5: add one to the auction's windows.
    Count {
        auction: u64,
        time: i64,
    },
    /// q8: keep the person's or auction's row.
    Person {
        id: u64,
        time: i64,
    },
    Auction {
        id: u64,
        seller: u64,
        time: i64,
    },
    /// q8: an auction looks up its seller.
    FindPerson {
        id: u64,
        time: i64,
    },
    /// q8: a person scans the auctions it sells.
    FindAuctions {
        seller: u64,
        time: i64,
    },
}

fn window_end(time: i64, slide: i64) -> i64 {
    (time.div_euclid(slide) + 1) * slide
}

#[derive(Default, Clone, Copy)]
struct Work {
    gets: u64,
    hits: u64,
    puts: u64,
    put_bytes: u64,
    scans: u64,
    release_failures: u64,
}

impl Work {
    fn add(&mut self, o: Self) {
        self.gets += o.gets;
        self.hits += o.hits;
        self.puts += o.puts;
        self.put_bytes += o.put_bytes;
        self.scans += o.scans;
        self.release_failures += o.release_failures;
    }
}

struct Instance {
    role: Role,
    groups: Range<u32>,
    handle: Box<dyn StateHandle>,
    /// The epoch's writes (and reads, `None` when absent), put at the close.
    cache: HashMap<Bytes, Option<Bytes>>,
    dirty: Vec<Bytes>,
    /// Windows ending at or before this were evicted.
    evicted: i64,
    /// Where the SlateDB instance lives, once found; releases its checkpoints.
    admin_path: Option<Path>,
}

impl Instance {
    /// The keys an operation reads.
    fn reads(&self, op: Op, out: &mut Vec<Bytes>) {
        let slot = self.role.slot();
        match op {
            Op::Count { auction, time } => {
                let first = window_end(time, Q5_SLIDE);
                for k in 0..5 {
                    out.push(encode_window_key(
                        kg(group(auction)),
                        slot,
                        first + k * Q5_SLIDE,
                        &auction.to_be_bytes(),
                    ));
                }
            }
            Op::FindPerson { id, time } => out.push(encode_window_key(
                kg(group(id)),
                slot,
                window_end(time, Q8_SIZE),
                &id.to_be_bytes(),
            )),
            _ => {}
        }
    }

    fn write(&mut self, key: Bytes, value: Bytes) {
        self.cache.insert(key.clone(), Some(value));
        // `dirty` is deduplicated at the close.
        self.dirty.push(key);
    }

    async fn apply(&mut self, op: Op, at: EpochId, w: &mut Work) -> Res<()> {
        let slot = self.role.slot();
        match op {
            Op::Count { .. } => {
                let mut keys = Vec::with_capacity(5);
                self.reads(op, &mut keys);
                for key in keys {
                    let old = self.cache.get(&key).and_then(|v| v.as_ref());
                    let n = old
                        .and_then(|v| v.as_ref().try_into().ok())
                        .map_or(0, u64::from_be_bytes);
                    self.write(key, Bytes::copy_from_slice(&(n + 1).to_be_bytes()));
                }
            }
            Op::Person { id, time } => {
                let end = window_end(time, Q8_SIZE);
                let key = encode_window_key(kg(group(id)), slot, end, &id.to_be_bytes());
                self.write(key, Bytes::from(vec![1; 200]));
            }
            Op::Auction { id, seller, time } => {
                let end = window_end(time, Q8_SIZE);
                let mut user = seller.to_be_bytes().to_vec();
                user.extend_from_slice(&id.to_be_bytes());
                let key = encode_window_key(kg(group(seller)), slot, end, &user);
                self.write(key, Bytes::from(vec![2; 500]));
            }
            Op::FindAuctions { seller, time } => {
                let g = kg(group(seller));
                let end = window_end(time, Q8_SIZE);
                let from = encode_window_key(g, slot, end, &seller.to_be_bytes());
                let to = encode_window_key(g, slot, end, &(seller + 1).to_be_bytes());
                let mut rows = self.handle.scan_range(KeyRef(&from), KeyRef(&to), at);
                while let Some(row) = rows.next().await {
                    row.map_err(text)?;
                }
                w.scans += 1;
            }
            Op::FindPerson { .. } => {}
        }
        Ok(())
    }

    /// Reads the epoch's keys a morsel at a time (the next morsel's read in flight while this one is applied),
    /// applies the operations, puts the writes, evicts closed windows and commits.
    async fn epoch(
        &mut self,
        ops: &[Op],
        epoch: u64,
        watermark: i64,
        w: &mut Work,
    ) -> Res<StateSnapshot> {
        let at = EpochId(epoch - 1);
        let mut seen = HashSet::new();
        let wanted: Vec<Vec<Bytes>> = ops
            .chunks(MORSEL)
            .map(|morsel| {
                let mut keys = Vec::new();
                for op in morsel {
                    self.reads(*op, &mut keys);
                }
                let asked = keys.len();
                keys.retain(|k| seen.insert(k.clone()));
                keys.sort_unstable();
                w.hits += (asked - keys.len()) as u64;
                w.gets += keys.len() as u64;
                keys
            })
            .collect();
        let refs: Vec<Vec<KeyRef<'_>>> = wanted
            .iter()
            .map(|keys| keys.iter().map(|k| KeyRef(k)).collect())
            .collect();
        // Two morsels' reads in flight: the current one and the next (prefetch depth 1).
        let reads: Vec<_> = refs.iter().map(|r| self.handle.multi_get(r, at)).collect();
        let values: Vec<_> = stream::iter(reads).buffered(2).collect().await;
        for (keys, found) in wanted.iter().zip(values) {
            for (k, v) in keys.iter().zip(found.map_err(text)?) {
                self.cache.insert(k.clone(), v);
            }
        }
        for op in ops {
            self.apply(*op, at, w).await?;
        }
        self.dirty.sort_unstable();
        self.dirty.dedup();
        for key in self.dirty.drain(..) {
            if let Some(Some(v)) = self.cache.remove(&key) {
                w.puts += 1;
                w.put_bytes += (key.len() + v.len()) as u64;
                self.handle.put(key, v);
            }
        }
        self.cache.clear();
        self.evict(at, watermark, w).await?;
        self.handle.commit_epoch(EpochId(epoch)).await.map_err(text)
    }

    /// Emits (q5) and deletes the windows the watermark closed. A closed window holds no write of this epoch
    /// (its events are newer than the watermark), so the committed rows are all of it.
    async fn evict(&mut self, at: EpochId, watermark: i64, w: &mut Work) -> Res<()> {
        let size = if self.role == Role::Q5 {
            Q5_SLIDE
        } else {
            Q8_SIZE
        };
        let closed = watermark.div_euclid(size) * size;
        if closed <= self.evicted {
            return Ok(());
        }
        let slot = self.role.slot();
        for g in self.groups.clone() {
            let from = encode_window_key(kg(g), slot, 0, &[]);
            let to = window_bound(kg(g), slot, closed + 1);
            if self.role == Role::Q5 {
                let mut rows = self.handle.scan_range(KeyRef(&from), KeyRef(&to), at);
                while let Some(row) = rows.next().await {
                    row.map_err(text)?;
                }
                w.scans += 1;
            }
            self.handle.delete_range(KeyRef(&from), KeyRef(&to));
        }
        self.evicted = closed;
        Ok(())
    }

    /// Releases the checkpoints that no epoch less than `KEEP` behind `epoch` names, as `StateHandle::release`
    /// does: an epoch without changes names the newest checkpoint before it, however old.
    async fn release(&mut self, store: &Arc<dyn ObjectStore>, epoch: u64) -> Res<()> {
        let Some(path) = &self.admin_path else {
            return Ok(());
        };
        let admin = Admin::builder(path.clone(), Arc::clone(store)).build();
        let oldest_kept = (epoch + 1).saturating_sub(KEEP);
        let mut old: Vec<_> = admin
            .list_checkpoints(None)
            .await
            .map_err(text)?
            .into_iter()
            .filter_map(|ck| {
                let n = ck.name.as_deref()?.strip_prefix('e')?.parse::<u64>().ok()?;
                (n <= oldest_kept).then_some((n, ck.id))
            })
            .collect();
        old.sort_unstable_by_key(|(n, _)| *n);
        old.pop();
        for (_, id) in old {
            admin.delete_checkpoint(id).await.map_err(text)?;
        }
        Ok(())
    }
}

/// The operations of one epoch of `query`, per instance of `instances`.
fn route(args: &Args, instances: &[Instance], q5: bool, epoch: u64) -> Vec<Vec<Op>> {
    let mut ops = vec![Vec::new(); instances.len()];
    let mut table = HashMap::new();
    for (n, inst) in instances.iter().enumerate() {
        for g in inst.groups.clone() {
            table.insert((inst.role as u8, g), n);
        }
    }
    let of = |role: Role, g: u32| table[&(role as u8, g)];
    for k in (epoch - 1) * args.rate..epoch * args.rate {
        #[expect(clippy::cast_possible_wrap, reason = "microseconds of a run")]
        let time = BASE + (k * 1_000_000 / args.rate) as i64;
        match (event(args.seed, index(q5, k)), q5) {
            (Event::Bid { auction }, true) => {
                ops[of(Role::Q5, group(auction))].push(Op::Count { auction, time });
            }
            (Event::Person { id }, false) => {
                ops[of(Role::Persons, group(id))].push(Op::Person { id, time });
                ops[of(Role::Auctions, group(id))].push(Op::FindAuctions { seller: id, time });
            }
            (Event::Auction { id, seller }, false) => {
                ops[of(Role::Auctions, group(seller))].push(Op::Auction { id, seller, time });
                ops[of(Role::Persons, group(seller))].push(Op::FindPerson { id: seller, time });
            }
            _ => {}
        }
    }
    ops
}

async fn open(args: &Args, backend: &dyn StateBackend, q5: bool) -> Res<Vec<Instance>> {
    // n instances over three states: q5, then q8's persons and auctions (600 = 200 each).
    let share = |i: u32| (args.instances + 2 - i) / 3;
    let states: &[(Role, u32)] = if q5 {
        &[(Role::Q5, 0)]
    } else {
        &[(Role::Persons, 1), (Role::Auctions, 2)]
    };
    let mut out = Vec::new();
    for (role, part) in states {
        let operator = operator(*role);
        let ns = StateNamespace {
            query: QueryId(if q5 { 5 } else { 8 }),
            operator: StateOperatorId(operator),
        };
        let n = share(*part).clamp(1, GROUPS);
        for i in 0..n {
            let groups = i * GROUPS / n..(i + 1) * GROUPS / n;
            let handle = backend
                .open(
                    &ns,
                    1,
                    groups.clone(),
                    &StateSlots::new([role.slot()], []),
                    None,
                )
                .await
                .map_err(text)?;
            out.push(Instance {
                role: *role,
                groups,
                handle,
                cache: HashMap::new(),
                dirty: Vec::new(),
                evicted: 0,
                admin_path: None,
            });
        }
    }
    Ok(out)
}

/// The operator of a state: q8's two are operators of their own, so that each has its instances.
fn operator(role: Role) -> u32 {
    match role {
        Role::Q5 => 5,
        Role::Persons => 8,
        Role::Auctions => 9,
    }
}

/// Finds each instance's directory (`<root>/state/<op>/<start>-<end>/g1-<uuid>`) for the releases.
async fn find_paths(store: &Arc<dyn ObjectStore>, instances: &mut [Instance]) -> Res<()> {
    for inst in instances {
        let op = operator(inst.role).to_string();
        let range = format!("{}-{}", inst.groups.start, inst.groups.end);
        let prefix = Path::from_iter([ROOT, "state", &op, &range]);
        let listed = store
            .list_with_delimiter(Some(&prefix))
            .await
            .map_err(text)?;
        inst.admin_path = listed.common_prefixes.into_iter().next();
    }
    Ok(())
}

#[derive(Default, Clone)]
struct Stats {
    events: u64,
    epochs: u64,
    close: Hist,
    scheduled: Hist,
    wall: Hist,
    work: Work,
    stalls: u64,
}

struct EpochRow {
    query: &'static str,
    epoch: u64,
    late_us: u64,
    wall_us: u64,
    work: Work,
}

/// One query's open loop: epoch `e` starts at its scheduled close (or when `e - 1` ends, if later).
async fn query(
    args: Args,
    backend: Arc<dyn StateBackend>,
    admin: Option<Arc<dyn ObjectStore>>,
    start: tokio::time::Instant,
    q5: bool,
    rows: tokio::sync::mpsc::UnboundedSender<EpochRow>,
) -> Res<()> {
    let mut instances = open(&args, backend.as_ref(), q5).await?;
    for epoch in 1..=args.secs {
        let ops = route(&args, &instances, q5, epoch);
        let close = start + Duration::from_secs(epoch);
        tokio::time::sleep_until(close).await;
        let began = Instant::now();
        #[expect(clippy::cast_possible_wrap, reason = "seconds of a run")]
        let watermark = BASE + epoch as i64 * SEC - WATERMARK_LAG;
        let tasks = instances.into_iter().zip(ops).map(|(mut inst, ops)| {
            tokio::spawn(async move {
                let mut w = Work::default();
                let done = inst.epoch(&ops, epoch, watermark, &mut w).await;
                (inst, w, done)
            })
        });
        let mut work = Work::default();
        let mut snapshots = Vec::with_capacity(args.instances as usize);
        instances = Vec::new();
        for task in join_all(tasks).await {
            let (inst, w, done) = task.map_err(text)?;
            snapshots.push(done.map_err(|e| format!("epoch {epoch}: {e}"))?);
            work.add(w);
            instances.push(inst);
        }
        // The epoch is durable, and its checkpoint can be written, only now.
        (backend.seal(EpochId(epoch), snapshots).await)
            .map_err(|e| format!("sealing epoch {epoch}: {e}"))?;
        let committed = tokio::time::Instant::now();
        let wall = began.elapsed();
        if args.backend == Backend::Native && epoch > KEEP {
            for inst in &mut instances {
                inst.handle.release(EpochId(epoch - KEEP)).await;
            }
        }
        if let Some(store) = &admin {
            if epoch == 1 {
                find_paths(store, &mut instances).await?;
            }
            if epoch > KEEP {
                // A failed release is retried after the next epoch.
                let done = join_all(instances.iter_mut().map(|i| i.release(store, epoch))).await;
                work.release_failures += done.iter().filter(|r| r.is_err()).count() as u64;
            }
        }
        let us = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        rows.send(EpochRow {
            query: if q5 { "q5" } else { "q8" },
            epoch,
            late_us: us(committed - close),
            wall_us: us(wall),
            work,
        })
        .map_err(text)?;
    }
    Ok(())
}

/// Busy and total CPU ticks of the machine, and this process's own.
fn cpu_ticks() -> (u64, u64, u64) {
    let fields = |s: &str| -> Vec<u64> {
        s.split_whitespace()
            .filter_map(|f| f.parse().ok())
            .collect()
    };
    let machine = fs::read_to_string("/proc/stat").unwrap_or_default();
    let all = fields(machine.lines().next().unwrap_or_default());
    let total: u64 = all.iter().take(8).sum();
    let idle: u64 = all.iter().skip(3).take(2).sum();
    let me = fs::read_to_string("/proc/self/stat").unwrap_or_default();
    // Fields 14 and 15 of the file are utime and stime; the split starts after "(comm) ".
    let own: u64 = me
        .rsplit_once(") ")
        .map(|(_, rest)| {
            rest.split_whitespace()
                .skip(11)
                .take(2)
                .filter_map(|f| f.parse::<u64>().ok())
                .sum()
        })
        .unwrap_or(0);
    (total - idle, total, own)
}

fn rss_mb() -> u64 {
    fs::read_to_string("/proc/self/status")
        .unwrap_or_default()
        .lines()
        .find_map(|l| l.strip_prefix("VmRSS:"))
        .and_then(|v| v.split_whitespace().next()?.parse::<u64>().ok())
        .map_or(0, |kb| kb / 1_024)
}

/// Objects and bytes under the store.
async fn live(store: &Arc<dyn ObjectStore>) -> (u64, u64) {
    store
        .list(None)
        .fold((0, 0), |(n, bytes), meta| async move {
            match meta {
                Ok(m) => (n + 1, bytes + m.size),
                Err(_) => (n, bytes),
            }
        })
        .await
}

#[derive(Default, Clone)]
struct Hour {
    q: [Stats; 2],
    counts: Counts,
    of_query: [Counts; 2],
    secs: u64,
    rss_mb: u64,
    objects: u64,
    bytes: u64,
    other_cpu: f64,
    samples: u32,
}

fn summary(args: &Args, hours: &BTreeMap<u64, Hour>, error: Option<&str>) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "# State soak\n\nbackend {}, {} instances, {} s, latency model x{}, {} events/s per query, seed {}\n\
         Latency model at x1, p50/p99 ms: GET, range GET, HEAD 15/60; LIST 30/30; PUT, DELETE, COPY 30/120.\n",
        args.backend.name(),
        args.instances,
        args.secs,
        args.model,
        args.rate,
        args.seed
    );
    let _ = writeln!(s, "error: {}\n", error.unwrap_or("none"));
    s.push_str(
        "## Event latency per query and hour (from the epoch's scheduled close; `sched` from each event's time)\n\n\
         | query | hour | events/s | p50 ms | p99 ms | p99.9 ms | max ms | sched p99 ms | epoch p99 ms | cache hit % | stalls | p99 < 1 s |\n\
         |---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n",
    );
    for (i, name) in ["q5", "q8"].iter().enumerate() {
        for (hour, h) in hours {
            let q = &h.q[i];
            if q.epochs == 0 {
                continue;
            }
            let p99 = q.close.quantile_ms(0.99);
            let reads = q.work.gets + q.work.hits;
            #[expect(clippy::cast_precision_loss, reason = "counts of a run")]
            let hit = 100.0 * q.work.hits as f64 / reads.max(1) as f64;
            let _ = writeln!(
                s,
                "| {name} | {} | {} | {:.0} | {p99:.0} | {:.0} | {:.0} | {:.0} | {:.0} | {hit:.1} | {} | {} |",
                hour + 1,
                q.events / q.epochs,
                q.close.quantile_ms(0.5),
                q.close.quantile_ms(0.999),
                q.close.max_ms(),
                q.scheduled.quantile_ms(0.99),
                q.wall.quantile_ms(0.99),
                q.stalls,
                if p99 < 1_000.0 { "pass" } else { "FAIL" },
            );
        }
    }
    s.push_str("\n## Store and process per hour\n\n| hour | ");
    for k in KINDS {
        let _ = write!(s, "{k}/s | ");
    }
    for c in CLASSES {
        let _ = write!(s, "{c} MB put | ");
    }
    s.push_str(
        "write amp | MB read | MB freed | live objects | live MB | RSS MB | $/hour | $/month | other CPU % | release failures |\n|",
    );
    s.push_str(&"---|".repeat(1 + KINDS.len() + CLASSES.len() + 10));
    s.push('\n');
    for (hour, h) in hours {
        let _ = write!(s, "| {} | ", hour + 1);
        #[expect(clippy::cast_precision_loss, reason = "counts of a run")]
        {
            let secs = h.secs.max(1) as f64;
            for n in h.counts.requests {
                let _ = write!(s, "{:.1} | ", n as f64 / secs);
            }
            let mb = |b: u64| b as f64 / 1e6;
            for b in h.counts.put_bytes {
                let _ = write!(s, "{:.1} | ", mb(b));
            }
            let logical: u64 = h.q.iter().map(|q| q.work.put_bytes).sum();
            let per_hour = h.counts.cost_usd() * 3_600.0 / secs;
            let storage = mb(h.bytes) / 1e3 * 0.023;
            let failures: u64 = h.q.iter().map(|q| q.work.release_failures).sum();
            let _ = writeln!(
                s,
                "{:.2} | {:.1} | {:.1} | {} | {:.1} | {} | {per_hour:.3} | {:.0} | {:.0} | {failures} |",
                h.counts.put_bytes[1] as f64 / logical.max(1) as f64,
                mb(h.counts.get_bytes),
                mb(h.counts.freed_bytes),
                h.objects,
                mb(h.bytes),
                h.rss_mb,
                per_hour * 730.0 + storage,
                100.0 * h.other_cpu / f64::from(h.samples.max(1)),
            );
        }
    }
    s.push_str(
        "\n## Cost per query and hour (requests under its state path)\n\n\
         | hour | query | SSTs/epoch | $/hour | $/month |\n|---:|---|---:|---:|---:|\n",
    );
    for (hour, h) in hours {
        for (n, name) in ["q5", "q8"].iter().enumerate() {
            let c = h.of_query[n];
            #[expect(clippy::cast_precision_loss, reason = "counts of a run")]
            let (ssts, per_hour) = (
                c.ssts as f64 / h.q[n].epochs.max(1) as f64,
                c.cost_usd() * 3_600.0 / h.secs.max(1) as f64,
            );
            let _ = writeln!(
                s,
                "| {} | {name} | {ssts:.1} | {per_hour:.3} | {:.0} |",
                hour + 1,
                per_hour * 730.0
            );
        }
    }
    s.push_str(
        "\n`write amp`: bytes put under `compacted/`, or `f/` of the native store (flushes and compaction share it), over the key and value \
         bytes written. Checkpoint releases use the store without counting or latency. An hour whose `other CPU` is \
         above 25% cannot fail the run: re-run it on a quiet box.\n",
    );
    s
}

async fn run(args: Args) -> Res<()> {
    let local: Arc<dyn ObjectStore> = if let Some(prefix) = &args.s3 {
        let server = s3::connect().ok_or("--s3 needs KRISHIV_TEST_S3_ENDPOINT")?;
        Arc::new(PrefixStore::new(server, prefix.as_str()))
    } else {
        let data = args.out.join("data");
        fs::create_dir_all(&data).map_err(text)?;
        let local = LocalFileSystem::new_with_prefix(&data).map_err(text)?;
        Arc::new(local.with_fsync(true))
    };
    fs::create_dir_all(&args.out).map_err(text)?;
    let soak = SoakStore::new(Arc::clone(&local), Latency::new(args.model));
    let counters = soak.counters();
    let store = StateStore::for_tests(Arc::new(soak));
    let mut admin = None;
    let pool = TreePool::new(&MemoryConfig::default());
    let mut natives: Vec<Arc<NativeBackend>> = Vec::new();
    // One backend for each query, as the native store wants it.
    let [q5, q8]: [Arc<dyn StateBackend>; 2] = match args.backend {
        Backend::Memory => [
            Arc::new(MemoryBackend::new()),
            Arc::new(MemoryBackend::new()),
        ],
        Backend::SlateDb => {
            admin = Some(Arc::clone(&local));
            let slate: Arc<dyn StateBackend> = Arc::new(SlateDbBackend::new(
                store,
                Path::from(ROOT),
                &SlateDbOptions::default(),
            ));
            [Arc::clone(&slate), slate]
        }
        Backend::Native => {
            let pool: Arc<dyn MemoryPool> = pool.clone();
            // The roots tell the requests of the queries apart (`Counters::counts_of`).
            let mut open = |query: &str| -> Res<Arc<dyn StateBackend>> {
                let root = Path::from_iter([ROOT, "state", query]);
                let files = Arc::new(PlainFiles::new(store.clone(), root));
                let options = NativeOptions::default();
                let native = NativeBackend::new(files, Arc::clone(&pool), options);
                let native = Arc::new(native.map_err(text)?);
                natives.push(Arc::clone(&native));
                Ok(native)
            };
            [open("5")?, open("8")?]
        }
    };
    let csv = |name: &str, head: &str| -> Res<File> {
        let mut f = File::create(args.out.join(name)).map_err(text)?;
        writeln!(f, "{head}").map_err(text)?;
        Ok(f)
    };
    let mut epochs = csv(
        "epochs.csv",
        "query,epoch,events,gets,hits,puts,scans,wall_us,late_us,rss_mb,own_cpu_ticks,put,get,range_get,head,list,delete,put_bytes,get_bytes,ssts",
    )?;
    let mut load = csv("load.csv", "secs,load1,other_cpu_share,rss_mb")?;
    let mut objects = csv("objects.csv", "secs,objects,bytes")?;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let start = tokio::time::Instant::now();
    let q5 = tokio::spawn(query(
        args.clone(),
        q5,
        admin.clone(),
        start,
        true,
        tx.clone(),
    ));
    let q8 = tokio::spawn(query(args.clone(), q8, admin, start, false, tx));

    let mut hours = BTreeMap::<u64, Hour>::new();
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    let (mut cpu, mut counted, mut row_counts) =
        (cpu_ticks(), counters.counts(), counters.counts());
    let mut counted_of = [counters.counts_of(false), counters.counts_of(true)];
    let mut ticks = 0_u64;
    loop {
        tokio::select! {
            row = rx.recv() => {
                let Some(row) = row else { break };
                let hour = hours.entry((row.epoch - 1) / 3_600).or_default();
                let q = &mut hour.q[usize::from(row.query == "q8")];
                let events = args.rate;
                q.events += events;
                q.epochs += 1;
                Hist::charge(&mut q.close, &mut q.scheduled, row.late_us, events, 1_000_000);
                q.wall.record(row.wall_us, 1);
                q.work.add(row.work);
                q.stalls += u64::from(row.wall_us > STALL_US);
                let now = counters.counts();
                let d = now.since(&row_counts);
                row_counts = now;
                let w = row.work;
                writeln!(
                    epochs,
                    "{},{},{events},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                    row.query, row.epoch, w.gets, w.hits, w.puts, w.scans, row.wall_us, row.late_us, rss_mb(),
                    cpu_ticks().2, d.requests[0], d.requests[1], d.requests[2], d.requests[3], d.requests[4],
                    d.requests[5], d.put_bytes.iter().sum::<u64>(), d.get_bytes, d.ssts,
                ).map_err(text)?;
            }
            _ = tick.tick() => {
                let secs = start.elapsed().as_secs();
                let now = cpu_ticks();
                #[expect(clippy::cast_precision_loss, reason = "ticks of ten seconds")]
                let other = (now.0 - cpu.0).saturating_sub(now.2 - cpu.2) as f64 / (now.1 - cpu.1).max(1) as f64;
                cpu = now;
                let load1 = fs::read_to_string("/proc/loadavg").unwrap_or_default();
                let load1 = load1.split_whitespace().next().unwrap_or("0");
                writeln!(load, "{secs},{load1},{other:.3},{}", rss_mb()).map_err(text)?;
                let all = counters.counts();
                let hour = hours.entry(secs / 3_600).or_default();
                let d = all.since(&counted);
                counted = all;
                hour.counts = hour.counts.plus(&d);
                for (n, q) in [false, true].into_iter().enumerate() {
                    let now = counters.counts_of(q);
                    hour.of_query[n] = hour.of_query[n].plus(&now.since(&counted_of[n]));
                    counted_of[n] = now;
                }
                hour.secs += if ticks == 0 { 0 } else { 10 };
                hour.rss_mb = rss_mb();
                hour.other_cpu += other;
                hour.samples += 1;
                // Every 10 minutes, and once early so a short run has a figure.
                if ticks % 60 == 3 {
                    let (n, bytes) = live(&local).await;
                    writeln!(objects, "{secs},{n},{bytes}").map_err(text)?;
                    (hour.objects, hour.bytes) = (n, bytes);
                }
                ticks += 1;
            }
        }
    }
    let mut error = None;
    for task in [q5, q8] {
        if let Err(e) = task.await.map_err(text).and_then(|r| r) {
            error = Some(e);
        }
    }
    if let Some(hour) = hours.values_mut().next_back() {
        (hour.objects, hour.bytes) = live(&local).await;
    }
    let mut report = summary(&args, &hours, error.as_deref());
    if matches!(args.backend, Backend::Native) {
        let _ = write!(
            report,
            "\n## Range reads of data files\n\nBlock cache {} MiB per query; one memory pool for both, limit {:?} bytes, \
             at most {} reserved, {:?}. The reads of \
             merges count too, mostly as `again`.\n\n{}",
            NativeOptions::default().cache_bytes >> 20,
            pool.effective_limit(),
            pool.peak_reserved(),
            pool.stats(),
            counters.reads.table()
        );
        let _ = write!(
            report,
            "\n### Parts by kind\n\n| part | q5 | q8 |\n|---|---:|---:|\n"
        );
        let counts: Vec<_> = natives.iter().map(|n| n.read_counts()).collect();
        if let [q5, q8] = &counts[..] {
            for ((name, a), (_, b)) in q5.iter().zip(q8) {
                let _ = writeln!(report, "| {name} | {a} | {b} |");
            }
        }
    }
    fs::write(args.out.join("summary.md"), &report).map_err(text)?;
    println!("{report}");
    error.map_or(Ok(()), Err)
}

fn main() {
    let Some(args) = args() else {
        println!(
            "state_soak --out DIR [--s3 PREFIX] [--backend slatedb|native|memory] [--instances N] [--secs S] \
             [--model SCALE] [--rate EVENTS_PER_S] [--seed N]"
        );
        return;
    };
    let rt = tokio::runtime::Runtime::new().unwrap_or_else(|e| panic!("runtime: {e}"));
    rt.block_on(run(args))
        .unwrap_or_else(|e| panic!("soak: {e}"));
}
