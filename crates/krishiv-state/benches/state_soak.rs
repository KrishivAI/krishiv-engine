// SPDX-License-Identifier: Apache-2.0
//! The state soak (P4-E05-01 step B; `krishiv-internal/design/0.4-DS-soak-recovery-plan.md`): the q5 and q8
//! access patterns over `StateHandle`, open loop, one 1 s epoch per checkpoint, one task per state instance.
//!
//! `cargo bench -p krishiv-state --bench state_soak -- --out DIR [--backend slatedb|native|memory]
//! [--instances N] [--secs S] [--model SCALE] [--rate EVENTS_PER_S] [--seed N] [--cache-mb MB]`. Without `--out` it
//! prints this and stops.
//! `--s3 PREFIX` keeps the objects under a new `PREFIX` of the server of `KRISHIV_TEST_S3_ENDPOINT` (`tests/faults/s3.rs`;
//! with `--features krishiv-store/cloud`), usually with `--model 0`.
//! `DIR` gets `data/` (the object store, if local), `epochs.csv`, `load.csv`, `objects.csv` and `summary.md`.
//! Every row a lookup or scan returned, and at the end the whole state, is compared with a reference by a thread of its
//! own (`check`), after the epoch's times were taken; the first difference ends the run with an error.
//! Each query has a backend of its own: a root (`soak/q5`, `soak/q8`) and its own request counters. With SlateDB both
//! share one block cache, as the queries of an engine runtime do; each native store has its own, and both one memory pool.
//! The requests in a row of `epochs.csv` are that query's since its previous row.
//! `epochs.csv` ends with the phase times of the epoch's slowest instance (`Work::phase_us`), without the seal.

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
use futures::stream::{self, StreamExt, TryStreamExt};
use krishiv_io::BeneathStore;
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_state::key::{
    decode_ordered_i64, encode_window_key, slot_end, slot_start, window_bound,
};
use krishiv_state::native::plain::PlainFiles;
use krishiv_state::native::{NativeBackend, NativeOptions};
use krishiv_state::{
    KeyGroup, KeyRef, MemoryBackend, SlateDbBackend, SlateDbOptions, StateBackend, StateCache,
    StateHandle, StateNamespace, StateOperatorId, StateSlot, StateSlots, StateSnapshot, StateStore,
};
use krishiv_types::stream::{EpochId, QueryId};
use object_store::ObjectStore;
use object_store::path::Path;
use object_store::prefix::PrefixStore;
use support::reference::{Reference, Scan, Seen};
use support::store::{CLASSES, Counts, KINDS, Latency, SoakStore};
use support::{Event, Hist, SEC, event, index, mix, row_of};

const GROUPS: u32 = 4_096;
const MORSEL: usize = 1_024;
/// Auction scans one instance has under way, as many as the stream join's probes.
const SCANS: usize = 16;
/// Checkpoints this many epochs old are released.
const KEEP: u64 = 100;
/// Event time of the run's start.
const BASE: i64 = 1_700_000_000 * SEC;
const WATERMARK_LAG: i64 = 2 * SEC;
const Q5_SLIDE: i64 = 2 * SEC;
const Q8_SIZE: i64 = 10 * SEC;
/// An epoch longer than this is a stall.
const STALL_US: u64 = 10_000_000;
/// The queries, in the order of every array of two.
const QUERIES: [&str; 2] = ["q5", "q8"];
/// Each query's root in the store.
const ROOTS: [&str; 2] = ["soak/q5", "soak/q8"];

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
    /// The block cache's size; the backend's default when absent.
    cache_mb: Option<u64>,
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
        cache_mb: None,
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
            "--cache-mb" => a.cache_mb = Some(value.parse().ok()?),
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
    /// The operator of a state: q8's two are operators of their own, so that each has its instances.
    fn operator(self) -> StateOperatorId {
        StateOperatorId(match self {
            Self::Q5 => 5,
            Self::Persons => 8,
            Self::Auctions => 9,
        })
    }

    /// The slot of a state. q8's two differ, so that a row of the wrong operator shows in a scan.
    fn slot(self) -> StateSlot {
        StateSlot(match self {
            Self::Q5 | Self::Persons => 0,
            Self::Auctions => 1,
        })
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

/// The end of the last window the watermark closed.
fn closed(q5: bool, watermark: i64) -> i64 {
    let size = if q5 { Q5_SLIDE } else { Q8_SIZE };
    watermark.div_euclid(size) * size
}

/// The keys of the hop windows a bid counts in.
fn count_keys(auction: u64, time: i64) -> [Bytes; 5] {
    let mut end = window_end(time, Q5_SLIDE) - Q5_SLIDE;
    [(); 5].map(|()| {
        end += Q5_SLIDE;
        encode_window_key(
            kg(group(auction)),
            Role::Q5.slot(),
            end,
            &auction.to_be_bytes(),
        )
    })
}

fn person_key(id: u64, time: i64) -> Bytes {
    let end = window_end(time, Q8_SIZE);
    encode_window_key(kg(group(id)), Role::Persons.slot(), end, &id.to_be_bytes())
}

fn auction_key(id: u64, seller: u64, time: i64) -> Bytes {
    let mut user = seller.to_be_bytes().to_vec();
    user.extend_from_slice(&id.to_be_bytes());
    let end = window_end(time, Q8_SIZE);
    encode_window_key(kg(group(seller)), Role::Auctions.slot(), end, &user)
}

fn count_of(value: Option<&Bytes>) -> u64 {
    value
        .and_then(|v| v.as_ref().try_into().ok())
        .map_or(0, u64::from_be_bytes)
}

#[derive(Default, Clone, Copy)]
struct Work {
    gets: u64,
    hits: u64,
    puts: u64,
    put_bytes: u64,
    scans: u64,
    /// Microseconds of an epoch's phases: point reads, applying the events (with q8's auction scans), puts and
    /// the eviction's scans, flush (the buffered puts and range deletes), commit.
    phase_us: [u64; 5],
}

impl Work {
    fn add(&mut self, o: Self) {
        self.gets += o.gets;
        self.hits += o.hits;
        self.puts += o.puts;
        self.put_bytes += o.put_bytes;
        self.scans += o.scans;
        // The slowest instance's phases: the one that ends last decides the epoch.
        if o.phase_us.iter().sum::<u64>() > self.phase_us.iter().sum::<u64>() {
            self.phase_us = o.phase_us;
        }
    }
}

struct Instance {
    role: Role,
    groups: Range<u32>,
    handle: Box<dyn StateHandle>,
    /// The epoch's writes (and reads, `None` when absent), put at the close.
    cache: HashMap<Bytes, Option<Bytes>>,
    dirty: Vec<Bytes>,
    /// What the epoch read, for `check`.
    seen: Seen,
    /// Windows ending at or before this were evicted.
    evicted: i64,
}

impl Instance {
    /// The keys an operation reads.
    fn reads(op: Op, out: &mut Vec<Bytes>) {
        match op {
            Op::Count { auction, time } => out.extend(count_keys(auction, time)),
            Op::FindPerson { id, time } => out.push(person_key(id, time)),
            _ => {}
        }
    }

    fn write(&mut self, key: Bytes, value: Bytes) {
        self.cache.insert(key.clone(), Some(value));
        // `dirty` is deduplicated at the close.
        self.dirty.push(key);
    }

    fn apply(&mut self, op: Op) {
        match op {
            Op::Count { auction, time } => {
                for key in count_keys(auction, time) {
                    let n = count_of(self.cache.get(&key).and_then(|v| v.as_ref()));
                    self.write(key, Bytes::copy_from_slice(&(n + 1).to_be_bytes()));
                }
            }
            Op::Person { id, time } => self.write(person_key(id, time), row_of(id, 200)),
            Op::Auction { id, seller, time } => {
                self.write(auction_key(id, seller, time), row_of(id, 500));
            }
            // Read before the events are applied: `epoch` and `scan_auctions`.
            Op::FindPerson { .. } | Op::FindAuctions { .. } => {}
        }
    }

    /// Scans the auctions of the epoch's persons, `SCANS` at a time. The scans read the last commit, so their order
    /// does not matter. `&mut` because a handle is `Send` and not `Sync`.
    async fn scan_auctions(&mut self, ops: &[Op], at: EpochId, w: &mut Work) -> Res<()> {
        let ranges: Vec<(Bytes, Bytes)> = ops
            .iter()
            .filter_map(|op| match *op {
                Op::FindAuctions { seller, time } => {
                    let g = kg(group(seller));
                    let slot = Role::Auctions.slot();
                    let end = window_end(time, Q8_SIZE);
                    Some((
                        encode_window_key(g, slot, end, &seller.to_be_bytes()),
                        encode_window_key(g, slot, end, &(seller + 1).to_be_bytes()),
                    ))
                }
                _ => None,
            })
            .collect();
        w.scans += ranges.len() as u64;
        let scans: Vec<_> = ranges
            .iter()
            .map(|(from, to)| {
                let rows = self.handle.scan_range(KeyRef(from), KeyRef(to), at);
                async move {
                    let rows = rows.try_collect().await.map_err(text)?;
                    let (from, to) = (from.clone(), to.clone());
                    Ok::<_, String>(Scan { from, to, rows })
                }
            })
            .collect();
        let scans: Vec<Scan> = stream::iter(scans)
            .buffer_unordered(SCANS)
            .try_collect()
            .await?;
        self.seen.scans.extend(scans);
        Ok(())
    }

    /// Every committed row, for the comparison after the last epoch.
    async fn scan_all(&mut self, at: EpochId) -> Res<Seen> {
        let slot = self.role.slot();
        let from = slot_start(kg(self.groups.start), slot);
        let to = slot_end(kg(self.groups.end - 1), slot);
        let rows = self.handle.scan_range(KeyRef(&from), KeyRef(&to), at);
        let rows = rows.try_collect().await.map_err(text)?;
        Ok(Seen {
            gets: Vec::new(),
            scans: vec![Scan { from, to, rows }],
        })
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
        let mut t = Instant::now();
        let mut lap = |w: &mut Work, i: usize| {
            w.phase_us[i] = u64::try_from(t.elapsed().as_micros()).unwrap_or(u64::MAX);
            t = Instant::now();
        };
        let mut seen = HashSet::new();
        let wanted: Vec<Vec<Bytes>> = ops
            .chunks(MORSEL)
            .map(|morsel| {
                let mut keys = Vec::new();
                for op in morsel {
                    Self::reads(*op, &mut keys);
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
            let found = found.map_err(text)?;
            if found.len() != keys.len() {
                return Err(format!("{} values for {} keys", found.len(), keys.len()));
            }
            for (k, v) in keys.iter().zip(found) {
                self.seen.gets.push((k.clone(), v.clone()));
                self.cache.insert(k.clone(), v);
            }
        }
        lap(w, 0);
        self.scan_auctions(ops, at, w).await?;
        for op in ops {
            self.apply(*op);
        }
        lap(w, 1);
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
        lap(w, 2);
        // The commit would flush too; done here so that its time is counted apart.
        self.handle.flush().await.map_err(text)?;
        lap(w, 3);
        let snapshot = (self.handle.commit_epoch(EpochId(epoch)).await).map_err(text)?;
        lap(w, 4);
        Ok(snapshot)
    }

    /// Emits (q5) and deletes the windows the watermark closed. A closed window holds no write of this epoch
    /// (its events are newer than the watermark), so the committed rows are all of it.
    async fn evict(&mut self, at: EpochId, watermark: i64, w: &mut Work) -> Res<()> {
        let closed = closed(self.role == Role::Q5, watermark);
        if closed <= self.evicted {
            return Ok(());
        }
        let slot = self.role.slot();
        for g in self.groups.clone() {
            let from = window_bound(kg(g), slot, 0);
            let to = window_bound(kg(g), slot, closed + 1);
            if self.role == Role::Q5 {
                let rows = self.handle.scan_range(KeyRef(&from), KeyRef(&to), at);
                let rows = rows.try_collect().await.map_err(text)?;
                let (from, to) = (from.clone(), to.clone());
                self.seen.scans.push(Scan { from, to, rows });
                w.scans += 1;
            }
            self.handle.delete_range(KeyRef(&from), KeyRef(&to));
        }
        self.evicted = closed;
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
        let ns = StateNamespace {
            query: QueryId(if q5 { 5 } else { 8 }),
            operator: role.operator(),
        };
        let slots = StateSlots::new([role.slot()], []);
        let n = share(*part).clamp(1, GROUPS);
        for i in 0..n {
            let groups = i * GROUPS / n..(i + 1) * GROUPS / n;
            let handle = backend
                .open(&ns, 1, groups.clone(), &slots, None)
                .await
                .map_err(text)?;
            out.push(Instance {
                role: *role,
                groups,
                handle,
                cache: HashMap::new(),
                dirty: Vec::new(),
                seen: Seen::default(),
                evicted: 0,
            });
        }
    }
    Ok(out)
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
    /// Its place in [`QUERIES`].
    query: usize,
    epoch: u64,
    late_us: u64,
    wall_us: u64,
    work: Work,
}

/// What one epoch of a query did, for [`check`].
struct Done {
    ops: Vec<Vec<Op>>,
    seen: Vec<Seen>,
    watermark: i64,
}

/// Compares what each epoch read with the rows the epochs before it left, then applies the epoch to those rows.
/// Each instance has its own reference: the scan of all its key groups must return its rows and no other
/// operator's. Returns how many lookups and scanned rows it compared.
fn check(q5: bool, epochs: &std::sync::mpsc::Receiver<Done>) -> Res<u64> {
    let mut references: Vec<Reference> = Vec::new();
    for (n, done) in epochs.iter().enumerate() {
        references.resize_with(done.seen.len(), Reference::default);
        for (reference, seen) in references.iter_mut().zip(&done.seen) {
            reference
                .check(seen)
                .map_err(|e| format!("wrong row in the state of epoch {n}: {e}"))?;
        }
        for (reference, ops) in references.iter_mut().zip(done.ops) {
            for op in ops {
                match op {
                    Op::Count { auction, time } => {
                        for key in count_keys(auction, time) {
                            let n = count_of(reference.get(&key)) + 1;
                            reference.put(key, Bytes::copy_from_slice(&n.to_be_bytes()));
                        }
                    }
                    Op::Person { id, time } => reference.put(person_key(id, time), row_of(id, 200)),
                    Op::Auction { id, seller, time } => {
                        reference.put(auction_key(id, seller, time), row_of(id, 500));
                    }
                    Op::FindPerson { .. } | Op::FindAuctions { .. } => {}
                }
            }
        }
        let closed = closed(q5, done.watermark);
        // The window's end follows the key group and the slot.
        for reference in &mut references {
            reference.retain(|key| {
                let end = key.get(4..12).and_then(|end| end.try_into().ok());
                end.is_some_and(|end| decode_ordered_i64(end) > closed)
            });
        }
    }
    Ok(references.iter().map(Reference::compared).sum())
}

/// One query's open loop: epoch `e` starts at its scheduled close (or when `e - 1` ends, if later).
async fn query(
    backend: Arc<dyn StateBackend>,
    mut instances: Vec<Instance>,
    args: Args,
    start: tokio::time::Instant,
    q5: bool,
    rows: tokio::sync::mpsc::UnboundedSender<EpochRow>,
) -> Res<u64> {
    let (seen_epochs, to_check) = std::sync::mpsc::channel();
    let checker = tokio::task::spawn_blocking(move || check(q5, &to_check));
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
                (inst, ops, w, done)
            })
        });
        let mut work = Work::default();
        let mut snapshots = Vec::with_capacity(args.instances as usize);
        instances = Vec::new();
        let (mut ops, mut seen) = (Vec::new(), Vec::new());
        for task in join_all(tasks).await {
            let (mut inst, did, w, done) = task.map_err(text)?;
            snapshots.push(done.map_err(|e| format!("epoch {epoch}: {e}"))?);
            work.add(w);
            ops.push(did);
            seen.push(std::mem::take(&mut inst.seen));
            instances.push(inst);
        }
        // The epoch is durable, and its checkpoint can be written, only now.
        (backend.seal(EpochId(epoch), snapshots).await)
            .map_err(|e| format!("sealing epoch {epoch}: {e}"))?;
        let committed = tokio::time::Instant::now();
        if epoch > KEEP {
            // Part of the epoch's work, as in `krishiv_stream`'s commit: its wait counts in `wall_us`.
            let through = EpochId(epoch - KEEP);
            join_all(instances.iter_mut().map(|i| i.handle.release(through))).await;
        }
        let us = |d: Duration| u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        rows.send(EpochRow {
            query: usize::from(!q5),
            epoch,
            late_us: us(committed - close),
            wall_us: us(began.elapsed()),
            work,
        })
        .map_err(text)?;
        let done = Done {
            ops,
            seen,
            watermark,
        };
        if seen_epochs.send(done).is_err() {
            // The check stopped at a wrong row, which it returns.
            return checker.await.map_err(text)?;
        }
    }
    let at = EpochId(args.secs);
    let all = join_all(instances.iter_mut().map(|i| i.scan_all(at))).await;
    let last = Done {
        ops: Vec::new(),
        seen: all.into_iter().collect::<Res<_>>()?,
        watermark: 0,
    };
    // A failed send means the check has ended, and its result says why.
    let _ = seen_epochs.send(last);
    drop(seen_epochs);
    checker.await.map_err(text)?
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
    /// Requests and bytes of each query.
    counts: [Counts; 2],
    secs: u64,
    rss_mb: u64,
    objects: u64,
    bytes: u64,
    other_cpu: f64,
    samples: u32,
}

fn summary(
    args: &Args,
    hours: &BTreeMap<u64, Hour>,
    compared: [u64; 2],
    error: Option<&str>,
) -> String {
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
    let _ = writeln!(
        s,
        "lookups and scanned rows equal to the reference: q5 {}, q8 {} (0: the query failed)\n",
        compared[0], compared[1]
    );
    s.push_str(
        "## Event latency per query and hour (from the epoch's scheduled close; `sched` from each event's time)\n\n\
         | query | hour | events/s | p50 ms | p99 ms | p99.9 ms | max ms | sched p99 ms | epoch p99 ms | cache hit % | stalls | p99 < 1 s |\n\
         |---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|\n",
    );
    for (i, name) in QUERIES.iter().enumerate() {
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
        "write amp | MB read | MB freed | live objects | live MB | RSS MB | $/hour | $/month | other CPU % |\n|",
    );
    s.push_str(&"---|".repeat(1 + KINDS.len() + CLASSES.len() + 9));
    s.push('\n');
    for (hour, h) in hours {
        let _ = write!(s, "| {} | ", hour + 1);
        let counts = h.counts[0].plus(&h.counts[1]);
        #[expect(clippy::cast_precision_loss, reason = "counts of a run")]
        {
            let secs = h.secs.max(1) as f64;
            for n in counts.requests {
                let _ = write!(s, "{:.1} | ", n as f64 / secs);
            }
            let mb = |b: u64| b as f64 / 1e6;
            for b in counts.put_bytes {
                let _ = write!(s, "{:.1} | ", mb(b));
            }
            let logical: u64 = h.q.iter().map(|q| q.work.put_bytes).sum();
            let per_hour = counts.cost_usd() * 3_600.0 / secs;
            let storage = mb(h.bytes) / 1e3 * 0.023;
            let _ = writeln!(
                s,
                "{:.2} | {:.1} | {:.1} | {} | {:.1} | {} | {per_hour:.3} | {:.0} | {:.0} |",
                counts.put_bytes[1] as f64 / logical.max(1) as f64,
                mb(counts.get_bytes),
                mb(counts.freed_bytes),
                h.objects,
                mb(h.bytes),
                h.rss_mb,
                per_hour * 730.0 + storage,
                100.0 * h.other_cpu / f64::from(h.samples.max(1)),
            );
        }
    }
    s.push_str(
        "\n## Cost per query and hour (its own store's requests)\n\n\
         | hour | query | SSTs/epoch | $/hour | $/month |\n|---:|---|---:|---:|---:|\n",
    );
    for (hour, h) in hours {
        for (n, name) in QUERIES.iter().enumerate() {
            let c = h.counts[n];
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
        "\n`write amp`: bytes put under `compacted/`, or `f/` of the native store (flushes and compaction share it), over the \
         key and value bytes written. An hour whose `other CPU` is above 25% cannot fail the run: re-run it on a quiet box.\n",
    );
    s
}

/// The backend of each query, over its own store.
fn backends(
    args: &Args,
    stores: [SoakStore; 2],
    pool: &Arc<TreePool>,
    natives: &mut Vec<Arc<NativeBackend>>,
) -> Res<Vec<Arc<dyn StateBackend>>> {
    let mut slate = SlateDbOptions::default();
    let mut native = NativeOptions::default();
    if let Some(mb) = args.cache_mb {
        slate.block_cache_bytes = mb << 20;
        native.cache_bytes = usize::try_from(mb << 20).map_err(text)?;
    }
    let cache = StateCache::new(slate.block_cache_bytes, None);
    (stores.into_iter().zip(ROOTS))
        .map(|(store, root)| -> Res<Arc<dyn StateBackend>> {
            let store = StateStore::for_tests(Arc::new(store));
            let root = Path::from(root);
            Ok(match args.backend {
                Backend::Memory => Arc::new(MemoryBackend::new()),
                Backend::SlateDb => Arc::new(
                    SlateDbBackend::new(store, root, &slate).with_cache(Arc::clone(&cache)),
                ),
                Backend::Native => {
                    let files = Arc::new(PlainFiles::new(store, root));
                    let pool: Arc<dyn MemoryPool> = Arc::<TreePool>::clone(pool);
                    let native = NativeBackend::new(files, pool, native).map_err(text)?;
                    natives.push(Arc::new(native));
                    Arc::clone(&natives[natives.len() - 1]) as _
                }
            })
        })
        .collect()
}

async fn run(args: Args) -> Res<()> {
    let local: Arc<dyn ObjectStore> = if let Some(prefix) = &args.s3 {
        let server = s3::connect().ok_or("--s3 needs KRISHIV_TEST_S3_ENDPOINT")?;
        Arc::new(PrefixStore::new(server, prefix.as_str()))
    } else {
        let data = args.out.join("data");
        fs::create_dir_all(&data).map_err(text)?;
        // Not `LocalFileSystem`: it refuses conditional overwrites, and SlateDB then stops deleting
        // old manifests.
        let data = fs::canonicalize(&data).map_err(text)?;
        let durable = BeneathStore::anchor(&data).map_err(text)?.durable();
        // It takes paths from `/`.
        let at = Path::from_absolute_path(&data).map_err(text)?;
        Arc::new(PrefixStore::new(durable, at))
    };
    fs::create_dir_all(&args.out).map_err(text)?;
    let soak = SoakStore::new(Arc::clone(&local), Latency::new(args.model));
    let stores = [soak.sibling(), soak];
    let counters = stores.each_ref().map(SoakStore::counters);
    let pool = TreePool::new(&MemoryConfig::default());
    let mut natives = Vec::new();
    let backends = backends(&args, stores, &pool, &mut natives)?;
    let csv = |name: &str, head: &str| -> Res<File> {
        let mut f = File::create(args.out.join(name)).map_err(text)?;
        writeln!(f, "{head}").map_err(text)?;
        Ok(f)
    };
    let mut epochs = csv(
        "epochs.csv",
        "query,epoch,events,gets,hits,puts,scans,wall_us,late_us,rss_mb,own_cpu_ticks,put,get,range_get,head,list,delete,put_bytes,get_bytes,ssts,reads_us,apply_us,evict_us,flush_us,commit_us",
    )?;
    let mut load = csv("load.csv", "secs,load1,other_cpu_share,rss_mb")?;
    let mut objects = csv("objects.csv", "secs,objects,bytes")?;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    // The clock starts once every instance is open: 600 opens take minutes under the latency model.
    let opening = Instant::now();
    let (of_q5, of_q8) = tokio::try_join!(
        open(&args, backends[0].as_ref(), true),
        open(&args, backends[1].as_ref(), false)
    )?;
    println!(
        "opened {} instances in {:?}",
        of_q5.len() + of_q8.len(),
        opening.elapsed()
    );
    let start = tokio::time::Instant::now();
    let q5 = tokio::spawn(query(
        Arc::clone(&backends[0]),
        of_q5,
        args.clone(),
        start,
        true,
        tx.clone(),
    ));
    let q8 = tokio::spawn(query(
        Arc::clone(&backends[1]),
        of_q8,
        args.clone(),
        start,
        false,
        tx,
    ));

    let mut hours = BTreeMap::<u64, Hour>::new();
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    let mut cpu = cpu_ticks();
    let mut counted = counters.each_ref().map(|c| c.counts());
    let mut row_counts = counted;
    let mut ticks = 0_u64;
    loop {
        tokio::select! {
            row = rx.recv() => {
                let Some(row) = row else { break };
                let hour = hours.entry((row.epoch - 1) / 3_600).or_default();
                let q = &mut hour.q[row.query];
                let events = args.rate;
                q.events += events;
                q.epochs += 1;
                Hist::charge(&mut q.close, &mut q.scheduled, row.late_us, events, 1_000_000);
                q.wall.record(row.wall_us, 1);
                q.work.add(row.work);
                q.stalls += u64::from(row.wall_us > STALL_US);
                let now = counters[row.query].counts();
                let d = now.since(&row_counts[row.query]);
                row_counts[row.query] = now;
                let w = row.work;
                writeln!(
                    epochs,
                    "{},{},{events},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                    QUERIES[row.query], row.epoch, w.gets, w.hits, w.puts, w.scans, row.wall_us, row.late_us, rss_mb(),
                    cpu_ticks().2, d.requests[0], d.requests[1], d.requests[2], d.requests[3], d.requests[4],
                    d.requests[5], d.put_bytes.iter().sum::<u64>(), d.get_bytes, d.ssts, w.phase_us[0], w.phase_us[1], w.phase_us[2], w.phase_us[3], w.phase_us[4],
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
                let hour = hours.entry(secs / 3_600).or_default();
                for (n, c) in counters.iter().enumerate() {
                    let now = c.counts();
                    hour.counts[n] = hour.counts[n].plus(&now.since(&counted[n]));
                    counted[n] = now;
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
    let mut compared = [0; 2];
    for (rows, task) in compared.iter_mut().zip([q5, q8]) {
        match task.await.map_err(text).and_then(|r| r) {
            Ok(n) => *rows = n,
            Err(e) => error = Some(e),
        }
    }
    if let Some(hour) = hours.values_mut().next_back() {
        (hour.objects, hour.bytes) = live(&local).await;
    }
    let mut report = summary(&args, &hours, compared, error.as_deref());
    if matches!(args.backend, Backend::Native) {
        let _ = write!(
            report,
            "\n## Range reads of data files\n\nOne memory pool for both queries, limit {:?} bytes, at most {} reserved, {:?}. \
             The reads of merges count too, mostly as `again`.\n",
            pool.effective_limit(),
            pool.peak_reserved(),
            pool.stats(),
        );
        for (query, counters) in QUERIES.into_iter().zip(&counters) {
            let _ = write!(report, "\n{query}:\n\n{}", counters.reads.table());
        }
        report.push_str("\n### Parts by kind\n\n| part | q5 | q8 |\n|---|---:|---:|\n");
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
             [--model SCALE] [--rate EVENTS_PER_S] [--seed N] [--cache-mb MB]"
        );
        return;
    };
    let rt = tokio::runtime::Runtime::new().unwrap_or_else(|e| panic!("runtime: {e}"));
    rt.block_on(run(args))
        .unwrap_or_else(|e| panic!("soak: {e}"));
}
